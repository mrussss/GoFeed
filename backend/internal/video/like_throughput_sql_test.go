package video_test

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"feedsystem_video_go/internal/video"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const likeLabVideos = 256

type likeLabProbe struct {
	mu     sync.Mutex
	values map[string][]time.Duration
}

func newLikeLabProbe() *likeLabProbe {
	return &likeLabProbe{values: make(map[string][]time.Duration)}
}

func (p *likeLabProbe) add(stage string, start time.Time) {
	elapsed := time.Since(start)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.values[stage] = append(p.values[stage], elapsed)
}

type likeLabProbeKey struct{}

type likeLabPool struct{ *sql.DB }

func (p likeLabPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	probe, _ := ctx.Value(likeLabProbeKey{}).(*likeLabProbe)
	start := time.Now()
	tx, err := p.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	if probe != nil {
		probe.add("begin", start)
		return &likeLabTx{tx, probe}, nil
	}
	return tx, nil
}

type likeLabTx struct {
	*sql.Tx
	probe *likeLabProbe
}

func (tx *likeLabTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	stage := "query_other"
	switch {
	case strings.Contains(query, "`like_request_dedup`"):
		stage = "dedup_read"
	case strings.Contains(query, "`videos`"):
		stage = "video_lock_select"
	case strings.Contains(query, "`likes`"):
		stage = "like_lock_select"
	}
	start := time.Now()
	rows, err := tx.Tx.QueryContext(ctx, query, args...)
	tx.probe.add(stage, start)
	return rows, err
}

func (tx *likeLabTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	stage := "exec_other"
	switch {
	case strings.HasPrefix(query, "INSERT INTO `like_request_dedup`"):
		stage = "dedup_insert"
	case strings.HasPrefix(query, "INSERT INTO `likes`"):
		stage = "like_upsert"
	case strings.HasPrefix(query, "UPDATE `videos`"):
		stage = "count_update"
	}
	start := time.Now()
	result, err := tx.Tx.ExecContext(ctx, query, args...)
	tx.probe.add(stage, start)
	return result, err
}

func (tx *likeLabTx) Commit() error {
	start := time.Now()
	err := tx.Tx.Commit()
	tx.probe.add("commit", start)
	return err
}

func needLikeLab(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openLikeLab(t *testing.T) (*gorm.DB, *sql.DB, *video.LikeRepository) {
	t.Helper()
	dsn := os.Getenv("GOFEED_LIKE_LAB_DSN")
	if dsn == "" {
		t.Skip("set GOFEED_LIKE_LAB_DSN to run the isolated MySQL benchmark")
	}
	parsed, err := mysqlDriver.ParseDSN(dsn)
	needLikeLab(t, err)
	if parsed.DBName != "gofeed_like_lab" {
		t.Fatal("use the disposable gofeed_like_lab schema")
	}
	pool, err := sql.Open("mysql", parsed.FormatDSN())
	needLikeLab(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: likeLabPool{pool}}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	needLikeLab(t, err)
	needLikeLab(t, db.AutoMigrate(&video.Video{}, &video.Like{}, &video.LikeRequestDedup{}))
	var count int64
	needLikeLab(t, db.Model(&video.Video{}).Count(&count).Error)
	if count == 0 {
		rows := make([]video.Video, likeLabVideos)
		for i := range rows {
			rows[i] = video.Video{ID: uint(i + 1), AuthorID: 1, Title: "bench", PlayURL: "/v", CoverURL: "/c"}
		}
		needLikeLab(t, db.CreateInBatches(&rows, 128).Error)
	} else if count != likeLabVideos {
		t.Fatalf("expected %d experiment videos, got %d", likeLabVideos, count)
	}
	return db, pool, video.NewLikeRepository(db)
}

func resetLikeLab(t *testing.T, db *gorm.DB) {
	t.Helper()
	for _, q := range []string{"TRUNCATE TABLE likes", "TRUNCATE TABLE like_request_dedup", "UPDATE videos SET likes_count=0 WHERE likes_count<>0"} {
		needLikeLab(t, db.Exec(q).Error)
	}
}

type likeLabLocks struct{ waits, millis uint64 }

func readLikeLabLocks(t *testing.T, db *gorm.DB) likeLabLocks {
	t.Helper()
	rows, err := db.Raw("SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits', 'Innodb_row_lock_time')").Rows()
	needLikeLab(t, err)
	defer rows.Close()
	var locks likeLabLocks
	for rows.Next() {
		var key string
		var n uint64
		needLikeLab(t, rows.Scan(&key, &n))
		switch strings.ToLower(key) {
		case "innodb_row_lock_waits":
			locks.waits = n
		case "innodb_row_lock_time":
			locks.millis = n
		}
	}
	needLikeLab(t, rows.Err())
	return locks
}

func likeLabPercentile(values []time.Duration, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	return likeLabMS(values[int(math.Ceil(q*float64(len(values))))-1])
}

func likeLabMS(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func likeLabVerifyCounts(t *testing.T, db *gorm.DB, expected int) {
	t.Helper()
	var count int64
	needLikeLab(t, db.Model(&video.LikeRequestDedup{}).Where("result = ?", "applied").Count(&count).Error)
	if int(count) != expected {
		t.Fatalf("applied receipts = %d, want %d", count, expected)
	}
	var bad int64
	needLikeLab(t, db.Raw(`SELECT COUNT(*) FROM videos v LEFT JOIN
		(SELECT video_id, COUNT(*) AS n FROM likes WHERE status = 1 GROUP BY video_id) l
		ON l.video_id = v.id WHERE v.likes_count <> COALESCE(l.n, 0)`).Scan(&bad).Error)
	if bad != 0 {
		t.Fatalf("%d video counters do not match their relations", bad)
	}
}

type likeLabApply func(context.Context, []video.LikeCommand) ([]uint, error)

func TestLikeSQLThroughput(t *testing.T) {
	db, _, repo := openLikeLab(t)
	var flush, syncBinlog int
	needLikeLab(t, db.Raw("SELECT @@innodb_flush_log_at_trx_commit").Scan(&flush).Error)
	needLikeLab(t, db.Raw("SELECT @@sync_binlog").Scan(&syncBinlog).Error)
	if flush != 1 {
		t.Fatalf("production-equivalent experiment needs flush=1, got %d", flush)
	}
	t.Logf("DURABILITY,flush=%d,sync_binlog=%d", flush, syncBinlog)
	for round := 1; round <= 2; round++ {
		for _, workload := range []string{"hot", "mixed"} {
			for _, batch := range []int{50, 100, 200} {
				for _, workers := range []int{1, 2, 4, 8} {
					runLikeSQLCase(t, db, repo.ApplyKafkaLikes, workload, batch, workers, round, "baseline", 2*time.Second)
				}
			}
		}
	}

	// Change only redo flush in this disposable instance. The binlog setting
	// stays fixed so this cannot be compared to disabling both fsync paths.
	needLikeLab(t, db.Exec("SET GLOBAL innodb_flush_log_at_trx_commit = 2").Error)
	defer func() {
		if err := db.Exec("SET GLOBAL innodb_flush_log_at_trx_commit = 1").Error; err != nil {
			t.Error(err)
		}
	}()
	for _, workload := range []string{"hot", "mixed"} {
		for _, workers := range []int{1, 4} {
			runLikeSQLCase(t, db, repo.ApplyKafkaLikes, workload, 50, workers, 1, "flush2-diagnostic", 2*time.Second)
		}
	}
}

func runLikeSQLCase(t *testing.T, db *gorm.DB, apply likeLabApply, workload string, batchSize, workers, round int, variant string, duration time.Duration) {
	t.Helper()
	resetLikeLab(t, db)
	before := readLikeLabLocks(t, db)
	probe := newLikeLabProbe()
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), likeLabProbeKey{}, probe), duration+30*time.Second)
	defer cancel()

	type outcome struct {
		total int
		err   error
	}
	results := make(chan outcome, workers)
	start := time.Now()
	deadline := start.Add(duration)
	for workerID := range workers {
		go func() {
			out := outcome{}
			batch := make([]video.LikeCommand, batchSize)
			for time.Now().Before(deadline) && out.err == nil {
				for i := range batch {
					serial := out.total + i
					videoID := uint(1)
					if workload == "mixed" {
						videoID = uint(1 + workerID + (serial%(likeLabVideos/workers))*workers)
					}
					batch[i] = video.LikeCommand{
						AccountID: uint(workerID*100_000_000 + serial + 1),
						LikeCommandRequest: video.LikeCommandRequest{
							RequestID: "direct", VideoID: videoID, DesiredLiked: serial%4 != 0,
						},
					}
				}
				at := time.Now()
				_, out.err = apply(ctx, batch)
				probe.add("transaction", at)
				if out.err == nil {
					out.total += len(batch)
				}
			}
			results <- out
		}()
	}
	var total int
	for range workers {
		out := <-results
		needLikeLab(t, out.err)
		total += out.total
	}
	elapsed := time.Since(start)
	after := readLikeLabLocks(t, db)
	likeLabVerifyCounts(t, db, total)
	var badRelations int64
	needLikeLab(t, db.Raw("SELECT COUNT(*) FROM likes WHERE status <> CASE WHEN MOD(account_id - 1, 4) = 0 THEN 0 ELSE 1 END").Scan(&badRelations).Error)
	if badRelations != 0 {
		t.Fatalf("%d direct benchmark relation states are incorrect", badRelations)
	}
	var relationCount int64
	needLikeLab(t, db.Model(&video.Like{}).Count(&relationCount).Error)
	if relationCount != int64(total) {
		t.Fatalf("relations = %d, want %d", relationCount, total)
	}

	t.Logf("SQLCASE,%s,%d,%s,%d,%d,%d,%.3f,%.3f,%d,%d",
		variant, round, workload, batchSize, workers, total, elapsed.Seconds(), float64(total)/elapsed.Seconds(),
		after.waits-before.waits, after.millis-before.millis)
	t.Logf("SQLTX,%s,%d,%s,%d,%d,%.3f,%.3f",
		variant, round, workload, batchSize, workers, likeLabPercentile(probe.values["transaction"], .95),
		likeLabPercentile(probe.values["transaction"], .99))
	for _, stage := range []string{"begin", "dedup_read", "video_lock_select", "dedup_insert", "like_lock_select", "like_upsert", "count_update", "commit"} {
		calls := probe.values[stage]
		var sum time.Duration
		for _, call := range calls {
			sum += call
		}
		t.Logf("SQLSTAGE,%s,%d,%s,%d,%d,%s,%d,%.3f,%.3f,%.3f", variant, round, workload, batchSize, workers,
			stage, len(calls), likeLabMS(sum), likeLabPercentile(calls, .95), likeLabPercentile(calls, .99))
	}
}

func TestLikeLabSQLClassifiesTransactionStages(t *testing.T) {
	if testing.Short() {
		t.Skip("SQL instrumentation requires the integration database")
	}
	db, _, repo := openLikeLab(t)
	resetLikeLab(t, db)
	p := newLikeLabProbe()
	ctx := context.WithValue(context.Background(), likeLabProbeKey{}, p)
	_, err := repo.ApplyKafkaLikes(ctx, []video.LikeCommand{
		{AccountID: 1, LikeCommandRequest: video.LikeCommandRequest{RequestID: "smoke", VideoID: 1, DesiredLiked: true}},
	})
	needLikeLab(t, err)
	for _, stage := range []string{"begin", "dedup_read", "video_lock_select", "dedup_insert", "like_lock_select", "like_upsert", "count_update", "commit"} {
		if len(p.values[stage]) != 1 {
			t.Error(fmt.Errorf("stage %s: %d operations, want 1", stage, len(p.values[stage])))
		}
	}
}

func TestLikeSQLSoak(t *testing.T) {
	db, _, repo := openLikeLab(t)
	for _, shape := range []struct {
		workload       string
		batch, workers int
	}{
		{"hot", 50, 1},
		{"mixed", 50, 4},
		{"hot", 200, 8},
		{"mixed", 200, 8},
	} {
		runLikeSQLCase(t, db, repo.ApplyKafkaLikes, shape.workload, shape.batch, shape.workers, 1, "soak", 12*time.Second)
	}
}
