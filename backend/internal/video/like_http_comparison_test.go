package video_test

import (
	"bufio"
	"compress/gzip"
	"context"
	"database/sql"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"feedsystem_video_go/internal/config"
	apphttp "feedsystem_video_go/internal/http"
	"feedsystem_video_go/internal/middleware/jwt"
	"feedsystem_video_go/internal/middleware/kafka"
	"feedsystem_video_go/internal/middleware/ratelimit"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/gorm"
)

type resumeLikeShape struct {
	workload string
	rate     int
	seconds  int
	rounds   int
}

func (s resumeLikeShape) name() string {
	return fmt.Sprintf("%s-%d", s.workload, s.rate)
}

func resumeLikeIntEnv(name string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

type resumeLikeEnvironment struct {
	db        *gorm.DB
	monitor   *sql.DB
	repo      *video.LikeRepository
	cache     *rediscache.Client
	producer  *kafka.Producer
	client    *http.Client
	lab       likeKafkaLab
	syncRoot  string
	kafkaRoot string
	tokens    []string
	base      uint
	syncProbe *atomic.Pointer[likeLabProbe]
}

type resumeLagPoint struct {
	at  time.Time
	lag int64
}

// TestLikeHTTPComparison compares a synchronous, commit-before-202 MySQL like
// write with the production Kafka K2 path. It deliberately uses the real
// production worker and tenant router; the only test-only piece is the sync
// handler/router, which applies one command through ApplyKafkaLikes.
func TestLikeHTTPComparison(t *testing.T) {
	if os.Getenv("GOFEED_RESUME_LIKE") != "1" {
		t.Skip("set GOFEED_RESUME_LIKE=1 for the resume like comparison")
	}
	broker := os.Getenv("GOFEED_LIKE_CAPACITY_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_LIKE_CAPACITY_KAFKA for the isolated Kafka lab")
	}
	db, _, repo := openLikeLab(t)
	monitor, err := sql.Open("mysql", os.Getenv("GOFEED_LIKE_LAB_DSN"))
	needLikeLab(t, err)
	defer monitor.Close()
	monitor.SetMaxOpenConns(1)
	needLikeLab(t, monitor.Ping())
	var flush int
	needLikeLab(t, db.Raw("SELECT @@innodb_flush_log_at_trx_commit").Scan(&flush).Error)
	if flush != 1 {
		t.Fatalf("expected durable redo flush=1, got %d", flush)
	}
	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	needLikeLab(t, err)
	defer admin.Close()
	producer, err := kafka.NewProducer([]string{broker})
	needLikeLab(t, err)
	defer producer.Close()

	raw := goredis.NewClient(&goredis.Options{
		Addr: os.Getenv("GOFEED_V2_REDIS_ADDR"), Password: os.Getenv("GOFEED_V2_REDIS_PASSWORD"),
		DB: 13, ContextTimeoutEnabled: true,
	})
	defer raw.Close()
	needLikeLab(t, raw.Ping(context.Background()).Err())
	cache := rediscache.NewClient(raw, "resume-like-http:")
	t.Cleanup(func() { _ = cache.DelByPattern(context.Background(), cache.Key("*")) })
	t.Setenv("JWT_SECRET", "resume-like-http-only")
	gin.SetMode(gin.TestMode)
	gin.DefaultWriter = io.Discard

	lab := likeKafkaLab{admin: admin, brokers: []string{broker}, topic: kafka.LikeCommands, group: "like-applier-v2"}
	ctx := context.Background()
	if _, err := lab.head(ctx); err != nil {
		t.Fatalf("Kafka topic %q is not ready: %v", lab.topic, err)
	}

	var syncProbe atomic.Pointer[likeLabProbe]
	syncServer := httptest.NewServer(resumeLikeSyncRouter(cache, repo, &syncProbe))
	defer syncServer.Close()
	kafkaServer := httptest.NewServer(apphttp.SetKafkaRouter(ctx, db, cache, producer, []string{broker}, config.DefaultFollowingFeedConfig()))
	defer kafkaServer.Close()
	transport := &http.Transport{MaxIdleConns: 384, MaxIdleConnsPerHost: 384, MaxConnsPerHost: 384}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}

	// State-order is a correctness prerequisite, not a throughput sample.
	resetLikeLab(t, db)
	resumeLikeStateOrder(t, db, repo)
	resetLikeLab(t, db)

	seconds := resumeLikeIntEnv("GOFEED_RESUME_LIKE_SECONDS", 30)
	rounds := resumeLikeIntEnv("GOFEED_RESUME_LIKE_ROUNDS", 3)
	var shapes []resumeLikeShape
	if os.Getenv("GOFEED_RESUME_LIKE_SMOKE") == "1" {
		shapes = []resumeLikeShape{{workload: "hot-skew", rate: 400, seconds: seconds, rounds: 1}}
	} else {
		shapes = []resumeLikeShape{
			{workload: "hot-skew", rate: 400, seconds: seconds, rounds: rounds},
			{workload: "hot-skew", rate: 1200, seconds: seconds, rounds: rounds},
			{workload: "hot-skew", rate: 2000, seconds: seconds, rounds: rounds},
			{workload: "mixed", rate: 1200, seconds: seconds, rounds: rounds},
			{workload: "hot", rate: 1200, seconds: seconds, rounds: rounds},
		}
	}
	for caseIndex, shape := range shapes {
		base := uint(100_000 * (caseIndex + 1))
		tokens := capacityTokens(t, context.Background(), raw, cache, base)
		for start := 0; start < len(tokens); start += 500 {
			_, err := raw.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
				for i := start; i < min(start+500, len(tokens)); i++ {
					pipe.Expire(ctx, cache.Key("account:%d", base+uint(i)), 2*time.Hour)
				}
				return nil
			})
			needLikeLab(t, err)
		}
		env := &resumeLikeEnvironment{db: db, monitor: monitor, repo: repo, cache: cache, producer: producer, client: client,
			lab: lab, syncRoot: syncServer.URL, kafkaRoot: kafkaServer.URL, tokens: tokens, base: base, syncProbe: &syncProbe}
		for round := 1; round <= shape.rounds; round++ {
			arms := []string{"sync", "kafka"}
			if round%2 == 0 {
				arms[0], arms[1] = arms[1], arms[0]
			}
			for _, arm := range arms {
				arm := arm
				t.Run(fmt.Sprintf("%s/%s/%d", shape.name(), arm, round), func(t *testing.T) {
					runResumeLikeArm(t, env, arm, shape, round)
				})
			}
		}
	}
}

func resumeLikeSyncRouter(cache *rediscache.Client, repo *video.LikeRepository, probe *atomic.Pointer[likeLabProbe]) *gin.Engine {
	router := gin.New()
	handler := video.NewLikeHandler(nil)
	handler.UseKafka(func(ctx context.Context, command video.LikeCommand) error {
		if active := probe.Load(); active != nil {
			ctx = context.WithValue(ctx, likeLabProbeKey{}, active)
		}
		changed, err := repo.ApplyKafkaLikes(ctx, []video.LikeCommand{command})
		if err != nil {
			if active := probe.Load(); active != nil {
				active.add("apply_error", time.Now())
			}
		}
		if err != nil {
			return err
		}
		resumeInvalidateCaches(ctx, cache, changed)
		return nil
	})
	auth := jwt.JWTAuth(nil, cache)
	limit := ratelimit.Limit(cache, "like_write", 30, time.Minute, ratelimit.KeyByAccount)
	router.POST("/like/like", auth, limit, handler.Like)
	router.POST("/like/unlike", auth, limit, handler.Unlike)
	return router
}

func resumeInvalidateCaches(ctx context.Context, cache *rediscache.Client, changed []uint) {
	if cache == nil || len(changed) == 0 {
		return
	}
	keys := make([]string, 0, 2*len(changed))
	for _, id := range changed {
		keys = append(keys, cache.Key("video:detail:id=%d", id), cache.Key("video:entity:%d", id))
	}
	opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_ = cache.Del(opCtx, keys...)
}

func resumeLikeStateOrder(t *testing.T, db *gorm.DB, repo *video.LikeRepository) {
	t.Helper()
	ctx := context.Background()
	const account, videoID = 90_000_001, 1
	for step, desired := range []bool{true, false, true} {
		_, err := repo.ApplyKafkaLikes(ctx, []video.LikeCommand{{
			AccountID: account,
			LikeCommandRequest: video.LikeCommandRequest{
				RequestID: fmt.Sprintf("order-%d", step), VideoID: videoID, DesiredLiked: desired,
			},
		}})
		needLikeLab(t, err)
	}
	var relation video.Like
	needLikeLab(t, db.Where("video_id = ? AND account_id = ?", videoID, account).First(&relation).Error)
	if relation.Status != 1 {
		t.Fatalf("Like -> Unlike -> Like ended at status %d", relation.Status)
	}
	var count int64
	needLikeLab(t, db.Model(&video.Video{}).Where("id = ?", videoID).Pluck("likes_count", &count).Error)
	if count != 1 {
		t.Fatalf("Like -> Unlike -> Like ended at count %d", count)
	}
	t.Log("LIKE_ORDER,like-unlike-like,ok")
}

func runResumeLikeArm(t *testing.T, env *resumeLikeEnvironment, arm string, shape resumeLikeShape, round int) {
	t.Helper()
	window := time.Duration(shape.seconds) * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), window+15*time.Minute)
	defer cancel()
	resetLikeLab(t, env.db)
	needLikeLab(t, env.cache.DelByPattern(ctx, "feedsystem:ratelimit:like_write:*"))

	probe := newLikeLabProbe()
	ctx = context.WithValue(ctx, likeLabProbeKey{}, probe)
	env.syncProbe.Store(probe)
	defer env.syncProbe.Store(nil)
	root := env.syncRoot
	var stop func()
	if arm == "kafka" {
		root = env.kafkaRoot
		resumeWaitGroupMembers(t, ctx, env.lab, 0)
		runCtx, runCancel := context.WithCancel(ctx)
		var consumers sync.WaitGroup
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			worker.RunKafkaLikes(runCtx, env.lab.brokers, env.producer, env.repo, env.cache)
		}()
		likeLabWait(t, ctx, "four production consumers", func(ctx context.Context) bool {
			return env.lab.assignments(ctx, kafka.Partitions)
		})
		stop = func() {
			runCancel()
			consumers.Wait()
			resumeWaitGroupMembers(t, ctx, env.lab, 0)
		}
	}
	defer func() {
		if stop != nil {
			stop()
		}
	}()

	warmAccount := env.base + capacityAccounts
	warm := submitCapacityHTTP(ctx, env.client, root, env.tokens[capacityAccounts], video.LikeCommand{
		AccountID:          warmAccount,
		LikeCommandRequest: video.LikeCommandRequest{RequestID: "warmup", VideoID: 1, DesiredLiked: true},
	})
	if warm.status != http.StatusAccepted {
		t.Fatalf("warm-up HTTP status %d: %s", warm.status, warm.failure)
	}
	if arm == "kafka" {
		likeLabWait(t, ctx, "warm-up committed", func(ctx context.Context) bool {
			group, err := env.lab.committed(ctx)
			if err != nil {
				return false
			}
			head, err := env.lab.head(ctx)
			return err == nil && group == head
		})
	}
	resetLikeLab(t, env.db)
	probe.mu.Lock()
	clear(probe.values)
	probe.mu.Unlock()

	var groupBefore, headBefore [kafka.Partitions]int64
	if arm == "kafka" {
		var err error
		groupBefore, err = env.lab.committed(ctx)
		needLikeLab(t, err)
		headBefore, err = env.lab.head(ctx)
		needLikeLab(t, err)
		if groupBefore != headBefore {
			t.Fatalf("use a drained Kafka topic: head=%v commits=%v", headBefore, groupBefore)
		}
	}

	inputs := resumeLikeCommands(shape.workload, shape.rate*shape.seconds, env.base)
	results := make([]capacityResult, len(inputs))
	dispatches := make([]time.Time, len(inputs))
	previous := make([]chan struct{}, capacityAccounts)
	gate := make(chan struct{}, 384)
	var clients sync.WaitGroup

	var points []resumeLagPoint
	var sampleStop chan struct{}
	var sampleDone chan struct{}
	if arm == "kafka" {
		sampleStop, sampleDone = make(chan struct{}), make(chan struct{})
		go func(stop <-chan struct{}) {
			defer close(sampleDone)
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					sampleCtx, sampleCancel := context.WithTimeout(ctx, 300*time.Millisecond)
					committed, commitErr := env.lab.committed(sampleCtx)
					head, headErr := env.lab.head(sampleCtx)
					sampleCancel()
					if commitErr != nil || headErr != nil {
						continue
					}
					var lag int64
					for i := range kafka.Partitions {
						lag += max(head[i]-committed[i], 0)
					}
					points = append(points, resumeLagPoint{at: time.Now(), lag: lag})
				case <-stop:
					return
				}
			}
		}(sampleStop)
		defer func() {
			if sampleStop != nil {
				close(sampleStop)
				<-sampleDone
			}
		}()
	}

	errorsBefore := resumeLikeSQLErrors(t, ctx, env.monitor)
	locksBefore := readLikeLabLocks(t, env.db)
	start := time.Now()
	cutoff := start.Add(window)
	stopDispatch := make(chan struct{})
	dispatchTimer := time.AfterFunc(time.Until(cutoff), func() { close(stopDispatch) })
	defer dispatchTimer.Stop()
	type dbSnapshot struct {
		receipts int64
		elapsed  time.Duration
		err      error
	}
	snapshot := make(chan dbSnapshot, 1)
	go func() {
		time.Sleep(time.Until(cutoff))
		var n int64
		err := env.monitor.QueryRowContext(ctx, "SELECT COUNT(*) FROM like_request_dedup").Scan(&n)
		snapshot <- dbSnapshot{n, time.Since(start), err}
	}()
	for i, command := range inputs {
		if i%max(shape.rate/100, 1) == 0 {
			time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(shape.rate))))
		}
		index := command.AccountID - env.base
		prior := previous[index]
		done := make(chan struct{})
		previous[index] = done
		clients.Add(1)
		go func(i int, command video.LikeCommand, prior chan struct{}, done chan struct{}) {
			defer func() { close(done); clients.Done() }()
			if prior != nil {
				select {
				case <-prior:
				case <-stopDispatch:
					return
				}
			}
			select {
			case gate <- struct{}{}:
			case <-stopDispatch:
				return
			}
			defer func() { <-gate }()
			sent := time.Now()
			if !sent.Before(cutoff) {
				return
			}
			dispatches[i] = sent
			results[i] = submitCapacityHTTP(ctx, env.client, root, env.tokens[index], command)
		}(i, command, prior, done)
	}
	clients.Wait()
	httpDone := start
	sample := <-snapshot
	needLikeLab(t, sample.err)
	offeredInWindow, acceptedInWindow := 0, 0
	lastDispatch := start
	for i, sent := range dispatches {
		if sent.IsZero() {
			continue
		}
		if results[i].at.After(httpDone) {
			httpDone = results[i].at
		}
		if sent.After(lastDispatch) {
			lastDispatch = sent
		}
		if sent.Before(cutoff) {
			offeredInWindow++
		}
		if results[i].status == http.StatusAccepted && results[i].at.Before(cutoff) {
			acceptedInWindow++
		}
	}
	for i, result := range results {
		if result.status == http.StatusUnauthorized {
			index := inputs[i].AccountID - env.base
			t.Logf("unauthorized request id=%s account=%d index=%d token_len=%d body=%s",
				inputs[i].RequestID, inputs[i].AccountID, index, len(env.tokens[index]), result.failure)
			break
		}
	}

	var drained time.Time
	var terminal [kafka.Partitions]int64
	if arm == "kafka" {
		var err error
		terminal, err = env.lab.head(ctx)
		needLikeLab(t, err)
		for {
			offsets, err := env.lab.committed(ctx)
			if err == nil && offsets == terminal {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("Kafka failed to drain to %v: %v", terminal, ctx.Err())
			}
			time.Sleep(40 * time.Millisecond)
		}
		drained = time.Now()
	} else {
		drained = httpDone
	}
	if sampleStop != nil {
		close(sampleStop)
		<-sampleDone
		sampleStop = nil
	}
	locksAfter := readLikeLabLocks(t, env.db)
	mysqlErrors := resumeLikeSQLErrors(t, ctx, env.monitor) - errorsBefore
	if stop != nil {
		stop()
		stop = nil
	}

	writeResumeLikeRaw(t, shape, arm, round, start, inputs, dispatches, results)
	needLikeLab(t, ctx.Err())

	var accepted, failed int
	var latencies []time.Duration
	var acceptedInputs []video.LikeCommand
	rejections := make(map[string]int)
	for i, result := range results {
		if dispatches[i].IsZero() {
			continue
		}
		if result.status == http.StatusAccepted {
			accepted++
			acceptedInputs = append(acceptedInputs, inputs[i])
			latencies = append(latencies, result.latency)
		} else {
			failed++
			rejections[fmt.Sprintf("%d:%s", result.status, result.failure)]++
		}
	}
	for reason, count := range rejections {
		t.Logf("LIKE_REJECT,%s,%s,%d,%s,%d", shape.name(), arm, round, reason, count)
	}
	if arm == "kafka" && accepted != int(likeLabSum(terminal)-likeLabSum(groupBefore)) {
		t.Fatalf("Kafka records = %d, HTTP 202s = %d", likeLabSum(terminal)-likeLabSum(groupBefore), accepted)
	}
	var measuredApplied int64
	needLikeLab(t, env.db.Model(&video.LikeRequestDedup{}).Count(&measuredApplied).Error)
	likeKafkaReconcile(t, env.db, acceptedInputs)
	t.Logf("LIKE_AUDIT,%s,%s,%d,receipts=%d,relations=ok,counts=ok,final_lag=0,head=%v", shape.name(), arm, round, measuredApplied, terminal)
	for _, point := range points {
		t.Logf("LIKE_LAG,%s,%s,%d,%.3f,%d", shape.name(), arm, round, point.at.Sub(start).Seconds(), point.lag)
	}
	probe.mu.Lock()
	applyErrors := len(probe.values["apply_error"])
	probe.mu.Unlock()
	t.Logf("LIKE_WINDOW,%s,%s,%d,%d,%d,%d,%.6f,%.6f,%.6f,%d,%d", shape.name(), arm, round, offeredInWindow, acceptedInWindow, sample.receipts, sample.elapsed.Seconds(), lastDispatch.Sub(start).Seconds(), httpDone.Sub(start).Seconds(), applyErrors, mysqlErrors)

	var peakLag, endLag int64
	for _, point := range points {
		peakLag = max(peakLag, point.lag)
		if !point.at.After(start.Add(window)) {
			endLag = point.lag
		}
	}
	sqlCalls := resumeProbeSQLCalls(probe)
	targets := [kafka.Partitions]int64{}
	for i := range targets {
		targets[i] = terminal[i] - groupBefore[i]
	}
	t.Logf("LIKE_RESULT,%s,%s,%d,%s,%d,%d,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d,%.3f,%d,%.3f,%d,%d,%d|%d|%d|%d",
		shape.name(), arm, round, shape.workload, shape.rate, shape.seconds,
		len(inputs), accepted, failed, int(likeLabSum(targets)), measuredApplied,
		float64(offeredInWindow)/window.Seconds(),
		float64(acceptedInWindow)/window.Seconds(),
		float64(measuredApplied)/max(window, drained.Sub(start)).Seconds(),
		likeLabPercentile(latencies, .50), likeLabPercentile(latencies, .95), likeLabPercentile(latencies, .99),
		peakLag, endLag, max(drained.Sub(cutoff).Seconds(), 0), sqlCalls,
		float64(sqlCalls)/float64(max(accepted, 1)),
		locksAfter.waits-locksBefore.waits, locksAfter.millis-locksBefore.millis,
		targets[0], targets[1], targets[2], targets[3])
}

func resumeProbeSQLCalls(probe *likeLabProbe) int {
	probe.mu.Lock()
	defer probe.mu.Unlock()
	var n int
	for stage, values := range probe.values {
		if stage == "transaction" || stage == "redis_del" || stage == "apply_error" {
			continue
		}
		n += len(values)
	}
	return n
}

func resumeLikeCommands(workload string, n int, base uint) []video.LikeCommand {
	inputs := likeKafkaCommands("mixed", n)
	rng := rand.New(rand.NewSource(889))
	for i := range inputs {
		command := &inputs[i]
		command.AccountID = base + (command.AccountID-1)%capacityAccounts
		switch workload {
		case "hot":
			command.VideoID = 1
			command.DesiredLiked = (i/capacityAccounts)%2 == 0
			if i%20 == 1 || i%20 == 2 {
				command.DesiredLiked = !inputs[i-1].DesiredLiked
			}
		case "hot-skew":
			if i%20 == 1 || i%20 == 2 {
				command.AccountID = inputs[i-1].AccountID
				command.VideoID = inputs[i-1].VideoID
				command.DesiredLiked = !inputs[i-1].DesiredLiked
			} else if rng.Intn(100) < 80 {
				command.VideoID = uint(rng.Intn(3) + 1)
			} else {
				command.VideoID = uint(rng.Intn(likeLabVideos) + 1)
			}
		}
	}
	return inputs
}

func resumeWaitGroupMembers(t *testing.T, ctx context.Context, lab likeKafkaLab, count int) {
	t.Helper()
	likeLabWait(t, ctx, fmt.Sprintf("%d Kafka group members", count), func(ctx context.Context) bool {
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{lab.group}
		res, err := req.RequestWith(ctx, lab.admin)
		return err == nil && len(res.Groups) == 1 && len(res.Groups[0].Members) == count
	})
}

// Request-level data preserves the distinction between the target arrival,
// actual HTTP start, and response. It is written outside the load interval.
func writeResumeLikeRaw(t *testing.T, shape resumeLikeShape, arm string, round int, start time.Time, commands []video.LikeCommand, dispatches []time.Time, results []capacityResult) {
	dir := os.Getenv("GOFEED_RESUME_RAW")
	if dir == "" {
		return
	}
	path := filepath.Join(dir, fmt.Sprintf("%s-%s-%d.requests.csv.gz", shape.name(), arm, round))
	file, err := os.Create(path)
	needLikeLab(t, err)
	defer file.Close()
	zip := gzip.NewWriter(file)
	buffer := bufio.NewWriter(zip)
	fmt.Fprintln(buffer, "request_id,account_id,video_id,desired_liked,scheduled_ns,dispatch_ns,response_ns,http_latency_ns,status")
	for i, cmd := range commands {
		scheduled := time.Duration(i) * time.Second / time.Duration(shape.rate)
		if dispatches[i].IsZero() {
			fmt.Fprintf(buffer, "%s,%d,%d,%t,%d,,,,\n", cmd.RequestID, cmd.AccountID, cmd.VideoID, cmd.DesiredLiked, scheduled)
			continue
		}
		fmt.Fprintf(buffer, "%s,%d,%d,%t,%d,%d,%d,%d,%d\n", cmd.RequestID, cmd.AccountID, cmd.VideoID, cmd.DesiredLiked, scheduled, dispatches[i].Sub(start), results[i].at.Sub(start), results[i].latency, results[i].status)
	}
	needLikeLab(t, buffer.Flush())
	needLikeLab(t, zip.Close())
}

func resumeLikeSQLErrors(t *testing.T, ctx context.Context, monitor *sql.DB) int64 {
	t.Helper()
	var count int64
	needLikeLab(t, monitor.QueryRowContext(ctx, `SELECT COALESCE(SUM(SUM_ERRORS),0)
  FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME=DATABASE()`).Scan(&count))
	return count
}
