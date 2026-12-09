package kafka_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"feedsystem_video_go/internal/auth"
	"feedsystem_video_go/internal/middleware/jwt"
	"feedsystem_video_go/internal/middleware/kafka"
	"feedsystem_video_go/internal/middleware/ratelimit"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const experimentVideos = 10_000

type experimentRouting struct {
	key string
	n   int
}

func (r experimentRouting) route(command video.LikeCommand) ([]byte, int32) {
	key := kafka.VideoKey(command.VideoID)
	if r.key == "composite" {
		key = binary.BigEndian.AppendUint64(key, uint64(command.AccountID))
	}
	hash := fnv.New64a()
	_, _ = hash.Write(key)
	return key, int32(hash.Sum64() % uint64(r.n))
}

type experimentBatch struct {
	at      time.Time
	sqlTime time.Duration
	size    int
	applied int
}

type experimentWork struct {
	mu      sync.Mutex
	batches []experimentBatch
	// A partition is processed in order. Track observed offsets so a batch
	// replay after another partition fails cannot inflate applied throughput.
	nextOffset [16]int64
}

func (w *experimentWork) add(at time.Time, sqlTime time.Duration, records []*kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	batch := experimentBatch{at: at, sqlTime: sqlTime, size: len(records)}
	for _, record := range records {
		if record.Offset >= w.nextOffset[record.Partition] {
			batch.applied++
			w.nextOffset[record.Partition] = record.Offset + 1
		}
	}
	w.batches = append(w.batches, batch)
}

type experimentPair struct{ video, account uint }

type experimentInput struct {
	cmd      video.LikeCommand
	previous chan struct{}
	done     chan struct{}
}

func buildInputs(workload string, count int) []experimentInput {
	rng := rand.New(rand.NewSource(5636))
	inputs := make([]experimentInput, count)
	for i := range inputs {
		if i%20 == 1 || i%20 == 2 {
			previous := inputs[i-1]
			inputs[i] = experimentInput{cmd: previous.cmd, previous: previous.done, done: make(chan struct{})}
			inputs[i].cmd.RequestID = strconv.Itoa(i)
			inputs[i].cmd.DesiredLiked = !previous.cmd.DesiredLiked
			continue
		}
		id := uint(1 + rng.Intn(experimentVideos))
		weight := rng.Intn(100)
		switch {
		case workload == "hot50" && weight < 50:
			id = 1
		case workload == "mixed" && weight < 45:
			id = uint(1 + rng.Intn(8))
		}
		inputs[i] = experimentInput{cmd: video.LikeCommand{AccountID: uint(i + 1),
			LikeCommandRequest: video.LikeCommandRequest{RequestID: strconv.Itoa(i), VideoID: id, DesiredLiked: rng.Intn(2) == 0}},
			done: make(chan struct{})}
	}
	return inputs
}

type experimentKafka struct {
	client *kgo.Client
	topic  string
	group  string
	parts  int
}

func (a experimentKafka) offsets(ctx context.Context) ([]int64, []int64, error) {
	fetch := kmsg.NewPtrOffsetFetchRequest()
	fetch.Group = a.group
	requested := kmsg.OffsetFetchRequestGroupTopic{Topic: a.topic}
	list := kmsg.NewPtrListOffsetsRequest()
	topic := kmsg.ListOffsetsRequestTopic{Topic: a.topic}
	for i := range a.parts {
		requested.Partitions = append(requested.Partitions, int32(i))
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition, part.Timestamp = int32(i), -1
		topic.Partitions = append(topic.Partitions, part)
	}
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group, group.Topics = a.group, []kmsg.OffsetFetchRequestGroupTopic{requested}
	fetch.Groups = []kmsg.OffsetFetchRequestGroup{group}
	fetch.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: a.topic, Partitions: requested.Partitions}}
	response, err := fetch.RequestWith(ctx, a.client)
	if err != nil {
		return nil, nil, err
	}
	commits := make([]int64, a.parts)
	for _, group := range response.Groups {
		if err := kerr.ErrorForCode(group.ErrorCode); err != nil {
			return nil, nil, err
		}
		for _, result := range group.Topics {
			for _, part := range result.Partitions {
				if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
					return nil, nil, err
				}
				commits[part.Partition] = max(part.Offset, 0)
			}
		}
	}
	list.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	ends, err := list.RequestWith(ctx, a.client)
	if err != nil {
		return nil, nil, err
	}
	head := make([]int64, a.parts)
	for _, result := range ends.Topics {
		for _, part := range result.Partitions {
			if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
				return nil, nil, err
			}
			head[part.Partition] = part.Offset
		}
	}
	return commits, head, nil
}

func (a experimentKafka) create(t *testing.T, ctx context.Context) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = a.topic, int32(a.parts), 1
	req.Topics = []kmsg.CreateTopicsRequestTopic{topic}
	result, err := req.RequestWith(ctx, a.client)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(result.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
}

func locks(t *testing.T, db *gorm.DB) (waits, millis uint64) {
	t.Helper()
	rows, err := db.Raw("SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits', 'Innodb_row_lock_time')").Rows()
	labCheck(t, err)
	defer rows.Close()
	for rows.Next() {
		var name string
		var value uint64
		labCheck(t, rows.Scan(&name, &value))
		switch strings.ToLower(name) {
		case "innodb_row_lock_waits":
			waits = value
		case "innodb_row_lock_time":
			millis = value
		}
	}
	labCheck(t, rows.Err())
	return waits, millis
}

func labCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestLikePartitionMatrix(t *testing.T) {
	broker := os.Getenv("GOFEED_PARTITION_LAB_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_PARTITION_LAB_KAFKA for the isolated partition matrix")
	}
	db, err := gorm.Open(mysql.Open(os.Getenv("GOFEED_V2_MYSQL_DSN")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	labCheck(t, err)
	pool, err := db.DB()
	labCheck(t, err)
	defer pool.Close()
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	var schema string
	labCheck(t, db.Raw("SELECT DATABASE()").Scan(&schema).Error)
	if schema != "gofeed_partition_lab" {
		t.Fatal("use the disposable gofeed_partition_lab schema")
	}
	labCheck(t, db.AutoMigrate(&video.Video{}, &video.Like{}, &video.LikeRequestDedup{}))
	videos := make([]video.Video, experimentVideos)
	for i := range videos {
		videos[i] = video.Video{ID: uint(i + 1), AuthorID: 1, Title: "partition lab", PlayURL: "/v", CoverURL: "/c"}
	}
	labCheck(t, db.Exec("TRUNCATE TABLE videos").Error)
	labCheck(t, db.CreateInBatches(&videos, 500).Error)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	brokers := []string{broker}
	producer, err := kafka.NewProducer(brokers)
	labCheck(t, err)
	defer producer.Close()
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	labCheck(t, err)
	defer admin.Close()

	window := 5
	if env := os.Getenv("GOFEED_PARTITION_WINDOW"); env != "" {
		window, err = strconv.Atoi(env)
		labCheck(t, err)
	}
	rates := []int{800, 1200, 1600, 2400}
	round := os.Getenv("GOFEED_PARTITION_ROUND")
	if round == "" {
		round = "1"
	}
	if round != "1" {
		rates = []int{2400}
	}

	raw := goredis.NewClient(&goredis.Options{Addr: os.Getenv("GOFEED_V2_REDIS_ADDR"), Password: os.Getenv("GOFEED_V2_REDIS_PASSWORD"), DB: 13, ContextTimeoutEnabled: true})
	defer raw.Close()
	nonce := strconv.FormatInt(time.Now().UnixNano(), 10)
	cache := rediscache.NewClient(raw, "partition-lab:"+nonce+":")
	t.Setenv("JWT_SECRET", "partition-lab-only")
	tokens := make([]string, window*2400+2)
	for start := 1; start < len(tokens); start += 512 {
		_, err := raw.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for i := start; i < min(start+512, len(tokens)); i++ {
				token, err := auth.GenerateToken(uint(i), "partitionlab")
				if err != nil {
					return err
				}
				tokens[i] = token
				pipe.Set(ctx, cache.Key("account:%d", i), token, 15*time.Minute)
			}
			return nil
		})
		labCheck(t, err)
	}
	gin.SetMode(gin.TestMode)
	routings := []experimentRouting{{"video_id", 4}, {"video_id", 8}, {"video_id", 16},
		{"composite", 4}, {"composite", 8}, {"composite", 16}}
	if round == "2" {
		slices.Reverse(routings)
	}
	for _, routing := range routings {
		t.Run(fmt.Sprintf("%s-%d", routing.key, routing.n), func(t *testing.T) {
			name := fmt.Sprintf("lab.like.%s.%d.%s", routing.key, routing.n, nonce)
			topology := experimentKafka{client: admin, topic: name, group: name, parts: routing.n}
			topology.create(t, ctx)
			publish := func(ctx context.Context, cmd video.LikeCommand) error {
				key, part := routing.route(cmd)
				return kafka.PublishPartitionForExperiment(producer, ctx, name, part, key, cmd)
			}
			var current atomic.Pointer[experimentWork]
			current.Store(&experimentWork{})
			repo := video.NewLikeRepository(db)
			consumerCtx, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				kafka.Consume(consumerCtx, brokers, name, topology.group, worker.LikeCommandBatchSize, worker.LikeCommandMaxWait,
					func(ctx context.Context, records []*kgo.Record) error {
						batch := make([]video.LikeCommand, 0, len(records))
						for _, record := range records {
							var command video.LikeCommand
							if err := json.Unmarshal(record.Value, &command); err != nil {
								return err
							}
							key, part := routing.route(command)
							if command.Validate() != nil || !bytes.Equal(key, record.Key) || part != record.Partition {
								return fmt.Errorf("invalid experimental route")
							}
							batch = append(batch, command)
						}
						start := time.Now()
						changed, err := repo.ApplyKafkaLikes(ctx, batch)
						if err != nil {
							return err
						}
						at := time.Now()
						current.Load().add(at, at.Sub(start), records)
						if len(changed) > 0 {
							keys := make([]string, 0, 2*len(changed))
							for _, id := range changed {
								keys = append(keys, cache.Key("video:detail:id=%d", id), cache.Key("video:entity:%d", id))
							}
							op, end := context.WithTimeout(ctx, 50*time.Millisecond)
							_ = cache.Del(op, keys...)
							end()
						}
						return nil
					})
			}()
			defer func() { stop(); <-done }()

			labCheck(t, publish(ctx, video.LikeCommand{AccountID: 1, LikeCommandRequest: video.LikeCommandRequest{
				RequestID: "warmup", VideoID: 1, DesiredLiked: true,
			}}))
			waitForExperimentDrain(t, ctx, topology, 1)

			for _, workload := range []string{"uniform", "hot50", "mixed"} {
				for _, rate := range rates {
					work := &experimentWork{}
					current.Store(work)
					runPartitionCase(t, ctx, db, cache, topology, publish, tokens, routing, work, workload, rate, window, round)
				}
			}
		})
	}
}

func waitForExperimentDrain(t *testing.T, ctx context.Context, topology experimentKafka, expected int64) {
	t.Helper()
	deadline, end := context.WithTimeout(ctx, 25*time.Second)
	defer end()
	for deadline.Err() == nil {
		commits, heads, err := topology.offsets(deadline)
		if err == nil && slices.Equal(commits, heads) && sumOffsets(heads) == expected {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("warm-up did not drain for %s", topology.topic)
}

func sumOffsets(offsets []int64) int64 {
	var total int64
	for _, offset := range offsets {
		total += offset
	}
	return total
}

type experimentResult struct {
	at      time.Time
	latency time.Duration
	status  int
}

func runPartitionCase(t *testing.T, ctx context.Context, db *gorm.DB, cache *rediscache.Client, topology experimentKafka,
	publish func(context.Context, video.LikeCommand) error, tokens []string, routing experimentRouting, work *experimentWork,
	workload string, rate, seconds int, round string) {
	t.Helper()
	for _, query := range []string{"TRUNCATE TABLE likes", "TRUNCATE TABLE like_request_dedup", "UPDATE videos SET likes_count = 0 WHERE likes_count <> 0"} {
		labCheck(t, db.Exec(query).Error)
	}
	_, baseline, err := topology.offsets(ctx)
	labCheck(t, err)
	count := rate * seconds
	inputs := buildInputs(workload, count)
	handler := video.NewLikeHandler(nil)
	handler.UseKafka(publish)
	ginRouter := gin.New()
	limit := ratelimit.Limit(cache, topology.topic+workload+strconv.Itoa(rate), 30, time.Minute, ratelimit.KeyByAccount)
	ginRouter.POST("/like/like", jwt.JWTAuth(nil, cache), limit, handler.Like)
	ginRouter.POST("/like/unlike", jwt.JWTAuth(nil, cache), limit, handler.Unlike)
	server := httptest.NewServer(ginRouter)
	defer server.Close()
	transport := &http.Transport{MaxIdleConns: 256, MaxIdleConnsPerHost: 256}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 6 * time.Second}
	results := make([]experimentResult, count)
	gate := make(chan struct{}, 256)
	var clients sync.WaitGroup
	waitsBefore, lockBefore := locks(t, db)
	start := time.Now()
	windowEnd := start.Add(time.Duration(seconds) * time.Second)

	type lagResult struct {
		peak, endLag int64
		at           time.Time
		distribution []int64
	}
	samples := make(chan lagResult, 1)
	go func() {
		sample := lagResult{endLag: -1}
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		deadline, stop := context.WithTimeout(ctx, time.Duration(seconds+30)*time.Second)
		defer stop()
		for {
			select {
			case now := <-tick.C:
				commits, heads, err := topology.offsets(deadline)
				if err != nil {
					continue
				}
				lag := sumOffsets(heads) - sumOffsets(commits)
				sample.peak = max(sample.peak, lag)
				if !now.Before(windowEnd) && sample.endLag < 0 {
					sample.endLag = lag
				}
				if lag == 0 && sumOffsets(heads)-sumOffsets(baseline) == int64(count) {
					sample.distribution = heads
					sample.at = time.Now()
					samples <- sample
					return
				}
			case <-deadline.Done():
				samples <- sample
				return
			}
		}
	}()

	for i, input := range inputs {
		if batch := rate / 100; i%batch == 0 {
			time.Sleep(time.Until(start.Add(time.Duration(1+i/batch) * 10 * time.Millisecond)))
		}
		gate <- struct{}{}
		clients.Add(1)
		go func() {
			defer func() { close(input.done); <-gate; clients.Done() }()
			if input.previous != nil {
				<-input.previous
			}
			path := "/like/unlike"
			if input.cmd.DesiredLiked {
				path = "/like/like"
			}
			body, _ := json.Marshal(input.cmd.LikeCommandRequest)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+tokens[input.cmd.AccountID])
			req.Header.Set("Content-Type", "application/json")
			sent := time.Now()
			res, err := client.Do(req)
			status := 0
			if err == nil {
				status = res.StatusCode
				_, _ = io.Copy(io.Discard, res.Body)
				_ = res.Body.Close()
			}
			at := time.Now()
			results[i] = experimentResult{at, at.Sub(sent), status}
		}()
	}
	clients.Wait()
	lag := <-samples
	waitsAfter, lockAfter := locks(t, db)

	var httpLatencies, sqlLatencies []time.Duration
	var lastAccepted time.Time
	var appliedWindow, appliedTotal, physicalBatchRecords int
	for _, r := range results {
		if r.status == http.StatusAccepted {
			httpLatencies = append(httpLatencies, r.latency)
			if r.at.After(lastAccepted) {
				lastAccepted = r.at
			}
		}
	}
	work.mu.Lock()
	for _, batch := range work.batches {
		appliedTotal += batch.applied
		physicalBatchRecords += batch.size
		if !batch.at.After(windowEnd) {
			appliedWindow += batch.applied
		}
		sqlLatencies = append(sqlLatencies, batch.sqlTime)
	}
	work.mu.Unlock()
	if len(httpLatencies) != count || lag.at.IsZero() || appliedTotal != count {
		t.Fatalf("%s %d: accepted=%d applied=%d lag_peak=%d input=%d", workload, rate, len(httpLatencies), appliedTotal, lag.peak, count)
	}
	split := make([]string, routing.n)
	for i, head := range lag.distribution {
		split[i] = strconv.FormatInt(head-baseline[i], 10)
	}
	reconcileExperiment(t, db, inputs)
	t.Logf("PARTITION,%s,%s,%d,%s,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d,%.3f,%.3f,%d,%d,%.3f,%s",
		round, routing.key, routing.n, workload, rate, seconds, len(httpLatencies),
		float64(count)/lastAccepted.Sub(start).Seconds(), experimentPercentile(httpLatencies, .95), experimentPercentile(httpLatencies, .99),
		float64(appliedWindow)/float64(seconds), float64(appliedTotal)/lag.at.Sub(start).Seconds(),
		lag.peak, lag.endLag, max(0, lag.at.Sub(lastAccepted).Seconds()), float64(physicalBatchRecords)/float64(len(sqlLatencies)),
		waitsAfter-waitsBefore, lockAfter-lockBefore, experimentPercentile(sqlLatencies, .95), strings.Join(split, "|"))
}

func experimentPercentile(samples []time.Duration, p float64) float64 {
	slices.Sort(samples)
	return float64(samples[int(math.Ceil(p*float64(len(samples))))-1]) / float64(time.Millisecond)
}

func reconcileExperiment(t *testing.T, db *gorm.DB, inputs []experimentInput) {
	t.Helper()
	want := make(map[experimentPair]bool, len(inputs))
	for _, input := range inputs {
		cmd := input.cmd
		want[experimentPair{cmd.VideoID, cmd.AccountID}] = cmd.DesiredLiked
	}
	var receipts []video.LikeRequestDedup
	labCheck(t, db.Find(&receipts).Error)
	if len(receipts) != len(inputs) {
		t.Fatalf("dedup table has %d rows, expected %d", len(receipts), len(inputs))
	}
	for _, receipt := range receipts {
		i, err := strconv.Atoi(receipt.RequestID)
		if err != nil || i < 0 || i >= len(inputs) {
			t.Fatalf("unexpected receipt %q", receipt.RequestID)
		}
		cmd := inputs[i].cmd
		if receipt.AccountID != cmd.AccountID || receipt.VideoID != cmd.VideoID || receipt.DesiredLiked != cmd.DesiredLiked || receipt.Result != "applied" {
			t.Fatalf("receipt mismatch at %d", i)
		}
	}
	var likes []video.Like
	labCheck(t, db.Find(&likes).Error)
	if len(likes) != len(want) {
		t.Fatalf("likes table has %d rows, expected %d", len(likes), len(want))
	}
	counts := make(map[uint]int64)
	for _, row := range likes {
		liked, exists := want[experimentPair{row.VideoID, row.AccountID}]
		if !exists || (row.Status == 1) != liked {
			t.Fatalf("final status mismatch for video %d account %d", row.VideoID, row.AccountID)
		}
		if liked {
			counts[row.VideoID]++
		}
	}
	var videos []video.Video
	labCheck(t, db.Select("id", "likes_count").Find(&videos).Error)
	for _, row := range videos {
		if row.LikesCount != counts[row.ID] {
			t.Fatalf("count mismatch for video %d: got %d, expected %d", row.ID, row.LikesCount, counts[row.ID])
		}
	}
}
