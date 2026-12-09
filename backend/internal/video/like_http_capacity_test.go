package video_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"feedsystem_video_go/internal/auth"
	"feedsystem_video_go/internal/config"
	apphttp "feedsystem_video_go/internal/http"
	"feedsystem_video_go/internal/middleware/kafka"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const capacityAccounts = 20_000

type capacityShape struct {
	workload string
	rate     int
	seconds  int
}

func (lab likeKafkaLab) head(ctx context.Context) ([kafka.Partitions]int64, error) {
	var offsets [kafka.Partitions]int64
	req := kmsg.NewPtrListOffsetsRequest()
	topic := kmsg.ListOffsetsRequestTopic{Topic: lab.topic}
	for partition := range kafka.Partitions {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition, part.Timestamp = int32(partition), -1
		topic.Partitions = append(topic.Partitions, part)
	}
	req.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	res, err := req.RequestWith(ctx, lab.admin)
	if err != nil {
		return offsets, err
	}
	for _, topic := range res.Topics {
		for _, part := range topic.Partitions {
			if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
				return offsets, err
			}
			offsets[part.Partition] = part.Offset
		}
	}
	return offsets, nil
}

func TestLikeOptimizedHTTPCeiling(t *testing.T) {
	broker := os.Getenv("GOFEED_LIKE_CAPACITY_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_LIKE_CAPACITY_KAFKA for the isolated HTTP capacity lab")
	}
	db, _, repo := openLikeLab(t)
	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	needLikeLab(t, err)
	defer admin.Close()
	producer, err := kafka.NewProducer([]string{broker})
	needLikeLab(t, err)
	defer producer.Close()

	raw := goredis.NewClient(&goredis.Options{Addr: os.Getenv("GOFEED_V2_REDIS_ADDR"), Password: os.Getenv("GOFEED_V2_REDIS_PASSWORD"),
		DB: 13, ContextTimeoutEnabled: true})
	defer raw.Close()
	needLikeLab(t, raw.Ping(context.Background()).Err())
	cache := rediscache.NewClient(raw, "http-capacity:")
	t.Setenv("JWT_SECRET", "lab-http-capacity-only")
	gin.SetMode(gin.TestMode)
	gin.DefaultWriter = io.Discard
	server := httptest.NewServer(apphttp.SetKafkaRouter(context.Background(), db, cache, producer, nil, config.DefaultFollowingFeedConfig()))
	defer server.Close()
	transport := &http.Transport{MaxIdleConns: 384, MaxIdleConnsPerHost: 384, MaxConnsPerHost: 384}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 8 * time.Second}

	lab := likeKafkaLab{admin: admin, brokers: []string{broker}, topic: kafka.LikeCommands, group: "like-http-capacity-lab"}
	cases := os.Getenv("GOFEED_LIKE_CAPACITY_CASES")
	if cases == "" {
		cases = "mixed:3200:8,mixed:4200:8,mixed:5200:8,hot:1400:8,hot:1800:8,hot:2200:8,hot:2600:8"
	}
	for _, item := range strings.Split(cases, ",") {
		t.Run(item, func(t *testing.T) {
			part := strings.Split(item, ":")
			if len(part) != 3 || (part[0] != "mixed" && part[0] != "hot") {
				t.Fatalf("expected mixed:rate:seconds or hot:rate:seconds, got %q", item)
			}
			rate, err := strconv.Atoi(part[1])
			needLikeLab(t, err)
			seconds, err := strconv.Atoi(part[2])
			needLikeLab(t, err)
			// A three-command sequence can reuse one account each cycle.
			if rate <= 0 || seconds < 4 || rate*seconds > capacityAccounts*10 {
				t.Fatalf("out of range rate or duration: %s", item)
			}
			runLikeCapacityCase(t, lab, raw, cache, httpClient, server.URL, repo,
				func(t *testing.T) { resetLikeLab(t, db) },
				func(t *testing.T) likeLabLocks { return readLikeLabLocks(t, db) },
				func(t *testing.T, inputs []video.LikeCommand) { likeKafkaReconcile(t, db, inputs) },
				capacityShape{part[0], rate, seconds})
		})
	}
}

type capacityResult struct {
	at      time.Time
	latency time.Duration
	status  int
	failure string
}

func capacityCommands(shape capacityShape, userBase uint) []video.LikeCommand {
	inputs := likeKafkaCommands("mixed", shape.rate*shape.seconds)
	for i := range inputs {
		cmd := &inputs[i]
		if shape.workload == "hot" {
			cmd.VideoID = 1
			cmd.DesiredLiked = (i/capacityAccounts)%2 == 0
			if i%20 == 1 || i%20 == 2 {
				cmd.DesiredLiked = !inputs[i-1].DesiredLiked
			}
		}
		cmd.AccountID = userBase + (cmd.AccountID-1)%capacityAccounts
	}
	return inputs
}

func capacityTokens(t *testing.T, ctx context.Context, raw *goredis.Client, cache *rediscache.Client, base uint) []string {
	t.Helper()
	tokens := make([]string, capacityAccounts+1)
	for start := 0; start < len(tokens); start += 500 {
		_, err := raw.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for i := start; i < min(start+500, len(tokens)); i++ {
				user := base + uint(i)
				token, err := auth.GenerateToken(user, "capacity-lab")
				if err != nil {
					return err
				}
				tokens[i] = token
				pipe.Set(ctx, cache.Key("account:%d", user), token, 10*time.Minute)
			}
			return nil
		})
		needLikeLab(t, err)
	}
	return tokens
}

func submitCapacityHTTP(ctx context.Context, client *http.Client, root, token string, command video.LikeCommand) capacityResult {
	path := "/like/unlike"
	if command.DesiredLiked {
		path = "/like/like"
	}
	body, _ := json.Marshal(command.LikeCommandRequest)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, root+path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	start := time.Now()
	res, err := client.Do(req)
	status := 0
	var failure string
	if err == nil {
		status = res.StatusCode
		if status == http.StatusAccepted {
			_, _ = io.Copy(io.Discard, res.Body)
		} else {
			body, _ := io.ReadAll(io.LimitReader(res.Body, 256))
			failure = string(body)
		}
		_ = res.Body.Close()
	} else {
		failure = err.Error()
	}
	at := time.Now()
	return capacityResult{at: at, latency: at.Sub(start), status: status, failure: failure}
}

type capacityPoint struct {
	at      time.Time
	acked   int64
	applied int64
	lag     [kafka.Partitions]int64
}

func runLikeCapacityCase(t *testing.T, lab likeKafkaLab, raw *goredis.Client, cache *rediscache.Client, httpClient *http.Client,
	root string, repo *video.LikeRepository, reset func(*testing.T), readLocks func(*testing.T) likeLabLocks,
	reconcile func(*testing.T, []video.LikeCommand), shape capacityShape) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(shape.seconds+120)*time.Second)
	defer cancel()
	reset(t)
	probe := newLikeLabProbe()
	ctx = context.WithValue(ctx, likeLabProbeKey{}, probe)

	// Each case uses the actual API topic and resumes the read group from
	// the previous fully verified offset before clearing row state.
	var groupBefore, headBefore [kafka.Partitions]int64
	likeLabWait(t, ctx, "Kafka offsets available", func(ctx context.Context) bool {
		var err error
		groupBefore, err = lab.committed(ctx)
		if err != nil {
			return false
		}
		headBefore, err = lab.head(ctx)
		return err == nil
	})
	if groupBefore != headBefore {
		t.Fatalf("use a drained, dedicated capacity lab: head=%v commits=%v", headBefore, groupBefore)
	}
	metrics := &likeKafkaMetrics{}
	stop := lab.start(ctx, "K2", func(ctx context.Context, records []*kgo.Record) error {
		return applyLikeKafkaLab(ctx, records, func(ctx context.Context, commands []video.LikeCommand) ([]uint, error) {
			return video.ApplyLikeBatchCountsForLab(repo, ctx, commands)
		}, cache, metrics)
	})
	defer stop()
	likeLabWait(t, ctx, "four assigned consumers", func(ctx context.Context) bool {
		return lab.assignments(ctx, kafka.Partitions)
	})

	userBase := uint(time.Now().UnixMicro())
	tokens := capacityTokens(t, ctx, raw, cache, userBase)
	warmCommand := video.LikeCommand{AccountID: userBase + capacityAccounts, LikeCommandRequest: video.LikeCommandRequest{
		RequestID: "warmup", VideoID: 1, DesiredLiked: true,
	}}
	// Warm the same production handler and producer before the timer starts.
	warm := submitCapacityHTTP(ctx, httpClient, root, tokens[capacityAccounts], warmCommand)
	if warm.status != http.StatusAccepted {
		t.Fatalf("warm-up HTTP status %d", warm.status)
	}
	warmPart := kafka.Partition(kafka.VideoKey(1))
	groupBefore[warmPart]++
	likeLabWait(t, ctx, "warm-up offset commit", func(ctx context.Context) bool {
		offsets, err := lab.committed(ctx)
		return err == nil && offsets == groupBefore
	})
	reset(t)
	metrics.mu.Lock()
	metrics.batches, metrics.delays = nil, nil
	metrics.mu.Unlock()
	probe.mu.Lock()
	clear(probe.values)
	probe.mu.Unlock()
	inputs := capacityCommands(shape, userBase)
	results := make([]capacityResult, len(inputs))
	previous := make([]chan struct{}, capacityAccounts)
	var acked atomic.Int64
	workerGate := make(chan struct{}, 384)
	var clients sync.WaitGroup

	samplesDone, samplesStop := make(chan struct{}), make(chan struct{})
	var points []capacityPoint
	locksBefore := readLocks(t)
	start := time.Now()
	window := time.Duration(shape.seconds) * time.Second
	cutoff := start.Add(window)
	go func() {
		defer close(samplesDone)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				sampling, c := context.WithTimeout(ctx, 300*time.Millisecond)
				committed, commitErr := lab.committed(sampling)
				head, headErr := lab.head(sampling)
				c()
				if commitErr != nil || headErr != nil {
					continue
				}
				metrics.mu.Lock()
				applied := likeLabSum(metrics.next) - likeLabSum(groupBefore)
				// Unseen partitions have no application progress this run.
				for i, next := range metrics.next {
					if next < groupBefore[i] {
						applied += groupBefore[i] - next
					}
				}
				metrics.mu.Unlock()
				point := capacityPoint{at: time.Now(), acked: acked.Load(), applied: applied}
				for i, h := range head {
					point.lag[i] = max(h-committed[i], 0)
				}
				points = append(points, point)
			case <-samplesStop:
				return
			}
		}
	}()

	for i, cmd := range inputs {
		// Absolute schedule preserves intended offered load. A full client
		// gate is visible in the measured offered rate and accepted count.
		if i%(shape.rate/100) == 0 {
			time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / time.Duration(shape.rate))))
		}
		index := cmd.AccountID - userBase
		prior := previous[index]
		done := make(chan struct{})
		previous[index] = done
		workerGate <- struct{}{}
		clients.Add(1)
		go func() {
			defer func() { close(done); <-workerGate; clients.Done() }()
			if prior != nil {
				<-prior
			}
			result := submitCapacityHTTP(ctx, httpClient, root, tokens[index], cmd)
			results[i] = result
			if result.status == http.StatusAccepted {
				acked.Add(1)
			}
		}()
	}
	clients.Wait()
	httpDone := time.Now()
	needLikeLab(t, ctx.Err())
	terminal, err := lab.head(ctx)
	needLikeLab(t, err)
	likeLabWait(t, ctx, "all accepted Kafka offsets drained", func(ctx context.Context) bool {
		offsets, err := lab.committed(ctx)
		return err == nil && offsets == terminal
	})
	drained := time.Now()
	close(samplesStop)
	<-samplesDone
	stop()
	locksAfter := readLocks(t)

	var accepted, failed, acceptedTail, appliedWindow, appliedTail int
	var httpLatencies []time.Duration
	type rejection struct {
		status int
		body   string
	}
	rejections := make(map[rejection]int)
	acceptedInputs := make([]video.LikeCommand, 0, len(inputs))
	for i, result := range results {
		if result.status == http.StatusAccepted {
			accepted++
			acceptedInputs = append(acceptedInputs, inputs[i])
			httpLatencies = append(httpLatencies, result.latency)
			if !result.at.Before(start.Add(window/2)) && result.at.Before(cutoff) {
				acceptedTail++
			}
		} else {
			failed++
			rejections[rejection{result.status, result.failure}]++
		}
	}
	var txn []time.Duration
	var laneBusy [kafka.Partitions]time.Duration
	var laneApplied [kafka.Partitions]int
	halfway := start.Add(window / 2)
	for _, batch := range metrics.batches {
		txn = append(txn, batch.at.Sub(batch.sqlStart))
		laneBusy[batch.partition] += max(0, earlier(batch.at, cutoff).Sub(later(batch.sqlStart, halfway)))
		if batch.at.Before(cutoff) {
			appliedWindow += batch.applied
			if !batch.at.Before(halfway) {
				appliedTail += batch.applied
				laneApplied[batch.partition] += batch.applied
			}
		}
	}
	var peakLag, midpointLag, lastLag int64
	lastSample := 0.0
	for _, point := range points {
		a := point.at.Sub(start).Seconds()
		lag := likeLabSum(point.lag)
		if a <= window.Seconds() {
			lastLag, lastSample = lag, a
		}
		if a <= window.Seconds()/2 {
			midpointLag = lag
		}
		peakLag = max(peakLag, lag)
		t.Logf("CAPPOINT,%s,%d,%d,%.3f,%d,%d,%d,%d|%d|%d|%d", shape.workload, shape.rate, shape.seconds,
			a, point.acked, point.applied, lag, point.lag[0], point.lag[1], point.lag[2], point.lag[3])
	}
	var counts [kafka.Partitions]int64
	for i := range counts {
		counts[i] = terminal[i] - groupBefore[i]
	}
	published := int(likeLabSum(counts))
	rps := func(n int) float64 { return float64(n) / window.Seconds() }
	t.Logf("CAPACITY,%s,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d|%d|%d|%d",
		shape.workload, shape.rate, shape.seconds, accepted, failed, published, float64(accepted)/httpDone.Sub(start).Seconds(),
		2*rps(acceptedTail), rps(appliedWindow), 2*rps(appliedTail), float64(published)/drained.Sub(start).Seconds(),
		peakLag, midpointLag, lastLag, lastSample, drained.Sub(httpDone).Seconds(), likeLabPercentile(httpLatencies, .95),
		likeLabPercentile(httpLatencies, .99), likeLabPercentile(metrics.delays, .95), likeLabPercentile(metrics.delays, .99),
		locksAfter.millis-locksBefore.millis, counts[0], counts[1], counts[2], counts[3])
	for _, stage := range []string{"begin", "dedup_read", "video_lock_select", "dedup_insert", "like_lock_select", "like_upsert", "count_update", "commit", "redis_del", "transaction"} {
		samples := probe.values[stage]
		if stage == "transaction" {
			samples = txn
		}
		var total time.Duration
		for _, d := range samples {
			total += d
		}
		t.Logf("CAPSTAGE,%s,%d,%d,%s,%d,%.3f,%.3f,%.3f", shape.workload, shape.rate, shape.seconds, stage, len(samples),
			likeLabMS(total), likeLabPercentile(samples, .95), likeLabPercentile(samples, .99))
	}
	for lane, busy := range laneBusy {
		t.Logf("CAPLANE,%s,%d,%d,%d,%.3f,%.3f", shape.workload, shape.rate, shape.seconds, lane,
			100*float64(busy)/float64(window/2), 2*rps(laneApplied[lane]))
	}
	for reason, count := range rejections {
		t.Logf("HTTP rejection for %s %d/s: status=%d count=%d body=%q", shape.workload, shape.rate, reason.status, count, reason.body)
	}
	if published != accepted {
		t.Fatalf("Kafka records = %d, HTTP 202s = %d", published, accepted)
	}
	reconcile(t, acceptedInputs)
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
