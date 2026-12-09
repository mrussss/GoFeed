package worker_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/feedindex"
	"feedsystem_video_go/internal/middleware/kafka"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"

	mysqldriver "github.com/go-sql-driver/mysql"
	amqp "github.com/rabbitmq/amqp091-go"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	burstAuthors   = 8
	burstFollowers = 6000
	burstPerAuthor = 5
	burstPush      = burstAuthors * burstPerAuthor
	burstEvents    = burstPush + 1
)

type burstRedisMetrics struct {
	mu        sync.Mutex
	times     []float64
	maxFrames int
	inFlight  atomic.Int64
	peak      atomic.Int64
	failOnce  atomic.Bool
}

func (*burstRedisMetrics) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (*burstRedisMetrics) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return next
}

func recordPeak(peak *atomic.Int64, value int64) {
	for previous := peak.Load(); value > previous; previous = peak.Load() {
		if peak.CompareAndSwap(previous, value) {
			return
		}
	}
}

func (p *burstRedisMetrics) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, commands []goredis.Cmder) error {
		start := time.Now()
		recordPeak(&p.peak, p.inFlight.Add(1))
		err := next(ctx, commands)
		p.inFlight.Add(-1)
		p.mu.Lock()
		defer p.mu.Unlock()
		p.times = append(p.times, ms(time.Since(start)))
		p.maxFrames = max(p.maxFrames, len(commands))
		if err == nil && len(commands) > 200 && p.failOnce.CompareAndSwap(true, false) {
			return errors.New("injected failure after an Inbox pipeline wrote")
		}
		return err
	}
}

type burstRuntimeMetrics struct {
	heapBase, heapPeak uint64
	gc                 uint32
	gcPause            time.Duration
	sqlPeak            int
	sqlWaits           int64
	sqlWait            time.Duration
}

func sampleFanoutRuntime(ctx context.Context, pool *sql.DB) func() burstRuntimeMetrics {
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	sqlBefore := pool.Stats()
	result := burstRuntimeMetrics{heapBase: before.HeapAlloc, heapPeak: before.HeapAlloc}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		sample := func() {
			var now runtime.MemStats
			runtime.ReadMemStats(&now)
			result.heapPeak = max(result.heapPeak, now.HeapAlloc)
			result.gc = now.NumGC - before.NumGC
			result.gcPause = time.Duration(now.PauseTotalNs - before.PauseTotalNs)
			stats := pool.Stats()
			result.sqlPeak = max(result.sqlPeak, stats.InUse)
			result.sqlWaits = stats.WaitCount - sqlBefore.WaitCount
			result.sqlWait = stats.WaitDuration - sqlBefore.WaitDuration
		}
		for {
			select {
			case <-ticker.C:
				sample()
			case <-stop:
				sample()
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return func() burstRuntimeMetrics {
		close(stop)
		<-done
		return result
	}
}

func burstPoll(t *testing.T, ctx context.Context, label string, ready func(context.Context) bool) {
	t.Helper()
	poll, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	for poll.Err() == nil {
		if ready(poll) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", label)
}

func videoGroupOffset(ctx context.Context, admin *kgo.Client, name string) (int64, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group = name
	topic := kmsg.OffsetFetchRequestGroupTopic{Topic: kafka.VideoEvents, Partitions: []int32{0, 1, 2, 3}}
	group.Topics = []kmsg.OffsetFetchRequestGroupTopic{topic}
	req.Groups = []kmsg.OffsetFetchRequestGroup{group}
	res, err := req.RequestWith(ctx, admin)
	if err != nil {
		return 0, err
	}
	var offset int64
	for _, group := range res.Groups {
		if err := kerr.ErrorForCode(group.ErrorCode); err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			return 0, err
		}
		for _, topic := range group.Topics {
			for _, part := range topic.Partitions {
				if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
					return 0, err
				}
				offset += max(part.Offset, 0)
			}
		}
	}
	return offset, nil
}

func burstAuthorsFixture(t *testing.T, conn *gorm.DB) []account.Account {
	t.Helper()
	authors := make([]account.Account, burstAuthors+1)
	nonce := time.Now().UnixNano()
	for i := range authors {
		authors[i].Username = fmt.Sprintf("fanout-%d-%d", nonce, i)
	}
	mustFollowing(t, conn.Create(&authors).Error)
	var links []social.Social
	for i, author := range authors {
		followers := burstFollowers
		if i == burstAuthors {
			followers = 12000
		}
		for user := range followers {
			links = append(links, social.Social{FollowerID: uint(user + 1), VloggerID: author.ID})
		}
	}
	mustFollowing(t, conn.CreateInBatches(&links, 500).Error)
	return authors
}

func publishFanoutBurst(t *testing.T, ctx context.Context, publisher *video.VideoService, authors []account.Account) []video.Video {
	t.Helper()
	videos := make([]video.Video, burstEvents)
	wg := sync.WaitGroup{}
	start := make(chan struct{})
	problems := make(chan error, len(authors))
	for i, author := range authors {
		startBurstWorker(&wg, func() {
			<-start
			count := burstPerAuthor
			if i == burstAuthors {
				count = 1
			}
			for j := range count {
				row := &videos[i*burstPerAuthor+j]
				*row = video.Video{AuthorID: author.ID, Username: author.Username, Title: "fanout burst", PlayURL: "/v", CoverURL: "/c"}
				if err := publisher.Publish(ctx, row); err != nil {
					problems <- err
					return
				}
				want := video.DistributionPush
				if i == burstAuthors {
					want = video.DistributionPull
				}
				if row.DistributionMode == nil || *row.DistributionMode != want {
					problems <- fmt.Errorf("author %d: want distribution %s, got %v", author.ID, want, row.DistributionMode)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	close(problems)
	for err := range problems {
		t.Fatal(err)
	}
	return videos
}

func verifyBurstIndexes(t *testing.T, ctx context.Context, raw *goredis.Client, cache *rediscache.Client, videos []video.Video, legacy bool) {
	t.Helper()
	members := make([]string, len(videos))
	for i, row := range videos {
		var err error
		members[i], err = feedindex.FollowingMember(row.CreateTime.UnixMilli(), row.ID)
		mustFollowing(t, err)
		if !legacy {
			mustFollowing(t, raw.ZScore(ctx, cache.Key(feedindex.AuthorTimelineKey, row.AuthorID), members[i]).Err())
		}
	}
	if legacy {
		mustFollowing(t, raw.ZScore(ctx, cache.Key("feed:author_outbox:%d", videos[burstPush].AuthorID), members[burstPush]).Err())
	}
	if count := raw.ZCard(ctx, cache.Key(feedindex.GlobalTimelineKey)).Val(); count != burstEvents {
		t.Fatalf("global timeline has %d members, want %d", count, burstEvents)
	}

	for start := 1; start <= 12000; start += 500 {
		cmds := make(map[int]*goredis.IntCmd)
		_, err := raw.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for user := start; user < start+500; user++ {
				template := feedindex.InboxKey
				if legacy {
					template = "feed:inbox:%d"
				}
				cmds[user] = pipe.ZCard(ctx, cache.Key(template, user))
			}
			return nil
		})
		mustFollowing(t, err)
		for user, cmd := range cmds {
			var want int64
			if user <= burstFollowers && (legacy || user%10 != 0) {
				want = burstPush
				if !legacy {
					want++ // Inbox READY sentinel.
				}
			}
			if got := cmd.Val(); got != want {
				t.Fatalf("user %d inbox has %d members, want %d", user, got, want)
			}
		}
	}
	for _, user := range []int{1, 2999, 5999} {
		template := feedindex.InboxKey
		if legacy {
			template = "feed:inbox:%d"
		}
		for _, member := range members[:burstPush] {
			mustFollowing(t, raw.ZScore(ctx, cache.Key(template, user), member).Err())
		}
	}
}

func TestFanoutBatchBrokerIntegration(t *testing.T) {
	broker := os.Getenv("GOFEED_FANOUT_INTEGRATION_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_FANOUT_INTEGRATION_KAFKA for the isolated integration matrix")
	}
	dsn, err := mysqldriver.ParseDSN(os.Getenv("GOFEED_V2_MYSQL_DSN"))
	mustFollowing(t, err)
	if dsn.DBName != "gofeed_fanout_lab" {
		t.Fatal("use the isolated gofeed_fanout_lab database and brokers")
	}
	conn, raw, _ := v2Lab(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	pool, err := conn.DB()
	mustFollowing(t, err)
	pool.SetMaxIdleConns(2)

	api, err := gorm.Open(mysql.Open(os.Getenv("GOFEED_V2_MYSQL_DSN")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	mustFollowing(t, err)
	apiPool, err := api.DB()
	mustFollowing(t, err)
	defer apiPool.Close()
	apiPool.SetMaxOpenConns(16)
	apiPool.SetMaxIdleConns(8)
	authors := burstAuthorsFixture(t, conn)

	brokers := []string{broker}
	kproducer, err := kafka.NewProducer(brokers)
	mustFollowing(t, err)
	defer kproducer.Close()
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	mustFollowing(t, err)
	defer admin.Close()

	rabbitURL := os.Getenv("GOFEED_FANOUT_INTEGRATION_AMQP")
	uri, err := amqp.ParseURI(rabbitURL)
	mustFollowing(t, err)
	if uri.Vhost != "gofeed-fanout-lab" {
		t.Fatal("use the isolated gofeed-fanout-lab RabbitMQ vhost")
	}
	rmq := config.RabbitMQConfig{Host: uri.Host, Port: uri.Port, VHost: uri.Vhost, Username: uri.Username, Password: uri.Password}
	rproducer := rabbitmq.NewTimelineMQ(rmq)
	defer rproducer.Close()
	control, err := amqp.Dial(rabbitURL)
	mustFollowing(t, err)
	defer control.Close()
	channel, err := control.Channel()
	mustFollowing(t, err)
	defer channel.Close()

	for _, suite := range []struct {
		kind       string
		maxWorkers int
		rounds     int
		legacy     bool
		replay     bool
	}{
		{"kafka", 0, 3, false, false},
		{"kafka-pool-1", 1, 3, false, false},
		{"rabbitmq", 0, 2, true, false},
		{"kafka-replay", 0, 1, false, true},
		{"rabbitmq-replay", 0, 1, true, true},
	} {
		pool.SetMaxOpenConns(suite.maxWorkers)
		for round := 1; round <= suite.rounds; round++ {
			pages := []int{500, 2000}
			if suite.replay {
				pages = []int{2000}
			}
			if round%2 == 0 {
				slices.Reverse(pages)
			}
			for _, page := range pages {
				t.Run(fmt.Sprintf("%s/%d/%d", suite.kind, round, page), func(t *testing.T) {
					client := goredis.NewClient(&goredis.Options{
						Addr: raw.Options().Addr, Password: raw.Options().Password,
						DB: raw.Options().DB, ContextTimeoutEnabled: true,
					})
					defer client.Close()
					metrics := &burstRedisMetrics{}
					client.AddHook(metrics)
					cache := rediscache.NewClient(client, fmt.Sprintf("fanout-integration:%d:", time.Now().UnixNano()))
					cfg := config.DefaultFollowingFanoutConfig()
					cfg.BatchSize = page
					index := worker.NewFollowingIndex(conn, cache, cfg)
					legacy := suite.legacy
					if !legacy {
						mustFollowing(t, cache.MarkFeedSetsReady(ctx))
						for _, author := range authors {
							mustFollowing(t, index.RepairAuthor(ctx, author.ID))
						}
						for user := 1; user <= burstFollowers; user++ {
							if user%10 != 0 {
								_, _, err := cache.ActivateFeed(ctx, uint(user))
								mustFollowing(t, err)
							}
						}
					}

					// Hold both consumers while the real relay makes the burst durable.
					var followingBefore, globalBefore int64
					if !legacy {
						burstPoll(t, ctx, "Kafka coordinator", func(pollCtx context.Context) bool {
							var err error
							followingBefore, err = videoGroupOffset(pollCtx, admin, "following-index-v2")
							if err != nil {
								return false
							}
							globalBefore, err = videoGroupOffset(pollCtx, admin, "global-timeline-v2")
							return err == nil
						})
					}
					runCtx, stop := context.WithCancel(ctx)
					threads := sync.WaitGroup{}
					defer func() { stop(); threads.Wait() }()
					images := video.NewVideoService(video.NewVideoRepository(api), cache)
					published := publishFanoutBurst(t, runCtx, images, authors)
					ids := make([]uint, 0, len(published))
					for _, row := range published {
						ids = append(ids, row.ID)
					}
					if legacy {
						threads.Add(1)
						go func() { defer threads.Done(); worker.RelayVideoOutbox(runCtx, conn, rproducer) }()
					} else {
						threads.Add(1)
						go func() { defer threads.Done(); worker.RunKafkaVideoRelay(runCtx, conn, kproducer) }()
					}
					burstPoll(t, runCtx, "outbox availability", func(ctx context.Context) bool {
						var publishedCount int64
						err := conn.WithContext(ctx).Model(&video.OutboxMsg{}).Where("video_id IN ? AND status = ?", ids, "published").
							Count(&publishedCount).Error
						return err == nil && publishedCount == burstEvents
					})
					if legacy {
						queue, err := channel.QueueInspect(rabbitmq.FollowingFanoutQueue)
						mustFollowing(t, err)
						if queue.Messages != burstEvents {
							t.Fatalf("RabbitMQ backlog = %d, want %d", queue.Messages, burstEvents)
						}
					}
					runtime.GC()
					finish := sampleFanoutRuntime(runCtx, pool)
					started := time.Now()
					var active, peak atomic.Int64
					clientPipelineBaseline := len(metrics.times)
					metrics.failOnce.Store(suite.replay)
					if legacy {
						startBurstWorker(&threads, func() {
							worker.RunFollowingFanoutConsumer(runCtx, rmq, social.NewSocialRepository(conn), cache, cfg)
						})
						startBurstWorker(&threads, func() { worker.RunGlobalTimelineConsumer(runCtx, rmq, cache) })
						burstPoll(t, runCtx, "RabbitMQ backlog drain", func(ctx context.Context) bool {
							queue, err := channel.QueueInspect(rabbitmq.FollowingFanoutQueue)
							return err == nil && queue.Messages == 0 &&
								client.ZCard(ctx, cache.Key("feed:inbox:%d", burstFollowers)).Val() == burstPush &&
								client.ZCard(ctx, cache.Key(feedindex.GlobalTimelineKey)).Val() == burstEvents &&
								client.ZCard(ctx, cache.Key("feed:author_outbox:%d", authors[burstAuthors].ID)).Val() == 1
						})
					} else {
						startBurstWorker(&threads, func() {
							worker.RunKafkaVideoConsumer(runCtx, brokers, kproducer, "following-index-v2", func(ctx context.Context, event worker.VideoEvent) error {
								recordPeak(&peak, active.Add(1))
								defer active.Add(-1)
								return index.Apply(ctx, event)
							})
						})
						startBurstWorker(&threads, func() {
							worker.RunKafkaVideoConsumer(runCtx, brokers, kproducer, "global-timeline-v2", func(ctx context.Context, event worker.VideoEvent) error {
								return worker.ApplyGlobalEvent(ctx, cache, event)
							})
						})
						burstPoll(t, runCtx, "Kafka committed offsets", func(ctx context.Context) bool {
							following, err := videoGroupOffset(ctx, admin, "following-index-v2")
							if err != nil || following-followingBefore != burstEvents {
								return false
							}
							global, err := videoGroupOffset(ctx, admin, "global-timeline-v2")
							return err == nil && global-globalBefore == burstEvents
						})
						if peak.Load() < 2 {
							t.Fatal("Kafka did not exercise concurrent fanout")
						}
					}
					duration := time.Since(started)
					runtimeStats := finish()
					if metrics.failOnce.Load() {
						t.Fatal("replay trial never reached the injected Inbox pipeline failure")
					}
					// Let the broker settle the final delivery while the
					// independent Redis connection verifies the resulting index.
					verifyBurstIndexes(t, ctx, raw, cache, published, legacy)
					stop()
					threads.Wait()
					if legacy {
						queue, err := channel.QueueInspect(rabbitmq.FollowingFanoutQueue)
						mustFollowing(t, err)
						if queue.Messages != 0 {
							t.Fatalf("RabbitMQ requeued %d deliveries after consumer stopped", queue.Messages)
						}
					}

					samples := metrics.times[clientPipelineBaseline:]
					slices.Sort(samples)
					p95 := samples[(95*len(samples)+99)/100-1]
					t.Logf("BURST,%s,%d,%d,%d,%d,%.3f,%d,%d,%d,%.3f,%d,%d,%.3f,%d,%d,%d,%d,%.3f",
						suite.kind, round, page, suite.maxWorkers, burstEvents, ms(duration), peak.Load(),
						metrics.maxFrames, metrics.peak.Load(), p95, len(samples), runtimeStats.sqlWaits, ms(runtimeStats.sqlWait),
						runtimeStats.sqlPeak, runtimeStats.heapBase, runtimeStats.heapPeak,
						runtimeStats.gc, ms(runtimeStats.gcPause))
				})
			}
		}
	}
}

func startBurstWorker(group *sync.WaitGroup, run func()) {
	group.Add(1)
	go func() {
		defer group.Done()
		run()
	}()
}
