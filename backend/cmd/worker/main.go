package main

import (
	"context"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/db"
	"feedsystem_video_go/internal/middleware/kafka"
	mqrabbit "feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/observability"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"gorm.io/gorm"
)

func connectWithRetry(name string, maxRetries int, fn func() error) {
	for i := 0; i < maxRetries; i++ {
		if err := fn(); err == nil {
			return
		}
		wait := time.Duration(1<<i) * time.Second
		if wait > 30*time.Second {
			wait = 30 * time.Second
		}
		log.Printf("%s 不可用，%v 后重试 (%d/%d)...", name, wait, i+1, maxRetries)
		time.Sleep(wait)
	}
	log.Fatalf("%s: 超过最大重试次数", name)
}

func main() {
	// 加载 .env（本地开发）
	if err := godotenv.Load(); err != nil {
		log.Println(".env not found; continuing")
	}
	// 加载配置
	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "configs/config.yaml"
	}
	log.Printf("Loading config from %s", configPath)
	cfg, usedDefault, err := config.LoadLocalDev(configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}
	if usedDefault {
		log.Printf("Config File %s not found, using default local config", configPath)
	} else {
		log.Printf("Config loaded from file: %s", configPath)
	}
	// 连接数据库（带重试）
	var sqlDB *gorm.DB
	connectWithRetry("MySQL", 10, func() error {
		var err error
		sqlDB, err = db.NewDB(cfg.Database)
		return err
	})
	defer db.CloseDB(sqlDB)

	// Keep the video client available for recovery even if Redis starts down.
	videoCache, err := rediscache.NewFromEnv(&cfg.Redis)
	cache := videoCache
	if err != nil {
		log.Printf("Redis config error (like cache invalidation disabled): %v", err)
		cache = nil
	} else {
		defer videoCache.Close()
		pingCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if err := cache.Ping(pingCtx); err != nil {
			log.Printf("Redis not available (like cache invalidation disabled): %v", err)
			cache = nil
		} else {
			log.Printf("Redis connected (like cache invalidation enabled)")
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pprofServer, err := observability.NewPprofServer(
		"Worker",
		cfg.ObservabilityConfig.Pprof.Enabled,
		cfg.ObservabilityConfig.Pprof.WorkerAddr,
	)
	if err != nil {
		log.Printf("Failed to start worker pprof server: %v", err)
	}
	if pprofServer != nil {
		defer pprofServer.Close()
	}

	if len(cfg.KafkaBrokers) == 0 {
		runLegacy(ctx, stop, cfg, sqlDB, videoCache, cache)
		return
	}
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()
	index := worker.NewFollowingIndex(sqlDB, videoCache, cfg.FollowingFanout)
	likeRepo := video.NewLikeRepository(sqlDB)
	var workers sync.WaitGroup
	for _, run := range []func(){
		func() { worker.RunKafkaLikes(ctx, cfg.KafkaBrokers, producer, likeRepo, videoCache) },
		func() { worker.RunLikeDedupCleanup(ctx, likeRepo) },
		func() { worker.RunKafkaVideoRelay(ctx, sqlDB, producer) },
		func() { index.Maintain(ctx) },
		func() {
			worker.RunKafkaVideoConsumer(ctx, cfg.KafkaBrokers, producer, "global-timeline-v2", func(ctx context.Context, event worker.VideoEvent) error {
				return worker.ApplyGlobalEvent(ctx, videoCache, event)
			})
		},
		func() {
			worker.RunKafkaVideoConsumer(ctx, cfg.KafkaBrokers, producer, "following-index-v2", index.Apply)
		},
	} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			run()
		}()
	}
	workers.Wait()
}

func runLegacy(ctx context.Context, stop context.CancelFunc, cfg config.Config, sqlDB *gorm.DB, videoCache, cache *rediscache.Client) {
	// One durable command Relay and one reconnecting four-partition group.
	likeRepo := video.NewLikeRepository(sqlDB)
	commandMQ := mqrabbit.NewLikeCommandMQ(cfg.RabbitMQ)
	defer commandMQ.Close()
	commandsDone := make(chan struct{}, 2)
	go func() {
		defer func() { commandsDone <- struct{}{} }()
		_ = worker.NewLikeCommandRelay(sqlDB, commandMQ, time.Second).Run(ctx)
	}()
	go func() {
		defer func() { commandsDone <- struct{}{} }()
		_ = worker.RunLikeCommandConsumers(ctx, cfg.RabbitMQ, likeRepo, cache)
	}()
	defer func() { stop(); <-commandsDone; <-commandsDone }()

	timelineMQ := mqrabbit.NewTimelineMQ(cfg.RabbitMQ)
	defer timelineMQ.Close()
	var videoWorkers sync.WaitGroup
	for _, run := range []func(){
		func() { worker.RelayVideoOutbox(ctx, sqlDB, timelineMQ) },
		func() { worker.RunGlobalTimelineConsumer(ctx, cfg.RabbitMQ, videoCache) },
		func() {
			worker.RunFollowingFanoutConsumer(ctx, cfg.RabbitMQ, social.NewSocialRepository(sqlDB), videoCache, cfg.FollowingFanout)
		},
	} {
		videoWorkers.Add(1)
		go func() {
			defer videoWorkers.Done()
			run()
		}()
	}
	defer func() { stop(); videoWorkers.Wait() }()

	<-ctx.Done()
}
