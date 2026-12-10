package main

import (
	"context"
	"errors"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/db"
	"feedsystem_video_go/internal/feed"
	"feedsystem_video_go/internal/infra/kafka"
	rediscache "feedsystem_video_go/internal/infra/redis"
	"feedsystem_video_go/internal/like"
	"feedsystem_video_go/internal/observability"
	"feedsystem_video_go/internal/video"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"gorm.io/gorm"
)

func connectMySQL(ctx context.Context, cfg config.DatabaseConfig) (*gorm.DB, error) {
	const attempts = 10
	var err error
	for i := range attempts {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var conn *gorm.DB
		conn, err = db.NewDB(cfg)
		if err == nil {
			return conn, nil
		}
		if i == attempts-1 {
			break
		}
		wait := min(time.Duration(1<<i)*time.Second, 30*time.Second)
		log.Printf("MySQL 不可用，%v 后重试 (%d/%d): %v", wait, i+1, attempts, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
	return nil, fmt.Errorf("connect MySQL after %d attempts: %w", attempts, err)
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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
		return fmt.Errorf("load config: %w", err)
	}
	if usedDefault {
		log.Printf("Config File %s not found, using default local config", configPath)
	} else {
		log.Printf("Config loaded from file: %s", configPath)
	}
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return err
	}
	defer producer.Close()

	// 连接数据库（带重试）
	sqlDB, err := connectMySQL(ctx, cfg.Database)
	if err != nil {
		return err
	}
	defer db.CloseDB(sqlDB)

	// Redis 配置错误时无法写入 Feed 索引。暂时连不上时保留客户端以便重试。
	videoCache, err := rediscache.NewFromConfig(&cfg.Redis)
	if err != nil {
		return err
	}
	defer videoCache.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	err = videoCache.Ping(pingCtx)
	cancel()
	if err != nil {
		log.Printf("Redis unavailable at startup: %v", err)
	}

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

	// 使用既有组名接续 Kafka 上各分区的消费位点。
	const (
		globalTimelineGroup = "global-timeline-v2"
		followingIndexGroup = "following-index-v2"
	)
	index := feed.NewFollowingIndex(sqlDB, videoCache, cfg.FollowingFanout)
	likeRepo := like.NewLikeRepository(sqlDB)
	var workers sync.WaitGroup
	for _, run := range []func(){
		func() { like.RunKafkaLikes(ctx, cfg.KafkaBrokers, producer, likeRepo, videoCache) },
		func() { like.RunLikeDedupCleanup(ctx, likeRepo) },
		func() { video.RelayOutbox(ctx, sqlDB, producer) },
		func() { index.Maintain(ctx) },
		func() {
			feed.ConsumeVideoEvents(ctx, cfg.KafkaBrokers, producer, globalTimelineGroup, func(ctx context.Context, event video.Event) error {
				return feed.ApplyGlobalEvent(ctx, videoCache, event)
			})
		},
		func() {
			feed.ConsumeVideoEvents(ctx, cfg.KafkaBrokers, producer, followingIndexGroup, index.Apply)
		},
	} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			run()
		}()
	}
	workers.Wait()
	return nil
}
