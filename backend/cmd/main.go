package main

import (
	"context"
	"errors"
	"feedsystem_video_go/internal/auth"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/db"
	apphttp "feedsystem_video_go/internal/http"
	"feedsystem_video_go/internal/infra/kafka"
	rediscache "feedsystem_video_go/internal/infra/redis"
	"feedsystem_video_go/internal/notification"
	"feedsystem_video_go/internal/observability"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"gorm.io/gorm"
)

func newAPIDB(cfg config.DatabaseConfig) (*gorm.DB, error) {
	conn, err := db.NewDB(cfg)
	if err != nil {
		return nil, err
	}
	pool, err := conn.DB()
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	return conn, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// 加载 .env（本地开发）
	if err := godotenv.Load(); err != nil {
		log.Println(".env not found; continuing")
	}
	if err := auth.InitJWT(); err != nil {
		return err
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

	// 连接数据库
	sqlDB, err := newAPIDB(cfg.Database)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer db.CloseDB(sqlDB)
	if err := db.AutoMigrate(sqlDB); err != nil {
		return fmt.Errorf("migrate database: %w", err)
	}

	// 连接 Redis (可选，用于缓存)
	cache, err := rediscache.NewFromConfig(&cfg.Redis)
	if err != nil {
		log.Printf("Redis config error (cache disabled): %v", err)
		cache = nil
	} else {
		defer cache.Close()
		pingCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if err := cache.Ping(pingCtx); err != nil {
			log.Printf("Redis unavailable at startup: %v", err)
		} else {
			log.Printf("Redis connected (cache enabled)")
		}
	}

	// 可按环境配置启用诊断端口。
	pprofServer, err := observability.NewPprofServer(
		"API",
		cfg.ObservabilityConfig.Pprof.Enabled,
		cfg.ObservabilityConfig.Pprof.ApiAddr,
	)
	if err != nil {
		log.Printf("Failed to start API pprof server: %v", err)
	}
	if pprofServer != nil {
		defer pprofServer.Close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hub := notification.NewSSEHub(sqlDB)
	server := &http.Server{
		Addr:        ":" + strconv.Itoa(cfg.Server.Port),
		Handler:     apphttp.NewRouter(sqlDB, cache, producer, hub, cfg.FollowingFeed),
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}
	notificationsDone := make(chan struct{})
	go func() {
		defer close(notificationsDone)
		notification.Consume(ctx, cfg.KafkaBrokers, sqlDB, hub)
	}()
	defer func() {
		stop()
		<-notificationsDone
	}()

	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	log.Printf("Server is running on port %d", cfg.Server.Port)
	select {
	case err := <-serverDone:
		return err
	case <-ctx.Done():
		// 服务停止时取消 SSE 和其他请求，再等待仍在运行的 HTTP 处理。
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return err
		}
		if err := <-serverDone; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
