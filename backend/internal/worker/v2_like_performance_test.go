package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"feedsystem_video_go/internal/auth"
	"feedsystem_video_go/internal/config"
	apphttp "feedsystem_video_go/internal/http"
	"feedsystem_video_go/internal/middleware/kafka"
	mqrabbit "feedsystem_video_go/internal/middleware/rabbitmq"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestV2LikePerformance(t *testing.T) {
	broker := os.Getenv("GOFEED_V2_KAFKA")
	mode := os.Getenv("GOFEED_V2_LIKE_PERF")
	if mode == "" || (mode == "v2" && broker == "") {
		t.Skip("set GOFEED_V2_LIKE_PERF=v1 or v2 and configure the disposable brokers")
	}
	conn, raw, cache := v2Lab(t)
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	run := func(fn func()) {
		workers.Add(1)
		go func() { defer workers.Done(); fn() }()
	}
	t.Setenv("JWT_SECRET", "gofeed-v2-lab")
	gin.SetMode(gin.TestMode)
	gin.DefaultWriter = io.Discard
	apiSQL := &sqlCounter{Interface: logger.Default.LogMode(logger.Silent)}
	apiDB := conn.Session(&gorm.Session{Logger: apiSQL})
	repo := video.NewLikeRepository(conn)
	var server *httptest.Server
	if mode == "v2" {
		p, err := kafka.NewProducer([]string{broker})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		server = httptest.NewServer(apphttp.SetKafkaRouter(ctx, apiDB, cache, p, nil, config.DefaultFollowingFeedConfig()))
		run(func() { worker.RunKafkaLikes(ctx, []string{broker}, p, repo, cache) })
	} else {
		rmq := config.RabbitMQConfig{Host: "127.0.0.1", Port: 5672, VHost: "/",
			Username: os.Getenv("GOFEED_V2_RABBIT_USER"), Password: os.Getenv("GOFEED_V2_RABBIT_PASSWORD"), LikePublishTimeoutMS: 3000}
		p := mqrabbit.NewLikeCommandMQ(rmq)
		t.Cleanup(p.Close)
		server = httptest.NewServer(apphttp.SetRouter(apiDB, cache, nil))
		run(func() { _ = worker.NewLikeCommandRelay(conn, p, time.Second).Run(ctx) })
		run(func() { _ = worker.RunLikeCommandConsumers(ctx, rmq, repo, cache) })
	}
	defer server.Close()
	transport := &http.Transport{MaxIdleConnsPerHost: 128}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 6 * time.Second}

	const (
		accounts = 1000
		requests = 20_000
		perTick  = 16
	)
	for round := 1; round <= 3; round++ {
		target := video.Video{AuthorID: 1, Title: fmt.Sprintf("like %s round %d", mode, round), PlayURL: "/v", CoverURL: "/c"}
		if err := conn.Create(&target).Error; err != nil {
			t.Fatal(err)
		}
		const loopInterval = 20 * time.Millisecond
		startID := uint(time.Now().UnixMicro())
		tokens := make([]string, accounts)
		for i := range tokens {
			var err error
			tokens[i], err = auth.GenerateToken(startID+uint(i), "load")
			if err != nil {
				t.Fatal(err)
			}
		}
		_, err := raw.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for i, token := range tokens {
				pipe.Set(ctx, cache.Key("account:%d", startID+uint(i)), token, time.Hour)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		applied := func() int64 {
			var n int64
			if mode == "v2" {
				conn.Model(&video.LikeRequestDedup{}).Where("video_id = ? AND result = ?", target.ID, "applied").Count(&n)
			} else {
				conn.Raw("SELECT COALESCE(SUM(applied_revision), 0) FROM likes WHERE video_id = ?", target.ID).Scan(&n)
			}
			return n
		}
		type measurement struct {
			latency time.Duration
			status  int
		}
		results := make(chan measurement, requests)
		gate := make(chan struct{}, 128)
		var clients sync.WaitGroup
		sqlBefore := apiSQL.queries.Load()
		ticker := time.NewTicker(loopInterval)
		start := time.Now()
		for i := range requests {
			if i%perTick == 0 {
				<-ticker.C
			}
			gate <- struct{}{}
			clients.Add(1)
			go func() {
				defer func() { <-gate; clients.Done() }()
				// Each account sends one operation per pass. Half end in the
				// liked state and half end unliked, for independent SQL checks.
				liked := (i/accounts+i%accounts)%2 == 0
				path := "/like/unlike"
				if liked {
					path = "/like/like"
				}
				body, _ := json.Marshal(video.LikeCommandRequest{RequestID: strconv.Itoa(i), VideoID: target.ID, DesiredLiked: liked})
				req, _ := http.NewRequest(http.MethodPost, server.URL+path, bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+tokens[i%accounts])
				req.Header.Set("Content-Type", "application/json")
				sent := time.Now()
				res, err := client.Do(req)
				if err != nil {
					results <- measurement{time.Since(sent), 0}
					return
				}
				_, _ = io.Copy(io.Discard, res.Body)
				_ = res.Body.Close()
				results <- measurement{time.Since(sent), res.StatusCode}
			}()
		}
		ticker.Stop()
		clients.Wait()
		sendDuration := time.Since(start)
		appliedAtEnd := applied()
		close(results)
		latencies := make([]time.Duration, 0, requests)
		failed := make(map[int]int)
		for result := range results {
			if result.status == 202 {
				latencies = append(latencies, result.latency)
			} else {
				failed[result.status]++
			}
		}
		accepted := len(latencies)
		if accepted == 0 {
			t.Fatalf("no requests accepted: %v", failed)
		}
		drainStart := time.Now()
		deadline := drainStart.Add(90 * time.Second)
		appliedFinal := appliedAtEnd
		for appliedFinal < int64(accepted) && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
			appliedFinal = applied()
		}
		slices.Sort(latencies)
		t.Logf("LIKE,%s,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.2f,%v",
			mode, round, requests, accepted, appliedAtEnd, appliedFinal, sendDuration.Seconds(), time.Since(drainStart).Seconds(),
			ms(latencies[accepted/2-1]), ms(latencies[accepted*95/100-1]), ms(latencies[accepted*99/100-1]),
			float64(accepted)/sendDuration.Seconds(), float64(apiSQL.queries.Load()-sqlBefore)/float64(accepted), failed)
		if accepted != requests || appliedFinal != requests {
			t.Errorf("offered=%d accepted=%d applied=%d statuses=%v", requests, accepted, appliedFinal, failed)
			continue
		}

		var rows []video.Like
		if err := conn.Where("video_id = ?", target.ID).Order("account_id").Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		if len(rows) != accounts {
			t.Fatalf("relation count: got %d want %d", len(rows), accounts)
		}
		for i, row := range rows {
			wantLiked := (requests/accounts-1+i)%2 == 0
			if row.AccountID != startID+uint(i) || (row.Status == 1) != wantLiked {
				t.Fatalf("relation[%d] = %+v, want account %d liked=%v", i, row, startID+uint(i), wantLiked)
			}
		}
		if err := conn.First(&target, target.ID).Error; err != nil || target.LikesCount != accounts/2 {
			t.Fatalf("likes_count = %d, want %d: %v", target.LikesCount, accounts/2, err)
		}
	}
}
