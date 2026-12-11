package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/auth"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/db"
	"github.com/mrussss/GoFeed/backend/internal/feed"
	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	apphttp "github.com/mrussss/GoFeed/backend/internal/http"
	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/like"
	"github.com/mrussss/GoFeed/backend/internal/notification"
	"github.com/mrussss/GoFeed/backend/internal/social"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func integrationLab(t *testing.T) (*gorm.DB, *goredis.Client, *rediscache.Client) {
	t.Helper()
	dsn := os.Getenv("GOFEED_V2_MYSQL_DSN")
	addr := os.Getenv("GOFEED_V2_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set GOFEED_V2_MYSQL_DSN and GOFEED_V2_REDIS_ADDR for a disposable lab")
	}
	conn, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(conn); err != nil {
		t.Fatal(err)
	}
	sql, _ := conn.DB()
	sql.SetMaxOpenConns(16)
	sql.SetMaxIdleConns(8)
	t.Cleanup(func() { _ = sql.Close() })
	raw := goredis.NewClient(&goredis.Options{Addr: addr, Password: os.Getenv("GOFEED_V2_REDIS_PASSWORD"), DB: 13, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = raw.Close() })
	return conn, raw, rediscache.NewClient(raw, fmt.Sprintf("lab:%d:", time.Now().UnixNano()))
}

func eventually(t *testing.T, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if done() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for asynchronous state")
}

type likeCacheFailure struct {
	enabled  atomic.Bool
	attempts atomic.Int64
}

func (*likeCacheFailure) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (*likeCacheFailure) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (f *likeCacheFailure) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, command goredis.Cmder) error {
		if command.Name() == "del" && f.enabled.Load() {
			f.attempts.Add(1)
			return errors.New("injected Redis DEL failure")
		}
		return next(ctx, command)
	}
}

func TestKafkaPipeline(t *testing.T) {
	broker := os.Getenv("GOFEED_V2_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_V2_KAFKA for a disposable Kafka with Compose topics")
	}
	conn, raw, cache := integrationLab(t)
	cacheFault := &likeCacheFailure{}
	raw.AddHook(cacheFault)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	brokers := []string{broker}
	p, err := kafka.NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	now := time.Now().Truncate(time.Millisecond)
	author, viewer := uint(now.UnixMicro()), uint(now.UnixMicro()+1)
	if err := conn.Create(&account.Account{ID: author, Username: fmt.Sprintf("v2-author-%d", author)}).Error; err != nil {
		t.Fatal(err)
	}
	if err := conn.Create(&social.Social{VloggerID: author, FollowerID: viewer}).Error; err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultFollowingFanoutConfig()
	cfg.AuthorTimelineMaxLen = 3
	cfg.InboxMaxLen = 3
	index := feed.NewFollowingIndex(conn, cache, cfg)
	legacy := video.Video{AuthorID: author + 100, Title: "legacy", PlayURL: "/v", CoverURL: "/c"}
	if err := conn.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	if err := conn.Model(&legacy).UpdateColumn("create_time", nil).Error; err != nil {
		t.Fatal(err)
	}
	legacyTime := now.Add(-time.Hour)
	if err := conn.Create(&video.OutboxMsg{VideoID: legacy.ID, EventType: "video_published",
		Status: "published", CreateTime: legacyTime}).Error; err != nil {
		t.Fatal(err)
	}
	if err := index.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	legacyMember, _ := feedindex.FollowingMember(legacyTime.UnixMilli(), legacy.ID)
	required, ready, err := cache.CheckFeedSet(ctx, feedindex.PullRequiredKey, []uint{legacy.AuthorID})
	if err != nil || !ready || !required[0] ||
		raw.ZScore(ctx, cache.Key(feedindex.AuthorTimelineKey, legacy.AuthorID), legacyMember).Err() != nil {
		t.Fatalf("legacy video was not recovered from MySQL: ready=%v required=%v: %v", ready, required, err)
	}
	thresholds := config.FollowingFeedConfig{LowThreshold: 1, InitialThreshold: 2, HighThreshold: 3}
	service := video.NewVideoService(video.NewVideoRepository(conn), cache, thresholds)
	likes := like.NewLikeRepository(conn)
	reader := feed.NewFeedService(feed.NewFeedRepository(conn), likes, social.NewSocialRepository(conn), cache)

	workerRuns := []func(){
		func() { video.RelayOutbox(ctx, conn, p) },
		func() { feed.ConsumeVideoEvents(ctx, brokers, p, "following-index-v2", index.Apply) },
		func() {
			feed.ConsumeVideoEvents(ctx, brokers, p, "global-timeline-v2", func(ctx context.Context, evt video.Event) error {
				return feed.ApplyGlobalEvent(ctx, cache, evt)
			})
		},
		func() { like.RunKafkaLikes(ctx, brokers, p, likes, cache) },
	}
	done := make(chan struct{}, len(workerRuns))
	for _, run := range workerRuns {
		go func() { defer func() { done <- struct{}{} }(); run() }()
	}
	defer func() {
		cancel()
		for range workerRuns {
			<-done
		}
	}()

	if _, _, err := cache.ActivateFeed(ctx, viewer); err != nil {
		t.Fatal(err)
	}
	var ids []uint
	at := time.Now().Add(10 * time.Millisecond).Truncate(time.Millisecond)
	for i := range 5 {
		v := video.Video{AuthorID: author, Title: fmt.Sprintf("v%d", i), PlayURL: "/v", CoverURL: "/c", CreateTime: at}
		if err := service.Publish(ctx, &v); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, v.ID)
	}
	eventually(t, func() bool {
		var pending int64
		conn.Model(&video.OutboxMsg{}).Where("video_id IN ? AND status = ?", ids, "pending").Count(&pending)
		last, _ := feedindex.FollowingMember(at.UnixMilli(), ids[4])
		return pending == 0 &&
			raw.ZScore(ctx, cache.Key(feedindex.InboxKey, viewer), last).Err() == nil &&
			raw.ZScore(ctx, cache.Key(feedindex.GlobalTimelineKey), last).Err() == nil
	})
	if _, err := reader.GetVideoByIDs(ctx, []uint{ids[4]}); err != nil {
		t.Fatal(err)
	}
	if err := service.Delete(ctx, ids[4], author); err != nil {
		t.Fatal(err)
	}
	all := []uint{ids[3], ids[2], ids[1], ids[0]}
	getPage := func(cursor *feed.TimeCursor) []uint {
		page, err := reader.ListByFollowing(ctx, 2, cursor, viewer)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]uint, 0, len(page.VideoList))
		for _, row := range page.VideoList {
			got = append(got, row.ID)
		}
		return got
	}
	if got := getPage(nil); !slices.Equal(got, all[:2]) {
		t.Fatalf("first page IDs: %v, want %v", got, all[:2])
	}
	if got := getPage(&feed.TimeCursor{Time: at, ID: all[1]}); !slices.Equal(got, all[2:]) {
		t.Fatalf("cursor and trim fallback IDs: %v, want %v", got, all[2:])
	}
	if err := raw.Del(ctx, cache.Key(feedindex.InboxKey, viewer), cache.Key(feedindex.AuthorTimelineKey, author)).Err(); err != nil {
		t.Fatal(err)
	}
	if got := getPage(nil); !slices.Equal(got, all[:2]) {
		t.Fatalf("key loss fallback IDs: %v", got)
	}

	gin.SetMode(gin.TestMode)
	gin.DefaultWriter = io.Discard
	t.Setenv("JWT_SECRET", "gofeed-v2-lab")
	token, err := auth.GenerateToken(viewer, "v2lab")
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.SetBytes(ctx, cache.Key("account:%d", viewer), []byte(token), time.Hour); err != nil {
		t.Fatal(err)
	}
	apiSQL := &sqlCounter{Interface: logger.Default.LogMode(logger.Silent)}
	apiDB := conn.Session(&gorm.Session{Logger: apiSQL})
	server := httptest.NewServer(apphttp.NewRouter(apiDB, cache, p, notification.NewSSEHub(apiDB), thresholds))
	defer server.Close()
	accept := func(request string, id uint, liked bool) {
		t.Helper()
		path := "/like/unlike"
		if liked {
			path = "/like/like"
		}
		body, _ := json.Marshal(like.LikeCommandRequest{RequestID: request, VideoID: id, DesiredLiked: liked})
		req, _ := http.NewRequest(http.MethodPost, server.URL+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		response, _ := io.ReadAll(res.Body)
		if res.StatusCode != http.StatusAccepted {
			t.Fatalf("accept %q: %d %s", request, res.StatusCode, response)
		}
	}
	target := ids[3]
	accept("initial", target, true)
	eventually(t, func() bool {
		liked, _ := likes.IsLiked(ctx, target, viewer)
		return liked
	})
	cacheFault.enabled.Store(true)
	accept("new", target, false)
	accept("initial", target, true) // 旧请求重试后的位点更靠后。
	accept("new", target, true)     // 请求标识重复且参数冲突时，沿用首次记录的参数。
	accept("missing", ids[4], true) // 视频已删除时记录最终处理结果。
	eventually(t, func() bool {
		var n int64
		conn.Model(&like.LikeRequestDedup{}).Where("account_id = ?", viewer).Count(&n)
		return n == 3 && cacheFault.attempts.Load() > 0
	})
	cacheFault.enabled.Store(false)
	var result like.LikeRequestDedup
	if err := conn.First(&result, "account_id = ? AND request_id = ?", viewer, "missing").Error; err != nil || result.Result != "invalid_video" {
		t.Fatalf("invalid-video outcome: %+v %v", result, err)
	}
	var targetVideo video.Video
	if err := conn.First(&targetVideo, target).Error; err != nil || targetVideo.LikesCount != 0 {
		t.Fatalf("replayed request changed count: %d %v", targetVideo.LikesCount, err)
	}
	if liked, err := likes.IsLiked(ctx, target, viewer); err != nil || liked {
		t.Fatalf("replayed request changed relation: %v %v", liked, err)
	}
	if queries := apiSQL.queries.Load(); queries != 0 {
		t.Fatalf("Kafka acceptance executed %d SQL queries", queries)
	}

	links := []social.Social{{VloggerID: author, FollowerID: viewer + 1}, {VloggerID: author, FollowerID: viewer + 2}}
	if err := conn.Create(&links).Error; err != nil {
		t.Fatal(err)
	}
	publish := func(title string, mode video.DistributionMode) video.Video {
		t.Helper()
		v := video.Video{AuthorID: author, Title: title, PlayURL: "/v", CoverURL: "/c"}
		if err := service.Publish(ctx, &v); err != nil || v.DistributionMode == nil || *v.DistributionMode != mode {
			t.Fatalf("publish %s: mode=%v error=%v", title, v.DistributionMode, err)
		}
		member, _ := feedindex.FollowingMember(v.CreateTime.UnixMilli(), v.ID)
		eventually(t, func() bool {
			return raw.ZScore(ctx, cache.Key(feedindex.AuthorTimelineKey, author), member).Err() == nil
		})
		return v
	}
	historicalPull := publish("switched to pull", video.DistributionPull)
	if err := conn.Delete(&links).Error; err != nil {
		t.Fatal(err)
	}
	currentPush := publish("switched back to push", video.DistributionPush)
	pullSet, ready, err := cache.CheckFeedSet(ctx, feedindex.PullRequiredKey, []uint{author})
	if err != nil || !ready || !pullSet[0] {
		t.Fatalf("pull history lost: %v ready=%v: %v", pullSet, ready, err)
	}
	if got := getPage(nil); !slices.Equal(got, []uint{currentPush.ID, historicalPull.ID}) {
		t.Fatalf("author strategy switches lost a publication: %v", got)
	}
}

// 数据库已提交但 Offset 提交失败时，重启后会再次读取该批命令。
func TestKafkaUncommittedReplay(t *testing.T) {
	broker := os.Getenv("GOFEED_V2_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_V2_KAFKA for replay integration")
	}
	conn, _, _ := integrationLab(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p, err := kafka.NewProducer([]string{broker})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	v := video.Video{AuthorID: 1, Title: "replay", PlayURL: "/v", CoverURL: "/c"}
	if err := conn.Create(&v).Error; err != nil {
		t.Fatal(err)
	}
	accountID := uint(time.Now().UnixMicro())
	intent := like.LikeCommand{AccountID: accountID, LikeCommandRequest: like.LikeCommandRequest{
		RequestID: "replay", VideoID: v.ID, DesiredLiked: true,
	}}
	key := kafka.VideoKey(v.ID)
	const replayTopic = kafka.LikeCommands + ".dlq"
	if err := p.Publish(ctx, replayTopic, v.ID, intent); err != nil {
		t.Fatal(err)
	}
	repo := like.NewLikeRepository(conn)
	group := "like-replay-test-" + strconv.FormatUint(uint64(accountID), 10)
	applied := make(chan struct{})
	var tries int
	go kafka.Consume(ctx, []string{broker}, replayTopic, group, 1, 0,
		func(ctx context.Context, records []*kgo.Record) error {
			record := records[0]
			if !bytes.Equal(key, record.Key) {
				return nil
			}
			var event like.LikeCommand
			if json.Unmarshal(record.Value, &event) != nil || event.AccountID != accountID {
				return nil
			}
			changed, err := repo.ApplyKafkaLikes(ctx, []like.LikeCommand{event})
			if err != nil {
				return err
			}
			tries++
			if tries == 1 {
				return fmt.Errorf("injected failure before commit, changed=%v", changed)
			}
			if len(changed) != 0 {
				return fmt.Errorf("replay repeated delta: %v", changed)
			}
			close(applied)
			return nil
		})
	select {
	case <-applied:
	case <-ctx.Done():
		t.Fatal("record was not replayed")
	}
	if err := conn.First(&v, v.ID).Error; err != nil || v.LikesCount != 1 {
		t.Fatalf("transaction applied more than once: %d %v", v.LikesCount, err)
	}
}

func TestKafkaPartialFollowingProjectionIsReplayable(t *testing.T) {
	conn, raw, cache := integrationLab(t)
	ctx := context.Background()
	base := uint(time.Now().UnixMicro())
	author, first, second := base, base+1, base+2
	if err := conn.Create(&[]social.Social{{VloggerID: author, FollowerID: first}, {VloggerID: author, FollowerID: second}}).Error; err != nil {
		t.Fatal(err)
	}
	for _, user := range []uint{first, second} {
		if _, _, err := cache.ActivateFeed(ctx, user); err != nil {
			t.Fatal(err)
		}
	}
	broken := cache.Key(feedindex.InboxKey, second)
	if err := raw.Set(ctx, broken, "wrong Redis type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultFollowingFanoutConfig()
	cfg.BatchSize = 1
	index := feed.NewFollowingIndex(conn, cache, cfg)
	if err := index.RepairAuthor(ctx, author); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(30 * time.Second).UnixMilli()
	push := video.DistributionPush
	event := video.Event{Type: "video_published", AuthorID: author, VideoID: base + 10, CreatedMS: at, Mode: &push}
	if err := index.Apply(ctx, event); err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("partial fanout did not fail on the second page: %v", err)
	}
	firstKey := cache.Key(feedindex.InboxKey, first)
	if n := raw.ZCard(ctx, firstKey).Val(); n != 2 {
		t.Fatalf("first page was not written: %d members", n)
	}
	if err := raw.Del(ctx, broken).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cache.ActivateFeed(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err := index.Apply(ctx, event); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{firstKey, broken, cache.Key(feedindex.AuthorTimelineKey, author)} {
		if n := raw.ZCard(ctx, key).Val(); n != 2 {
			t.Fatalf("replay did not converge for %s: %d members", key, n)
		}
	}
}

func TestKafkaRebalanceDuringBatch(t *testing.T) {
	broker := os.Getenv("GOFEED_V2_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_V2_KAFKA for rebalance integration")
	}
	conn, _, _ := integrationLab(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	brokers := []string{broker}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer producer.Close()
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer admin.Close()
	var consumers sync.WaitGroup
	defer func() { cancel(); consumers.Wait() }()

	v := video.Video{AuthorID: 1, Title: "rebalance", PlayURL: "/v", CoverURL: "/c"}
	if err := conn.Create(&v).Error; err != nil {
		t.Fatal(err)
	}
	accountID := uint(time.Now().UnixMicro())
	const topic = kafka.VideoEvents + ".dlq"
	group := fmt.Sprintf("gofeed-rebalance-%d", accountID)
	repo := like.NewLikeRepository(conn)
	entered, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	handle := func(ctx context.Context, records []*kgo.Record) error {
		var event like.LikeCommand
		if json.Unmarshal(records[0].Value, &event) != nil || event.AccountID != accountID {
			return nil
		}
		if _, err := repo.ApplyKafkaLikes(ctx, []like.LikeCommand{event}); err != nil {
			return err
		}
		if event.RequestID == "before" && first.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	startConsumer := func() {
		consumers.Add(1)
		go func() { defer consumers.Done(); kafka.Consume(ctx, brokers, topic, group, 1, 0, handle) }()
	}
	send := func(id string, liked bool) {
		t.Helper()
		intent := like.LikeCommand{AccountID: accountID, LikeCommandRequest: like.LikeCommandRequest{
			RequestID: id, VideoID: v.ID, DesiredLiked: liked,
		}}
		if err := producer.Publish(ctx, topic, v.ID, intent); err != nil {
			t.Fatal(err)
		}
	}
	startConsumer()
	send("before", true)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first consumer did not reach the batch")
	}

	startConsumer()
	describe := kmsg.NewPtrDescribeGroupsRequest()
	describe.Groups = []string{group}
	eventually(t, func() bool {
		response, err := describe.RequestWith(ctx, admin)
		return err == nil && len(response.Groups) == 1 && response.Groups[0].State == "PreparingRebalance"
	})
	close(release)
	send("after", false)
	eventually(t, func() bool {
		var n int64
		conn.Model(&like.LikeRequestDedup{}).Where("account_id = ?", accountID).Count(&n)
		return n == 2
	})
	if err := conn.First(&v, v.ID).Error; err != nil || v.LikesCount != 0 {
		t.Fatalf("rebalance changed the final count: %d %v", v.LikesCount, err)
	}
}
