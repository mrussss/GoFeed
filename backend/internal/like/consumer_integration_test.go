package like_test

import (
	"github.com/mrussss/GoFeed/backend/internal/db"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"

	"context"
	"encoding/json"
	"github.com/mrussss/GoFeed/backend/internal/like"
	"fmt"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm/logger"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/gorm"
)

// TestKafkaLikeConsumersIndependentCommitAndReplay 验证真实消费者。
// 在一个分区提交数据库后拦住 Offset，确认其他分区独立推进，再重启确认重放不重复改变计数。
func TestKafkaLikeConsumersIndependentCommitAndReplay(t *testing.T) {
	broker := os.Getenv("GOFEED_V2_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_V2_KAFKA for a disposable Kafka with four partitions")
	}
	// 此用例隔离验证数据库提交和 Offset 提交，Redis 使用内存实例。
	dsn := os.Getenv("GOFEED_V2_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set GOFEED_V2_MYSQL_DSN for an isolated MySQL database")
	}
	conn, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	needLikeLab(t, err)
	sqlPool, err := conn.DB()
	needLikeLab(t, err)
	t.Cleanup(func() { _ = sqlPool.Close() })
	needLikeLab(t, db.AutoMigrate(conn))
	redisClient := goredis.NewClient(&goredis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })
	cache := rediscache.NewClient(redisClient, "like-replay:")
	brokers := []string{broker}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)

	topic := fmt.Sprintf("lab.like-acceptance.%d", time.Now().UnixNano())
	group := topic
	createKafkaLikeTopic(t, ctx, admin, topic)
	t.Cleanup(func() { deleteKafkaLikeTopic(admin, topic) })

	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	raw, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	ids := likeAcceptanceVideos(t, conn)
	repo := like.NewLikeRepository(conn)

	held := make(chan struct{})
	release := make(chan struct{})
	var holdOnce sync.Once
	afterCommit := func(ctx context.Context, changed []uint) {
		if !slices.Contains(changed, ids[0]) {
			return
		}
		holdOnce.Do(func() { close(held) })
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	defer close(release)

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		like.RunKafkaLikesOnForTest(runCtx, brokers, topic, group, producer, repo, cache, afterCommit)
	}()

	waitKafkaLikeGroup(t, ctx, admin, group, kafka.Partitions)
	for partition := int32(0); partition < kafka.Partitions; partition++ {
		command := like.LikeCommand{AccountID: uint(partition + 1), LikeCommandRequest: like.LikeCommandRequest{
			RequestID: fmt.Sprintf("acceptance-%d", ids[partition]), VideoID: ids[partition], DesiredLiked: true,
		}}
		body, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		record := &kgo.Record{Topic: topic, Key: kafka.VideoKey(ids[partition]), Partition: partition, Value: body}
		if err := raw.ProduceSync(ctx, record).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal("partition 0 did not reach the post-commit hold")
	}
	waitKafkaLikeOffsets(t, ctx, admin, group, topic, [kafka.Partitions]int64{0, 1, 1, 1})
	likeAcceptanceCounts(t, conn, ids, 1)

	// 此时数据库已提交，取消消费会中断 Offset 提交并使所有成员退出组。
	stop()
	<-done

	replayCtx, replayStop := context.WithCancel(ctx)
	replayDone := make(chan struct{})
	go func() {
		defer close(replayDone)
		like.RunKafkaLikesOnForTest(replayCtx, brokers, topic, group, producer, repo, cache, nil)
	}()
	defer func() {
		replayStop()
		<-replayDone
	}()
	waitKafkaLikeGroup(t, ctx, admin, group, kafka.Partitions)
	waitKafkaLikeOffsets(t, ctx, admin, group, topic, [kafka.Partitions]int64{1, 1, 1, 1})
	likeAcceptanceCounts(t, conn, ids, 1)

	var states []like.Like
	if err := conn.Where("video_id IN ?", ids[:]).Order("video_id").Find(&states).Error; err != nil {
		t.Fatal(err)
	}
	if len(states) != len(ids) {
		t.Fatalf("liked relations = %d, want %d", len(states), len(ids))
	}
	for _, state := range states {
		if state.Status != 1 {
			t.Fatalf("video %d status = %d, want liked", state.VideoID, state.Status)
		}
	}
	t.Log("LIKE_ACCEPTANCE,held=0,others_committed=1|1|1,replay_offsets=1|1|1|1,counts=stable")
}

func createKafkaLikeTopic(t *testing.T, ctx context.Context, admin *kgo.Client, name string) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, kafka.Partitions, 1
	req.Topics = []kmsg.CreateTopicsRequestTopic{topic}
	res, err := req.RequestWith(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(res.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
}

func deleteKafkaLikeTopic(admin *kgo.Client, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.TopicNames = []string{name}
	req.TimeoutMillis = 5000
	_, _ = req.RequestWith(ctx, admin)
}

// likeAcceptanceVideos 为每个分区建立一个测试视频，按分区顺序返回 ID。
func likeAcceptanceVideos(t *testing.T, conn *gorm.DB) [kafka.Partitions]uint {
	t.Helper()
	base := uint(time.Now().UnixMicro())
	var ids [kafka.Partitions]uint
	remaining := len(ids)
	for id := base; remaining > 0; id++ {
		partition := kafka.Partition(kafka.VideoKey(id))
		if ids[partition] != 0 {
			continue
		}
		ids[partition] = id
		remaining--
	}
	for _, id := range ids {
		if err := conn.Create(&video.Video{ID: id, AuthorID: 1, Title: "like acceptance",
			PlayURL: "/v", CoverURL: "/c"}).Error; err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		conn.Where("video_id IN ?", ids[:]).Delete(&like.Like{})
		conn.Where("video_id IN ?", ids[:]).Delete(&like.LikeRequestDedup{})
		conn.Where("id IN ?", ids[:]).Delete(&video.Video{})
	})
	return ids
}

func waitKafkaLikeGroup(t *testing.T, ctx context.Context, admin *kgo.Client, group string, members int) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{group}
		res, err := req.RequestWith(ctx, admin)
		if err == nil && len(res.Groups) == 1 && res.Groups[0].State == "Stable" && len(res.Groups[0].Members) == members {
			complete := true
			for _, member := range res.Groups[0].Members {
				var assignment kmsg.ConsumerMemberAssignment
				if assignment.ReadFrom(member.MemberAssignment) != nil || len(assignment.Topics) != 1 ||
					len(assignment.Topics[0].Partitions) != 1 {
					complete = false
					break
				}
			}
			if complete {
				return
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatal("Kafka like group did not reach one stable consumer per partition")
}

func waitKafkaLikeOffsets(t *testing.T, ctx context.Context, admin *kgo.Client, group, topic string, want [kafka.Partitions]int64) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		got, err := kafkaLikeOffsets(ctx, admin, group, topic)
		if err == nil && got == want {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	got, err := kafkaLikeOffsets(ctx, admin, group, topic)
	t.Fatalf("group offsets = %v (%v), want %v", got, err, want)
}

func kafkaLikeOffsets(ctx context.Context, admin *kgo.Client, group, topic string) ([kafka.Partitions]int64, error) {
	var offsets [kafka.Partitions]int64
	req := kmsg.NewPtrOffsetFetchRequest()
	groupReq := kmsg.NewOffsetFetchRequestGroup()
	groupReq.Group = group
	groupReq.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: []int32{0, 1, 2, 3}}}
	req.Groups = []kmsg.OffsetFetchRequestGroup{groupReq}
	res, err := req.RequestWith(ctx, admin)
	if err != nil {
		return offsets, err
	}
	for _, got := range res.Groups {
		if err := kerr.ErrorForCode(got.ErrorCode); err != nil {
			return offsets, err
		}
		for _, part := range got.Topics {
			for _, item := range part.Partitions {
				if err := kerr.ErrorForCode(item.ErrorCode); err != nil {
					return offsets, err
				}
				offsets[item.Partition] = max(0, item.Offset)
			}
		}
	}
	return offsets, nil
}

func likeAcceptanceCounts(t *testing.T, conn *gorm.DB, ids [kafka.Partitions]uint, want int64) {
	t.Helper()
	for _, id := range ids {
		var row video.Video
		if err := conn.First(&row, id).Error; err != nil {
			t.Fatal(err)
		}
		if row.LikesCount != want {
			t.Fatalf("video %d likes_count = %d, want %d", id, row.LikesCount, want)
		}
	}
}
