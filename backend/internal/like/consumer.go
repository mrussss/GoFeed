package like

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"expvar"
	"log"
	"sync"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// 保留已部署的消费组标识，以便接续各分区已提交的 Offset。
	likeConsumerGroup    = "like-applier-v2"
	LikeCommandBatchSize = 50
	LikeCommandMaxWait   = 20 * time.Millisecond
)

// RunKafkaLikes 在同一组内按分区数启动消费者。稳定分配后，每个成员独立处理一个分区，
// 慢分区的批事务不会拖住其他分区提交 Offset。
func RunKafkaLikes(ctx context.Context, brokers []string, producer *kafka.Producer, repo *LikeRepository, cache *rediscache.Client) {
	runKafkaLikes(ctx, brokers, kafka.LikeCommands, likeConsumerGroup, producer, repo, cache, nil)
}

// runKafkaLikes 接受显式 Topic 和消费组以供集成测试隔离。
// afterCommit 在 MySQL 提交之后、Kafka Offset 提交之前执行，用于验证重放。
func runKafkaLikes(ctx context.Context, brokers []string, topic, group string, producer *kafka.Producer,
	repo *LikeRepository, cache *rediscache.Client, afterCommit func(context.Context, []uint)) {
	var consumers sync.WaitGroup
	consumers.Add(kafka.Partitions)
	for range kafka.Partitions {
		go func() {
			defer consumers.Done()
			kafka.Consume(ctx, brokers, topic, group, LikeCommandBatchSize, LikeCommandMaxWait,
				func(ctx context.Context, records []*kgo.Record) error {
					commands := make([]LikeCommand, 0, len(records))
					for _, record := range records {
						command, err := decodeKafkaLike(record)
						if err != nil {
							if err := producer.Quarantine(ctx, record, command.RequestID, err); err != nil {
								return err
							}
							continue
						}
						commands = append(commands, command)
					}
					changed, err := repo.ApplyKafkaLikes(ctx, commands)
					if err != nil {
						return err
					}
					if afterCommit != nil {
						afterCommit(ctx, changed)
					}
					invalidateLikeCaches(ctx, cache, changed)
					return nil
				})
		}()
	}
	consumers.Wait()
}

func decodeKafkaLike(record *kgo.Record) (LikeCommand, error) {
	var body struct {
		LikeCommand
		DesiredLiked *bool `json:"desired_liked"`
	}
	if err := json.Unmarshal(record.Value, &body); err != nil {
		return body.LikeCommand, err
	}
	command := body.LikeCommand
	if body.DesiredLiked == nil || command.AccountID == 0 || command.Validate() != nil ||
		!bytes.Equal(record.Key, kafka.VideoKey(command.VideoID)) || record.Partition != kafka.Partition(record.Key) {
		return command, errors.New("invalid command payload or partition")
	}
	command.DesiredLiked = *body.DesiredLiked
	return command, nil
}

var likeCacheDeleteFailures = expvar.NewInt("gofeed_like_cache_delete_failures")

// invalidateLikeCaches 在 MySQL 提交后尽力清理详情和实体缓存。
// 清理失败时记录指标并继续提交 Kafka 位点，残留值由缓存有效期淘汰。
func invalidateLikeCaches(ctx context.Context, cache *rediscache.Client, changed []uint) {
	if cache == nil || len(changed) == 0 {
		return
	}
	keys := make([]string, 0, 2*len(changed))
	for _, id := range changed {
		keys = append(keys, cache.Key("video:detail:id=%d", id), cache.Key("video:entity:%d", id))
	}
	opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := cache.Del(opCtx, keys...); err != nil {
		likeCacheDeleteFailures.Add(1)
		log.Printf("like cache invalidation failed: videos=%v: %v", changed, err)
	}
}

func RunLikeDedupCleanup(ctx context.Context, repo *LikeRepository) {
	// 每轮清理有时间上限，小批独立删除以缩短持锁时间。
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			query, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := repo.PruneLikeRequests(query, now.AddDate(0, 0, -30))
			cancel()
			if err != nil {
				log.Printf("like request cleanup: %v", err)
			}
		}
	}
}
