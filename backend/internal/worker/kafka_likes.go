package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"expvar"
	"log"
	"time"

	"feedsystem_video_go/internal/middleware/kafka"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"

	"github.com/twmb/franz-go/pkg/kgo"
)

func RunKafkaLikes(ctx context.Context, brokers []string, producer *kafka.Producer, repo *video.LikeRepository, cache *rediscache.Client) {
	kafka.Consume(ctx, brokers, kafka.LikeCommands, "like-applier-v2", LikeCommandBatchSize, LikeCommandMaxWait,
		func(ctx context.Context, records []*kgo.Record) error {
			commands := make([]video.LikeCommand, 0, len(records))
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
			if err == nil {
				invalidateLikeCaches(ctx, cache, changed)
			}
			return err
		})
}

func decodeKafkaLike(record *kgo.Record) (video.LikeCommand, error) {
	var body struct {
		video.LikeCommand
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

var likeCacheDeleteFailures = expvar.NewInt("gofeed_v2_like_cache_del_failures")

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

func RunLikeDedupCleanup(ctx context.Context, repo *video.LikeRepository) {
	// Each cleanup pass has a deadline and uses short, independent deletes.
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
