package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/social"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

// ConsumeVideoEvents 校验事件和分区。无效消息隔离成功后可跳过，投影失败则留待重放。
func ConsumeVideoEvents(ctx context.Context, brokers []string, producer *kafka.Producer, group string, apply func(context.Context, video.Event) error) {
	kafka.Consume(ctx, brokers, kafka.VideoEvents, group, kafka.Partitions, 0, func(ctx context.Context, records []*kgo.Record) error {
		for _, record := range records {
			var body struct {
				video.Event
				CreatedMS *int64 `json:"create_time"`
			}
			err := json.Unmarshal(record.Value, &body)
			event := body.Event
			if body.CreatedMS != nil {
				event.CreatedMS = *body.CreatedMS
			}
			if err == nil && (event.ID == "" || event.AuthorID == 0 || event.VideoID == 0 ||
				!bytes.Equal(record.Key, kafka.VideoKey(event.VideoID)) ||
				record.Partition != kafka.Partition(record.Key) ||
				(event.Type != video.EventDeleted && event.Type != video.EventPublished) ||
				(event.Type == video.EventPublished && (body.CreatedMS == nil || event.CreatedMS < 0 || event.CreatedMS > feedindex.MaxTimestamp ||
					(event.Mode != nil && *event.Mode != video.DistributionPush && *event.Mode != video.DistributionPull)))) {
				err = errors.New("invalid video event payload or partition")
			}
			if err != nil {
				if err := producer.Quarantine(ctx, record, event.ID, err); err != nil {
					return err
				}
				continue
			}
			if err := apply(ctx, event); err != nil {
				return fmt.Errorf("event %s: %w", event.ID, err)
			}
		}
		return nil
	})
}

func ApplyGlobalEvent(ctx context.Context, cache *rediscache.Client, event video.Event) error {
	member, _ := feedindex.FollowingMember(event.CreatedMS, event.VideoID)
	if event.Type == video.EventDeleted {
		return cache.DeleteGlobalFeedVideo(ctx, event.VideoID, member)
	}
	return cache.AddGlobalFeedVideo(ctx, rediscache.IndexedVideo{ID: event.VideoID, Member: member})
}

type FollowingIndex struct {
	db        *gorm.DB
	cache     *rediscache.Client
	followers *social.SocialRepository
	config    config.FollowingFanoutConfig
}

func NewFollowingIndex(db *gorm.DB, cache *rediscache.Client, cfg config.FollowingFanoutConfig) *FollowingIndex {
	return &FollowingIndex{db: db, cache: cache, followers: social.NewSocialRepository(db), config: cfg}
}

// Apply 把每条发布事件写入作者时间线，仅对推送模式扫描粉丝并更新活跃收件箱。
// 同一事件已写入的成员可以重复写入，某页失败后可从头重放。
func (f *FollowingIndex) Apply(ctx context.Context, event video.Event) error {
	member, _ := feedindex.FollowingMember(event.CreatedMS, event.VideoID)
	if event.Type == video.EventDeleted {
		return f.cache.DeleteFollowingFeedVideo(ctx, event.AuthorID, event.VideoID, member)
	}
	pull := event.Mode == nil || *event.Mode == video.DistributionPull
	if pull {
		if err := f.cache.SetMembers(ctx, feedindex.PullRequiredKey, event.AuthorID); err != nil {
			return err
		}
	}
	indexed := rediscache.IndexedVideo{ID: event.VideoID, Member: member}
	ok, err := f.cache.WriteAuthorTimeline(ctx, event.AuthorID, f.config.AuthorTimelineMaxLen, false, []rediscache.IndexedVideo{indexed})
	if err != nil {
		return err
	}
	if !ok {
		if err := f.RepairAuthor(ctx, event.AuthorID); err != nil {
			return err
		}
		// 重建从 MySQL 读取已提交的视频，已删除的视频也会从结果中消失。
	}
	if pull {
		return nil
	}
	var after uint
	for {
		links, err := f.followers.ListFollowerLinks(ctx, event.AuthorID, after, f.config.BatchSize)
		if err != nil || len(links) == 0 {
			return err
		}
		users := make([]uint, len(links))
		for i, link := range links {
			users[i] = link.FollowerID
		}
		if err := f.cache.PushFeedInboxes(ctx, users, f.config.InboxMaxLen, indexed, event.CreatedMS); err != nil {
			return err
		}
		if len(links) < f.config.BatchSize {
			return nil
		}
		after = links[len(links)-1].ID
	}
}
