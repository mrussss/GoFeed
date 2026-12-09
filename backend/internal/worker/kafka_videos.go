package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/feedindex"
	"feedsystem_video_go/internal/middleware/kafka"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"

	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

const (
	videoPublished = "video_published"
	videoDeleted   = "video_deleted"
)

type VideoEvent struct {
	ID        string                  `json:"event_id"`
	Type      string                  `json:"event_type"`
	VideoID   uint                    `json:"video_id"`
	AuthorID  uint                    `json:"author_id"`
	CreatedMS int64                   `json:"create_time"`
	Mode      *video.DistributionMode `json:"distribution_mode"`
}

func RunKafkaVideoRelay(ctx context.Context, db *gorm.DB, producer *kafka.Producer) {
	for ctx.Err() == nil {
		batch, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := relayKafkaVideos(batch, db, producer)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("kafka video relay: %v", err)
		}
		if n < videoOutboxBatchSize || err != nil {
			waitVideoRetry(ctx)
		}
	}
}

func relayKafkaVideos(ctx context.Context, db *gorm.DB, producer *kafka.Producer) (int, error) {
	var rows []video.OutboxMsg
	if err := db.WithContext(ctx).Where("status = ? AND event_type IN ?", "pending", []string{videoPublished, videoDeleted}).
		Order("id").Limit(videoOutboxBatchSize).Find(&rows).Error; err != nil {
		return 0, err
	}
	for i, row := range rows {
		event := VideoEvent{ID: fmt.Sprintf("legacy-outbox-%d", row.ID), Type: row.EventType, VideoID: row.VideoID,
			CreatedMS: row.CreateTime.UnixMilli(), Mode: row.DistributionMode}
		if row.EventID != nil {
			event.ID = *row.EventID
		}
		if row.AuthorID != nil {
			event.AuthorID = *row.AuthorID
		} else {
			// Recover old publication snapshots from their authoritative row.
			// Unknown policy is treated as Pull, including for historical reads.
			var v video.Video
			err := db.WithContext(ctx).Select("author_id", "create_time", "distribution_mode").First(&v, row.VideoID).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return i, err
			}
			if err == nil {
				event.AuthorID, event.Mode = v.AuthorID, v.DistributionMode
				if !v.CreateTime.IsZero() {
					event.CreatedMS = v.CreateTime.UnixMilli()
				}
			}
		}
		status := "published"
		if event.AuthorID == 0 {
			// Legacy snapshot whose authoritative video has already been deleted.
			status = "obsolete"
		} else if err := producer.Publish(ctx, kafka.VideoEvents, row.VideoID, event); err != nil {
			return i, fmt.Errorf("outbox %d: %w", row.ID, err)
		}
		if err := db.WithContext(ctx).Model(&video.OutboxMsg{}).Where("id = ? AND status = ?", row.ID, "pending").
			UpdateColumn("status", status).Error; err != nil {
			return i, err
		}
	}
	return len(rows), nil
}

func RunKafkaVideoConsumer(ctx context.Context, brokers []string, producer *kafka.Producer, group string, apply func(context.Context, VideoEvent) error) {
	kafka.Consume(ctx, brokers, kafka.VideoEvents, group, kafka.Partitions, 0, func(ctx context.Context, records []*kgo.Record) error {
		for _, record := range records {
			var body struct {
				VideoEvent
				CreatedMS *int64 `json:"create_time"`
			}
			err := json.Unmarshal(record.Value, &body)
			event := body.VideoEvent
			if body.CreatedMS != nil {
				event.CreatedMS = *body.CreatedMS
			}
			if err == nil && (event.ID == "" || event.AuthorID == 0 || event.VideoID == 0 ||
				!bytes.Equal(record.Key, kafka.VideoKey(event.VideoID)) ||
				record.Partition != kafka.Partition(record.Key) ||
				(event.Type != videoDeleted && event.Type != videoPublished) ||
				(event.Type == videoPublished && (body.CreatedMS == nil || event.CreatedMS < 0 || event.CreatedMS > feedindex.MaxTimestamp ||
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

func ApplyGlobalEvent(ctx context.Context, cache *rediscache.Client, event VideoEvent) error {
	member, _ := feedindex.FollowingMember(event.CreatedMS, event.VideoID)
	if event.Type == videoDeleted {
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

func (f *FollowingIndex) Apply(ctx context.Context, event VideoEvent) error {
	member, _ := feedindex.FollowingMember(event.CreatedMS, event.VideoID)
	if event.Type == videoDeleted {
		return f.cache.DeleteFollowingFeedVideo(ctx, event.AuthorID, event.VideoID, member)
	}
	pull := event.Mode == nil || *event.Mode == video.DistributionPull
	if pull {
		if err := f.cache.SetMembers(ctx, feedindex.PullRequiredKey, event.AuthorID); err != nil {
			return err
		}
	}
	indexed := rediscache.IndexedVideo{ID: event.VideoID, Member: member}
	ok, err := f.cache.WriteAuthorTimeline(ctx, event.AuthorID, f.config.AuthorOutboxMaxLen, false, []rediscache.IndexedVideo{indexed})
	if err != nil {
		return err
	}
	if !ok {
		if err := f.RepairAuthor(ctx, event.AuthorID); err != nil {
			return err
		}
		// The SQL snapshot includes the committed video or its deletion.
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

func (f *FollowingIndex) RepairAuthor(ctx context.Context, author uint) error {
	var videos []video.Video
	if err := f.db.WithContext(ctx).Select("id", "create_time").Where("author_id = ?", author).
		Order("create_time DESC, id DESC").Limit(int(f.config.AuthorOutboxMaxLen + 1)).Find(&videos).Error; err != nil {
		return err
	}
	return f.writeTimeline(ctx, author, videos)
}

func (f *FollowingIndex) writeTimeline(ctx context.Context, author uint, videos []video.Video) error {
	indexed := make([]rediscache.IndexedVideo, 0, len(videos))
	for _, v := range videos {
		member, err := feedindex.FollowingMember(v.CreateTime.UnixMilli(), v.ID)
		if err != nil {
			return err
		}
		indexed = append(indexed, rediscache.IndexedVideo{ID: v.ID, Member: member})
	}
	_, err := f.cache.WriteAuthorTimeline(ctx, author, f.config.AuthorOutboxMaxLen, true, indexed)
	return err
}

// Rebuild restores Redis from SQL, including historical Pull and tombstones.
// Only the worker assigned to the video relay runs the full bootstrap.
func (f *FollowingIndex) Rebuild(ctx context.Context) error {
	// Rows from before create_time was added get their original outbox time.
	// Where neither time exists, a fixed old date keeps them pageable.
	if err := f.db.WithContext(ctx).Exec(`UPDATE videos SET create_time = COALESCE((
		SELECT create_time FROM outbox_msgs WHERE video_id = videos.id
		AND event_type = 'video_published' AND create_time IS NOT NULL ORDER BY id LIMIT 1
	), '1970-01-02 00:00:00') WHERE create_time IS NULL`).Error; err != nil {
		return err
	}
	const chunk = 500
	type snapshot struct {
		ID               uint
		VideoID          uint
		AuthorID         uint
		DistributionMode *video.DistributionMode
		EventType        string
		CreateTime       time.Time
	}
	var after uint
	for {
		var rows []snapshot
		if err := f.db.WithContext(ctx).Model(&video.OutboxMsg{}).
			Select("id", "video_id", "author_id", "distribution_mode", "event_type", "create_time").
			Where("id > ? AND (event_type = ? OR (event_type = ? AND distribution_mode = ?))", after, videoDeleted, videoPublished, video.DistributionPull).
			Order("id").Limit(chunk).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			if row.EventType == videoDeleted {
				member, _ := feedindex.FollowingMember(row.CreateTime.UnixMilli(), row.VideoID)
				if err := f.cache.DeleteFeedVideo(ctx, row.AuthorID, row.VideoID, member); err != nil {
					return err
				}
			} else if err := f.cache.SetMembers(ctx, feedindex.PullRequiredKey, row.AuthorID); err != nil {
				return err
			}
		}
		after = rows[len(rows)-1].ID
	}
	after = 0
	for {
		var rows []video.Video
		if err := f.db.WithContext(ctx).Select("id", "author_id", "create_time", "distribution_mode").
			Where("id > ?", after).Order("id").Limit(chunk).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return f.cache.MarkFeedSetsReady(ctx)
		}
		byAuthor := make(map[uint][]video.Video)
		pull := make(map[uint]struct{})
		for _, row := range rows {
			byAuthor[row.AuthorID] = append(byAuthor[row.AuthorID], row)
			if row.DistributionMode == nil || *row.DistributionMode == video.DistributionPull {
				pull[row.AuthorID] = struct{}{}
			}
		}
		if len(pull) > 0 {
			ids := make([]any, 0, len(pull))
			for author := range pull {
				ids = append(ids, author)
			}
			if err := f.cache.SetMembers(ctx, feedindex.PullRequiredKey, ids...); err != nil {
				return err
			}
		}
		for author, videos := range byAuthor {
			if err := f.writeTimeline(ctx, author, videos); err != nil {
				return err
			}
		}
		after = rows[len(rows)-1].ID
	}
}

func (f *FollowingIndex) Maintain(ctx context.Context) {
	for ctx.Err() == nil {
		if err := f.maintainOnce(ctx); err != nil && ctx.Err() == nil {
			log.Printf("following indexes: %v", err)
		}
		if !waitVideoRetry(ctx) {
			return
		}
	}
}

func (f *FollowingIndex) maintainOnce(ctx context.Context) error {
	_, deletesReady, err := f.cache.CheckFeedSet(ctx, feedindex.DeletedVideosKey, nil)
	if err != nil {
		return err
	}
	_, pullReady, err := f.cache.CheckFeedSet(ctx, feedindex.PullRequiredKey, nil)
	if err != nil {
		return err
	}
	if !deletesReady || !pullReady {
		log.Print("rebuilding following indexes from MySQL")
		if err := f.Rebuild(ctx); err != nil {
			return err
		}
		log.Print("following indexes ready")
		return nil
	}
	authors, err := f.cache.PendingAuthorRepairs(ctx, 32)
	if err != nil {
		return err
	}
	for _, id := range authors {
		author, err := strconv.ParseUint(id, 10, strconv.IntSize)
		if err != nil {
			return err
		}
		if err := f.RepairAuthor(ctx, uint(author)); err != nil {
			return err
		}
		if err := f.cache.FinishAuthorRepair(ctx, uint(author)); err != nil {
			return err
		}
	}
	return nil
}
