package video

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/apierror"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type VideoService struct {
	repo           *VideoRepository
	cache          *rediscache.Client
	cacheTTL       time.Duration
	followingFeed  config.FollowingFeedConfig
	evictFeedVideo func(uint)
}

func NewVideoService(repo *VideoRepository, cache *rediscache.Client, followingFeed ...config.FollowingFeedConfig) *VideoService {
	thresholds := config.DefaultFollowingFeedConfig()
	if len(followingFeed) > 0 {
		thresholds = followingFeed[0]
	}
	return &VideoService{repo: repo, cache: cache, cacheTTL: 60 * time.Second, followingFeed: thresholds}
}

// SetFeedVideoEviction 在路由初始化时接入同进程的 Feed 实体缓存失效回调。
func (vs *VideoService) SetFeedVideoEviction(evict func(uint)) {
	vs.evictFeedVideo = evict
}

// Publish 在同一个 MySQL 事务中确定分发策略并写入视频、话题关系和待投递事件。
func (vs *VideoService) Publish(ctx context.Context, video *Video) error {
	if video == nil {
		return errors.New("video is nil")
	}
	video.Title = strings.TrimSpace(video.Title)
	video.PlayURL = strings.TrimSpace(video.PlayURL)
	video.CoverURL = strings.TrimSpace(video.CoverURL)

	if video.Title == "" {
		return apierror.Invalid("title is required")
	}
	if video.PlayURL == "" {
		return apierror.Invalid("play url is required")
	}
	if video.CoverURL == "" {
		return apierror.Invalid("cover url is required")
	}

	// READ COMMITTED 让粉丝计数在取得作者锁后读取最新已提交快照。
	// 关注和取关可以独立提交。
	requestedTime := video.CreateTime
	err := vs.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		mode, err := vs.resolveDistributionMode(ctx, tx, video.AuthorID)
		if err != nil {
			return err
		}
		video.DistributionMode = &mode
		// 在确定分发策略后取服务端时间，避免等待作者锁的时间提前进入游标。
		// 发布与关注、取关之间仍可能并发提交。
		if video.CreateTime.IsZero() {
			video.CreateTime = time.Now()
		}
		// 显式传入的发布时间按 DATETIME(3) 和事件的毫秒精度保存。
		video.CreateTime = video.CreateTime.Truncate(time.Millisecond)
		if err := tx.Create(video).Error; err != nil {
			return err
		}

		eventID, err := randHex(16)
		if err != nil {
			return err
		}
		authorID := video.AuthorID
		msg := OutboxMsg{
			VideoID:          video.ID,
			EventType:        EventPublished,
			Status:           "pending",
			CreateTime:       video.CreateTime,
			EventID:          &eventID,
			AuthorID:         &authorID,
			DistributionMode: &mode,
		}

		if err := tx.Create(&msg).Error; err != nil {
			return err
		}

		tags := ExtractTags(video.Title + " " + video.Description)
		for _, tagName := range tags {
			var tag Tag
			if err := tx.Where("name = ?", tagName).FirstOrCreate(&tag, Tag{Name: tagName}).Error; err != nil {
				return err
			}
			if err := tx.Create(&VideoTag{VideoID: video.ID, TagID: tag.ID}).Error; err != nil {
				return err
			}
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		video.CreateTime = requestedTime
	}
	return err
}

func (vs *VideoService) Delete(ctx context.Context, id uint, authorID uint) error {
	var video Video
	var publishedAt time.Time
	err := vs.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&video, id).Error; err != nil {
			return err
		}
		if video.AuthorID != authorID {
			return apierror.ErrUnauthorized
		}
		publishedAt = video.CreateTime
		if publishedAt.IsZero() {
			var event OutboxMsg
			err := tx.Select("create_time").Where("video_id = ? AND event_type = ?", id, EventPublished).Order("id").Take(&event).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			publishedAt = event.CreateTime
		}
		// 在视频行锁内清理展示关系，保留幂等表、删除事件与可能复用的媒体。
		for _, table := range []string{"comments", "video_tags", "likes"} {
			if err := tx.Exec("DELETE FROM "+table+" WHERE video_id = ?", id).Error; err != nil {
				return err
			}
		}
		if err := tx.Delete(&video).Error; err != nil {
			return err
		}
		eventID, err := randHex(16)
		if err != nil {
			return err
		}
		return tx.Create(&OutboxMsg{VideoID: id, AuthorID: &authorID, EventID: &eventID,
			EventType: EventDeleted, Status: "pending", CreateTime: publishedAt}).Error
	})
	if err != nil {
		return err
	}
	if vs.cache != nil {
		cacheCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 50*time.Millisecond)
		defer cancel()
		member, _ := feedindex.FollowingMember(publishedAt.UnixMilli(), id)
		if err := vs.cache.DeleteFeedVideo(cacheCtx, authorID, id, member); err != nil {
			log.Printf("delete video %d: Redis eviction failed: %v", id, err)
		}
	}
	if vs.evictFeedVideo != nil {
		vs.evictFeedVideo(id)
	}
	return nil
}

func (vs *VideoService) ListByAuthorID(ctx context.Context, authorID uint) ([]Video, error) {
	videos, err := vs.repo.ListByAuthorID(ctx, int64(authorID))
	if err != nil {
		return nil, err
	}
	return videos, nil
}

func (vs *VideoService) GetDetail(ctx context.Context, id uint) (*Video, error) {
	cacheKey := vs.cache.Key("video:detail:id=%d", id)

	getCached := func() (*Video, bool) {
		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		b, err := vs.cache.GetBytes(opCtx, cacheKey)
		if err != nil {
			return nil, false
		}
		var cached Video
		if err := json.Unmarshal(b, &cached); err != nil {
			return nil, false
		}
		return &cached, true
	}

	setCached := func(video *Video) {
		b, err := json.Marshal(video)
		if err != nil {
			return
		}
		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		_ = vs.cache.SetBytes(opCtx, cacheKey, b, vs.cacheTTL)
	}

	if vs.cache != nil {
		if v, ok := getCached(); ok {
			return v, nil
		}

		opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		b, err := vs.cache.GetBytes(opCtx, cacheKey)
		cancel()
		if err == nil {
			var cached Video
			if err := json.Unmarshal(b, &cached); err == nil {
				return &cached, nil
			}
		} else if rediscache.IsMiss(err) {
			lockKey := "lock:" + cacheKey

			lockCtx, lockCancel := context.WithTimeout(ctx, 50*time.Millisecond)
			token, locked, lockErr := vs.cache.Lock(lockCtx, lockKey, 2*time.Second)
			lockCancel()

			if lockErr == nil && locked {
				defer func() { _ = vs.cache.Unlock(context.Background(), lockKey, token) }()

				if v, ok := getCached(); ok {
					return v, nil
				}

				video, err := vs.repo.GetByID(ctx, id)
				if err != nil {
					return nil, err
				}
				setCached(video)
				return video, nil
			}

			// 没拿到锁：等待别人回填缓存
			for i := 0; i < 5; i++ {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(20 * time.Millisecond):
				}
				if v, ok := getCached(); ok {
					return v, nil
				}
			}
		}
	}

	video, err := vs.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if vs.cache != nil {
		setCached(video)
	}
	return video, nil
}
