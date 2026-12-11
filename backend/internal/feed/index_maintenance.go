package feed

import (
	"context"
	"log"
	"strconv"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/video"
)

func (f *FollowingIndex) RepairAuthor(ctx context.Context, author uint) error {
	var videos []video.Video
	if err := f.db.WithContext(ctx).Select("id", "create_time").Where("author_id = ?", author).
		Order("create_time DESC, id DESC").Limit(int(f.config.AuthorTimelineMaxLen + 1)).Find(&videos).Error; err != nil {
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
	_, err := f.cache.WriteAuthorTimeline(ctx, author, f.config.AuthorTimelineMaxLen, true, indexed)
	return err
}

// Rebuild 从 MySQL 初始化作者索引、历史拉取作者集合和删除标记。
// 使用单个 Worker 执行全量初始化，避免重复扫描。
func (f *FollowingIndex) Rebuild(ctx context.Context) error {
	// 缺少发布时间的历史视频优先取原 Outbox 时间。
	// 两处都无时间时使用固定日期，使记录仍能参与复合游标分页。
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
			Where("id > ? AND (event_type = ? OR (event_type = ? AND distribution_mode = ?))", after, video.EventDeleted, video.EventPublished, video.DistributionPull).
			Order("id").Limit(chunk).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			if row.EventType == video.EventDeleted {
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
		if !waitIndexMaintenance(ctx) {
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

func waitIndexMaintenance(ctx context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
