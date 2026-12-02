package feed

import (
	"context"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
	"time"

	"gorm.io/gorm"
)

type FeedRepository struct {
	db *gorm.DB
}

func NewFeedRepository(db *gorm.DB) *FeedRepository {
	return &FeedRepository{db: db}
}

func (repo *FeedRepository) ListLatest(ctx context.Context, limit int, cursor *TimeCursor) ([]*video.Video, error) {
	var videos []*video.Video
	query := repo.db.WithContext(ctx).Model(&video.Video{}).
		Order("create_time DESC, id DESC")
	query = applyTimeCursor(query, cursor)
	if err := query.Limit(limit).Find(&videos).Error; err != nil {
		return nil, err
	}
	return videos, nil
}

func (repo *FeedRepository) ListLikesCountWithCursor(ctx context.Context, limit int, cursor *LikesCountCursor) ([]*video.Video, error) {
	var videos []*video.Video
	query := repo.db.WithContext(ctx).Model(&video.Video{}).
		Order("likes_count DESC, id DESC")

	if cursor != nil {
		query = query.Where(
			"(likes_count < ?) OR (likes_count = ? AND id < ?)",
			cursor.LikesCount,
			cursor.LikesCount, cursor.ID,
		)
	}

	if err := query.Limit(limit).Find(&videos).Error; err != nil {
		return nil, err
	}
	return videos, nil
}

func (repo *FeedRepository) followingVideos(ctx context.Context, viewerAccountID uint) *gorm.DB {
	following := repo.followedAuthors(ctx, viewerAccountID).Select("vlogger_id")
	return repo.db.WithContext(ctx).Model(&video.Video{}).Where("author_id IN (?)", following)
}

func (repo *FeedRepository) followedAuthors(ctx context.Context, viewerID uint) *gorm.DB {
	return repo.db.WithContext(ctx).Model(&social.Social{}).Where("follower_id = ?", viewerID)
}

func (repo *FeedRepository) ListByFollowing(ctx context.Context, limit int, viewerAccountID uint, cursor *TimeCursor) ([]*video.Video, error) {
	var videos []*video.Video
	query := repo.followingVideos(ctx, viewerAccountID).Order("create_time DESC, id DESC")
	err := applyTimeCursor(query, cursor).Limit(limit).Find(&videos).Error
	return videos, err
}

func (repo *FeedRepository) followingCandidateWindow(ctx context.Context, viewerID uint, cursor *TimeCursor, boundary TimeCursor, limit int) *gorm.DB {
	query := repo.followingVideos(ctx, viewerID).Select("id", "create_time")
	if cursor == nil {
		// The first page has no upper time bound. Start with the viewer's follows
		// to avoid scanning newer videos across all authors on a sparse feed.
		// The author/time index also covers the video ID via the primary key.
		following := repo.followedAuthors(ctx, viewerID).Select("/*+ QB_NAME(following) */ vlogger_id")
		query = repo.db.WithContext(ctx).Table("videos FORCE INDEX (idx_videos_author_time)").
			Select("/*+ JOIN_ORDER(socials@following, videos) */ id, create_time").Where("author_id IN (?)", following)
	}
	return applyTimeCursor(query, cursor).
		Where("(create_time > ?) OR (create_time = ? AND id >= ?)", boundary.Time, boundary.Time, boundary.ID).Limit(limit)
}

func (repo *FeedRepository) followingCandidateTimes(ctx context.Context, viewerID uint, ids []uint, cursor, boundary *TimeCursor) (map[uint]int64, error) {
	var matches []struct {
		ID         uint
		CreateTime time.Time
	}
	var query *gorm.DB
	if boundary == nil {
		query = repo.followingVideos(ctx, viewerID).Select("id", "create_time").Where("id IN ?", ids)
	} else {
		// Include the lookahead itself. One extra row proves a gap, otherwise
		// the result contains every row needed to validate the indexed prefix.
		query = repo.followingCandidateWindow(ctx, viewerID, cursor, *boundary, len(ids)+1)
	}

	if err := query.Find(&matches).Error; err != nil {
		return nil, err
	}

	times := make(map[uint]int64, len(matches))
	for _, match := range matches {
		times[match.ID] = match.CreateTime.UnixMilli()
	}
	return times, nil
}

func applyTimeCursor(query *gorm.DB, cursor *TimeCursor) *gorm.DB {
	if cursor == nil {
		return query
	}
	return query.Where("(create_time < ?) OR (create_time = ? AND id < ?)", cursor.Time, cursor.Time, cursor.ID)
}

func (repo *FeedRepository) ListByPopularity(ctx context.Context, limit int, popularityBefore int64, timeBefore time.Time, idBefore uint) ([]*video.Video, error) {
	var videos []*video.Video
	query := repo.db.WithContext(ctx).Model(&video.Video{}).
		Order("popularity DESC, create_time DESC, id DESC")

	// 只有当游标完整提供时才加过滤（popularity 允许为 0）
	if !timeBefore.IsZero() && idBefore > 0 {
		query = query.Where(
			"(popularity < ?) OR (popularity = ? AND create_time < ?) OR (popularity = ? AND create_time = ? AND id < ?)",
			popularityBefore,
			popularityBefore, timeBefore,
			popularityBefore, timeBefore, idBefore,
		)
	}

	if err := query.Limit(limit).Find(&videos).Error; err != nil {
		return nil, err
	}
	return videos, nil
}

func (repo *FeedRepository) GetByIDs(ctx context.Context, ids []uint) ([]*video.Video, error) {
	var videos []*video.Video
	if len(ids) == 0 {
		return videos, nil
	}
	if err := repo.db.WithContext(ctx).Model(&video.Video{}).
		Where("id IN ?", ids).Find(&videos).Error; err != nil {
		return nil, err
	}
	return videos, nil
}

func (repo *FeedRepository) existingVideoIDs(ctx context.Context, ids []uint) ([]uint, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var existing []uint
	err := repo.db.WithContext(ctx).Model(&video.Video{}).
		Where("id IN ?", ids).Pluck("id", &existing).Error
	return existing, err
}

func (repo *FeedRepository) ListByTag(ctx context.Context, tagName string, limit int) ([]*video.Video, error) {
	var videos []*video.Video
	err := repo.db.WithContext(ctx).Model(&video.Video{}).Table("videos").
		Joins("JOIN video_tags ON video_tags.video_id = videos.id").
		Joins("JOIN tags ON tags.id = video_tags.tag_id").
		Where("tags.name = ?", tagName).
		Order("videos.create_time desc").
		Limit(limit).
		Find(&videos).Error
	return videos, err
}
