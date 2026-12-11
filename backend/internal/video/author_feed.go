package video

import (
	"context"
	"errors"
	"fmt"

	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/social"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type DistributionMode string

const (
	DistributionPush DistributionMode = "push"
	DistributionPull DistributionMode = "pull"
)

type AuthorFeedState struct {
	AuthorID         uint             `gorm:"primaryKey;autoIncrement:false"`
	DistributionMode DistributionMode `gorm:"type:enum('push','pull');not null;check:chk_author_feed_mode,distribution_mode IN ('push','pull')"`
}

// 没有已持久化策略的作者使用初始阈值。已有策略使用上下两个阈值，
// 让粉丝数在中间区间内波动时沿用原策略。
func distributionMode(current DistributionMode, followers int64, cfg config.FollowingFeedConfig) DistributionMode {
	switch current {
	case DistributionPush:
		if followers < cfg.HighThreshold {
			return DistributionPush
		}
	case DistributionPull:
		if followers <= cfg.LowThreshold {
			return DistributionPush
		}
	default:
		if followers < cfg.InitialThreshold {
			return DistributionPush
		}
	}
	return DistributionPull
}

func (vs *VideoService) resolveDistributionMode(ctx context.Context, tx *gorm.DB, authorID uint) (DistributionMode, error) {
	// 在账号行加锁串行化同一作者的视频发布。
	// 首次发布时策略行还不存在，账号行也能提供稳定的锁。
	var author account.Account
	if err := tx.Select("id").Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("id = ?", authorID).Take(&author).Error; err != nil {
		return "", fmt.Errorf("lock publishing author: %w", err)
	}

	var state AuthorFeedState
	err := tx.Where("author_id = ?", authorID).Take(&state).Error
	firstPublish := errors.Is(err, gorm.ErrRecordNotFound)
	if err != nil && !firstPublish {
		return "", fmt.Errorf("read author feed state: %w", err)
	}
	followers, err := social.NewSocialRepository(tx).CountFollowers(ctx, authorID)
	if err != nil {
		return "", fmt.Errorf("count publishing author's followers: %w", err)
	}
	mode := distributionMode(state.DistributionMode, followers, vs.followingFeed)
	if firstPublish {
		state = AuthorFeedState{AuthorID: authorID, DistributionMode: mode}
		err = tx.Create(&state).Error
	} else if mode != state.DistributionMode {
		err = tx.Model(&state).Update("distribution_mode", mode).Error
	}
	if err != nil {
		return "", fmt.Errorf("persist author feed state: %w", err)
	}
	return mode, nil
}
