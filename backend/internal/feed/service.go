package feed

import (
	"context"
	"time"

	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/patrickmn/go-cache"
	"golang.org/x/sync/singleflight"
)

type likeReader interface {
	BatchGetLiked(ctx context.Context, videoIDs []uint, accountID uint) (map[uint]bool, error)
}

type followingReader interface {
	ListFollowedAuthorIDs(ctx context.Context, viewerID uint) ([]uint, error)
}

type FeedService struct {
	repo         *FeedRepository
	likeRepo     likeReader
	socialRepo   followingReader
	rediscache   *rediscache.Client
	localcache   *cache.Cache
	requestGroup singleflight.Group
	reads        feedReadBudget
}

func NewFeedService(repo *FeedRepository, likeRepo likeReader, socialRepo followingReader, rediscache *rediscache.Client) *FeedService {
	return &FeedService{repo: repo, likeRepo: likeRepo, socialRepo: socialRepo, rediscache: rediscache, localcache: cache.New(3*time.Second, 5*time.Second), reads: newFeedReadBudget()}
}

// buildTimePage 用多读的一条判断是否还有下一页，游标取自本页实际返回的最后一条。
func (f *FeedService) buildTimePage(ctx context.Context, videos []*video.Video, limit int, viewerAccountID uint) (ListLatestResponse, error) {
	page := ListLatestResponse{HasMore: len(videos) > limit}
	videos = videos[:min(len(videos), limit)]
	items, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListLatestResponse{}, err
	}
	page.VideoList = items
	if len(videos) != 0 {
		last := videos[len(videos)-1]
		page.NextTime = last.CreateTime.UnixMilli()
		page.NextIDBefore = last.ID
	}
	return page, nil
}

// buildFeedVideos 保留候选顺序，并为登录用户批量补齐点赞状态。
func (f *FeedService) buildFeedVideos(ctx context.Context, videos []*video.Video, viewerAccountID uint) ([]FeedVideoItem, error) {
	feedVideos := make([]FeedVideoItem, 0, len(videos))
	var likedMap map[uint]bool
	if viewerAccountID != 0 && len(videos) != 0 {
		videoIDs := make([]uint, len(videos))
		for i, v := range videos {
			videoIDs[i] = v.ID
		}
		var err error
		likedMap, err = readFeedMySQL(ctx, func(queryCtx context.Context) (map[uint]bool, error) {
			return f.likeRepo.BatchGetLiked(queryCtx, videoIDs, viewerAccountID)
		})
		if err != nil {
			return nil, err
		}
	}
	for _, video := range videos {
		feedVideos = append(feedVideos, FeedVideoItem{
			ID:          video.ID,
			Author:      FeedAuthor{ID: video.AuthorID, Username: video.Username},
			Title:       video.Title,
			Description: video.Description,
			PlayURL:     video.PlayURL,
			CoverURL:    video.CoverURL,
			CreateTime:  video.CreateTime.Unix(),
			LikesCount:  video.LikesCount,
			IsLiked:     likedMap[video.ID],
		})
	}
	return feedVideos, nil
}

func (f *FeedService) ListByTag(ctx context.Context, tagName string, limit int, viewerAccountID uint) ([]FeedVideoItem, error) {
	videos, err := readFeedMySQL(ctx, func(queryCtx context.Context) ([]*video.Video, error) {
		return f.repo.ListByTag(queryCtx, tagName, limit)
	})
	if err != nil {
		return nil, err
	}
	return f.buildFeedVideos(ctx, videos, viewerAccountID)
}
