package feed

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	"github.com/mrussss/GoFeed/backend/internal/video"
)

func (f *FeedService) ListLikesCount(ctx context.Context, limit int, cursor *LikesCountCursor, viewerAccountID uint) (ListLikesCountResponse, error) {
	videos, err := readFeedMySQL(ctx, func(queryCtx context.Context) ([]*video.Video, error) {
		return f.repo.ListLikesCountWithCursor(queryCtx, limit+1, cursor)
	})
	if err != nil {
		return ListLikesCountResponse{}, err
	}
	hasMore := len(videos) > limit
	videos = videos[:min(len(videos), limit)]
	feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListLikesCountResponse{}, err
	}
	resp := ListLikesCountResponse{
		VideoList: feedVideos,
		HasMore:   hasMore,
	}
	if len(videos) > 0 {
		last := videos[len(videos)-1]
		nextLikesCountBefore := last.LikesCount
		nextIDBefore := last.ID
		resp.NextLikesCountBefore = &nextLikesCountBefore
		resp.NextIDBefore = &nextIDBefore
	}
	return resp, nil
}

var errPopularitySnapshotUnavailable = errors.New("popularity snapshot unavailable")

func (f *FeedService) ListByPopularity(ctx context.Context, limit int, reqAsOf int64, offset int, viewerAccountID uint, latestPopularity int64, latestBefore time.Time, latestIDBefore uint) (ListByPopularityResponse, error) {
	// Redis 热榜（稳定分页：as_of + offset）
	// MySQL 游标继续走数据库分页，保持同一套排序边界。
	if f.rediscache != nil && (reqAsOf > 0 || latestIDBefore == 0) {
		asOf := time.Now().UTC().Truncate(time.Minute)
		if reqAsOf > 0 {
			asOf = time.Unix(reqAsOf, 0).UTC().Truncate(time.Minute)
		}

		const win = 60
		keys := make([]string, 0, win)
		for i := 0; i < win; i++ {
			keys = append(keys, f.rediscache.Key(feedindex.PopularityBucketKey, asOf.Add(-time.Duration(i)*time.Minute).Format(feedindex.PopularityMinuteFormat)))
		}

		dest := f.rediscache.Key(feedindex.PopularitySnapshotKey, asOf.Format(feedindex.PopularityMinuteFormat)) // 快照key：同一个as_of页内复用
		opCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cancel()

		exists, _ := f.rediscache.Exists(opCtx, dest)
		if !exists {
			_ = f.rediscache.ZUnionStore(opCtx, dest, keys, "SUM")
			_ = f.rediscache.Expire(opCtx, dest, 2*time.Minute) // 给翻页留时间
		}

		videos, nextOffset, err := f.popularitySnapshotPage(ctx, opCtx, dest, offset, limit)
		if err != nil && !errors.Is(err, errPopularitySnapshotUnavailable) {
			return ListByPopularityResponse{}, err
		}
		if err == nil && (len(videos) != 0 || offset > 0) {
			hasMore := len(videos) > limit
			videos = videos[:min(len(videos), limit)]
			items, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
			if err != nil {
				return ListByPopularityResponse{}, err
			}
			resp := ListByPopularityResponse{
				VideoList:  items,
				AsOf:       asOf.Unix(),
				NextOffset: nextOffset,
				HasMore:    hasMore,
			}
			resp.setDBCursor(videos)
			return resp, nil
		}
	}

	videos, err := readFeedFallbackMySQL(ctx, f.reads, func(queryCtx context.Context) ([]*video.Video, error) {
		return f.repo.ListByPopularity(queryCtx, limit+1, latestPopularity, latestBefore, latestIDBefore)
	})
	if err != nil {
		return ListByPopularityResponse{}, err
	}
	hasMore := len(videos) > limit
	videos = videos[:min(len(videos), limit)]
	items, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListByPopularityResponse{}, err
	}
	resp := ListByPopularityResponse{VideoList: items, HasMore: hasMore}
	resp.setDBCursor(videos)
	return resp, nil
}

func (r *ListByPopularityResponse) setDBCursor(videos []*video.Video) {
	if len(videos) != 0 {
		last := videos[len(videos)-1]
		r.NextLatestPopularity = &last.Popularity
		r.NextLatestBefore = &last.CreateTime
		r.NextLatestIDBefore = &last.ID
	}
}

func (f *FeedService) popularitySnapshotPage(ctx, redisCtx context.Context, key string, offset, limit int) ([]*video.Video, int, error) {
	videos := make([]*video.Video, 0, limit+1)
	nextOffset := offset
	for start := int64(offset); len(videos) <= limit; {
		batchSize := int64(limit + 1)
		stop := start + min(batchSize-1, math.MaxInt64-start)
		members, err := f.rediscache.ZRevRange(redisCtx, key, start, stop)
		if err != nil {
			return nil, offset, fmt.Errorf("%w: %w", errPopularitySnapshotUnavailable, err)
		}
		idsByRank := make([]uint, len(members))
		ids := make([]uint, 0, len(members))
		for i, member := range members {
			if id, err := feedindex.ParsePopularityMember(member); err == nil {
				idsByRank[i] = id
				ids = append(ids, id)
			}
		}
		batch, err := f.loadPopularityCandidates(ctx, ids)
		if err != nil {
			return nil, offset, err
		}
		byID := make(map[uint]*video.Video, len(batch))
		for _, video := range batch {
			byID[video.ID] = video
		}
		for i, id := range idsByRank {
			if video := byID[id]; video != nil {
				videos = append(videos, video)
				if len(videos) <= limit {
					nextOffset = int(start) + i + 1
				} else {
					return videos, nextOffset, nil
				}
			}
		}
		if int64(len(members)) < batchSize {
			break
		}
		start += batchSize
	}
	return videos, nextOffset, nil
}

func (f *FeedService) loadPopularityCandidates(ctx context.Context, ids []uint) ([]*video.Video, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	// 视频删除后热榜和缓存仍可能留存，展示前核实视频是否存在。
	existing, err := readFeedMySQL(ctx, func(queryCtx context.Context) ([]uint, error) {
		return f.repo.existingVideoIDs(queryCtx, ids)
	})
	if err != nil {
		return nil, err
	}
	return f.GetVideoByIDs(ctx, existing)
}
