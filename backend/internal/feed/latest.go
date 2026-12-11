package feed

import (
	"context"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/redis/go-redis/v9"
)

func (f *FeedService) ListLatest(ctx context.Context, limit int, cursor *TimeCursor, viewerAccountID uint) (ListLatestResponse, error) {
	videos, err := f.latestCandidates(ctx, limit+1, cursor)
	if err != nil {
		return ListLatestResponse{}, err
	}
	return f.buildTimePage(ctx, videos, limit, viewerAccountID)
}

func (f *FeedService) latestCandidates(ctx context.Context, count int, cursor *TimeCursor) ([]*video.Video, error) {
	if f.rediscache == nil {
		return f.latestFromMySQL(ctx, count, cursor)
	}

	timelineKey := f.rediscache.Key(feedindex.GlobalTimelineKey)
	var before string
	if cursor != nil {
		var err error
		before, err = feedindex.FollowingMember(cursor.Time.UnixMilli(), cursor.ID)
		if err != nil {
			return nil, err
		}
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	members, err := f.rediscache.ZRevRangeByLex(cacheCtx, timelineKey, before, int64(count))
	cancel()
	if err != nil {
		return f.latestFromMySQL(ctx, count, cursor)
	}

	// 首屏读到空时间线时合并重建请求，避免并发请求各自从 MySQL 加载整段时间线。
	if len(members) == 0 && cursor == nil {
		flight := f.requestGroup.DoChan(timelineKey, func() (interface{}, error) {
			videos, err := f.latestFromMySQL(ctx, feedindex.GlobalTimelineLimit, nil)
			if err != nil || len(videos) == 0 {
				return videos, err
			}
			entries := make([]redis.Z, 0, len(videos))
			for _, video := range videos {
				if member, err := feedindex.FollowingMember(video.CreateTime.UnixMilli(), video.ID); err == nil {
					entries = append(entries, redis.Z{Score: 0, Member: member})
				}
			}
			if len(entries) != 0 {
				cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
				if err := f.rediscache.ZAdd(cacheCtx, timelineKey, entries...); err == nil {
					_ = f.rediscache.ZRemRangeByRank(cacheCtx, timelineKey, 0, -feedindex.GlobalTimelineLimit-1)
				}
			}
			return videos, nil
		})
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-flight:
			if result.Err != nil {
				return nil, result.Err
			}
			videos := result.Val.([]*video.Video)
			return videos[:min(len(videos), count)], nil
		}
	}

	if len(members) == 0 {
		return f.latestFromMySQL(ctx, count, cursor)
	}
	ids := make([]uint, len(members))
	timestamps := make([]int64, len(members))
	for i, member := range members {
		at, id, err := feedindex.ParseFollowingMember(member)
		if err != nil {
			return f.latestFromMySQL(ctx, count, cursor)
		}
		ids[i], timestamps[i] = id, at
	}
	// 时间线和视频实体缓存可能还留有旧数据。先检查删除标记，再读取实体。
	tombstoneCtx, cancelTombstones := context.WithTimeout(ctx, 50*time.Millisecond)
	deleted, ready, err := f.rediscache.CheckFeedSet(tombstoneCtx, feedindex.DeletedVideosKey, ids)
	cancelTombstones()
	if err != nil || !ready {
		return f.latestFromMySQL(ctx, count, cursor)
	}
	for _, tombstone := range deleted {
		if tombstone {
			return f.latestFromMySQL(ctx, count, cursor)
		}
	}
	videos, err := f.GetVideoByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	if len(videos) != len(ids) {
		return f.latestFromMySQL(ctx, count, cursor)
	}
	for i, v := range videos {
		if v.CreateTime.UnixMilli() != timestamps[i] {
			return f.latestFromMySQL(ctx, count, cursor)
		}
	}
	if len(videos) < count {
		// 时间线未满时，缺失项可能比现有候选更早或更晚，因此从当前游标回源后再归并。
		cold, err := f.latestFromMySQL(ctx, count, cursor)
		if err != nil {
			return nil, err
		}
		videos = mergeTimeOrderedVideos(videos, cold, count)
	}
	return videos, nil
}

func (f *FeedService) latestFromMySQL(ctx context.Context, count int, cursor *TimeCursor) ([]*video.Video, error) {
	return readFeedFallbackMySQL(ctx, f.reads, func(queryCtx context.Context) ([]*video.Video, error) {
		return f.repo.ListLatest(queryCtx, count, cursor)
	})
}
