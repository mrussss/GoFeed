package feed

import (
	"context"
	"encoding/json"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/video"
)

const (
	initialSourceRead = 3
	maxSourceRefills  = 3
)

func (f *FeedService) followingRedisFirst(ctx context.Context, count int, cursor *TimeCursor, viewer uint) ([]*video.Video, error) {
	if viewer == 0 {
		return nil, nil
	}
	cache := f.rediscache
	if cache == nil {
		return f.followingFromMySQL(ctx, count, viewer, cursor)
	}
	var before string
	if cursor != nil {
		var err error
		before, err = feedindex.FollowingMember(cursor.Time.UnixMilli(), cursor.ID)
		if err != nil {
			return nil, err
		}
	}
	fallback := func() ([]*video.Video, error) { return f.followingFromMySQL(ctx, count, viewer, cursor) }
	authors, err := f.followedAuthorsCached(ctx, viewer)
	if err != nil {
		return fallback()
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	since, first, activationErr := cache.ActivateFeed(cacheCtx, viewer)
	if len(authors) == 0 {
		cancel()
		return nil, nil
	}
	all := make(map[uint]struct{}, len(authors))
	for _, author := range authors {
		all[author] = struct{}{}
	}

	// 首次激活和活跃期之前的游标都走作者时间线，避免读到尚未填充的 Inbox。
	if activationErr == nil && !first && (cursor == nil || cursor.Time.UnixMilli() >= since) {
		needed, ready, err := cache.CheckFeedSet(cacheCtx, feedindex.PullRequiredKey, authors)
		cancel()
		if err == nil && ready {
			sources := []feedSource{{key: cache.Key(feedindex.InboxKey, viewer)}}
			for i, author := range authors {
				if needed[i] {
					sources = append(sources, feedSource{key: cache.Key(feedindex.AuthorTimelineKey, author), author: author})
				}
			}
			page, usable, err := f.readFeedCandidates(ctx, all, sources, before, count, since)
			if err != nil || (usable && len(page) == count) {
				return page, err
			}
		}
	} else {
		cancel()
	}

	// 冷读查询全部关注作者，也覆盖作者切换分发策略前发布的视频。
	sources := make([]feedSource, len(authors))
	for i, author := range authors {
		sources[i] = feedSource{key: cache.Key(feedindex.AuthorTimelineKey, author), author: author}
	}
	page, usable, err := f.readFeedCandidates(ctx, all, sources, before, count, 0)
	if err != nil || usable {
		return page, err
	}
	return fallback()
}

func (f *FeedService) followedAuthorsCached(ctx context.Context, viewer uint) ([]uint, error) {
	key := f.rediscache.Key(feedindex.FollowingKey, viewer)
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	raw, err := f.rediscache.GetBytes(cacheCtx, key)
	cancel()
	if err == nil {
		var authors []uint
		if json.Unmarshal(raw, &authors) == nil {
			return authors, nil
		}
	} else if !rediscache.IsMiss(err) {
		return nil, err
	}
	authors, err := readFeedFallbackMySQL(ctx, f.reads, func(queryCtx context.Context) ([]uint, error) {
		return f.socialRepo.ListFollowedAuthorIDs(queryCtx, viewer)
	})
	if err != nil {
		return nil, err
	}
	if authors == nil {
		authors = []uint{}
	}
	raw, _ = json.Marshal(authors)
	cacheCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_ = f.rediscache.SetBytes(cacheCtx, key, raw, 30*time.Second)
	return authors, nil
}

type feedSource struct {
	key       string
	author    uint
	next      string
	truncated string
}

// readFeedCandidates 在已读候选足以确定结果时返回可用标记。
// 索引缺失、裁剪边界影响本页或补拉次数耗尽时，由调用方改用其他读路径。
func (f *FeedService) readFeedCandidates(ctx context.Context, authors map[uint]struct{}, sources []feedSource, before string, count int, since int64) ([]*video.Video, bool, error) {
	ranges := make([]rediscache.FeedRange, len(sources))
	pending := make([]int, len(sources))
	for i, source := range sources {
		ranges[i] = rediscache.FeedRange{Key: source.key, Before: before}
		pending[i] = i
	}
	batchSize := initialSourceRead
	minMember, _ := feedindex.FollowingMember(since, 1)
	buffers := make([][]string, len(sources))
	for round := 0; ; round++ {
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		batches, err := f.rediscache.ReadFeedRanges(cacheCtx, ranges, batchSize)
		cancel()
		if err != nil {
			return nil, false, nil
		}
		var missing []any
		unready := false
		for i, batch := range batches {
			j := pending[i]
			source := &sources[j]
			if !batch.Ready {
				unready = true
				if source.author != 0 {
					missing = append(missing, source.author)
				}
				continue
			}
			source.next = ""
			source.truncated = batch.Truncated
			relevant := batch.Members
			for i, member := range relevant {
				if member < minMember {
					relevant = relevant[:i]
					break
				}
			}
			if len(buffers[j]) == 0 {
				buffers[j] = relevant
			} else {
				buffers[j] = append(buffers[j], relevant...)
			}
			if batch.More && batch.Members[len(batch.Members)-1] >= minMember {
				source.next = batch.Members[len(batch.Members)-1]
			}
		}

		if unready {
			if len(missing) > 0 {
				cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				_ = f.rediscache.QueueAuthorRepairs(cacheCtx, missing)
				cancel()
			}
			return nil, false, nil
		}

		// 先归并已经加载的候选。若某路未读成员仍可能排在本页边界之前，
		// 需先补拉该路再确定最终结果。
		page, usable, err := f.loadFeedPage(ctx, authors, buffers, count)
		if err != nil || !usable {
			return nil, usable, err
		}
		var boundary string
		if len(page) >= count {
			last := page[count-1]
			boundary, _ = feedindex.FollowingMember(last.CreateTime.UnixMilli(), last.ID)
		}
		ranges = ranges[:0]
		pending = pending[:0]
		var frontier string
		for i, source := range sources {
			// 裁掉的候选若可能进入本页，继续向下读 Redis 也找不回这些候选。
			if source.truncated >= minMember && (boundary == "" || source.truncated >= boundary) {
				return nil, false, nil
			}
			if source.next != "" && (boundary == "" || source.next > boundary) {
				frontier = max(frontier, source.next)
				pending = append(pending, i)
				ranges = append(ranges, rediscache.FeedRange{Key: source.key, Before: source.next})
			}
		}
		if len(ranges) == 0 {
			return page, true, nil
		}
		if round == maxSourceRefills {
			return nil, false, nil
		}
		proven := 0
		for _, v := range page {
			member, _ := feedindex.FollowingMember(v.CreateTime.UnixMilli(), v.ID)
			if member < frontier {
				break
			}
			proven++
		}
		batchSize = min(count, max(6, count-proven+1))
	}
}

func (f *FeedService) loadFeedPage(ctx context.Context, authors map[uint]struct{}, buffers [][]string, count int) ([]*video.Video, bool, error) {
	// 常见情况下按页大小预分配候选，过滤掉已删除、过期或已取关的视频后再扩充。
	for take := count; take <= count*4; take *= 2 {
		candidates := mergeFollowingCandidates(buffers, take)
		ids := make([]uint, len(candidates))
		for i, candidate := range candidates {
			ids[i] = candidate.ID
		}
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		deleted, ready, err := f.rediscache.CheckFeedSet(cacheCtx, feedindex.DeletedVideosKey, ids)
		cancel()
		if err != nil || !ready {
			return nil, false, nil
		}
		timestamps := make(map[uint]int64, len(ids))
		ids = ids[:0]
		for i, candidate := range candidates {
			if !deleted[i] {
				ids = append(ids, candidate.ID)
				timestamps[candidate.ID] = candidate.Time.UnixMilli()
			}
		}
		videos, err := f.GetVideoByIDs(ctx, ids)
		if err != nil {
			return nil, false, err
		}
		page := videos[:0]
		for _, v := range videos {
			if _, follows := authors[v.AuthorID]; follows && timestamps[v.ID] == v.CreateTime.UnixMilli() {
				page = append(page, v)
			}
		}
		if len(page) >= count {
			return page[:count], true, nil
		}
		if len(candidates) < take {
			return page, true, nil
		}
	}
	return nil, false, nil
}
