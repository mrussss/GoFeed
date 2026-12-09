package feed

import (
	"context"
	"encoding/json"
	"time"

	"feedsystem_video_go/internal/feedindex"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
)

const (
	initialSourceRead = 3
	maxSourceRefills  = 3
)

func (f *FeedService) EnableFollowingV2() { f.followingV2 = true }

func (f *FeedService) followingRedisFirst(ctx context.Context, count int, cursor *TimeCursor, viewer uint) ([]*video.Video, error) {
	cache := f.rediscache
	var before string
	if cursor != nil {
		var err error
		before, err = FollowingMember(cursor.Time.UnixMilli(), cursor.ID)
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
			page, usable, err := f.readFeedV2(ctx, all, sources, before, count, since)
			if err != nil || (usable && len(page) == count) {
				return page, err
			}
		}
	} else {
		cancel()
	}

	sources := make([]feedSource, len(authors))
	for i, author := range authors {
		sources[i] = feedSource{key: cache.Key(feedindex.AuthorTimelineKey, author), author: author}
	}
	page, usable, err := f.readFeedV2(ctx, all, sources, before, count, 0)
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

func (f *FeedService) readFeedV2(ctx context.Context, authors map[uint]struct{}, sources []feedSource, before string, count int, since int64) ([]*video.Video, bool, error) {
	ranges := make([]rediscache.FeedRange, len(sources))
	pending := make([]int, len(sources))
	for i, source := range sources {
		ranges[i] = rediscache.FeedRange{Key: source.key, Before: before}
		pending[i] = i
	}
	batchSize := initialSourceRead
	minMember, _ := FollowingMember(since, 1)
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

		// Merge the loaded prefix. A source whose tail can outrank the page
		// boundary must be refilled before this tentative page can be returned.
		page, usable, err := f.loadFeedV2Page(ctx, authors, buffers, count)
		if err != nil || !usable {
			return nil, usable, err
		}
		var boundary string
		if len(page) >= count {
			last := page[count-1]
			boundary, _ = FollowingMember(last.CreateTime.UnixMilli(), last.ID)
		}
		ranges = ranges[:0]
		pending = pending[:0]
		var frontier string
		for i, source := range sources {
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
			member, _ := FollowingMember(v.CreateTime.UnixMilli(), v.ID)
			if member < frontier {
				break
			}
			proven++
		}
		batchSize = min(count, max(6, count-proven+1))
	}
}

func (f *FeedService) loadFeedV2Page(ctx context.Context, authors map[uint]struct{}, buffers [][]string, count int) ([]*video.Video, bool, error) {
	// Keep the ordinary page allocation proportional to the page size. Expand
	// the tentative prefix when deleted, stale, or unfollowed rows are filtered.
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
