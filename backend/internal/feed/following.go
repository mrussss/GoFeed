package feed

import (
	"container/heap"
	"context"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	"github.com/mrussss/GoFeed/backend/internal/video"
)

func (f *FeedService) ListByFollowing(ctx context.Context, limit int, cursor *TimeCursor, viewerID uint) (ListByFollowingResponse, error) {
	videos, err := f.followingRedisFirst(ctx, limit+1, cursor, viewerID)
	if err != nil {
		return ListByFollowingResponse{}, err
	}
	return f.buildTimePage(ctx, videos, limit, viewerID)
}

func (f *FeedService) followingFromMySQL(ctx context.Context, count int, viewerID uint, cursor *TimeCursor) ([]*video.Video, error) {
	return readFeedFallbackMySQL(ctx, f.reads, func(queryCtx context.Context) ([]*video.Video, error) {
		return f.repo.ListByFollowing(queryCtx, count, viewerID, cursor)
	})
}

func mergeFollowingCandidates(sources [][]string, count int) []TimeCursor {
	queue := make(followingHeap, 0, len(sources))
	for _, source := range sources {
		if len(source) != 0 {
			queue = append(queue, source)
		}
	}
	heap.Init(&queue)

	out := make([]TimeCursor, 0, count)
	seen := make(map[uint]struct{}, count)
	for queue.Len() > 0 && len(out) < count {
		head := queue[0][0]
		if len(queue[0]) == 1 {
			heap.Pop(&queue)
		} else {
			queue[0] = queue[0][1:]
			heap.Fix(&queue, 0)
		}
		at, id, err := feedindex.ParseFollowingMember(head)
		if _, duplicate := seen[id]; err == nil && !duplicate {
			seen[id] = struct{}{}
			out = append(out, TimeCursor{Time: time.UnixMilli(at).UTC(), ID: id})
		}
	}
	return out
}

type followingHeap [][]string

func (h followingHeap) Len() int           { return len(h) }
func (h followingHeap) Less(i, j int) bool { return h[i][0] > h[j][0] }
func (h followingHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *followingHeap) Push(x any)        { *h = append(*h, x.([]string)) }
func (h *followingHeap) Pop() any {
	last := len(*h) - 1
	source := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return source
}

func mergeTimeOrderedVideos(cached, history []*video.Video, count int) []*video.Video {
	merged := make([]*video.Video, 0, count)
	seen := make(map[uint]struct{}, count)
	for len(merged) < count && (len(cached) > 0 || len(history) > 0) {
		var next *video.Video
		if len(history) == 0 || (len(cached) > 0 && !timeOrderedVideoBefore(history[0], cached[0])) {
			next, cached = cached[0], cached[1:]
		} else {
			next, history = history[0], history[1:]
		}
		if _, duplicate := seen[next.ID]; !duplicate {
			seen[next.ID] = struct{}{}
			merged = append(merged, next)
		}
	}
	return merged
}

func timeOrderedVideoBefore(a, b *video.Video) bool {
	at, bt := a.CreateTime.UnixMilli(), b.CreateTime.UnixMilli()
	return at > bt || (at == bt && a.ID > b.ID)
}
