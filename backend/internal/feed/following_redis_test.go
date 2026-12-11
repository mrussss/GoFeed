package feed

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/video"
)

func TestFollowingRefillPrecedesLowerCandidates(t *testing.T) {
	cache, _ := readTestRedis(t)
	f := NewFeedService(nil, nil, nil, cache)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	if err := cache.MarkFeedSetsReady(ctx); err != nil {
		t.Fatal(err)
	}
	authors := map[uint]struct{}{1: {}, 2: {}}
	sources := make([]feedSource, 0, len(authors))
	owners := []uint{1, 2}
	for _, author := range owners {
		var entries []rediscache.IndexedVideo
		for i := uint(1); i <= 32; i++ {
			id := i
			if author == 1 {
				id += 100
			}
			member, _ := feedindex.FollowingMember(at.UnixMilli(), id)
			entries = append(entries, rediscache.IndexedVideo{ID: id, Member: member})
			f.localcache.Set(f.videoEntityKey(id), video.Video{ID: id, AuthorID: author, CreateTime: at}, videoLocalTTL)
		}
		if _, err := cache.WriteAuthorTimeline(ctx, author, 500, true, entries); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, feedSource{key: cache.Key(feedindex.AuthorTimelineKey, author), author: author})
	}
	// 删除第一页最新的视频，同时保留 Redis 和 L1 中的旧数据。
	if err := cache.SetMembers(ctx, feedindex.DeletedVideosKey, 132, 131, 130, 129); err != nil {
		t.Fatal(err)
	}
	got, usable, err := f.readFeedCandidates(ctx, authors, slices.Clone(sources), "", 20, 0)
	if err != nil || !usable {
		t.Fatalf("Redis page failed: usable=%v error=%v", usable, err)
	}
	ids := make([]uint, 0, len(got))
	want := make([]uint, 0, 20)
	for i, row := range got {
		ids = append(ids, row.ID)
		want = append(want, 128-uint(i))
	}
	if len(ids) != 20 || !slices.Equal(ids, want) {
		t.Fatalf("page IDs = %v, want %v", ids, want)
	}
	before, _ := feedindex.FollowingMember(at.UnixMilli(), 109)
	next, usable, err := f.readFeedCandidates(ctx, authors, slices.Clone(sources), before, 3, 0)
	if err != nil || !usable || len(next) != 3 || next[0].ID != 108 || next[2].ID != 106 {
		t.Fatalf("strict cursor: %v, usable=%v error=%v", next, usable, err)
	}
}
