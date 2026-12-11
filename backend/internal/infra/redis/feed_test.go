package redis

import (
	"context"
	"testing"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/feedindex"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestFeedIndexRetainsTrimBoundaryAfterDeleteAndReactivation(t *testing.T) {
	server := miniredis.RunT(t)
	cache := NewClient(goredis.NewClient(&goredis.Options{Addr: server.Addr()}), "")
	t.Cleanup(func() { _ = cache.Close() })
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	server.SetTime(now)
	since, first, err := cache.ActivateFeed(ctx, 11)
	if err != nil || !first {
		t.Fatalf("activate: %d %v %v", since, first, err)
	}
	again, first, err := cache.ActivateFeed(ctx, 11)
	if err != nil || first || again != since {
		t.Fatalf("refresh: %d %v %v", again, first, err)
	}
	var videos []IndexedVideo
	for id := uint(1); id <= 5; id++ {
		member, _ := feedindex.FollowingMember(since, id)
		videos = append(videos, IndexedVideo{ID: id, Member: member})
		if err := cache.PushFeedInboxes(ctx, []uint{11, 12}, 3, videos[len(videos)-1], since); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := cache.WriteAuthorTimeline(ctx, 20, 3, true, videos); !ok || err != nil {
		t.Fatalf("write timeline: %v %v", ok, err)
	}
	if err := cache.DeleteFeedVideo(ctx, 20, 3, videos[2].Member); err != nil {
		t.Fatal(err)
	}
	server.FastForward(24 * time.Hour)
	server.SetTime(now.Add(24 * time.Hour))
	if next, first, err := cache.ActivateFeed(ctx, 11); err != nil || !first || next <= since {
		t.Fatalf("reactivate: %d %v %v", next, first, err)
	}
	sources, err := cache.ReadFeedRanges(ctx, []FeedRange{
		{Key: cache.Key(feedindex.AuthorTimelineKey, 20)},
		{Key: cache.Key(feedindex.InboxKey, 11)},
		{Key: cache.Key(feedindex.InboxKey, 12)},
	}, 6)
	if err != nil {
		t.Fatal(err)
	}
	for i, count := range []int{2, 3} {
		source := sources[i]
		if !source.Ready || len(source.Members) != count || source.Truncated != videos[1].Member {
			t.Fatalf("source %d: %+v", i, source)
		}
	}
	if sources[2].Ready {
		t.Fatal("inactive user received an inbox")
	}
}
