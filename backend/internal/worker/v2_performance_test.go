package worker_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/feed"
	"feedsystem_video_go/internal/feedindex"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
	"feedsystem_video_go/internal/worker"

	goredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm/logger"
)

type sqlCounter struct {
	logger.Interface
	queries atomic.Uint64
}

func (p *sqlCounter) Trace(context.Context, time.Time, func() (string, int64), error) {
	p.queries.Add(1)
}

type feedCandidateCounter struct {
	candidates uint64
}

func (*feedCandidateCounter) DialHook(next goredis.DialHook) goredis.DialHook          { return next }
func (*feedCandidateCounter) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook { return next }
func (c *feedCandidateCounter) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, commands []goredis.Cmder) error {
		if err := next(ctx, commands); err != nil {
			return err
		}
		for _, cmd := range commands {
			if cmd.Name() == "zrevrangebylex" {
				members := cmd.(*goredis.StringSliceCmd).Val()
				if len(members) > 0 && strings.HasPrefix(members[len(members)-1], feedindex.Ready) {
					members = members[:len(members)-1]
				}
				c.candidates += uint64(len(members))
			}
		}
		return nil
	}
}

func redisCalls(ctx context.Context, raw *goredis.Client, command string) uint64 {
	info := raw.Info(ctx, "commandstats").Val()
	_, tail, ok := strings.Cut(info, "cmdstat_"+command+":calls=")
	if !ok {
		return 0
	}
	value, _, _ := strings.Cut(tail, ",")
	n, _ := strconv.ParseUint(value, 10, 64)
	return n
}

func redisOutput(ctx context.Context, raw *goredis.Client) uint64 {
	info := raw.Info(ctx, "stats").Val()
	_, tail, _ := strings.Cut(info, "total_net_output_bytes:")
	value, _, _ := strings.Cut(tail, "\r\n")
	n, _ := strconv.ParseUint(value, 10, 64)
	return n
}

func TestV2FeedPerformance(t *testing.T) {
	if os.Getenv("GOFEED_V2_PERF") != "1" {
		t.Skip("set GOFEED_V2_PERF=1 for the isolated performance dataset")
	}
	conn, raw, cache := v2Lab(t)
	ctx := context.Background()
	p := &sqlCounter{Interface: logger.Default.LogMode(logger.Silent)}
	conn.Logger = p
	anchor := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	stamp := uint(time.Now().UnixMicro())
	const writers, perAuthor, limit = 10_000, 12, 10
	scales := []int{50, 500, 5_000, writers}
	viewers := make(map[int]uint, len(scales))
	for i, scale := range scales {
		viewers[scale] = stamp + uint(i+1)
	}
	v1, v2 := feed.NewFeedService(feed.NewFeedRepository(conn), video.NewLikeRepository(conn), social.NewSocialRepository(conn), cache),
		feed.NewFeedService(feed.NewFeedRepository(conn), video.NewLikeRepository(conn), social.NewSocialRepository(conn), cache)
	v2.EnableFollowingV2()

	modes := []video.DistributionMode{video.DistributionPush, video.DistributionPull}
	var rows []video.Video
	var follows []social.Social
	var pull []any
	for i := range writers {
		author := stamp + uint(100+i)
		mode := &modes[0]
		if i%10 < 3 {
			mode = &modes[1]
			pull = append(pull, author)
		}
		for _, scale := range scales {
			if i < scale {
				follows = append(follows, social.Social{FollowerID: viewers[scale], VloggerID: author})
			}
		}
		for j := range perAuthor {
			id := stamp + uint(100_000+j*writers+i)
			// Staggered authors, identical fixed seed ordering across variants.
			at := anchor.Add(time.Duration(j*writers+i) * time.Millisecond)
			rows = append(rows, video.Video{ID: id, AuthorID: author, Title: "fixture", PlayURL: "/v", CoverURL: "/c",
				CreateTime: at, DistributionMode: mode})
		}
	}
	if err := conn.CreateInBatches(&rows, 500).Error; err != nil {
		t.Fatal(err)
	}
	if err := conn.CreateInBatches(&follows, 500).Error; err != nil {
		t.Fatal(err)
	}
	if err := cache.MarkFeedSetsReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cache.SetMembers(ctx, feedindex.PullRequiredKey, pull...); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < writers; start += 250 {
		_, err := raw.Pipelined(ctx, func(pipe goredis.Pipeliner) error {
			for i := start; i < start+250; i++ {
				authorRows := rows[i*perAuthor : (i+1)*perAuthor]
				values := make([]goredis.Z, 1, perAuthor+1)
				values[0].Member = feedindex.Ready
				for _, row := range authorRows {
					member, _ := feedindex.FollowingMember(row.CreateTime.UnixMilli(), row.ID)
					values = append(values, goredis.Z{Member: member})
				}
				pipe.ZAdd(ctx, cache.Key(feedindex.AuthorTimelineKey, authorRows[0].AuthorID), values...)
				if *authorRows[0].DistributionMode == video.DistributionPull {
					pipe.ZAdd(ctx, cache.Key("feed:author_outbox:%d", authorRows[0].AuthorID), values[1:]...)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	volume := &feedCandidateCounter{}
	raw.AddHook(volume)
	const samples = 40
	cursor := &feed.TimeCursor{Time: anchor.Add(time.Hour), ID: stamp}
	for _, scale := range scales {
		user := viewers[scale]
		entries := make([]goredis.Z, 0, scale*perAuthor)
		for _, row := range rows[:scale*perAuthor] {
			if *row.DistributionMode == video.DistributionPush {
				member, _ := feedindex.FollowingMember(row.CreateTime.UnixMilli(), row.ID)
				entries = append(entries, goredis.Z{Member: member})
			}
		}
		slices.SortFunc(entries, func(a, b goredis.Z) int { return strings.Compare(b.Member.(string), a.Member.(string)) })
		entries = entries[:min(1000, len(entries))]
		if err := raw.ZAdd(ctx, cache.Key("feed:inbox:%d", user), entries...).Err(); err != nil {
			t.Fatal(err)
		}
		if err := raw.ZAdd(ctx, cache.Key(feedindex.InboxKey, user), append(entries, goredis.Z{Member: feedindex.Ready})...).Err(); err != nil {
			t.Fatal(err)
		}
		oracle, err := feed.NewFeedRepository(conn).ListByFollowing(ctx, limit, user, cursor)
		if err != nil {
			t.Fatal(err)
		}
		for round := 1; round <= 3; round++ {
			for _, variant := range []string{"v1", "pure", "hybrid"} {
				service := v2
				since := anchor.Add(-time.Second)
				if variant == "v1" {
					service = v1
				} else if variant == "pure" {
					since = cursor.Time.Add(time.Second)
				}
				if err := cache.SetBytes(ctx, cache.Key(feedindex.ActiveKey, user),
					[]byte(strconv.FormatInt(since.UnixMilli(), 10)), time.Hour); err != nil {
					t.Fatal(err)
				}
				for range 3 {
					if _, err := service.ListByFollowing(ctx, limit, cursor, user); err != nil {
						t.Fatal(err)
					}
				}
				runtime.GC()
				var beforeMem, afterMem runtime.MemStats
				beforeLex := redisCalls(ctx, raw, "zrevrangebylex")
				beforeBytes := redisOutput(ctx, raw)
				beforeSQL := p.queries.Load()
				beforeCandidates := volume.candidates
				runtime.ReadMemStats(&beforeMem)
				times := make([]time.Duration, 0, samples)
				for range samples {
					start := time.Now()
					page, err := service.ListByFollowing(ctx, limit, cursor, user)
					times = append(times, time.Since(start))
					if err != nil || len(page.VideoList) != len(oracle) {
						t.Fatalf("%s/%d: bad page length or error: %d %v", variant, scale, len(page.VideoList), err)
					}
					for i, row := range page.VideoList {
						if row.ID != oracle[i].ID {
							t.Fatalf("%s/%d: row %d got %d want %d", variant, scale, i, row.ID, oracle[i].ID)
						}
					}
				}
				runtime.ReadMemStats(&afterMem)
				sql := p.queries.Load() - beforeSQL
				output := redisOutput(ctx, raw) - beforeBytes
				ranges := redisCalls(ctx, raw, "zrevrangebylex") - beforeLex
				slices.Sort(times)
				t.Logf("FEED,%d,%s,%d,%d,%.3f,%.3f,%.3f,%.2f,%.2f,%.0f,%.0f,%.2f",
					scale, variant, round, samples, ms(times[samples/2-1]), ms(times[samples*95/100-1]),
					ms(times[samples-1]), float64(ranges)/samples, float64(volume.candidates-beforeCandidates)/samples, float64(output)/samples,
					float64(afterMem.TotalAlloc-beforeMem.TotalAlloc)/samples, float64(sql)/samples)
			}
		}
	}
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func TestV2FanoutPerformance(t *testing.T) {
	if os.Getenv("GOFEED_V2_PERF") != "1" {
		t.Skip("set GOFEED_V2_PERF=1 for the isolated performance dataset")
	}
	conn, raw, cache := v2Lab(t)
	ctx := context.Background()
	const followers = 5_000
	base := uint(time.Now().UnixMicro())
	author := base + 1
	links := make([]social.Social, 0, followers)
	for i := range followers {
		links = append(links, social.Social{FollowerID: base + 100 + uint(i), VloggerID: author})
	}
	if err := conn.CreateInBatches(&links, 500).Error; err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultFollowingFanoutConfig()
	index := worker.NewFollowingIndex(conn, cache, cfg)
	if err := index.RepairAuthor(ctx, author); err != nil {
		t.Fatal(err)
	}
	p := &sqlCounter{Interface: logger.Default.LogMode(logger.Silent)}
	conn.Logger = p
	push, pull := video.DistributionPush, video.DistributionPull
	active := 0
	for _, ratio := range []int{10, 30, 60, 90} {
		for target := ratio * followers / 100; active < target; active++ {
			if _, _, err := cache.ActivateFeed(ctx, links[active].FollowerID); err != nil {
				t.Fatal(err)
			}
		}
		for round := 1; round <= 3; round++ {
			for n, variant := range []string{"v1-push", "v2-pull", "v2-hybrid"} {
				event := worker.VideoEvent{Type: "video_published", AuthorID: author, VideoID: base + uint(ratio*100+round*10+n),
					CreatedMS: time.Now().UnixMilli() + 2, Mode: &push}
				zadds, mgets := redisCalls(ctx, raw, "zadd"), redisCalls(ctx, raw, "mget")
				sql := p.queries.Load()
				start := time.Now()
				var err error
				wantInbox, timeline, wantScanned := active, 1, followers
				switch variant {
				case "v1-push":
					wantInbox, timeline = followers, 0
					err = worker.WriteV1FollowingCandidatesForTest(ctx, social.NewSocialRepository(conn), cache, cfg,
						rabbitmq.TimelineEvent{EventID: fmt.Sprintf("%032x", event.VideoID), VideoID: event.VideoID,
							AuthorID: author, CreateTime: event.CreatedMS, DistributionMode: string(push)})
				case "v2-pull":
					event.Mode = &pull
					wantInbox, wantScanned = 0, 0
					err = index.Apply(ctx, event)
				case "v2-hybrid":
					err = index.Apply(ctx, event)
				}
				latency := time.Since(start)
				if err != nil {
					t.Fatal(err)
				}
				queries := p.queries.Load() - sql
				writes := int(redisCalls(ctx, raw, "zadd") - zadds)
				checks := redisCalls(ctx, raw, "mget") - mgets
				if writes != wantInbox+timeline {
					t.Fatalf("%s ratio %d: wrote %d ZADDs, want %d", variant, ratio, writes, wantInbox+timeline)
				}
				t.Logf("FANOUT,%s,%d,%d,%d,%d,%d,%d,%d,%.3f", variant, ratio, round, wantScanned, writes-timeline,
					timeline, checks, queries, ms(latency))
			}
		}
	}
}
