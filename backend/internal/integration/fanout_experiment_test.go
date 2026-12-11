package integration_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/feed"
	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	"github.com/mrussss/GoFeed/backend/internal/social"
	"github.com/mrussss/GoFeed/backend/internal/video"

	goredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm/logger"
)

type fanoutSQLProbe struct {
	logger.Interface
	count atomic.Int64
	nanos atomic.Int64
}

func (p *fanoutSQLProbe) Trace(_ context.Context, start time.Time, _ func() (string, int64), _ error) {
	p.count.Add(1)
	p.nanos.Add(int64(time.Since(start)))
}

type fanoutRedisProbe struct {
	calls      atomic.Int64
	scanNanos  atomic.Int64
	writeNanos atomic.Int64
}

func (*fanoutRedisProbe) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (p *fanoutRedisProbe) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		p.calls.Add(1)
		start := time.Now()
		err := next(ctx, cmd)
		if cmd.Name() == "mget" {
			p.scanNanos.Add(int64(time.Since(start)))
		}
		return err
	}
}

func (p *fanoutRedisProbe) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, commands []goredis.Cmder) error {
		p.calls.Add(1)
		start := time.Now()
		err := next(ctx, commands)
		p.writeNanos.Add(int64(time.Since(start)))
		return err
	}
}

func TestV2FanoutBatchMatrix(t *testing.T) {
	if os.Getenv("GOFEED_FANOUT_BATCH_LAB") != "1" {
		t.Skip("set GOFEED_FANOUT_BATCH_LAB=1 for the isolated fanout matrix")
	}
	conn, raw, cache := integrationLab(t)
	ctx := context.Background()
	probe := &fanoutRedisProbe{}
	raw.AddHook(probe)
	sql := &fanoutSQLProbe{Interface: logger.Default.LogMode(logger.Silent)}
	conn.Logger = sql
	base := uint(time.Now().UnixMicro())
	mode := video.DistributionPush
	batches := []int{500, 1000, 2000}
	for _, followers := range []int{5000, 12000} {
		author := base + uint(followers)
		links := make([]social.Social, 0, followers)
		for i := range followers {
			links = append(links, social.Social{FollowerID: base + uint(100_000*followers+i), VloggerID: author})
		}
		if err := conn.CreateInBatches(&links, 500).Error; err != nil {
			t.Fatal(err)
		}
		cfg := config.DefaultFollowingFanoutConfig()
		if err := feed.NewFollowingIndex(conn, cache, cfg).RepairAuthor(ctx, author); err != nil {
			t.Fatal(err)
		}
		activeOrder := rand.New(rand.NewSource(5636)).Perm(followers)
		active := 0
		for _, ratio := range []int{10, 30, 90} {
			for target := followers * ratio / 100; active < target; active++ {
				if _, _, err := cache.ActivateFeed(ctx, links[activeOrder[active]].FollowerID); err != nil {
					t.Fatal(err)
				}
			}
			for round := 0; round <= 5; round++ {
				for i := range batches {
					page := batches[(i+round)%len(batches)]
					cfg.BatchSize = page
					index := feed.NewFollowingIndex(conn, cache, cfg)
					id := base + uint(followers*1000+ratio*100+round*3+i)
					event := video.Event{Type: "video_published", VideoID: id, AuthorID: author,
						CreatedMS: time.Now().UnixMilli() + 5, Mode: &mode}

					zadd, mget := redisCalls(ctx, raw, "zadd"), redisCalls(ctx, raw, "mget")
					sqlN, queryAt := sql.count.Load(), sql.nanos.Load()
					redisN, scanAt, writeAt := probe.calls.Load(), probe.scanNanos.Load(), probe.writeNanos.Load()
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					start := time.Now()
					err := index.Apply(ctx, event)
					elapsed := time.Since(start)
					runtime.ReadMemStats(&after)
					if err != nil {
						t.Fatal(err)
					}
					queries, calls := sql.count.Load()-sqlN, probe.calls.Load()-redisN
					checks := redisCalls(ctx, raw, "mget") - mget
					if actual := int(redisCalls(ctx, raw, "zadd") - zadd); actual != active+1 {
						t.Fatalf("batch %d: wrote %d candidates, expected %d", page, actual, active+1)
					}
					if queries != int64(followers/page+1) || checks != uint64((followers+page-1)/page) {
						t.Fatalf("batch %d: unexpected SQL queries or MGETs: %d, %d", page, queries, checks)
					}
					member, _ := feedindex.FollowingMember(event.CreatedMS, event.VideoID)
					if err := raw.ZScore(ctx, cache.Key(feedindex.InboxKey, links[activeOrder[active-1]].FollowerID), member).Err(); err != nil {
						t.Fatal(fmt.Errorf("last active follower missing: %w", err))
					}
					if round > 0 {
						t.Logf("FANOUT_BATCH,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%d",
							followers, ratio, page, round, active, followers, queries, checks, calls, ms(elapsed),
							ms(time.Duration(sql.nanos.Load()-queryAt)), ms(time.Duration(probe.scanNanos.Load()-scanAt)),
							ms(time.Duration(probe.writeNanos.Load()-writeAt)), after.TotalAlloc-before.TotalAlloc)
					}
				}
			}
		}
	}
}
