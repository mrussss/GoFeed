package feed

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/auth"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/feedindex"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/like"
	"github.com/mrussss/GoFeed/backend/internal/middleware/jwt"
	"github.com/mrussss/GoFeed/backend/internal/social"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	resumeFeedAuthors = 100
	resumeFeedPerPage = 20
	resumeFeedVideos  = 100
)

func resumeFeedIntEnv(name string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

type resumeFeedShape struct {
	vus int
}

type resumeFeedPage struct {
	body     []byte
	expected []uint
	nextTime int64
	nextID   uint
	hasMore  bool
}

type resumeFeedCounter struct {
	logger.Interface
	queries      atomic.Uint64
	pageFallback atomic.Uint64
	entityReads  atomic.Uint64
}

func (p *resumeFeedCounter) Trace(context.Context, time.Time, func() (string, int64), error) {
	p.queries.Add(1)
}

func (p *resumeFeedCounter) noteQuery(db *gorm.DB) {
	sql := db.Statement.SQL.String()
	if strings.Contains(sql, "FROM `videos`") {
		if strings.Contains(sql, "ORDER BY") {
			p.pageFallback.Add(1)
		} else {
			p.entityReads.Add(1)
		}
	}
}

type resumeFeedRedisProbe struct {
	candidates    atomic.Uint64
	pipelineCalls atomic.Uint64
	firstPure     atomic.Uint64
	firstHybrid   atomic.Uint64
	refills       atomic.Uint64
}

func (*resumeFeedRedisProbe) DialHook(next goredis.DialHook) goredis.DialHook {
	return next
}

func (*resumeFeedRedisProbe) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return next
}

func (p *resumeFeedRedisProbe) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, commands []goredis.Cmder) error {
		p.pipelineCalls.Add(1)
		if err := next(ctx, commands); err != nil {
			return err
		}
		lex := 0
		firstRead := false
		for _, cmd := range commands {
			if cmd.Name() == "zrevrangebylex" {
				lex++
				if lex == 1 {
					args := cmd.Args()
					count, _ := args[len(args)-1].(int64)
					firstRead = count == initialSourceRead
				}
				members := cmd.(*goredis.StringSliceCmd).Val()
				if len(members) > 0 && strings.HasPrefix(members[len(members)-1], feedindex.Ready) {
					members = members[:len(members)-1]
				}
				p.candidates.Add(uint64(len(members)))
			}
		}
		switch {
		case firstRead && lex == resumeFeedAuthors:
			p.firstPure.Add(1)
		case firstRead && lex == 6:
			p.firstHybrid.Add(1)
		case lex > 0 && !firstRead:
			p.refills.Add(1)
		}
		return nil
	}
}

type resumeFeedRequestResult struct {
	duration time.Duration
	status   int
	err      error
	vu       int
	seq      int
}

func TestFeedReadComparison(t *testing.T) {
	if os.Getenv("GOFEED_RESUME_FEED") != "1" {
		t.Skip("set GOFEED_RESUME_FEED=1 for the isolated read comparison")
	}
	t.Setenv("JWT_SECRET", "resume-feed-http-only")
	ctx := context.Background()
	db := readTestMySQL(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	counter := &resumeFeedCounter{Interface: logger.Default.LogMode(logger.Silent)}
	db.Logger = counter
	if err := db.Callback().Query().After("gorm:query").Register("resume_experiment:classify_sql", counter.noteQuery); err != nil {
		t.Fatal(err)
	}

	addr := os.Getenv("GOFEED_V2_REDIS_ADDR")
	if addr == "" {
		t.Skip("set GOFEED_V2_REDIS_ADDR for an isolated Redis instance")
	}
	stamp := uint(time.Now().UnixMicro())
	raw := goredis.NewClient(&goredis.Options{
		Addr:                  addr,
		Password:              os.Getenv("GOFEED_V2_REDIS_PASSWORD"),
		DB:                    14,
		ContextTimeoutEnabled: true,
	})
	cache := rediscache.NewClient(raw, fmt.Sprintf("resume-feed-%d:", stamp))
	t.Cleanup(func() { _ = raw.Close() })
	if err := cache.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resumeFeedCleanupRedis(ctx, raw, cache.Key("")) })

	anchor := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	authors := make([]uint, resumeFeedAuthors)
	viewers := []uint{stamp + 1, stamp + 2, stamp + 3}
	pullAuthors := map[int]bool{1: true, 5: true, 9: true, 13: true, 17: true}
	for i := range authors {
		authors[i] = stamp + 10_000 + uint(i)
	}
	baseVideo := stamp*10 + 1_000_000
	rows := make([]video.Video, 0, resumeFeedAuthors*resumeFeedVideos)
	byID := make(map[uint]time.Time, resumeFeedAuthors*resumeFeedVideos)
	for i := 0; i < resumeFeedAuthors; i++ {
		mode := video.DistributionPush
		if pullAuthors[i] {
			mode = video.DistributionPull
		}
		for j := 0; j < resumeFeedVideos; j++ {
			id := baseVideo + uint(i*resumeFeedVideos+j+1)
			order := j*resumeFeedAuthors + i
			at := anchor.Add(-time.Duration(order) * time.Millisecond)
			// 同毫秒的两组视频用于检查复合游标按 ID 打破平局。
			if (i == 19 || i == 20) && j == 0 {
				at = anchor.Add(-19 * time.Millisecond)
			}
			if (i == 5 || i == 6) && j == 1 {
				at = anchor.Add(-100 * time.Millisecond)
			}
			byID[id] = at
			rows = append(rows, video.Video{
				ID: id, AuthorID: authors[i], Username: fmt.Sprintf("author-%d", i),
				Title: "resume-feed", PlayURL: "/v", CoverURL: "/c",
				CreateTime: at, DistributionMode: &mode,
			})
		}
	}
	if err := db.CreateInBatches(&rows, 500).Error; err != nil {
		t.Fatal(err)
	}
	follows := make([]social.Social, 0, len(viewers)*len(authors))
	for _, viewer := range viewers {
		for _, author := range authors {
			follows = append(follows, social.Social{FollowerID: viewer, VloggerID: author})
		}
	}
	if err := db.CreateInBatches(&follows, 500).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Where("follower_id IN ?", viewers).Delete(&social.Social{}).Error
		_ = db.Where("author_id IN ?", authors).Delete(&video.Video{}).Error
	})

	if err := seedResumeFeedIndex(ctx, raw, cache, authors, viewers, rows, pullAuthors); err != nil {
		t.Fatal(err)
	}

	probe := &resumeFeedRedisProbe{}
	raw.AddHook(probe)

	service := NewFeedService(NewFeedRepository(db), like.NewLikeRepository(db), social.NewSocialRepository(db), cache)

	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(jwt.JWTAuth(nil, cache))
	router.POST("/feed/listByFollowing", NewFeedHandler(service).ListByFollowing)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	tokens := make([]string, len(viewers))
	for i, viewer := range viewers {
		token, err := auth.GenerateToken(viewer, fmt.Sprintf("resume-%d", viewer))
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.SetBytes(ctx, cache.Key("account:%d", viewer), []byte(token), time.Hour); err != nil {
			t.Fatal(err)
		}
		tokens[i] = token
	}

	pages := resumeFeedPages(t, db, viewers[0], anchor, stamp, byID)
	writeResumeFeedOracle(t, pages, authors, viewers)
	for i, page := range pages {
		if len(page.expected) != resumeFeedPerPage || !page.hasMore {
			t.Fatalf("page %d: expected a full page with more rows, got %d/%v", i+1, len(page.expected), page.hasMore)
		}
	}
	if pages[0].nextTime != byID[pages[1].expected[0]].UnixMilli() {
		t.Fatal("expected the first page boundary to split a same-millisecond pair")
	}
	if !resumeFeedContainsAuthor(t, db, pages[0].expected, authors, pullAuthors) {
		t.Fatal("page 1 does not contain both push and pull authors")
	}

	client := &http.Client{
		Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512, MaxConnsPerHost: 0},
		Timeout:   10 * time.Second,
	}
	defer client.CloseIdleConnections()
	runResumeFeedEdges(t, db, raw, cache, client, server.URL, tokens[0], viewers[0], authors[0], anchor, pages[0], byID, counter)
	if err := seedResumeFeedIndex(ctx, raw, cache, authors, viewers, rows, pullAuthors); err != nil {
		t.Fatal(err)
	}
	shapes := []resumeFeedShape{{vus: 50}, {vus: 100}}
	for _, shape := range shapes {
		for round := 1; round <= resumeFeedIntEnv("GOFEED_RESUME_FEED_ROUNDS", 3); round++ {
			variants := []string{"pure", "hybrid"}
			if round%2 == 0 {
				variants[0], variants[1] = variants[1], variants[0]
			}
			for _, variant := range variants {
				since := anchor.Add(-time.Hour).UnixMilli()
				if variant == "pure" {
					// 所有请求游标都早于该活跃期，读取会查询全部关注作者的时间线。
					since = anchor.Add(2 * time.Hour).UnixMilli()
				}
				for _, viewer := range viewers {
					if err := cache.SetBytes(ctx, cache.Key(feedindex.ActiveKey, viewer),
						[]byte(strconv.FormatInt(since, 10)), time.Hour); err != nil {
						t.Fatal(err)
					}
				}
				service.localcache.Flush()
				if err := cache.DelByPattern(ctx, cache.Key("video:entity:*")); err != nil {
					t.Fatal(err)
				}
				resumeFeedWarm(t, client, server.URL, tokens, pages, variant, viewers)

				runtime.GC()
				var beforeMem, afterMem runtime.MemStats
				beforeLex := resumeRedisCalls(t, ctx, raw, "zrevrangebylex")
				beforeBytes := resumeRedisOutput(t, ctx, raw)
				beforeSQL := counter.queries.Load()
				beforeFallback := counter.pageFallback.Load()
				beforeEntity := counter.entityReads.Load()
				beforePure := probe.firstPure.Load()
				beforeHybrid := probe.firstHybrid.Load()
				beforeRefills := probe.refills.Load()
				beforeCandidates := probe.candidates.Load()
				beforePipelines := probe.pipelineCalls.Load()
				runtime.ReadMemStats(&beforeMem)
				start := time.Now()
				results := resumeFeedLoad(client, server.URL, tokens, pages, shape.vus, time.Duration(resumeFeedIntEnv("GOFEED_RESUME_FEED_SECONDS", 30))*time.Second)
				elapsed := time.Since(start)
				runtime.ReadMemStats(&afterMem)

				durations := make([]time.Duration, 0, len(results))
				ok, failed, badPages, status := 0, 0, 0, map[int]int{}
				var firstInvalid error
				for _, result := range results {
					status[result.status]++
					if result.err == nil && result.status == http.StatusOK {
						ok++
						durations = append(durations, result.duration)
					} else {
						failed++
						if result.status == http.StatusOK {
							badPages++
							if firstInvalid == nil {
								firstInvalid = result.err
							}
						}
					}
				}
				afterBytes := resumeRedisOutput(t, ctx, raw)
				afterLex := resumeRedisCalls(t, ctx, raw, "zrevrangebylex")
				if afterBytes < beforeBytes || afterLex < beforeLex {
					t.Fatal("Redis counters reset within the measurement window")
				}
				bytesRead := afterBytes - beforeBytes
				lex := afterLex - beforeLex
				writeResumeFeedRaw(t, variant, shape.vus, round, results)
				if badPages > 0 {
					t.Errorf("FEED_INVALID,%d,%s,%d,%d,%v", round, variant, shape.vus, badPages, firstInvalid)
					continue
				}
				if len(durations) == 0 {
					t.Fatalf("%s/%d: no successful requests: %v", variant, shape.vus, status)
				}
				slices.Sort(durations)
				requests := uint64(len(results))
				sourceReads := float64(lex) / float64(requests)
				pipelineCount := probe.pipelineCalls.Load() - beforePipelines
				candidateCount := probe.candidates.Load() - beforeCandidates
				queryCount := counter.queries.Load() - beforeSQL
				allocated := afterMem.TotalAlloc - beforeMem.TotalAlloc
				allocations := afterMem.Mallocs - beforeMem.Mallocs
				pipelines := float64(pipelineCount) / float64(requests)
				candidates := float64(candidateCount) / float64(requests)
				bytesOut := float64(bytesRead) / float64(requests)
				sql := float64(queryCount) / float64(requests)
				alloc := float64(allocated) / float64(requests)
				mallocs := float64(allocations) / float64(requests)

				pureStarts, hybridStarts := probe.firstPure.Load()-beforePure, probe.firstHybrid.Load()-beforeHybrid
				t.Logf("FEED_AUDIT,%d,%s,%d,%d,%d,%d,%d,%d,%d,%d", round, variant, shape.vus, ok, pureStarts, hybridStarts, probe.refills.Load()-beforeRefills, counter.pageFallback.Load()-beforeFallback, counter.entityReads.Load()-beforeEntity, status[http.StatusServiceUnavailable])
				if variant == "hybrid" && hybridStarts == 0 {
					t.Fatalf("hybrid read %.1f timelines per request; expected Inbox + 5 pull timelines (fallback?)", sourceReads)
				}
				if variant == "pure" && pureStarts == 0 {
					t.Fatalf("pure read %.1f timelines per request; expected all 100 followed authors", sourceReads)
				}
				t.Logf("FEED_TOTALS,%d,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d",
					round, variant, shape.vus, elapsed.Nanoseconds(), lex, pipelineCount, candidateCount, bytesRead,
					queryCount, allocated, allocations)
				t.Logf("FEED_RESULT,%d,%s,%d,%d,%d,%.2f,%.2f,%.3f,%.3f,%.3f,%.4f,%.4f,%.4f,%.4f,%.6f,%.4f,%.4f,%d,%s",
					round, variant, shape.vus, len(results), ok, float64(len(results))/elapsed.Seconds(),
					float64(ok)/elapsed.Seconds(), resumeFeedPercentile(durations, 50), resumeFeedPercentile(durations, 95),
					resumeFeedPercentile(durations, 99), sourceReads, pipelines, candidates, bytesOut, sql, alloc, mallocs,
					failed, resumeFeedStatuses(status))
			}
		}
	}
}

func seedResumeFeedIndex(ctx context.Context, raw *goredis.Client, cache *rediscache.Client, authors, viewers []uint, rows []video.Video, pull map[int]bool) error {
	if err := cache.MarkFeedSetsReady(ctx); err != nil {
		return err
	}
	pullValues := make([]any, 0, len(pull))
	for i := range pull {
		pullValues = append(pullValues, authors[i])
	}
	if err := cache.SetMembers(ctx, feedindex.PullRequiredKey, pullValues...); err != nil {
		return err
	}
	byAuthor := make(map[uint][]video.Video, len(authors))
	push := make([]video.Video, 0, len(rows))
	for _, row := range rows {
		byAuthor[row.AuthorID] = append(byAuthor[row.AuthorID], row)
		if row.DistributionMode != nil && *row.DistributionMode == video.DistributionPush {
			push = append(push, row)
		}
	}
	for _, author := range authors {
		values := make([]goredis.Z, 0, len(byAuthor[author])+1)
		values = append(values, goredis.Z{Member: feedindex.Ready})
		for _, row := range byAuthor[author] {
			member, err := feedindex.FollowingMember(row.CreateTime.UnixMilli(), row.ID)
			if err != nil {
				return err
			}
			values = append(values, goredis.Z{Member: member})
		}
		if err := raw.ZAdd(ctx, cache.Key(feedindex.AuthorTimelineKey, author), values...).Err(); err != nil {
			return err
		}
	}
	slices.SortFunc(push, func(a, b video.Video) int {
		if a.CreateTime.Equal(b.CreateTime) {
			return int(b.ID) - int(a.ID)
		}
		return b.CreateTime.Compare(a.CreateTime)
	})
	marker := feedindex.Ready
	inboxLimit := int(config.DefaultFollowingFanoutConfig().InboxMaxLen)
	if len(push) > inboxLimit {
		tail := push[inboxLimit]
		boundary, err := feedindex.FollowingMember(tail.CreateTime.UnixMilli(), tail.ID)
		if err != nil {
			return err
		}
		marker += boundary
		push = push[:inboxLimit]
	}
	for _, viewer := range viewers {
		values := make([]goredis.Z, 0, len(push)+1)
		values = append(values, goredis.Z{Member: marker})
		for _, row := range push {
			member, err := feedindex.FollowingMember(row.CreateTime.UnixMilli(), row.ID)
			if err != nil {
				return err
			}
			values = append(values, goredis.Z{Member: member})
		}
		if err := raw.ZAdd(ctx, cache.Key(feedindex.InboxKey, viewer), values...).Err(); err != nil {
			return err
		}
		rawAuthors, err := json.Marshal(authors)
		if err != nil {
			return err
		}
		if err := cache.SetBytes(ctx, cache.Key(feedindex.FollowingKey, viewer), rawAuthors, time.Hour); err != nil {
			return err
		}
	}
	return nil
}

func resumeFeedPages(t *testing.T, db *gorm.DB, viewer uint, anchor time.Time, stamp uint, byID map[uint]time.Time) []resumeFeedPage {
	t.Helper()
	ids, err := followingEvidenceOracle(db, viewer)
	if err != nil {
		t.Fatal(err)
	}
	cursor := &TimeCursor{Time: anchor.Add(time.Hour), ID: stamp}
	pages := make([]resumeFeedPage, 0, 3)
	for i := 0; i < 3; i++ {
		remaining := ids[i*resumeFeedPerPage:]
		hasMore := len(remaining) > resumeFeedPerPage
		expected := remaining[:min(len(remaining), resumeFeedPerPage)]

		request := map[string]any{
			"limit":       resumeFeedPerPage,
			"latest_time": cursor.Time.UnixMilli(),
			"id_before":   cursor.ID,
		}
		body, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		page := resumeFeedPage{body: body, expected: expected, hasMore: hasMore}
		if len(expected) > 0 {
			last := expected[len(expected)-1]
			at, ok := byID[last]
			if !ok {
				t.Fatalf("oracle returned unknown video %d", last)
			}
			page.nextTime, page.nextID = at.UnixMilli(), last
			cursor = &TimeCursor{Time: at, ID: last}
		}
		pages = append(pages, page)
	}
	return pages
}

func resumeFeedContainsAuthor(t *testing.T, db *gorm.DB, ids []uint, authors []uint, pull map[int]bool) bool {
	t.Helper()
	var rows []video.Video
	if err := db.Select("id", "author_id").Where("id IN ?", ids).Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	seen := make(map[uint]bool, len(rows))
	for _, row := range rows {
		seen[row.AuthorID] = true
	}
	hasPush, hasPull := false, false
	for i, author := range authors {
		if seen[author] {
			if pull[i] {
				hasPull = true
			} else {
				hasPush = true
			}
		}
	}
	return hasPush && hasPull
}

func resumeFeedWarm(t *testing.T, client *http.Client, base string, tokens []string, pages []resumeFeedPage, variant string, viewers []uint) {
	t.Helper()
	for i, token := range tokens {
		for range 3 {
			for _, page := range pages {
				status, _, err := resumeFeedDo(client, base, token, page)
				if err != nil || status != http.StatusOK {
					t.Fatalf("%s warm viewer %d: status=%d err=%v", variant, viewers[i], status, err)
				}
			}
		}
	}
}

func resumeFeedDo(client *http.Client, base, token string, page resumeFeedPage) (int, time.Duration, error) {
	req, err := http.NewRequest(http.MethodPost, base+"/feed/listByFollowing", bytes.NewReader(page.body))
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, time.Since(start), err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	duration := time.Since(start)
	if err != nil || resp.StatusCode != http.StatusOK {
		return resp.StatusCode, duration, err
	}
	var got ListByFollowingResponse
	if err := json.Unmarshal(body, &got); err != nil {
		return resp.StatusCode, duration, err
	}
	if err := resumeFeedValidate(got, page); err != nil {
		return resp.StatusCode, duration, err
	}
	return resp.StatusCode, duration, nil
}

func resumeFeedValidate(got ListByFollowingResponse, want resumeFeedPage) error {
	if len(got.VideoList) != len(want.expected) {
		return fmt.Errorf("page length %d, want %d", len(got.VideoList), len(want.expected))
	}
	for i, item := range got.VideoList {
		if item.ID != want.expected[i] {
			return fmt.Errorf("row %d id=%d, want %d (got=%v want=%v)", i, item.ID, want.expected[i], resumeFeedIDs(got.VideoList), want.expected)
		}
	}
	if got.HasMore != want.hasMore {
		return fmt.Errorf("has_more=%v, want %v", got.HasMore, want.hasMore)
	}
	if len(want.expected) > 0 && (got.NextTime != want.nextTime || got.NextIDBefore != want.nextID) {
		return fmt.Errorf("next cursor (%d,%d), want (%d,%d)", got.NextTime, got.NextIDBefore, want.nextTime, want.nextID)
	}
	return nil
}

func resumeFeedLoad(client *http.Client, base string, tokens []string, pages []resumeFeedPage, vus int, duration time.Duration) []resumeFeedRequestResult {
	deadline := time.Now().Add(duration)
	results := make([]resumeFeedRequestResult, 0, vus*1024)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for v := 0; v < vus; v++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			i := v
			local := make([]resumeFeedRequestResult, 0, 1024)
			for time.Now().Before(deadline) {
				viewer := i % len(tokens)
				page := pages[i%len(pages)]
				status, elapsed, err := resumeFeedDo(client, base, tokens[viewer], page)
				local = append(local, resumeFeedRequestResult{duration: elapsed, status: status, err: err, vu: v, seq: i})
				i++
			}
			mu.Lock()
			results = append(results, local...)
			mu.Unlock()
		}(v)
	}
	wg.Wait()
	return results
}

func resumeFeedIDs(items []FeedVideoItem) []uint {
	ids := make([]uint, len(items))
	for i, item := range items {
		ids[i] = item.ID
	}
	return ids
}

func resumeFeedPercentile(sorted []time.Duration, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := (p*len(sorted) + 99) / 100
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return float64(sorted[idx-1]) / float64(time.Millisecond)
}

func resumeFeedStatuses(status map[int]int) string {
	keys := make([]int, 0, len(status))
	for key := range status {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%d:%d", key, status[key]))
	}
	return strings.Join(parts, "|")
}

func resumeRedisCalls(t *testing.T, ctx context.Context, raw *goredis.Client, command string) uint64 {
	t.Helper()
	info, err := raw.Info(ctx, "commandstats").Result()
	if err != nil {
		t.Fatal(err)
	}
	_, tail, ok := strings.Cut(info, "cmdstat_"+command+":calls=")
	if !ok {
		t.Fatalf("Redis command counter missing for %s", command)
	}
	value, _, _ := strings.Cut(tail, ",")
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func resumeRedisOutput(t *testing.T, ctx context.Context, raw *goredis.Client) uint64 {
	t.Helper()
	info, err := raw.Info(ctx, "stats").Result()
	if err != nil {
		t.Fatal(err)
	}
	_, tail, ok := strings.Cut(info, "total_net_output_bytes:")
	if !ok {
		t.Fatal("Redis total_net_output_bytes counter missing")
	}
	value, _, _ := strings.Cut(tail, "\r\n")
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func resumeFeedCleanupRedis(ctx context.Context, raw *goredis.Client, prefix string) {
	iter := raw.Scan(ctx, 0, prefix+"*", 1000).Iterator()
	for iter.Next(ctx) {
		_ = raw.Unlink(ctx, iter.Val()).Err()
	}
}

func writeResumeFeedRaw(t *testing.T, variant string, vus, round int, results []resumeFeedRequestResult) {
	dir := os.Getenv("GOFEED_RESUME_RAW")
	if dir == "" {
		return
	}
	file, err := os.Create(filepath.Join(dir, fmt.Sprintf("%dvu-%s-%d.requests.csv.gz", vus, variant, round)))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	zip := gzip.NewWriter(file)
	buffer := bufio.NewWriter(zip)
	fmt.Fprintln(buffer, "vu,sequence,viewer_slot,page_slot,http_latency_ns,status,oracle_ok")
	for _, result := range results {
		fmt.Fprintf(buffer, "%d,%d,%d,%d,%d,%d,%t\n", result.vu, result.seq, result.seq%3, result.seq%3, result.duration, result.status, result.status == http.StatusOK && result.err == nil)
	}
	if err := buffer.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
}

// 在负载窗口外检查可检测的索引故障与过期实体引用。
// 静默移除有效成员作为独立的反例。
func runResumeFeedEdges(t *testing.T, db *gorm.DB, raw *goredis.Client, cache *rediscache.Client, client *http.Client, root, token string, viewer, author uint, anchor time.Time, first resumeFeedPage, byID map[uint]time.Time, counter *resumeFeedCounter) {
	t.Helper()
	ctx := context.Background()
	active := cache.Key(feedindex.ActiveKey, viewer)
	setActive := func(at time.Time) {
		t.Helper()
		if err := cache.SetBytes(ctx, active, []byte(strconv.FormatInt(at.UnixMilli(), 10)), time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	check := func(name string, page resumeFeedPage, requireFallback bool) {
		t.Helper()
		before := counter.pageFallback.Load()
		status, _, err := resumeFeedDo(client, root, token, page)
		fallback := counter.pageFallback.Load() - before
		if err != nil || status != http.StatusOK || (requireFallback && fallback == 0) {
			t.Fatalf("FEED_EDGE,%s,status=%d,page_fallback=%d,err=%v", name, status, fallback, err)
		}
		t.Logf("FEED_EDGE,%s,oracle=ok,page_fallback=%d", name, fallback)
	}
	setActive(anchor.Add(-time.Hour))
	check("warm-hybrid", first, false)
	setActive(anchor.Add(2 * time.Hour))
	check("warm-pure", first, false)
	ids, err := followingEvidenceOracle(db, viewer)
	if err != nil {
		t.Fatal(err)
	}
	tail := resumeFeedOracleTail(t, ids, byID)
	check("pure-tail-has-more-false", tail, false)

	setActive(anchor.Add(-time.Hour))
	check("hybrid-trimmed-tail-has-more-false", tail, false)
	inbox := cache.Key(feedindex.InboxKey, viewer)
	missingID := ids[0]
	liveMember, err := feedindex.FollowingMember(byID[missingID].UnixMilli(), missingID)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.ZRem(ctx, inbox, liveMember).Err(); err != nil {
		t.Fatal(err)
	}
	status, _, err := resumeFeedDo(client, root, token, first)
	if status != http.StatusOK {
		t.Fatalf("silent removal HTTP status %d: %v", status, err)
	}
	if err != nil {
		t.Logf("FEED_EDGE,silent-live-member-loss,oracle=mismatch,%v", err)
	} else {
		t.Log("FEED_EDGE,silent-live-member-loss,oracle=ok")
	}
	if err := raw.ZAdd(ctx, inbox, goredis.Z{Member: liveMember}).Err(); err != nil {
		t.Fatal(err)
	}

	stale, err := feedindex.FollowingMember(anchor.Add(time.Second).UnixMilli(), missingID+1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.ZAdd(ctx, inbox, goredis.Z{Member: stale}).Err(); err != nil {
		t.Fatal(err)
	}
	check("stale-member-no-matching-entity", first, false)
	if err := raw.ZRem(ctx, inbox, stale).Err(); err != nil {
		t.Fatal(err)
	}

	// 模拟只剩最新候选的 Inbox。截断元数据记录裁剪时移除的最大成员。
	top, err := raw.ZRevRange(ctx, inbox, 0, 1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 {
		t.Fatal("inbox was not seeded")
	}
	member := top[1]
	if err := raw.ZRemRangeByLex(ctx, inbox, "-", "["+member).Err(); err != nil {
		t.Fatal(err)
	}
	if err := raw.ZAdd(ctx, inbox, goredis.Z{Member: feedindex.Ready + member}).Err(); err != nil {
		t.Fatal(err)
	}
	check("trimmed-inbox-falls-back-to-author-sources", first, false)
	if err := raw.Del(ctx, inbox).Err(); err != nil {
		t.Fatal(err)
	}

	setActive(anchor.Add(2 * time.Hour))
	if err := raw.Del(ctx, cache.Key(feedindex.AuthorTimelineKey, author)).Err(); err != nil {
		t.Fatal(err)
	}
	check("missing-author-timeline-falls-back-to-mysql", first, true)
}

func resumeFeedOracleTail(t *testing.T, ids []uint, byID map[uint]time.Time) resumeFeedPage {
	t.Helper()
	boundary := ids[len(ids)-5]
	expected := ids[len(ids)-4:]
	last := ids[len(ids)-1]
	body, err := json.Marshal(map[string]any{
		"limit": resumeFeedPerPage, "latest_time": byID[boundary].UnixMilli(), "id_before": boundary,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resumeFeedPage{body: body, expected: expected, nextTime: byID[last].UnixMilli(), nextID: last}
}

func writeResumeFeedOracle(t *testing.T, pages []resumeFeedPage, authors, viewers []uint) {
	t.Helper()
	dir := os.Getenv("GOFEED_RESUME_RAW")
	if dir == "" {
		return
	}
	type expectedPage struct {
		Request  json.RawMessage `json:"request"`
		IDs      []uint          `json:"expected_ids"`
		NextTime int64           `json:"next_time"`
		NextID   uint            `json:"next_id_before"`
		HasMore  bool            `json:"has_more"`
	}
	expected := make([]expectedPage, len(pages))
	for i, page := range pages {
		expected[i] = expectedPage{page.body, page.expected, page.nextTime, page.nextID, page.hasMore}
	}
	payload, err := json.MarshalIndent(map[string]any{
		"authors": authors, "viewers": viewers, "pages": expected,
		"order": "create_time DESC, id DESC",
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "oracle-pages.json"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
}
func followingEvidenceOracle(db *gorm.DB, viewer uint) ([]uint, error) {
	var ids []uint
	err := db.Raw(`SELECT v.id FROM videos AS v
		WHERE EXISTS (
			SELECT 1 FROM socials AS s WHERE s.follower_id = ? AND s.vlogger_id = v.author_id
		) ORDER BY v.create_time DESC, v.id DESC`, viewer).Scan(&ids).Error
	if err != nil {
		return nil, fmt.Errorf("Following SQL oracle: %w", err)
	}
	return ids, nil
}
