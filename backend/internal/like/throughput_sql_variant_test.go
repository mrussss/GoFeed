package like_test

import (
	"context"
	"feedsystem_video_go/internal/like"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	rediscache "feedsystem_video_go/internal/infra/redis"
	"feedsystem_video_go/internal/video"

	goredis "github.com/redis/go-redis/v9"
)

func TestLikeBatchCountSQLThroughput(t *testing.T) {
	db, _, repo := openLikeLab(t)
	var flush int
	needLikeLab(t, db.Raw("SELECT @@innodb_flush_log_at_trx_commit").Scan(&flush).Error)
	if flush != 1 {
		t.Fatalf("expected flush=1, got %d", flush)
	}
	before := func(ctx context.Context, commands []like.LikeCommand) ([]uint, error) {
		return like.ApplyLikeBatchCountsIndividuallyForLab(repo, ctx, commands)
	}
	after := repo.ApplyKafkaLikes
	for round := 1; round <= 2; round++ {
		for _, workload := range []string{"hot", "mixed"} {
			for _, batch := range []int{50, 200} {
				for _, workers := range []int{1, 4} {
					variants := []struct {
						name  string
						apply likeLabApply
					}{{"paired-original", before}, {"case-update", after}}
					if round%2 == 0 {
						slices.Reverse(variants)
					}
					for _, variant := range variants {
						runLikeSQLCase(t, db, variant.apply, workload, batch, workers, round, variant.name, 2*time.Second)
					}
				}
			}
		}
	}
}

func TestLikeBatchCountCorrectness(t *testing.T) {
	db, _, repo := openLikeLab(t)
	ctx := context.Background()
	makeCommand := func(account, id uint, request string, liked bool) like.LikeCommand {
		return like.LikeCommand{AccountID: account, LikeCommandRequest: like.LikeCommandRequest{
			RequestID: request, VideoID: id, DesiredLiked: liked,
		}}
	}
	first := []like.LikeCommand{makeCommand(1, 1, "like", true), makeCommand(1, 2, "like-other", true)}
	second := []like.LikeCommand{
		makeCommand(1, 1, "unlike", false),
		makeCommand(2, 2, "like", true),
		first[0],                         // The old request replay must be dropped before coalescing.
		makeCommand(1, 2, "like", false), // Same scoped request ID but conflicting video.
		makeCommand(1, 9999, "missing", true),
		makeCommand(2, 1, "like-other", true),
		makeCommand(4, 3, "like", true),
	}
	third := []like.LikeCommand{
		makeCommand(2, 1, "unlike-other", false),
		makeCommand(3, 1, "like", true), // Batch net delta zero for video 1.
		makeCommand(1, 2, "unlike-other", false),
		makeCommand(4, 3, "unlike", false),
	}
	type snapshot struct {
		counts   []int64
		statuses []uint8
		results  []string
		changed  [][]uint
	}
	run := func(apply likeLabApply) snapshot {
		resetLikeLab(t, db)
		var result snapshot
		for _, batch := range [][]like.LikeCommand{first, second, third, second} {
			changed, err := apply(ctx, batch)
			needLikeLab(t, err)
			result.changed = append(result.changed, changed)
		}
		needLikeLab(t, db.Model(&video.Video{}).Where("id IN ?", []uint{1, 2, 3}).Order("id").Pluck("likes_count", &result.counts).Error)
		needLikeLab(t, db.Model(&like.Like{}).Order("video_id, account_id").Pluck("status", &result.statuses).Error)
		needLikeLab(t, db.Model(&like.LikeRequestDedup{}).Order("account_id, request_id").Pluck("result", &result.results).Error)
		likeLabVerifyCounts(t, db, 10)
		return result
	}
	before := run(func(ctx context.Context, batch []like.LikeCommand) ([]uint, error) {
		return like.ApplyLikeBatchCountsIndividuallyForLab(repo, ctx, batch)
	})
	after := run(repo.ApplyKafkaLikes)
	if !reflect.DeepEqual(before, after) || !slices.Equal(after.counts, []int64{1, 1, 0}) ||
		!slices.Equal(after.changed[1], []uint{2, 3}) || !slices.Equal(after.changed[2], []uint{2, 3}) || len(after.changed[3]) != 0 ||
		!slices.Contains(after.results, "invalid_video") {
		t.Fatalf("batch candidate changed results: baseline=%+v variant=%+v", before, after)
	}
}

func TestLikeKafkaSQLFactorial(t *testing.T) {
	broker, best := os.Getenv("GOFEED_LIKE_LAB_KAFKA"), os.Getenv("GOFEED_LIKE_LAB_KAFKA_WINNER")
	if broker == "" || best == "" {
		t.Skip("set broker and the selected K1 or K2 for the combined comparison")
	}
	if best != "K1" && best != "K2" {
		t.Fatalf("expected K1 or K2 as the second scheduling arm, got %q", best)
	}
	db, _, repo := openLikeLab(t)
	raw := goredis.NewClient(&goredis.Options{Addr: os.Getenv("GOFEED_V2_REDIS_ADDR"), Password: os.Getenv("GOFEED_V2_REDIS_PASSWORD"),
		DB: 13, ContextTimeoutEnabled: true})
	defer raw.Close()
	needLikeLab(t, raw.Ping(context.Background()).Err())
	cache := rediscache.NewClient(raw, "like-throughput:")
	for round := 1; round <= 2; round++ {
		for _, workload := range []string{"mixed", "hot50"} {
			for _, mode := range []string{"K0", best} {
				arms := []struct {
					name  string
					apply likeLabApply
				}{
					{"factorial-original", func(ctx context.Context, commands []like.LikeCommand) ([]uint, error) {
						return like.ApplyLikeBatchCountsIndividuallyForLab(repo, ctx, commands)
					}},
					{"factorial-case", repo.ApplyKafkaLikes},
				}
				if round%2 == 0 {
					slices.Reverse(arms)
				}
				for _, arm := range arms {
					t.Run(fmt.Sprintf("%s/%s/%s/%d", workload, mode, arm.name, round), func(t *testing.T) {
						runLikeKafkaCase(t, db, arm.apply, cache, broker, workload, mode, arm.name, round, 3200, 10*time.Second)
					})
				}
			}
		}
	}
}
