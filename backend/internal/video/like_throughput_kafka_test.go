package video_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"feedsystem_video_go/internal/middleware/kafka"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"

	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gorm.io/gorm"
)

const likeConsumerBatch = 50

type likeKafkaLab struct {
	admin   *kgo.Client
	brokers []string
	topic   string
	group   string
}

func newLikeKafkaLab(t *testing.T, ctx context.Context, brokers []string) likeKafkaLab {
	t.Helper()
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	needLikeLab(t, err)
	t.Cleanup(admin.Close)
	topicName := fmt.Sprintf("lab.like-throughput.%d", time.Now().UnixNano())
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = topicName, kafka.Partitions, 1
	req.Topics = []kmsg.CreateTopicsRequestTopic{topic}
	res, err := req.RequestWith(ctx, admin)
	needLikeLab(t, err)
	needLikeLab(t, kerr.ErrorForCode(res.Topics[0].ErrorCode))
	return likeKafkaLab{admin: admin, brokers: brokers, topic: topicName, group: topicName}
}

func likeLabWait(t *testing.T, ctx context.Context, name string, ready func(context.Context) bool) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	for wait.Err() == nil {
		if ready(wait) {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", name)
}

func (lab likeKafkaLab) assignments(ctx context.Context, count int) bool {
	req := kmsg.NewPtrDescribeGroupsRequest()
	req.Groups = []string{lab.group}
	res, err := req.RequestWith(ctx, lab.admin)
	if err != nil || len(res.Groups) != 1 || res.Groups[0].State != "Stable" || len(res.Groups[0].Members) != count {
		return false
	}
	for _, member := range res.Groups[0].Members {
		var assignment kmsg.ConsumerMemberAssignment
		if assignment.ReadFrom(member.MemberAssignment) != nil || len(assignment.Topics) != 1 ||
			len(assignment.Topics[0].Partitions) != kafka.Partitions/count {
			return false
		}
	}
	return true
}

func (lab likeKafkaLab) committed(ctx context.Context) ([kafka.Partitions]int64, error) {
	var offsets [kafka.Partitions]int64
	req := kmsg.NewPtrOffsetFetchRequest()
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group = lab.group
	group.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: lab.topic, Partitions: []int32{0, 1, 2, 3}}}
	req.Groups = []kmsg.OffsetFetchRequestGroup{group}
	res, err := req.RequestWith(ctx, lab.admin)
	if err != nil {
		return offsets, err
	}
	for _, group := range res.Groups {
		if err := kerr.ErrorForCode(group.ErrorCode); err != nil {
			return offsets, err
		}
		for _, topic := range group.Topics {
			for _, part := range topic.Partitions {
				if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
					return offsets, err
				}
				offsets[part.Partition] = max(0, part.Offset)
			}
		}
	}
	return offsets, nil
}

func likeLabSum(offsets [kafka.Partitions]int64) int64 {
	var total int64
	for _, n := range offsets {
		total += n
	}
	return total
}

func (lab likeKafkaLab) producer(t *testing.T) *kgo.Client {
	t.Helper()
	p, err := kgo.NewClient(kgo.SeedBrokers(lab.brokers...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(time.Millisecond),
		kgo.RecordDeliveryTimeout(3*time.Second), kgo.MaxBufferedRecords(4096))
	needLikeLab(t, err)
	t.Cleanup(p.Close)
	return p
}

func (lab likeKafkaLab) start(ctx context.Context, mode string, apply kafka.Handler) func() {
	consumerCtx, cancel := context.WithCancel(ctx)
	size, clients := likeConsumerBatch, 1
	if mode == "K1" {
		size *= kafka.Partitions
	} else if mode == "K2" {
		clients = kafka.Partitions
	}
	var group sync.WaitGroup
	for range clients {
		group.Add(1)
		go func() {
			defer group.Done()
			kafka.Consume(consumerCtx, lab.brokers, lab.topic, lab.group, size, 20*time.Millisecond,
				func(ctx context.Context, rs []*kgo.Record) error {
					// K1 grows the cross-partition poll only. All arms retain
					// at most 50 commands in each MySQL transaction.
					for len(rs) > 0 {
						n := min(len(rs), likeConsumerBatch)
						if err := apply(ctx, rs[:n]); err != nil {
							return err
						}
						rs = rs[n:]
					}
					return nil
				})
		}()
	}
	return func() { cancel(); group.Wait() }
}

func likeKafkaCommands(workload string, n int) []video.LikeCommand {
	rng := rand.New(rand.NewSource(888))
	inputs := make([]video.LikeCommand, n)
	for i := range inputs {
		id := uint(rng.Intn(likeLabVideos) + 1)
		if workload == "hot50" && rng.Intn(100) < 50 {
			id = 1
		}
		inputs[i] = video.LikeCommand{
			AccountID:          uint(i + 1),
			LikeCommandRequest: video.LikeCommandRequest{RequestID: strconv.Itoa(i), VideoID: id, DesiredLiked: rng.Intn(4) != 0},
		}
		if i%20 == 1 || i%20 == 2 {
			previous := inputs[i-1]
			inputs[i].AccountID = previous.AccountID
			inputs[i].VideoID = previous.VideoID
			inputs[i].DesiredLiked = !previous.DesiredLiked
		}
	}
	return inputs
}

func likeLabRecord(topic string, command video.LikeCommand) *kgo.Record {
	key := kafka.VideoKey(command.VideoID)
	body, _ := json.Marshal(command)
	return &kgo.Record{Topic: topic, Key: key, Partition: kafka.Partition(key), Value: body, Timestamp: time.Now()}
}

type likeAppliedBatch struct {
	at, sqlStart time.Time
	applied      int
	partition    int32
}

type likeKafkaMetrics struct {
	mu      sync.Mutex
	next    [kafka.Partitions]int64
	batches []likeAppliedBatch
	delays  []time.Duration
}

func (m *likeKafkaMetrics) record(at, started time.Time, records []*kgo.Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var fresh int
	for _, row := range records {
		if row.Offset >= m.next[row.Partition] {
			m.next[row.Partition] = row.Offset + 1
			m.delays = append(m.delays, at.Sub(row.Timestamp))
			fresh++
		}
	}
	m.batches = append(m.batches, likeAppliedBatch{at: at, sqlStart: started, applied: fresh, partition: records[0].Partition})
}

func applyLikeKafkaLab(ctx context.Context, records []*kgo.Record, apply likeLabApply, cache *rediscache.Client, metrics *likeKafkaMetrics) error {
	cmds := make([]video.LikeCommand, len(records))
	for i, row := range records {
		if err := json.Unmarshal(row.Value, &cmds[i]); err != nil {
			return err
		}
		if kafka.Partition(kafka.VideoKey(cmds[i].VideoID)) != row.Partition {
			return fmt.Errorf("unexpected route")
		}
	}
	started := time.Now()
	changed, err := apply(ctx, cmds)
	if err != nil {
		return err
	}
	metrics.record(time.Now(), started, records)
	if cache != nil && len(changed) > 0 {
		keys := make([]string, 0, 2*len(changed))
		for _, id := range changed {
			keys = append(keys, cache.Key("video:detail:id=%d", id), cache.Key("video:entity:%d", id))
		}
		delCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		deleteStarted := time.Now()
		_ = cache.Del(delCtx, keys...)
		if probe, _ := ctx.Value(likeLabProbeKey{}).(*likeLabProbe); probe != nil {
			probe.add("redis_del", deleteStarted)
		}
		cancel()
	}
	return nil
}

func likeKafkaReconcile(t *testing.T, db *gorm.DB, inputs []video.LikeCommand) {
	t.Helper()
	likeLabVerifyCounts(t, db, len(inputs))
	var receipts []video.LikeRequestDedup
	needLikeLab(t, db.Find(&receipts).Error)
	expected := make(map[string]video.LikeCommand, len(inputs))
	for _, cmd := range inputs {
		expected[cmd.RequestID] = cmd
	}
	for _, got := range receipts {
		want, ok := expected[got.RequestID]
		if !ok {
			t.Fatalf("unexpected receipt %q", got.RequestID)
		}
		if got.AccountID != want.AccountID || got.VideoID != want.VideoID || got.DesiredLiked != want.DesiredLiked || got.Result != "applied" {
			t.Fatalf("receipt %q mismatches its request", got.RequestID)
		}
	}
	type rel struct{ video, account uint }
	want := make(map[rel]bool)
	for _, cmd := range inputs {
		want[rel{cmd.VideoID, cmd.AccountID}] = cmd.DesiredLiked
	}
	var rows []video.Like
	needLikeLab(t, db.Find(&rows).Error)
	if len(want) != len(rows) {
		t.Fatalf("relations = %d, want %d", len(rows), len(want))
	}
	for _, row := range rows {
		liked, ok := want[rel{row.VideoID, row.AccountID}]
		if !ok || (row.Status == 1) != liked {
			t.Fatalf("relation state mismatch for video %d account %d", row.VideoID, row.AccountID)
		}
	}
}

func TestLikeKafkaSchedulingThroughput(t *testing.T) {
	broker := os.Getenv("GOFEED_LIKE_LAB_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_LIKE_LAB_KAFKA for the isolated scheduling benchmark")
	}
	db, _, repo := openLikeLab(t)
	raw := goredis.NewClient(&goredis.Options{Addr: os.Getenv("GOFEED_V2_REDIS_ADDR"), Password: os.Getenv("GOFEED_V2_REDIS_PASSWORD"),
		DB: 13, ContextTimeoutEnabled: true})
	defer raw.Close()
	needLikeLab(t, raw.Ping(context.Background()).Err())
	cache := rediscache.NewClient(raw, "like-throughput:")
	for round := 1; round <= 2; round++ {
		modes := []string{"K0", "K1", "K2"}
		if round == 2 {
			slices.Reverse(modes)
		}
		for _, workload := range []string{"mixed", "hot50"} {
			for _, mode := range modes {
				t.Run(fmt.Sprintf("%s/%s/%d", workload, mode, round), func(t *testing.T) {
					runLikeKafkaCase(t, db, func(ctx context.Context, commands []video.LikeCommand) ([]uint, error) {
						return video.ApplyLikeBatchCountsIndividuallyForLab(repo, ctx, commands)
					}, cache, broker, workload, mode, "baseline", round, 2400, 12*time.Second)
				})
			}
		}
	}
}

func runLikeKafkaCase(t *testing.T, db *gorm.DB, apply likeLabApply, cache *rediscache.Client, broker, workload, mode, variant string,
	round, rate int, window time.Duration) {
	t.Helper()
	resetLikeLab(t, db)
	ctx, cancel := context.WithTimeout(context.Background(), window+80*time.Second)
	defer cancel()
	lab := newLikeKafkaLab(t, ctx, []string{broker})
	producer := lab.producer(t)
	probe := newLikeLabProbe()
	ctx = context.WithValue(ctx, likeLabProbeKey{}, probe)
	metrics := &likeKafkaMetrics{}
	stop := lab.start(ctx, mode, func(ctx context.Context, records []*kgo.Record) error {
		return applyLikeKafkaLab(ctx, records, apply, cache, metrics)
	})
	defer stop()
	members := 1
	if mode == "K2" {
		members = kafka.Partitions
	}
	likeLabWait(t, ctx, "balanced Kafka group", func(ctx context.Context) bool { return lab.assignments(ctx, members) })

	start := time.Now()
	cutoff := start.Add(window)
	count := int(window.Seconds()) * rate
	inputs := likeKafkaCommands(workload, count)
	before := readLikeLabLocks(t, db)
	type ack struct{ err error }
	acks := make(chan ack, count)
	type lagSample struct {
		at        time.Time
		committed int64
		sent      int64
	}
	var lagSamples []lagSample
	var sentAcks int64
	var ackMu sync.Mutex
	stopLag, lagDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(lagDone)
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				sample, c := context.WithTimeout(ctx, 200*time.Millisecond)
				offsets, err := lab.committed(sample)
				c()
				if err == nil {
					ackMu.Lock()
					lagSamples = append(lagSamples, lagSample{time.Now(), likeLabSum(offsets), sentAcks})
					ackMu.Unlock()
				}
			case <-stopLag:
				return
			}
		}
	}()
	defer func() { close(stopLag); <-lagDone }()
	start = time.Now()
	cutoff = start.Add(window)
	for i, command := range inputs {
		if perTick := rate / 100; i%perTick == 0 {
			time.Sleep(time.Until(start.Add(time.Duration(1+i/perTick) * 10 * time.Millisecond)))
		}
		producer.Produce(ctx, likeLabRecord(lab.topic, command), func(_ *kgo.Record, err error) {
			if err == nil {
				ackMu.Lock()
				sentAcks++
				ackMu.Unlock()
			}
			acks <- ack{err}
		})
	}
	for range inputs {
		needLikeLab(t, (<-acks).err)
	}
	acceptedAt := time.Now()
	likeLabWait(t, ctx, "Kafka committed offsets", func(ctx context.Context) bool {
		offsets, err := lab.committed(ctx)
		return err == nil && likeLabSum(offsets) == int64(count)
	})
	drained := time.Now()
	stop()
	after := readLikeLabLocks(t, db)
	likeKafkaReconcile(t, db, inputs)

	ackMu.Lock()
	var peakLag, endLag int64
	for _, sample := range lagSamples {
		lag := max(sample.sent-sample.committed, 0)
		peakLag = max(peakLag, lag)
		if sample.at.Before(cutoff) {
			endLag = lag
		}
	}
	ackMu.Unlock()

	var whole, secondHalf int
	var tx []time.Duration
	for _, batch := range metrics.batches {
		tx = append(tx, batch.at.Sub(batch.sqlStart))
		if !batch.at.After(cutoff) {
			whole += batch.applied
			if !batch.at.Before(start.Add(window / 2)) {
				secondHalf += batch.applied
			}
		}
	}
	t.Logf("KAFKACASE,%s,%s,%d,%s,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d",
		variant, mode, round, workload, rate, int(window.Seconds()), count, float64(count)/acceptedAt.Sub(start).Seconds(),
		float64(whole)/window.Seconds(), float64(secondHalf)/(window.Seconds()/2), float64(count)/drained.Sub(start).Seconds(),
		peakLag, endLag, drained.Sub(acceptedAt).Seconds(), float64(count)/float64(len(metrics.batches)),
		likeLabPercentile(metrics.delays, .95), likeLabPercentile(metrics.delays, .99), likeLabPercentile(tx, .95),
		after.waits-before.waits, after.millis-before.millis)
}

func TestLikeK2IndependentProgressAndReplay(t *testing.T) {
	broker := os.Getenv("GOFEED_LIKE_LAB_KAFKA")
	if broker == "" {
		t.Skip("set GOFEED_LIKE_LAB_KAFKA for the isolated scheduling integration test")
	}
	db, _, repo := openLikeLab(t)
	resetLikeLab(t, db)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lab := newLikeKafkaLab(t, ctx, []string{broker})
	producer := lab.producer(t)
	metrics := &likeKafkaMetrics{}
	sqlDone := make(chan struct{})
	release := make(chan struct{})
	var injected sync.Once
	stop := lab.start(ctx, "K2", func(ctx context.Context, rs []*kgo.Record) error {
		if err := applyLikeKafkaLab(ctx, rs, repo.ApplyKafkaLikes, nil, metrics); err != nil {
			return err
		}
		var fault bool
		if rs[0].Partition == 0 {
			injected.Do(func() {
				fault = true
				close(sqlDone)
			})
		}
		if fault {
			select {
			case <-release:
				return errors.New("injected interruption after durable MySQL commit")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	defer stop()
	likeLabWait(t, ctx, "four balanced consumers", func(ctx context.Context) bool { return lab.assignments(ctx, kafka.Partitions) })
	var inputs []video.LikeCommand
	publish := func(id uint, account uint, liked bool) {
		cmd := video.LikeCommand{AccountID: account, LikeCommandRequest: video.LikeCommandRequest{
			RequestID: strconv.Itoa(len(inputs)), VideoID: id, DesiredLiked: liked,
		}}
		inputs = append(inputs, cmd)
		needLikeLab(t, producer.ProduceSync(ctx, likeLabRecord(lab.topic, cmd)).FirstErr())
	}
	var ids [kafka.Partitions]uint
	for i := uint(1); i <= kafka.Partitions; i++ {
		ids[kafka.Partition(kafka.VideoKey(i))] = i
	}
	publish(ids[0], 1, true)
	select {
	case <-sqlDone:
	case <-ctx.Done():
		t.Fatal("slow partition did not apply first command")
	}
	for p := 1; p < kafka.Partitions; p++ {
		publish(ids[p], uint(p+1), true)
	}
	publish(ids[0], 1, false)
	publish(ids[0], 1, true)
	likeLabWait(t, ctx, "other partitions committing ahead of partition 0", func(ctx context.Context) bool {
		offsets, err := lab.committed(ctx)
		return err == nil && offsets == [4]int64{0, 1, 1, 1}
	})
	close(release)
	likeLabWait(t, ctx, "K2 replay and all offsets", func(ctx context.Context) bool {
		offsets, err := lab.committed(ctx)
		return err == nil && offsets == [4]int64{3, 1, 1, 1}
	})
	likeLabWait(t, ctx, "four consumers back in stable assignment", func(ctx context.Context) bool {
		return lab.assignments(ctx, kafka.Partitions)
	})
	likeKafkaReconcile(t, db, inputs)
	t.Log("K2_PROOF,held_partition=0,others_committed=1|1|1,recovered_offsets=3|1|1|1")
}
