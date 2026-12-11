package kafka

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	LikeCommands   = "gofeed.like.commands"
	VideoEvents    = "gofeed.video.events"
	Notifications  = "gofeed.notifications"
	Partitions     = 4
	produceTimeout = 3 * time.Second
)

type Producer struct{ client *kgo.Client }

func NewProducer(brokers []string) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("Kafka requires kafka_brokers or KAFKA_BROKERS")
	}
	for _, broker := range brokers {
		if strings.TrimSpace(broker) == "" {
			return nil, errors.New("Kafka broker address must not be empty")
		}
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(time.Millisecond),
		kgo.RecordDeliveryTimeout(produceTimeout), kgo.MaxBufferedRecords(4096))
	if err != nil {
		return nil, err
	}
	return &Producer{client}, nil
}

func (p *Producer) Close() { p.client.Close() }

// VideoKey 用固定宽度的大端编码生成消息键，生产者和消费者据此计算同一视频的分区。
func VideoKey(id uint) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, uint64(id))
	return key
}

func Partition(key []byte) int32 {
	hash := fnv.New64a()
	_, _ = hash.Write(key)
	return int32(hash.Sum64() % Partitions)
}

func (p *Producer) Publish(ctx context.Context, topic string, id uint, message any) error {
	key := VideoKey(id)
	partition := Partition(key)
	if topic != LikeCommands && topic != VideoEvents {
		partition = 0 // 通知和诊断 Topic 使用单分区。
	}
	return p.publish(ctx, topic, partition, key, message)
}

func (p *Producer) publish(ctx context.Context, topic string, partition int32, key []byte, message any) error {
	body, err := json.Marshal(message)
	if err != nil {
		return err
	}
	deadline, cancel := context.WithTimeout(ctx, produceTimeout)
	defer cancel()

	ack := make(chan error, 1)
	p.client.TryProduce(deadline, &kgo.Record{Topic: topic, Key: key, Partition: partition, Value: body}, func(_ *kgo.Record, err error) {
		ack <- err
	})
	// 发送可能在调用方超时后仍抵达 Broker。收到明确确认才返回受理成功，
	// 调用方在结果未知时继续使用同一个 RequestID。
	select {
	case err := <-ack:
		return err
	case <-deadline.Done():
		return deadline.Err()
	}
}

func (p *Producer) Quarantine(ctx context.Context, record *kgo.Record, identity string, cause error) error {
	return p.publish(ctx, record.Topic+".dlq", 0, []byte(identity), map[string]any{
		"topic": record.Topic, "partition": record.Partition, "offset": record.Offset,
		"error": cause.Error(), "payload": record.Value,
	})
}

type Handler func(context.Context, []*kgo.Record) error

// Consume 仅在批处理成功后提交 Offset。失败时退出本轮消费，
// 新组成员从已提交位置重读，避免越过失败批次。
func Consume(ctx context.Context, brokers []string, topic, group string, size int, linger time.Duration, handle Handler) {
	for ctx.Err() == nil {
		err := consume(ctx, brokers, topic, group, size, linger, handle)
		if ctx.Err() != nil {
			return
		}
		log.Printf("kafka %s/%s: %v", topic, group, err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func consume(ctx context.Context, brokers []string, topic, group string, size int, linger time.Duration, handle Handler) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(12*time.Second), kgo.RebalanceTimeout(time.Minute))
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()

	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, size)
		if err := fetches.Err(); err != nil {
			return err
		}
		records := fetches.Records()
		if len(records) < size && linger > 0 {
			wait, cancel := context.WithTimeout(ctx, linger)
			for len(records) < size && wait.Err() == nil {
				more := client.PollRecords(wait, size-len(records))
				records = append(records, more.Records()...)
				if err := more.Err(); err != nil && wait.Err() == nil {
					cancel()
					return err
				}
			}
			cancel()
		}
		if len(records) == 0 {
			client.AllowRebalance()
			continue
		}

		// 持有当前分区分配，直到本批处理和位点提交结束，再允许组重新分配分区。
		batchCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
		err := applyAndCommit(batchCtx, client, records, handle)
		cancel()
		if err != nil {
			return err
		}
		client.AllowRebalance()
	}
	return ctx.Err()
}

// applyAndCommit 保留分区内的拉取顺序，同时处理不同分区。
// 只要有一个分区处理失败，就不提交本轮位点，已成功处理的记录也可能重放。
func applyAndCommit(ctx context.Context, client *kgo.Client, records []*kgo.Record, handle Handler) error {
	partitions := make(map[int32][]*kgo.Record)
	for _, record := range records {
		partitions[record.Partition] = append(partitions[record.Partition], record)
	}
	results := make(chan error, len(partitions))
	var workers sync.WaitGroup
	last := make([]*kgo.Record, 0, len(partitions))
	for partition, batch := range partitions {
		workers.Add(1)
		last = append(last, batch[len(batch)-1])
		go func() {
			defer workers.Done()
			if err := handle(ctx, batch); err != nil {
				results <- fmt.Errorf("partition %d offset %d: %w", partition, batch[0].Offset, err)
			}
		}()
	}
	workers.Wait()
	close(results)
	if err := <-results; err != nil {
		return err
	}
	return client.CommitRecords(ctx, last...)
}
