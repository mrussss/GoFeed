package video

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"

	"gorm.io/gorm"
)

const (
	videoOutboxBatchSize = 100
	EventPublished       = "video_published"
	EventDeleted         = "video_deleted"
)

type Event struct {
	ID        string            `json:"event_id"`
	Type      string            `json:"event_type"`
	VideoID   uint              `json:"video_id"`
	AuthorID  uint              `json:"author_id"`
	CreatedMS int64             `json:"create_time"`
	Mode      *DistributionMode `json:"distribution_mode"`
}

// RelayOutbox 按主键顺序投递待发送的视频事件，Kafka 确认后更新 Outbox 状态。
// 发送成功但状态更新失败时会重投，Feed 投影按视频标识执行幂等写入。
func RelayOutbox(ctx context.Context, db *gorm.DB, producer *kafka.Producer) {
	for ctx.Err() == nil {
		batch, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := relayOutboxBatch(batch, db, producer)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("kafka video relay: %v", err)
		}
		if n < videoOutboxBatchSize || err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

func relayOutboxBatch(ctx context.Context, db *gorm.DB, producer *kafka.Producer) (int, error) {
	var rows []OutboxMsg
	if err := db.WithContext(ctx).Where("status = ? AND event_type IN ?", "pending", []string{EventPublished, EventDeleted}).
		Order("id").Limit(videoOutboxBatchSize).Find(&rows).Error; err != nil {
		return 0, err
	}
	for i, row := range rows {
		event := Event{ID: fmt.Sprintf("legacy-outbox-%d", row.ID), Type: row.EventType, VideoID: row.VideoID,
			CreatedMS: row.CreateTime.UnixMilli(), Mode: row.DistributionMode}
		if row.EventID != nil {
			event.ID = *row.EventID
		}
		if row.AuthorID != nil {
			event.AuthorID = *row.AuthorID
		} else {
			// 早期 Outbox 未保存作者和策略快照，用视频行恢复可用字段。
			// 策略缺失时，关注流投影会按 Pull 处理。
			var v Video
			err := db.WithContext(ctx).Select("author_id", "create_time", "distribution_mode").First(&v, row.VideoID).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return i, err
			}
			if err == nil {
				event.AuthorID, event.Mode = v.AuthorID, v.DistributionMode
				if !v.CreateTime.IsZero() {
					event.CreatedMS = v.CreateTime.UnixMilli()
				}
			}
		}
		status := "published"
		if event.AuthorID == 0 {
			// 历史发布事件对应的视频已删除时，结束投递。
			status = "obsolete"
		} else if err := producer.Publish(ctx, kafka.VideoEvents, row.VideoID, event); err != nil {
			return i, fmt.Errorf("outbox %d: %w", row.ID, err)
		}
		if err := db.WithContext(ctx).Model(&OutboxMsg{}).Where("id = ? AND status = ?", row.ID, "pending").
			UpdateColumn("status", status).Error; err != nil {
			return i, err
		}
	}
	return len(rows), nil
}
