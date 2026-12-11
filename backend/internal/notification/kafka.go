package notification

import (
	"context"
	"encoding/json"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"

	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

// 保留已有消费位置，避免升级后重新落库历史通知。
const consumerGroup = "notifications-v2"

type Publisher struct{ Producer *kafka.Producer }

type commentEvent struct {
	EventID    string    `json:"event_id"`
	VideoID    uint      `json:"video_id"`
	AuthorID   uint      `json:"author_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

type followEvent struct {
	EventID    string    `json:"event_id"`
	FollowerID uint      `json:"follower_id"`
	VloggerID  uint      `json:"vlogger_id"`
	OccurredAt time.Time `json:"occurred_at"`
}

type notificationEnvelope struct {
	Kind    string          `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

func (p Publisher) Publish(ctx context.Context, videoID, authorID uint) error {
	body, _ := json.Marshal(commentEvent{VideoID: videoID, AuthorID: authorID})
	return p.Producer.Publish(ctx, kafka.Notifications, videoID, notificationEnvelope{"comment.publish", body})
}

func (p Publisher) Follow(ctx context.Context, followerID, vloggerID uint) error {
	body, _ := json.Marshal(followEvent{FollowerID: followerID, VloggerID: vloggerID})
	return p.Producer.Publish(ctx, kafka.Notifications, vloggerID, notificationEnvelope{"social.follow", body})
}

// Consume 落库成功后才推进消费位置。SSE 只向当前 API 实例上的连接推送。
func Consume(ctx context.Context, brokers []string, db *gorm.DB, hub *SSEHub) {
	kafka.Consume(ctx, brokers, kafka.Notifications, consumerGroup, 1, 0, func(ctx context.Context, records []*kgo.Record) error {
		var event notificationEnvelope
		if err := json.Unmarshal(records[0].Value, &event); err != nil {
			return nil
		}
		return processEvent(ctx, db, hub, event.Kind, event.Payload)
	})
}

func processEvent(ctx context.Context, db *gorm.DB, hub *SSEHub, kind string, body []byte) error {
	if len(body) == 0 {
		return nil
	}

	var notif *Notification

	switch kind {
	case "comment.publish":
		var evt commentEvent
		if err := json.Unmarshal(body, &evt); err != nil {
			return nil
		}
		if evt.AuthorID == 0 || evt.VideoID == 0 {
			return nil
		}
		var authorID uint
		if err := db.WithContext(ctx).Model(&struct {
			ID       uint
			AuthorID uint
		}{}).Table("videos").Where("id = ?", evt.VideoID).Select("author_id").Scan(&authorID).Error; err != nil {
			return err
		}
		if authorID == 0 || authorID == evt.AuthorID {
			return nil
		}
		notif = &Notification{RecipientID: authorID, SenderID: evt.AuthorID, Type: "comment", TargetID: evt.VideoID, Content: "评论了你的视频"}

	case "social.follow":
		var evt followEvent
		if err := json.Unmarshal(body, &evt); err != nil {
			return nil
		}
		if evt.FollowerID == 0 || evt.VloggerID == 0 {
			return nil
		}
		notif = &Notification{RecipientID: evt.VloggerID, SenderID: evt.FollowerID, Type: "follow", TargetID: evt.FollowerID, Content: "关注了你"}
	}

	if notif == nil {
		return nil
	}
	if err := db.WithContext(ctx).Create(notif).Error; err != nil {
		return err
	}
	if hub != nil {
		hub.Push(notif.RecipientID, notif)
	}
	return nil
}
