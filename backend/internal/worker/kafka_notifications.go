package worker

import (
	"context"
	"encoding/json"

	"feedsystem_video_go/internal/middleware/kafka"
	"feedsystem_video_go/internal/middleware/rabbitmq"

	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

type NotificationPublisher struct{ Producer *kafka.Producer }

type notificationEnvelope struct {
	Kind    string          `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

func (p NotificationPublisher) Publish(ctx context.Context, videoID, authorID uint) error {
	body, _ := json.Marshal(rabbitmq.CommentEvent{VideoID: videoID, AuthorID: authorID})
	return p.Producer.Publish(ctx, kafka.Notifications, videoID, notificationEnvelope{"comment.publish", body})
}

func (p NotificationPublisher) Follow(ctx context.Context, followerID, vloggerID uint) error {
	body, _ := json.Marshal(rabbitmq.SocialEvent{FollowerID: followerID, VloggerID: vloggerID})
	return p.Producer.Publish(ctx, kafka.Notifications, vloggerID, notificationEnvelope{"social.follow", body})
}

func RunKafkaNotifications(ctx context.Context, brokers []string, db *gorm.DB, hub NotificationHub) {
	worker := &NotificationWorker{db: db, hub: hub}
	kafka.Consume(ctx, brokers, kafka.Notifications, "notifications-v2", 1, 0, func(ctx context.Context, records []*kgo.Record) error {
		var event notificationEnvelope
		if err := json.Unmarshal(records[0].Value, &event); err != nil {
			return nil
		}
		return worker.processEvent(ctx, event.Kind, event.Payload)
	})
}
