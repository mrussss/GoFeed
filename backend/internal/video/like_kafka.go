package video

import (
	"cmp"
	"context"
	"database/sql"
	"log"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type LikeCommand struct {
	AccountID uint `json:"account_id"`
	LikeCommandRequest
}

type LikeRequestDedup struct {
	AccountID    uint      `gorm:"primaryKey;autoIncrement:false"`
	RequestID    string    `gorm:"primaryKey;type:varbinary(64)"`
	VideoID      uint      `gorm:"not null"`
	DesiredLiked bool      `gorm:"not null"`
	Result       string    `gorm:"type:varchar(16);not null"`
	CreatedAt    time.Time `gorm:"not null;index"`
}

func (LikeRequestDedup) TableName() string { return "like_request_dedup" }

type likeIdentity struct {
	account uint
	request string
}

type likeRelation struct{ video, account uint }

// ApplyKafkaLikes receives a single partition in broker order. Deduplication
// precedes coalescing so a retried old intent cannot hide a fresh one. A batch
// that changes one video keeps the original single-row update; a batch that
// changes several videos aggregates the deltas into one CASE update.
func (r *LikeRepository) ApplyKafkaLikes(ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsAdaptively)
}

type likeCountDelta struct {
	id    uint
	delta int64
}

type updateLikeCounts func(*gorm.DB, []likeCountDelta) error

func (r *LikeRepository) applyKafkaLikes(ctx context.Context, commands []LikeCommand, updateCounts updateLikeCounts) ([]uint, error) {
	var changed []uint
	if len(commands) == 0 {
		return changed, nil
	}
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		seen, err := existingLikeRequests(tx, commands)
		if err != nil {
			return err
		}
		pending := make([]LikeRequestDedup, 0, len(commands))
		videoSet := make(map[uint]struct{})
		for _, command := range commands {
			key := likeIdentity{command.AccountID, command.RequestID}
			if old, exists := seen[key]; exists {
				if old.VideoID != command.VideoID || old.DesiredLiked != command.DesiredLiked {
					log.Printf("like request conflict: account=%d request=%q", command.AccountID, command.RequestID)
				}
				continue
			}
			row := LikeRequestDedup{AccountID: command.AccountID, RequestID: command.RequestID,
				VideoID: command.VideoID, DesiredLiked: command.DesiredLiked}
			seen[key] = row
			pending = append(pending, row)
			videoSet[row.VideoID] = struct{}{}
		}
		if len(pending) == 0 {
			return nil
		}

		videoIDs := make([]uint, 0, len(videoSet))
		for id := range videoSet {
			videoIDs = append(videoIDs, id)
		}
		slices.Sort(videoIDs)
		var existing []uint
		if err := tx.Model(&Video{}).Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id IN ?", videoIDs).Order("id").Pluck("id", &existing).Error; err != nil {
			return err
		}
		clear(videoSet)
		for _, id := range existing {
			videoSet[id] = struct{}{}
		}

		targets := make(map[likeRelation]bool)
		for i := range pending {
			row := &pending[i]
			row.Result = "invalid_video"
			if _, valid := videoSet[row.VideoID]; valid {
				row.Result = "applied"
				targets[likeRelation{row.VideoID, row.AccountID}] = row.DesiredLiked
			}
		}
		slices.SortFunc(pending, func(a, b LikeRequestDedup) int {
			return cmp.Or(cmp.Compare(a.AccountID, b.AccountID), cmp.Compare(a.RequestID, b.RequestID))
		})
		// Concurrent protocol conflicts on two partitions race on this unique key.
		// The losing transaction rolls back and resolves the winner on replay.
		if err := tx.Create(&pending).Error; err != nil {
			return err
		}
		changed, err = applyKafkaLikeTargets(tx, targets, existing, updateCounts)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return changed, err
}

func existingLikeRequests(tx *gorm.DB, commands []LikeCommand) (map[likeIdentity]LikeRequestDedup, error) {
	keys := make([][]any, 0, len(commands))
	for _, command := range commands {
		keys = append(keys, []any{command.AccountID, command.RequestID})
	}
	var rows []LikeRequestDedup
	err := tx.Where("(account_id, request_id) IN ?", keys).Find(&rows).Error
	seen := make(map[likeIdentity]LikeRequestDedup, len(commands))
	for _, row := range rows {
		seen[likeIdentity{row.AccountID, row.RequestID}] = row
	}
	return seen, err
}

func applyKafkaLikeTargets(tx *gorm.DB, targets map[likeRelation]bool, videoIDs []uint, updateCounts updateLikeCounts) ([]uint, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	keys := make([][]any, 0, len(targets))
	for key := range targets {
		keys = append(keys, []any{key.video, key.account})
	}
	var states []Like
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Select("video_id", "account_id", "status").
		Where("(video_id, account_id) IN ?", keys).Order("video_id, account_id").Find(&states).Error; err != nil {
		return nil, err
	}
	current := make(map[likeRelation]uint8, len(states))
	for _, state := range states {
		current[likeRelation{state.VideoID, state.AccountID}] = state.Status
	}
	relations := make([]likeRelation, 0, len(targets))
	for key := range targets {
		relations = append(relations, key)
	}
	slices.SortFunc(relations, func(a, b likeRelation) int {
		return cmp.Or(cmp.Compare(a.video, b.video), cmp.Compare(a.account, b.account))
	})

	deltas := make(map[uint]int64)
	updates := make([]map[string]any, 0, len(targets))
	now := time.Now().UTC()
	for _, key := range relations {
		old, exists := current[key]
		var status uint8
		if targets[key] {
			status = 1
		}
		if exists && old == status {
			continue
		}
		// Explicit status avoids GORM applying the legacy struct default (1).
		updates = append(updates, map[string]any{"video_id": key.video, "account_id": key.account,
			"status": status, "updated_at": now, "created_at": now})
		deltas[key.video] += int64(status) - int64(old)
	}
	if len(updates) > 0 {
		if err := tx.Model(&Like{}).Clauses(clause.OnConflict{DoUpdates: clause.AssignmentColumns([]string{"status", "updated_at"})}).
			Create(&updates).Error; err != nil {
			return nil, err
		}
	}
	var changes []likeCountDelta
	var changed []uint
	for _, id := range videoIDs {
		if delta := deltas[id]; delta != 0 {
			changes = append(changes, likeCountDelta{id: id, delta: delta})
			changed = append(changed, id)
		}
	}
	if len(changes) > 0 {
		if err := updateCounts(tx, changes); err != nil {
			return nil, err
		}
	}
	return changed, nil
}

func updateLikeCountsIndividually(tx *gorm.DB, changes []likeCountDelta) error {
	for _, change := range changes {
		if err := tx.Model(&Video{}).Where("id = ?", change.id).
			UpdateColumn("likes_count", gorm.Expr("likes_count + ?", change.delta)).Error; err != nil {
			return err
		}
	}
	return nil
}

func updateLikeCountsAdaptively(tx *gorm.DB, changes []likeCountDelta) error {
	if len(changes) <= 1 {
		return updateLikeCountsIndividually(tx, changes)
	}
	return updateLikeCountsMerged(tx, changes)
}

// updateLikeCountsMerged collapses every per-video delta in the transaction
// into one statement. Video rows are already locked in ascending order, so the
// CASE update does not introduce a new lock-order cycle.
func updateLikeCountsMerged(tx *gorm.DB, changes []likeCountDelta) error {
	query, args := mergedLikeCountUpdate(changes)
	return tx.Exec(query, args...).Error
}

func mergedLikeCountUpdate(changes []likeCountDelta) (string, []any) {
	var query strings.Builder
	query.WriteString("UPDATE `videos` SET likes_count = likes_count + CASE id")
	args := make([]any, 0, len(changes)*2+1)
	ids := make([]uint, 0, len(changes))
	for _, change := range changes {
		query.WriteString(" WHEN ? THEN ?")
		args = append(args, change.id, change.delta)
		ids = append(ids, change.id)
	}
	query.WriteString(" ELSE 0 END WHERE id IN ?")
	return query.String(), append(args, ids)
}

func (r *LikeRepository) PruneLikeRequests(ctx context.Context, cutoff time.Time) error {
	const batchSize = 1000
	for {
		result := r.db.WithContext(ctx).Exec("DELETE FROM like_request_dedup WHERE created_at < ? ORDER BY created_at LIMIT ?", cutoff, batchSize)
		if result.Error != nil || result.RowsAffected < batchSize {
			return result.Error
		}
	}
}
