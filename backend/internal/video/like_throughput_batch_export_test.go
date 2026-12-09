package video

import (
	"context"
	"strings"

	"gorm.io/gorm"
)

// ApplyLikeBatchCountsForLab shares the production transaction, with only the
// counter updates swapped. Both rows and receipts still commit atomically.
func ApplyLikeBatchCountsForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, func(tx *gorm.DB, changes []likeCountDelta) error {
		if len(changes) == 1 {
			return updateLikeCountsIndividually(tx, changes)
		}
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
		return tx.Exec(query.String(), append(args, ids)...).Error
	})
}
