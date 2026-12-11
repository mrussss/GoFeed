package like

import (
	"context"

	"gorm.io/gorm"
)

// ApplyLikeBatchCountsForLab 使用生产事务，并固定使用 CASE 合并更新供对照。
func ApplyLikeBatchCountsForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsMerged)
}

// ApplyLikeBatchCountsIndividuallyForLab 保留逐视频更新的历史实验对照。
func ApplyLikeBatchCountsIndividuallyForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsIndividually)
}

// updateLikeCountsIndividually 是每个视频单独写入的实验对照。
func updateLikeCountsIndividually(tx *gorm.DB, changes []likeCountDelta) error {
	for _, change := range changes {
		if err := updateLikeCount(tx, change); err != nil {
			return err
		}
	}
	return nil
}
