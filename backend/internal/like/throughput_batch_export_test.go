package like

import "context"

// ApplyLikeBatchCountsForLab 使用生产事务，并固定使用 CASE 合并更新供对照。
func ApplyLikeBatchCountsForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsMerged)
}

// ApplyLikeBatchCountsIndividuallyForLab 保留逐视频更新的历史实验对照。
func ApplyLikeBatchCountsIndividuallyForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsIndividually)
}
