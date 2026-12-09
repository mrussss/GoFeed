package video

import "context"

// ApplyLikeBatchCountsForLab keeps the production transaction but always uses
// the merged CASE update, independent of the adaptive production choice.
func ApplyLikeBatchCountsForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsMerged)
}

// ApplyLikeBatchCountsIndividuallyForLab preserves the pre-optimization arm
// so the archived throughput experiments remain reproducible.
func ApplyLikeBatchCountsIndividuallyForLab(r *LikeRepository, ctx context.Context, commands []LikeCommand) ([]uint, error) {
	return r.applyKafkaLikes(ctx, commands, updateLikeCountsIndividually)
}
