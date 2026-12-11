package like

import (
	"context"

	"github.com/mrussss/GoFeed/backend/internal/video"
)

type LikeService struct {
	repo    *LikeRepository
	publish func(context.Context, LikeCommand) error
}

func NewLikeService(repo *LikeRepository, publish func(context.Context, LikeCommand) error) *LikeService {
	return &LikeService{repo: repo, publish: publish}
}

func (s *LikeService) IsLiked(ctx context.Context, videoID, accountID uint) (bool, error) {
	return s.repo.IsLiked(ctx, videoID, accountID)
}
func (s *LikeService) ListLikedVideos(ctx context.Context, accountID uint) ([]video.Video, error) {
	return s.repo.ListLikedVideos(ctx, accountID)
}

// Accept 在 Kafka 确认写入后返回。调用方遇到发送错误时须复用原请求标识重试。
func (s *LikeService) Accept(ctx context.Context, accountID uint, req LikeCommandRequest) error {
	if err := req.Validate(); err != nil {
		return err
	}
	return s.publish(ctx, LikeCommand{AccountID: accountID, LikeCommandRequest: req})
}
