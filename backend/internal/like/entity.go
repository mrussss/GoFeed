package like

import (
	"errors"
	"strings"
	"time"
)

type Like struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	VideoID   uint      `gorm:"uniqueIndex:idx_like_video_account;not null" json:"video_id"`
	AccountID uint      `gorm:"uniqueIndex:idx_like_video_account;not null" json:"account_id"`
	CreatedAt time.Time `json:"created_at"`
	// 默认值为 1，使新增状态列前已经存在的点赞继续有效。
	Status    uint8     `gorm:"type:tinyint unsigned;not null;default:1" json:"status"`
	UpdatedAt time.Time `gorm:"type:datetime(3)" json:"updated_at"`
}

type LikeRequest struct {
	VideoID uint `json:"video_id"`
}

// LikeCommandRequest 表示客户端的请求标识和目标点赞状态。
type LikeCommandRequest struct {
	RequestID    string `json:"request_id"`
	VideoID      uint   `json:"video_id"`
	DesiredLiked bool   `json:"desired_liked"`
}

var ErrInvalidLikeCommand = errors.New("video_id and request_id (1-64 bytes) are required")

func (req LikeCommandRequest) Validate() error {
	if req.VideoID == 0 || strings.TrimSpace(req.RequestID) == "" || len(req.RequestID) > 64 {
		return ErrInvalidLikeCommand
	}
	return nil
}
