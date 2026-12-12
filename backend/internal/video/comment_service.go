package video

import (
	"context"
	"errors"
	"log"
	"regexp"
	"strings"

	"github.com/mrussss/GoFeed/backend/internal/apierror"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"

	"gorm.io/gorm"
)

type CommentPublisher interface {
	Publish(context.Context, uint, uint) error
}

type CommentService struct {
	repo            *CommentRepository
	VideoRepository *VideoRepository
	cache           *rediscache.Client
	commentMQ       CommentPublisher
}

func NewCommentService(repo *CommentRepository, videoRepo *VideoRepository, cache *rediscache.Client, commentMQ CommentPublisher) *CommentService {
	return &CommentService{repo: repo, VideoRepository: videoRepo, cache: cache, commentMQ: commentMQ}
}

func (s *CommentService) Publish(ctx context.Context, comment *Comment) error {
	if comment == nil {
		return errors.New("comment is nil")
	}
	comment.Username = strings.TrimSpace(comment.Username)
	comment.Content = strings.TrimSpace(comment.Content)
	if comment.VideoID == 0 || comment.AuthorID == 0 {
		return apierror.Invalid("video_id and author_id are required")
	}
	if len([]rune(comment.Content)) > 500 {
		return apierror.Invalid("评论最多 500 字")
	}
	if comment.Content == "" {
		return apierror.Invalid("content is required")
	}

	exists, err := s.VideoRepository.IsExist(ctx, comment.VideoID)
	if err != nil {
		return err
	}
	if !exists {
		return gorm.ErrRecordNotFound
	}

	if err := s.repo.CreateComment(ctx, comment); err != nil {
		return err
	}

	// 评论和 MySQL 热度已经提交，后续缓存与通知更新属于派生操作。
	if err := UpdatePopularityCache(ctx, s.cache, comment.VideoID, 1); err != nil {
		log.Printf("comment hot window update failed: video=%d: %v", comment.VideoID, err)
	}
	if s.commentMQ != nil {
		if err := s.commentMQ.Publish(ctx, comment.VideoID, comment.AuthorID); err != nil {
			log.Printf("comment notification publish failed: comment=%d: %v", comment.ID, err)
		}
	}
	s.notifyMentions(ctx, comment)
	return nil
}

func (s *CommentService) Delete(ctx context.Context, commentID uint, accountID uint) error {
	comment, err := s.repo.GetByID(ctx, commentID)
	if err != nil {
		return err
	}
	if comment == nil {
		return gorm.ErrRecordNotFound
	}
	if comment.AuthorID != accountID {
		return apierror.ErrUnauthorized
	}
	return s.repo.DeleteComment(ctx, comment)
}

func (s *CommentService) GetAll(ctx context.Context, videoID uint) ([]Comment, error) {
	exists, err := s.VideoRepository.IsExist(ctx, videoID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, gorm.ErrRecordNotFound
	}
	return s.repo.GetAllComments(ctx, videoID)
}

var mentionRegex = regexp.MustCompile(`@(\w+)`)

func (s *CommentService) notifyMentions(ctx context.Context, comment *Comment) {
	matches := mentionRegex.FindAllStringSubmatch(comment.Content, -1)
	if len(matches) == 0 {
		return
	}
	seen := make(map[string]bool)
	for _, m := range matches {
		username := m[1]
		if seen[username] || username == comment.Username {
			continue
		}
		seen[username] = true
		var accID uint
		if err := s.repo.db.WithContext(ctx).Table("accounts").Where("username = ?", username).Select("id").Scan(&accID).Error; err != nil || accID == 0 {
			continue
		}
		notif := struct {
			RecipientID uint
			SenderID    uint
			Type        string
			TargetID    uint
			Content     string
		}{
			RecipientID: accID,
			SenderID:    comment.AuthorID,
			Type:        "mention",
			TargetID:    comment.VideoID,
			Content:     comment.Username + " 在评论中提到了你",
		}
		if err := s.repo.db.WithContext(ctx).Table("notifications").Create(&notif).Error; err != nil {
			log.Printf("create mention notification failed: %v", err)
		}
	}
}
