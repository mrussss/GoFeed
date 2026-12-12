package message

import (
	"context"
	"github.com/mrussss/GoFeed/backend/internal/account"
	"net/http"
	"strings"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/apierror"
	"github.com/mrussss/GoFeed/backend/internal/middleware/jwt"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type Repository struct{ db *gorm.DB }
type Handler struct{ repo *Repository }

func NewRepository(db *gorm.DB) *Repository { return &Repository{db: db} }
func NewHandler(repo *Repository) *Handler  { return &Handler{repo: repo} }

func (r *Repository) Send(ctx context.Context, m *Message) error {
	m.Content = strings.TrimSpace(m.Content)
	if m.Content == "" || len([]rune(m.Content)) > 1000 || m.ToID == m.FromID {
		return apierror.Invalid("请选择其他用户，内容限 1–1000 字")
	}
	if err := r.db.WithContext(ctx).Select("id").First(&account.Account{}, m.ToID).Error; err != nil {
		return err
	}
	m.CreatedAt = time.Now()
	return r.db.WithContext(ctx).Create(m).Error
}

func (r *Repository) List(ctx context.Context, userID, peerID uint, limit int) ([]Message, error) {
	var msgs []Message
	err := r.db.WithContext(ctx).
		Where("(from_id = ? AND to_id = ?) OR (from_id = ? AND to_id = ?)", userID, peerID, peerID, userID).
		Order("created_at desc,id desc").
		Limit(limit).
		Find(&msgs).Error
	return msgs, err
}

func (h *Handler) Send(c *gin.Context) {
	fromID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	var req SendRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.ToID == 0 || strings.TrimSpace(req.Content) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "to_id and content are required"})
		return
	}
	m := &Message{FromID: fromID, ToID: req.ToID, Content: req.Content}
	if err := h.repo.Send(c.Request.Context(), m); err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	c.JSON(http.StatusOK, m)
}

func (h *Handler) List(c *gin.Context) {
	userID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	var req ListRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.PeerID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "peer_id is required"})
		return
	}
	msgs, err := h.repo.List(c.Request.Context(), userID, req.PeerID, 50)
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	if msgs == nil {
		msgs = []Message{}
	}
	c.JSON(http.StatusOK, ListResponse{Messages: msgs})
}
