package video

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"github.com/mrussss/GoFeed/backend/internal/media"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/apierror"
	"github.com/mrussss/GoFeed/backend/internal/middleware/jwt"

	"github.com/gin-gonic/gin"
)

type VideoHandler struct {
	service        *VideoService
	accountService *account.AccountService
}

func NewVideoHandler(service *VideoService, accountService *account.AccountService) *VideoHandler {
	return &VideoHandler{service: service, accountService: accountService}
}

func (vh *VideoHandler) PublishVideo(c *gin.Context) {
	var req PublishVideoRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}

	authorID, err := jwt.GetAccountID(c)
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	username, err := jwt.GetUsername(c)
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	if !media.Owned(req.PlayURL, "videos", authorID) || !media.Owned(req.CoverURL, "covers", authorID) {
		c.JSON(400, gin.H{"error": "请先上传自己的视频和封面"})
		return
	}
	if len([]rune(req.Title)) > 255 || len([]rune(req.Description)) > 255 {
		c.JSON(400, gin.H{"error": "标题和描述各限 255 字"})
		return
	}
	for _, tag := range ExtractTags(req.Title + " " + req.Description) {
		if len([]rune(tag)) > 100 {
			c.JSON(400, gin.H{"error": "话题最多 100 字"})
			return
		}
	}
	video := &Video{
		AuthorID:    authorID,
		Username:    username,
		Title:       req.Title,
		Description: req.Description,
		PlayURL:     req.PlayURL,
		CoverURL:    req.CoverURL,
	}
	if err := vh.service.Publish(c.Request.Context(), video); err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	c.JSON(200, video)
}

func (vh *VideoHandler) UploadVideo(c *gin.Context) {
	authorID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxVideoSize+(1<<20))
	f, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing file"})
		return
	}

	if f.Size <= 0 || f.Size > maxVideoSize {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid file size"})
		return
	}

	ext := strings.ToLower(filepath.Ext(f.Filename))
	if ext != ".mp4" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "only .mp4 is allowed"})
		return
	}

	date := time.Now().Format("20060102")
	relDir := filepath.Join("videos", fmt.Sprintf("%d", authorID), date)
	root := filepath.Join(".run", "uploads")
	absDir := filepath.Join(root, relDir)
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		apierror.Write(c, http.StatusInternalServerError, err)
		return
	}

	filename, err := randHex(16)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate filename"})
		return
	}
	filename = filename + ext
	absPath := filepath.Join(absDir, filename)

	if err := c.SaveUploadedFile(f, absPath); err != nil {
		apierror.Write(c, http.StatusInternalServerError, err)
		return
	}

	if !media.Valid(absPath) {
		_ = os.Remove(absPath)
		c.JSON(400, gin.H{"error": "文件内容与格式不匹配"})
		return
	}
	urlPath := path.Join("/static", "videos", fmt.Sprintf("%d", authorID), date, filename)

	c.JSON(http.StatusOK, gin.H{
		"url":      urlPath,
		"play_url": urlPath,
	})
}

func (vh *VideoHandler) UploadCover(c *gin.Context) {
	authorID, err := jwt.GetAccountID(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	const maxSize = 10 << 20
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxSize+(1<<20))
	f, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing file"})
		return
	}

	if f.Size <= 0 || f.Size > maxSize {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid file size"})
		return
	}

	ext := strings.ToLower(filepath.Ext(f.Filename))
	switch ext {
	case ".jpg", ".jpeg", ".png", ".webp":
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "only .jpg/.jpeg/.png/.webp is allowed"})
		return
	}

	date := time.Now().Format("20060102")
	relDir := filepath.Join("covers", fmt.Sprintf("%d", authorID), date)
	root := filepath.Join(".run", "uploads")
	absDir := filepath.Join(root, relDir)
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		apierror.Write(c, http.StatusInternalServerError, err)
		return
	}

	filename, err := randHex(16)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate filename"})
		return
	}
	filename = filename + ext
	absPath := filepath.Join(absDir, filename)

	if err := c.SaveUploadedFile(f, absPath); err != nil {
		apierror.Write(c, http.StatusInternalServerError, err)
		return
	}

	if !media.Valid(absPath) {
		_ = os.Remove(absPath)
		c.JSON(400, gin.H{"error": "文件内容与格式不匹配"})
		return
	}
	urlPath := path.Join("/static", "covers", fmt.Sprintf("%d", authorID), date, filename)

	c.JSON(http.StatusOK, gin.H{
		"url":       urlPath,
		"cover_url": urlPath,
	})
}

func randHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("rand.Read: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func (vh *VideoHandler) DeleteVideo(c *gin.Context) {
	var req DeleteVideoRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	authorID, err := jwt.GetAccountID(c)
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	if err := vh.service.Delete(c.Request.Context(), req.ID, authorID); err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	c.JSON(200, gin.H{"message": "video deleted"})
}

func (vh *VideoHandler) ListByAuthorID(c *gin.Context) {
	var req ListByAuthorIDRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	videos, err := vh.service.ListByAuthorID(c.Request.Context(), req.AuthorID)
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	if videos == nil {
		videos = []Video{}
	}
	c.JSON(200, videos)
}

func (vh *VideoHandler) GetDetail(c *gin.Context) {
	var req GetDetailRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	video, err := vh.service.GetDetail(c.Request.Context(), req.ID)
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	c.JSON(200, video)
}
