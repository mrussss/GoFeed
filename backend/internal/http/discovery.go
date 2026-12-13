package http

import (
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/apierror"
	"github.com/mrussss/GoFeed/backend/internal/video"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// 展示数据独立读取，不向 Feed 候选合并和实体缓存增加查询。
type discovery struct{ db *gorm.DB }

func (d discovery) search(c *gin.Context) {
	var in struct {
		Keyword    string
		TopicsOnly bool `json:"topics_only"`
		Limit      int
	}
	if c.ShouldBindJSON(&in) != nil {
		c.JSON(400, gin.H{"error": "搜索参数错误"})
		return
	}
	keyword := strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(in.Keyword), "#"))
	if (!in.TopicsOnly && keyword == "") || len([]rune(keyword)) > 100 {
		c.JSON(400, gin.H{"error": "请输入 1–100 字关键词"})
		return
	}
	if in.Limit <= 0 {
		in.Limit = 20
	}
	db := d.db.WithContext(c.Request.Context()).Limit(min(in.Limit, 30)).Order("id DESC").Session(&gorm.Session{})
	pattern := "%" + strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(keyword) + "%"
	var videos []video.Video
	var users []account.FindByIDResponse
	var tags []video.Tag
	// 搜索和探索都只列出有作品的话题，同名精确匹配优先。
	err := d.db.WithContext(c.Request.Context()).Model(&video.Tag{}).
		Select("tags.id, tags.name").
		Joins("JOIN video_tags vt ON vt.tag_id = tags.id JOIN videos v ON v.id = vt.video_id").
		Where("tags.name LIKE ? ESCAPE '!'", pattern).
		Group("tags.id, tags.name").
		Order(clause.OrderBy{Expression: clause.Expr{SQL: "(tags.name = ?) DESC, COUNT(DISTINCT v.id) DESC, tags.id", Vars: []any{keyword}}}).
		Limit(min(in.Limit, 30)).Find(&tags).Error
	if err != nil {
		apierror.Write(c, 500, err)
		return
	}
	if in.TopicsOnly {
		c.JSON(200, gin.H{"tags": tags})
		return
	}
	if err := db.Where("title LIKE ? ESCAPE '!' OR description LIKE ? ESCAPE '!'", pattern, pattern).Find(&videos).Error; err != nil {
		apierror.Write(c, 500, err)
		return
	}
	if err := db.Table("accounts").Select("id,username,avatar_url,bio").Where("username LIKE ? ESCAPE '!'", pattern).Find(&users).Error; err != nil {
		apierror.Write(c, 500, err)
		return
	}
	c.JSON(200, gin.H{"videos": videos, "users": users, "tags": tags})
}

func (d discovery) meta(c *gin.Context) {
	var in struct {
		IDs []uint `json:"video_ids" binding:"required,min=1,max=50,dive,gt=0"`
	}
	if c.ShouldBindJSON(&in) != nil {
		c.JSON(400, gin.H{"error": "请选择 1–50 条视频"})
		return
	}
	var items []struct {
		Tags         []string                 `gorm:"-" json:"tags"`
		VideoID      uint                     `json:"video_id"`
		Author       account.FindByIDResponse `gorm:"embedded;embeddedPrefix:author_" json:"author"`
		CommentCount int64                    `json:"comment_count"`
		IsFollowing  bool                     `json:"is_following"`
	}
	err := d.db.WithContext(c.Request.Context()).Raw(`
SELECT v.id video_id,a.id author_id,a.username author_username,a.avatar_url author_avatar_url,
COALESCE(n.total,0) comment_count,s.id IS NOT NULL is_following
FROM videos v JOIN accounts a ON a.id=v.author_id
LEFT JOIN (SELECT video_id,COUNT(*) total FROM comments WHERE video_id IN ? GROUP BY video_id) n ON n.video_id=v.id
LEFT JOIN socials s ON s.vlogger_id=a.id AND s.follower_id=?
WHERE v.id IN ?`, in.IDs, c.GetUint("accountID"), in.IDs).Find(&items).Error
	if err != nil {
		apierror.Write(c, 500, err)
		return
	}
	var links []struct {
		VideoID uint
		Name    string
	}
	if err := d.db.WithContext(c.Request.Context()).Raw("SELECT vt.video_id, t.name FROM video_tags vt JOIN tags t ON t.id = vt.tag_id WHERE vt.video_id IN ? ORDER BY vt.id", in.IDs).Scan(&links).Error; err != nil {
		apierror.Write(c, 500, err)
		return
	}
	names := make(map[uint][]string)
	for _, link := range links {
		names[link.VideoID] = append(names[link.VideoID], link.Name)
	}
	for i := range items {
		items[i].Tags = names[items[i].VideoID]
	}
	c.JSON(200, gin.H{"items": items})
}

func (d discovery) following(c *gin.Context) {
	var in struct {
		ID uint `json:"vlogger_id" binding:"required"`
	}
	if c.ShouldBindJSON(&in) != nil {
		c.JSON(400, gin.H{"error": "请选择用户"})
		return
	}
	var out struct {
		Following bool `gorm:"column:following" json:"is_following"`
	}
	err := d.db.WithContext(c.Request.Context()).Table("accounts a").Select("s.id IS NOT NULL AS following").Joins("LEFT JOIN socials s ON s.vlogger_id=a.id AND s.follower_id=?", c.GetUint("accountID")).Where("a.id=?", in.ID).Take(&out).Error
	if err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	c.JSON(200, out)
}

type commentCursor struct {
	Time time.Time `json:"created_at"`
	ID   uint      `json:"id"`
}

func (d discovery) comments(c *gin.Context) {
	var in struct {
		VideoID uint           `json:"video_id" binding:"required"`
		Cursor  *commentCursor `json:"cursor"`
	}
	if c.ShouldBindJSON(&in) != nil {
		c.JSON(400, gin.H{"error": "请选择视频"})
		return
	}
	db := d.db.WithContext(c.Request.Context())
	if err := db.Select("id").First(&video.Video{}, in.VideoID).Error; err != nil {
		apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
		return
	}
	var total int64
	q := db.Table("comments c").Where("c.video_id=?", in.VideoID)
	if err := q.Count(&total).Error; err != nil {
		apierror.Write(c, 500, err)
		return
	}
	if cur := in.Cursor; cur != nil {
		q = q.Where("(c.created_at,c.id)<(?,?)", cur.Time, cur.ID)
	}
	var items []struct {
		video.Comment
		AvatarURL string `json:"avatar_url"`
	}
	err := q.Select("c.id,c.video_id,c.author_id,c.created_at,c.content,a.username,a.avatar_url").Joins("JOIN accounts a ON a.id=c.author_id").Order("c.created_at DESC,c.id DESC").Limit(21).Find(&items).Error
	if err != nil {
		apierror.Write(c, 500, err)
		return
	}
	var next *commentCursor
	if len(items) > 20 {
		items = items[:20]
		last := items[19]
		next = &commentCursor{last.CreatedAt, last.ID}
	}
	c.JSON(200, gin.H{"items": items, "total": total, "next_cursor": next, "has_more": next != nil})
}
