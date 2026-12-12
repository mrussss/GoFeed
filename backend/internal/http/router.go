package http

import (
	"context"
	"log"
	"strings"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/apierror"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/feed"
	"github.com/mrussss/GoFeed/backend/internal/infra/kafka"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/like"
	"github.com/mrussss/GoFeed/backend/internal/message"
	"github.com/mrussss/GoFeed/backend/internal/middleware/jwt"
	"github.com/mrussss/GoFeed/backend/internal/middleware/ratelimit"
	"github.com/mrussss/GoFeed/backend/internal/notification"
	"github.com/mrussss/GoFeed/backend/internal/social"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func NewRouter(db *gorm.DB, cache *rediscache.Client, producer *kafka.Producer, hub *notification.SSEHub, followingFeed config.FollowingFeedConfig) *gin.Engine {
	r := gin.New()
	r.Use(normalizeNotificationToken, gin.Logger(), gin.Recovery())
	if err := r.SetTrustedProxies(nil); err != nil {
		log.Printf("SetTrustedProxies failed: %v", err)
	}
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})
	for _, kind := range []string{"videos", "covers", "avatars"} {
		r.Static("/static/"+kind, "./.run/uploads/"+kind)
	}
	// 限流
	loginLimiter := ratelimit.Limit(cache, "account_login", 10, time.Minute, ratelimit.KeyByIP)
	changePasswordLimiter := ratelimit.Limit(cache, "account_password_change", 10, time.Minute, ratelimit.KeyByIP)
	registerLimiter := ratelimit.Limit(cache, "account_register", 5, time.Hour, ratelimit.KeyByIP)

	likeLimiter := ratelimit.Limit(cache, "like_write", 30, time.Minute, ratelimit.KeyByAccount)
	commentLimiter := ratelimit.Limit(cache, "comment_write", 10, time.Minute, ratelimit.KeyByAccount)
	socialLimiter := ratelimit.Limit(cache, "social_write", 20, time.Minute, ratelimit.KeyByAccount)

	// 账号
	accountRepository := account.NewAccountRepository(db)
	reads := discovery{db}
	r.POST("/search/all", ratelimit.Limit(cache, "search", 60, time.Minute, ratelimit.KeyByIP), reads.search)
	r.POST("/video/displayMeta", jwt.SoftJWTAuth(accountRepository, cache), reads.meta)
	r.POST("/comment/list", reads.comments)
	r.POST("/social/isFollowing", jwt.JWTAuth(accountRepository, cache), reads.following)
	accountService := account.NewAccountService(accountRepository, cache)
	accountHandler := account.NewAccountHandler(accountService)
	accountGroup := r.Group("/account")
	{
		accountGroup.POST("/register", registerLimiter, accountHandler.CreateAccount)
		accountGroup.POST("/login", loginLimiter, accountHandler.Login)
		accountGroup.POST("/findByID", accountHandler.FindByID)
		accountGroup.POST("/findByUsername", accountHandler.FindByUsername)
		accountGroup.POST("/refresh", accountHandler.Refresh)
	}
	protectedAccountGroup := accountGroup.Group("")
	protectedAccountGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		protectedAccountGroup.POST("/changePassword", changePasswordLimiter, accountHandler.ChangePassword)
		protectedAccountGroup.POST("/logout", accountHandler.Logout)
		protectedAccountGroup.POST("/rename", accountHandler.Rename)
		protectedAccountGroup.POST("/uploadAvatar", accountHandler.UploadAvatar)
		protectedAccountGroup.POST("/updateProfile", accountHandler.UpdateProfile)
	}
	// 视频
	videoRepository := video.NewVideoRepository(db)
	videoService := video.NewVideoService(videoRepository, cache, followingFeed)
	videoHandler := video.NewVideoHandler(videoService, accountService)
	chunkHandler := video.NewChunkUploadHandler(cache)
	videoGroup := r.Group("/video")
	{
		videoGroup.POST("/listByAuthorID", videoHandler.ListByAuthorID)
		videoGroup.POST("/getDetail", videoHandler.GetDetail)
	}
	protectedVideoGroup := videoGroup.Group("")
	protectedVideoGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		protectedVideoGroup.POST("/uploadVideo", videoHandler.UploadVideo)
		protectedVideoGroup.POST("/uploadCover", videoHandler.UploadCover)
		protectedVideoGroup.POST("/publish", videoHandler.PublishVideo)
		protectedVideoGroup.POST("/delete", videoHandler.DeleteVideo)
		protectedVideoGroup.POST("/chunk/init", chunkHandler.InitChunkUpload)
		protectedVideoGroup.POST("/chunk/upload", chunkHandler.UploadChunk)
		protectedVideoGroup.POST("/chunk/status", chunkHandler.ChunkStatus)
		protectedVideoGroup.POST("/chunk/complete", chunkHandler.CompleteChunkUpload)
	}
	// 点赞
	likeRepository := like.NewLikeRepository(db)
	likeService := like.NewLikeService(likeRepository, func(ctx context.Context, cmd like.LikeCommand) error {
		err := producer.Publish(ctx, kafka.LikeCommands, cmd.VideoID, cmd)
		if err != nil {
			log.Printf("like Kafka publish: request=%q: %v", cmd.RequestID, err)
		}
		return err
	})
	likeHandler := like.NewLikeHandler(likeService)
	likeWriteAuth := jwt.JWTAuth(nil, cache)
	likeGroup := r.Group("/like")
	protectedLikeGroup := likeGroup.Group("")
	protectedLikeGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		likeGroup.POST("/like", likeWriteAuth, likeLimiter, likeHandler.Like)
		likeGroup.POST("/unlike", likeWriteAuth, likeLimiter, likeHandler.Unlike)
		protectedLikeGroup.POST("/isLiked", likeHandler.IsLiked)
		protectedLikeGroup.POST("/listMyLikedVideos", likeHandler.ListMyLikedVideos)
	}
	// 评论
	commentRepository := video.NewCommentRepository(db)
	publisher := notification.Publisher{Producer: producer}
	commentService := video.NewCommentService(commentRepository, videoRepository, cache, publisher)
	commentHandler := video.NewCommentHandler(commentService, accountService)
	commentGroup := r.Group("/comment")
	{
		commentGroup.POST("/listAll", commentHandler.GetAllComments)
	}
	protectedCommentGroup := commentGroup.Group("")
	protectedCommentGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		protectedCommentGroup.POST("/publish", commentLimiter, commentHandler.PublishComment)
		protectedCommentGroup.POST("/delete", commentLimiter, commentHandler.DeleteComment)
	}
	// 关注关系
	socialRepository := social.NewSocialRepository(db)
	socialService := social.NewSocialService(socialRepository, accountRepository, publisher)
	socialService.SetFollowingCache(cache)
	socialHandler := social.NewSocialHandler(socialService)
	socialGroup := r.Group("/social")
	protectedSocialGroup := socialGroup.Group("")
	protectedSocialGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		protectedSocialGroup.POST("/follow", socialLimiter, socialHandler.Follow)
		protectedSocialGroup.POST("/unfollow", socialLimiter, socialHandler.Unfollow)
		protectedSocialGroup.POST("/getAllFollowers", socialHandler.GetAllFollowers)
		protectedSocialGroup.POST("/getAllVloggers", socialHandler.GetAllVloggers)
		protectedSocialGroup.POST("/getCounts", socialHandler.GetCounts)
	}

	accountGroup.POST("/getProfile", profileHandler(accountService, videoRepository, socialRepository))
	feedRepository := feed.NewFeedRepository(db)
	feedService := feed.NewFeedService(feedRepository, likeRepository, socialRepository, cache)

	videoService.SetFeedVideoEviction(feedService.EvictVideo)
	feedHandler := feed.NewFeedHandler(feedService)
	feedGroup := r.Group("/feed")
	feedGroup.Use(jwt.SoftJWTAuth(accountRepository, cache))
	{
		feedGroup.POST("/listLatest", feedHandler.ListLatest)
		feedGroup.POST("/listLikesCount", feedHandler.ListLikesCount)
		feedGroup.POST("/listByPopularity", feedHandler.ListByPopularity)
		feedGroup.POST("/listByTag", feedHandler.ListByTag)
	}
	protectedFeedGroup := r.Group("/feed")
	protectedFeedGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		protectedFeedGroup.POST("/listByFollowing", feedHandler.ListByFollowing)
	}
	// 私信
	messageRepo := message.NewRepository(db)
	messageHandler := message.NewHandler(messageRepo)
	messageGroup := r.Group("/message")
	protectedMessageGroup := messageGroup.Group("")
	protectedMessageGroup.Use(jwt.JWTAuth(accountRepository, cache))
	{
		protectedMessageGroup.POST("/send", messageHandler.Send)
		protectedMessageGroup.POST("/list", messageHandler.List)
	}
	notifGroup := r.Group("/notification")
	notifGroup.Use(jwt.JWTAuth(accountRepository, cache))
	hub.RegisterRoutes(notifGroup)

	return r
}

func profileHandler(accounts *account.AccountService, videos *video.VideoRepository, follows *social.SocialRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req account.GetProfileRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(400, gin.H{"error": err.Error()})
			return
		}
		if req.AccountID == 0 {
			c.JSON(400, gin.H{"error": "account_id is required"})
			return
		}
		acc, err := accounts.FindByID(c.Request.Context(), req.AccountID)
		if err != nil {
			apierror.Write(c, apierror.ClassifyHTTPStatus(err), err)
			return
		}
		videoCount, err := videos.CountByAuthor(c.Request.Context(), req.AccountID)
		if err != nil {
			apierror.Write(c, 500, err)
			return
		}
		totalLikes, err := videos.TotalLikesByAuthor(c.Request.Context(), req.AccountID)
		if err != nil {
			apierror.Write(c, 500, err)
			return
		}
		followerCount, err := follows.CountFollowers(c.Request.Context(), req.AccountID)
		if err != nil {
			apierror.Write(c, 500, err)
			return
		}
		vloggerCount, err := follows.CountVloggers(c.Request.Context(), req.AccountID)
		if err != nil {
			apierror.Write(c, 500, err)
			return
		}

		c.JSON(200, account.GetProfileResponse{
			Account:    account.FindByIDResponse{ID: acc.ID, Username: acc.Username, AvatarURL: acc.AvatarURL, Bio: acc.Bio},
			VideoCount: videoCount, TotalLikes: totalLikes,
			FollowerCount: followerCount, VloggerCount: vloggerCount,
		})
	}
}

// normalizeNotificationToken 兼容原通知入口的查询令牌和裸令牌，并避免把查询令牌写入 Gin 日志。
func normalizeNotificationToken(c *gin.Context) {
	if strings.HasPrefix(c.Request.URL.Path, "/notification/") {
		query := c.Request.URL.Query()
		if query.Has("token") {
			if token := query.Get("token"); token != "" {
				c.Request.Header.Set("Authorization", "Bearer "+token)
			}
			query.Del("token")
			c.Request.URL.RawQuery = query.Encode()
			c.Request.RequestURI = c.Request.URL.RequestURI()
		}
		if token := c.GetHeader("Authorization"); token != "" && !strings.Contains(token, " ") {
			c.Request.Header.Set("Authorization", "Bearer "+token)
		}
	}
	c.Next()
}
