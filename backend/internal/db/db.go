package db

import (
	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/like"
	"feedsystem_video_go/internal/message"
	"feedsystem_video_go/internal/notification"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
	"fmt"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func NewDB(dbcfg config.DatabaseConfig) (*gorm.DB, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		dbcfg.User, dbcfg.Password, dbcfg.Host, dbcfg.Port, dbcfg.DBName)

	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, err
	}

	return db, nil
}

func AutoMigrate(db *gorm.DB) error {
	if err := db.AutoMigrate(
		&account.Account{}, &video.Video{}, &like.Like{}, &like.LikeRequestDedup{}, &video.Comment{},
		&social.Social{}, &video.AuthorFeedState{}, &video.OutboxMsg{}, &video.Tag{}, &video.VideoTag{},
		&message.Message{}, &notification.Notification{},
	); err != nil {
		return err
	}
	// 已有点赞缺少更新时间时用创建时间补齐，保留列表排序语义。
	return db.Exec("UPDATE likes SET updated_at = created_at WHERE updated_at IS NULL").Error
}

func CloseDB(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
