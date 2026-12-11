package db

import (
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/like"
	"github.com/mrussss/GoFeed/backend/internal/message"
	"github.com/mrussss/GoFeed/backend/internal/notification"
	"github.com/mrussss/GoFeed/backend/internal/social"
	"github.com/mrussss/GoFeed/backend/internal/video"

	"github.com/go-sql-driver/mysql"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func NewDB(dbcfg config.DatabaseConfig) (*gorm.DB, error) {
	dsn := mysql.NewConfig()
	dsn.User = dbcfg.User
	dsn.Passwd = dbcfg.Password
	dsn.Net = "tcp"
	dsn.Addr = net.JoinHostPort(dbcfg.Host, strconv.Itoa(dbcfg.Port))
	dsn.DBName = dbcfg.DBName
	dsn.Params = map[string]string{"charset": "utf8mb4"}
	dsn.ParseTime = true
	dsn.Loc = time.Local
	db, err := gorm.Open(gormmysql.New(gormmysql.Config{DSNConfig: dsn}), &gorm.Config{
		Logger: logger.New(log.New(os.Stderr, "", log.LstdFlags), logger.Config{
			SlowThreshold:        200 * time.Millisecond,
			LogLevel:             logger.Warn,
			ParameterizedQueries: true,
		}),
	})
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
