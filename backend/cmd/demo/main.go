// demo 仅在开发实例中运行，使用账号服务注册专用演示账号。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strings"

	"github.com/mrussss/GoFeed/backend/internal/account"
	"github.com/mrussss/GoFeed/backend/internal/config"
	"github.com/mrussss/GoFeed/backend/internal/db"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

func main() {
	var profiles []struct{ Name, Bio string }
	if err := json.NewDecoder(os.Stdin).Decode(&profiles); err != nil {
		log.Fatal(err)
	}
	password := os.Getenv("GOFEED_DEMO_PASSWORD")
	if len(password) < 16 || len(password) > 72 {
		log.Fatal("需要 16–72 字节的演示密码")
	}
	cfg, err := config.Load("configs/config.docker.yaml")
	if err != nil {
		log.Fatal(err)
	}
	conn, err := db.NewDB(cfg.Database)
	if err != nil {
		log.Fatal(err)
	}
	defer db.CloseDB(conn)
	svc := account.NewAccountService(account.NewAccountRepository(conn), nil)
	ctx := context.Background()
	for _, p := range profiles {
		if p.Name == "" || strings.TrimSpace(p.Bio) == "" {
			log.Fatal("缺少账号名或简介")
		}
		a, err := svc.FindByUsername(ctx, p.Name)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			err = svc.CreateAccount(ctx, &account.Account{Username: p.Name, Password: password, Bio: p.Bio})
			if err != nil {
				log.Fatal(err)
			}
			continue
		}
		if err != nil {
			log.Fatal(err)
		}
		if a.Username != p.Name || bcrypt.CompareHashAndPassword([]byte(a.Password), []byte(password)) != nil {
			log.Fatalf("同名账号不属于本次导入，停止：%s", p.Name)
		}
		if a.Bio != p.Bio {
			if a.Bio != "GoFeed 演示创作者 · "+p.Bio && a.Bio != "GoFeed 演示观众 · "+p.Bio {
				log.Fatalf("简介不匹配：%s", p.Name)
			}
			if err := conn.Model(a).Where("bio = ?", a.Bio).Update("bio", p.Bio).Error; err != nil {
				log.Fatal(err)
			}
		}
	}
}
