package config

import (
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"unicode"

	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Server              ServerConfig          `yaml:"server"`
	Database            DatabaseConfig        `yaml:"database"`
	Redis               RedisConfig           `yaml:"redis"`
	KafkaBrokers        []string              `yaml:"kafka_brokers"`
	FollowingFeed       FollowingFeedConfig   `yaml:"following_feed"`
	FollowingFanout     FollowingFanoutConfig `yaml:"following_fanout"`
	ObservabilityConfig ObservabilityConfig   `yaml:"observability"`
}

type FollowingFeedConfig struct {
	LowThreshold     int64 `yaml:"low_threshold"`
	InitialThreshold int64 `yaml:"initial_threshold"`
	HighThreshold    int64 `yaml:"high_threshold"`
}

func DefaultFollowingFeedConfig() FollowingFeedConfig {
	return FollowingFeedConfig{LowThreshold: 9000, InitialThreshold: 10000, HighThreshold: 11000}
}

type FollowingFanoutConfig struct {
	InboxMaxLen int64 `yaml:"inbox_max_len"`
	// 沿用原配置字段，让已有部署继续读取相同的时间线容量。
	AuthorTimelineMaxLen int64 `yaml:"author_outbox_max_len"`
	BatchSize            int   `yaml:"batch_size"`
}

func DefaultFollowingFanoutConfig() FollowingFanoutConfig {
	return FollowingFanoutConfig{InboxMaxLen: 1000, AuthorTimelineMaxLen: 500, BatchSize: 2000}
}

type ServerConfig struct {
	Port int `yaml:"port"`
}

type DatabaseConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	DBName   string `yaml:"dbname"`
}

type RedisConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type ObservabilityConfig struct {
	Pprof PprofConfig `yaml:"pprof"`
}
type PprofConfig struct {
	Enabled    bool   `yaml:"enabled"`
	APIAddr    string `yaml:"api_addr"`
	WorkerAddr string `yaml:"worker_addr"`
}

func Load(filename string) (Config, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return Config{}, fmt.Errorf("failed to read config file: %w", err)
	}

	cfg := Config{FollowingFeed: DefaultFollowingFeedConfig(), FollowingFanout: DefaultFollowingFanoutConfig()}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", filename, err)
	}
	thresholds := cfg.FollowingFeed
	if thresholds.LowThreshold < 0 || thresholds.LowThreshold >= thresholds.InitialThreshold || thresholds.InitialThreshold >= thresholds.HighThreshold {
		return Config{}, errors.New("following_feed requires 0 <= low_threshold < initial_threshold < high_threshold")
	}
	if fanout := cfg.FollowingFanout; fanout.InboxMaxLen <= 0 || fanout.AuthorTimelineMaxLen <= 0 || fanout.BatchSize <= 0 {
		return Config{}, errors.New("following_fanout requires positive index limits and batch_size")
	}

	if err := applyEnvOverrides(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) error {
	for _, setting := range []struct {
		name string
		dest *int
		min  int
		max  int
	}{
		{"SERVER_PORT", &cfg.Server.Port, 1, 65535},
		{"MYSQL_PORT", &cfg.Database.Port, 1, 65535},
		{"REDIS_PORT", &cfg.Redis.Port, 1, 65535},
		{"REDIS_DB", &cfg.Redis.DB, 0, int(^uint(0) >> 1)},
	} {
		if value := os.Getenv(setting.name); value != "" {
			number, err := strconv.Atoi(value)
			if err != nil || number < setting.min || number > setting.max {
				return fmt.Errorf("%s must be an integer between %d and %d", setting.name, setting.min, setting.max)
			}
			*setting.dest = number
		}
	}
	if v := os.Getenv("MYSQL_HOST"); v != "" {
		cfg.Database.Host = v
	}
	if v := os.Getenv("MYSQL_USER"); v != "" {
		cfg.Database.User = v
	}
	if v := os.Getenv("MYSQL_ROOT_PASSWORD"); v != "" {
		cfg.Database.Password = v
	}
	if v := os.Getenv("MYSQL_PASSWORD"); v != "" {
		cfg.Database.Password = v
	}
	if v := os.Getenv("MYSQL_DATABASE"); v != "" {
		cfg.Database.DBName = v
	}
	if v := os.Getenv("REDIS_HOST"); v != "" {
		cfg.Redis.Host = v
	}
	if v := os.Getenv("REDIS_PASSWORD"); v != "" {
		cfg.Redis.Password = v
	}
	if v, ok := os.LookupEnv("KAFKA_BROKERS"); ok {
		cfg.KafkaBrokers = strings.FieldsFunc(v, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	} else if os.Getenv("GOFEED_ENV_FILE") != "" {
		// 本机进程在 Compose 网络外连接 Kafka，优先使用显式的 KAFKA_BROKERS。
		if value := os.Getenv("KAFKA_HOST_PORT"); value != "" {
			port, err := strconv.Atoi(value)
			if err != nil || port < 1 || port > 65535 {
				return errors.New("KAFKA_HOST_PORT must be an integer between 1 and 65535")
			}
			cfg.KafkaBrokers = []string{net.JoinHostPort("127.0.0.1", strconv.Itoa(port))}
		}
	}
	return nil
}

// LoadStartup 先读取 dotenv，再用环境变量覆盖 YAML；进程已有变量优先。
func LoadStartup() (Config, error) {
	envFile := os.Getenv("GOFEED_ENV_FILE")
	if envFile == "" {
		envFile = ".env"
	}
	if err := godotenv.Load(envFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		// 解析错误可能带出原始配置行，日志只记录文件路径。
		return Config{}, fmt.Errorf("cannot load dotenv file %q", envFile)
	}
	if filename := os.Getenv("CONFIG_PATH"); filename != "" {
		return Load(filename)
	}
	const filename = "configs/config.yaml"
	cfg, err := Load(filename)
	if !errors.Is(err, os.ErrNotExist) {
		return cfg, err
	}
	log.Printf("缺少默认配置 %s，使用本机开发配置", filename)
	cfg = DefaultLocalConfig()
	if err := applyEnvOverrides(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func DefaultLocalConfig() Config {
	cfg := Config{
		KafkaBrokers:    []string{"127.0.0.1:9092"},
		FollowingFeed:   DefaultFollowingFeedConfig(),
		FollowingFanout: DefaultFollowingFanoutConfig(),
		Server: ServerConfig{
			Port: 8080,
		},
		Database: DatabaseConfig{
			Host:     "localhost",
			Port:     3306,
			User:     "root",
			Password: "123456",
			DBName:   "feedsystem",
		},
		Redis: RedisConfig{
			Host:     "localhost",
			Port:     6379,
			Password: "123456",
			DB:       0,
		},
		ObservabilityConfig: ObservabilityConfig{
			Pprof: PprofConfig{
				Enabled:    true,
				APIAddr:    "localhost:6060",
				WorkerAddr: "localhost:6061",
			},
		},
	}
	return cfg
}
