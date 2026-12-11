package integration_test

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm/logger"
)

type sqlCounter struct {
	logger.Interface
	queries atomic.Uint64
}

func (p *sqlCounter) Trace(context.Context, time.Time, func() (string, int64), error) {
	p.queries.Add(1)
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
func redisCalls(ctx context.Context, raw *goredis.Client, command string) uint64 {
	info := raw.Info(ctx, "commandstats").Val()
	_, tail, ok := strings.Cut(info, "cmdstat_"+command+":calls=")
	if !ok {
		return 0
	}
	value, _, _ := strings.Cut(tail, ",")
	n, _ := strconv.ParseUint(value, 10, 64)
	return n
}
