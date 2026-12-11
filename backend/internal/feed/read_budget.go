package feed

import (
	"context"
	"errors"
	"time"
)

const (
	feedReadConcurrency = 8
	feedReadWait        = 20 * time.Millisecond
	feedQueryTimeout    = 250 * time.Millisecond
)

var ErrFeedReadOverloaded = errors.New("feed read overloaded")

// feedReadBudget 分别限制执行中和排队中的回源查询，防止 Redis 故障耗尽 MySQL 连接池。
type feedReadBudget struct {
	active  chan struct{}
	waiting chan struct{}
}

func newFeedReadBudget() feedReadBudget {
	return feedReadBudget{
		active:  make(chan struct{}, feedReadConcurrency),
		waiting: make(chan struct{}, feedReadConcurrency),
	}
}

func (budget feedReadBudget) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case budget.active <- struct{}{}:
		return nil
	default:
	}
	select {
	case budget.waiting <- struct{}{}:
		defer func() { <-budget.waiting }()
	default:
		return ErrFeedReadOverloaded
	}

	timer := time.NewTimer(feedReadWait)
	defer timer.Stop()
	select {
	case budget.active <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		if err := ctx.Err(); err != nil {
			return err
		}
		return ErrFeedReadOverloaded
	}
}

// readFeedFallbackMySQL 为一次回源或重建查询申请并发额度。
func readFeedFallbackMySQL[T any](ctx context.Context, budget feedReadBudget, query func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := budget.acquire(ctx); err != nil {
		return zero, err
	}
	defer func() { <-budget.active }()
	return readFeedMySQL(ctx, query)
}

// readFeedMySQL 为单次查询限制总时长，包含等待连接池的时间。
func readFeedMySQL[T any](ctx context.Context, query func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	queryCtx, cancel := context.WithTimeout(ctx, feedQueryTimeout)
	defer cancel()
	return query(queryCtx)
}
