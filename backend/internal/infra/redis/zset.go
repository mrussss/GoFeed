package redis

import (
	"context"
	"errors"
	"time"

	redis "github.com/redis/go-redis/v9"
)

func (c *Client) ZincrBy(ctx context.Context, key string, member string, score float64) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.rdb.ZIncrBy(ctx, key, score, member).Err()
}

func (c *Client) ZAdd(ctx context.Context, key string, members ...redis.Z) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.rdb.ZAdd(ctx, key, members...).Err()
}

func (c *Client) ZRem(ctx context.Context, key string, member string) error {
	if c == nil || c.rdb == nil {
		return errors.New("redis client not initialized")
	}
	return c.rdb.ZRem(ctx, key, member).Err()
}

func (c *Client) ZRemRangeByRank(ctx context.Context, key string, start int64, stop int64) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.rdb.ZRemRangeByRank(ctx, key, start, stop).Err()
}

func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.rdb.Expire(ctx, key, ttl).Err()
}

func (c *Client) ZUnionStore(ctx context.Context, dst string, keys []string, aggregate string) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.rdb.ZUnionStore(ctx, dst, &redis.ZStore{
		Keys:      keys,
		Aggregate: aggregate,
	}).Err()
}

func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	if c == nil || c.rdb == nil {
		return false, nil
	}
	n, err := c.rdb.Exists(ctx, key).Result()
	return n > 0, err
}

func (c *Client) ZRevRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	if c == nil || c.rdb == nil {
		return nil, nil
	}
	return c.rdb.ZRevRange(ctx, key, start, stop).Result()
}

// ZRevRangeByLexBatch 按字典序倒序读取同分 ZSET，使用排他的 before 边界。
func (c *Client) ZRevRangeByLexBatch(ctx context.Context, keys []string, before string, count int64) ([][]string, error) {
	if c == nil || c.rdb == nil {
		return nil, errors.New("redis client not initialized")
	}
	rangeBy := reverseLexRange(before, count)
	ranges := make([]*redis.StringSliceCmd, 0, len(keys))
	_, err := c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, key := range keys {
			ranges = append(ranges, pipe.ZRevRangeByLex(ctx, key, rangeBy))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	members := make([][]string, len(ranges))
	for i, cmd := range ranges {
		members[i] = cmd.Val()
	}
	return members, nil
}

func (c *Client) ZRevRangeByLex(ctx context.Context, key, before string, count int64) ([]string, error) {
	if c == nil || c.rdb == nil {
		return nil, errors.New("redis client not initialized")
	}
	return c.rdb.ZRevRangeByLex(ctx, key, reverseLexRange(before, count)).Result()
}

func reverseLexRange(before string, count int64) *redis.ZRangeBy {
	max := "+"
	if before != "" {
		max = "(" + before
	}
	return &redis.ZRangeBy{Min: "-", Max: max, Count: count}
}
