package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/video"
)

const (
	videoLocalTTL = 5 * time.Second
	videoRedisTTL = 60 * time.Second
)

// GetVideoByIDs 依次查进程内缓存、Redis 和 MySQL，最后按调用方给出的 ID 顺序组装结果。
// Redis 批量读取失败时，将未命中项交给受并发额度限制的 MySQL 路径。
func (f *FeedService) GetVideoByIDs(ctx context.Context, videoIDs []uint) ([]*video.Video, error) {
	videos := make(map[uint]*video.Video, len(videoIDs))
	seen := make(map[uint]struct{}, len(videoIDs))
	var missing []uint
	for _, id := range videoIDs {
		if _, ok := seen[id]; id == 0 || ok {
			continue
		}
		seen[id] = struct{}{}
		if v := f.localVideo(id); v != nil {
			videos[id] = v
		} else {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return buildOrderedResult(videoIDs, videos), nil
	}

	if f.rediscache != nil {
		missing = f.readRedisVideos(ctx, missing, videos)
	}
	if len(missing) > 0 {
		// 按 ID 集合合并回源，同一批 ID 的不同排列共享查询。
		slices.Sort(missing)
		key := fmt.Sprint("sf:entities:", missing)
		// 共享查询使用发起者的上下文。其他请求可以停止等待，但不会取消正在执行的查询。
		flight := f.requestGroup.DoChan(key, func() (interface{}, error) {
			return f.loadVideoBatch(ctx, missing)
		})
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-flight:
			if result.Err != nil {
				return nil, result.Err
			}
			for _, v := range result.Val.([]*video.Video) {
				copied := *v
				videos[v.ID] = &copied
			}
		}
	}
	return buildOrderedResult(videoIDs, videos), nil
}

func (f *FeedService) localVideo(id uint) *video.Video {
	if entry, ok := f.localcache.Get(f.videoEntityKey(id)); ok {
		if v, ok := entry.(video.Video); ok {
			return &v
		}
	}
	return nil
}

func (f *FeedService) EvictVideo(id uint) {
	f.localcache.Delete(f.videoEntityKey(id))
}

func (f *FeedService) videoEntityKey(id uint) string {
	return f.rediscache.Key("video:entity:%d", id)
}

func (f *FeedService) readRedisVideos(ctx context.Context, ids []uint, videos map[uint]*video.Video) []uint {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = f.videoEntityKey(id)
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	results, err := f.rediscache.MGet(cacheCtx, keys...)
	cancel()
	if err != nil {
		log.Printf("feed video MGET failed: %v", err)
		return ids
	}

	missing := ids[:0]
	for i, entry := range results {
		id := ids[i]
		var v video.Video
		if payload, ok := entry.(string); ok && json.Unmarshal([]byte(payload), &v) == nil && v.ID == id {
			f.localcache.Set(keys[i], v, videoLocalTTL)
			videos[id] = &v
		} else {
			missing = append(missing, id)
		}
	}
	return missing
}

func (f *FeedService) loadVideoBatch(ctx context.Context, ids []uint) ([]*video.Video, error) {
	videos := make([]*video.Video, 0, len(ids))
	missing := make([]uint, 0, len(ids))
	for _, id := range ids {
		// 等待合并查询期间，之前的查询可能已回填 L1。
		if v := f.localVideo(id); v != nil {
			videos = append(videos, v)
		} else {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return videos, nil
	}
	rows, err := readFeedFallbackMySQL(ctx, f.reads, func(queryCtx context.Context) ([]*video.Video, error) {
		return f.repo.GetByIDs(queryCtx, missing)
	})
	if err != nil {
		return nil, err
	}

	values := make(map[string][]byte, len(rows))
	for _, v := range rows {
		key := f.videoEntityKey(v.ID)
		f.localcache.Set(key, *v, videoLocalTTL)
		if f.rediscache != nil {
			if payload, err := json.Marshal(v); err == nil {
				values[key] = payload
			}
		}
	}
	if len(values) > 0 {
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if err := f.rediscache.SetBytesBatch(cacheCtx, values, videoRedisTTL); err != nil {
			log.Printf("feed video cache fill failed: %v", err)
		}
	}
	return append(videos, rows...), nil
}

func buildOrderedResult(orderedIDs []uint, dataMap map[uint]*video.Video) []*video.Video {
	res := make([]*video.Video, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		if v, exists := dataMap[id]; exists && v != nil {
			res = append(res, v)
		}
	}
	return res
}
