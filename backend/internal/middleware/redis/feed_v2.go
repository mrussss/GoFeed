package redis

import (
	"context"
	"strconv"
	"strings"

	"feedsystem_video_go/internal/feedindex"

	redis "github.com/redis/go-redis/v9"
)

func (c *Client) SetMembers(ctx context.Context, key string, values ...any) error {
	return c.rdb.SAdd(ctx, c.keyPrefix+key, values...).Err()
}

// CheckFeedSet checks readiness with the same command as the membership lookup.
func (c *Client) CheckFeedSet(ctx context.Context, key string, ids []uint) ([]bool, bool, error) {
	members := make([]any, len(ids)+1)
	members[0] = feedindex.Ready
	for i, id := range ids {
		members[i+1] = id
	}
	found, err := c.rdb.SMIsMember(ctx, c.keyPrefix+key, members...).Result()
	if err != nil {
		return nil, false, err
	}
	return found[1:], found[0], nil
}

var activateFeed = redis.NewScript(`
local since = redis.call('GET', KEYS[1])
local inbox = redis.call('ZRANGE', KEYS[2], 0, 0)[1]
local first = not since or not inbox
if first then
  local now = redis.call('TIME')
  since = now[1] * 1000 + math.floor(now[2] / 1000) + 1
  if not inbox then redis.call('ZADD', KEYS[2], 0, '!') end
end
redis.call('SET', KEYS[1], since, 'EX', 86400)
return {since, first and 1 or 0}
`)

func (c *Client) ActivateFeed(ctx context.Context, user uint) (int64, bool, error) {
	result, err := activateFeed.Run(ctx, c.rdb, []string{
		c.Key(feedindex.ActiveKey, user), c.Key(feedindex.InboxKey, user),
	}).Slice()
	if err != nil {
		return 0, false, err
	}
	switch since := result[0].(type) {
	case string:
		ms, err := strconv.ParseInt(since, 10, 64)
		return ms, result[1] == int64(1), err
	default:
		return since.(int64), result[1] == int64(1), nil
	}
}

// The lowest member is metadata: "!" for ready or "!<member>" for the
// greatest member ever removed by trimming. Deletes cannot erase that boundary.
const appendFeedIndex = `
local metadata = redis.call('ZRANGE', KEYS[1], 0, 0)[1]
if not metadata or string.sub(metadata, 1, 1) ~= '!' then
  if ARGV[1] == '0' then return 0 end
  if metadata then redis.call('DEL', KEYS[1]) end
  metadata = '!'
  redis.call('ZADD', KEYS[1], 0, metadata)
end
local max = tonumber(ARGV[2])
for i=3,#ARGV,2 do
  if ARGV[i] > string.sub(metadata, 2) and redis.call('SISMEMBER', KEYS[2], ARGV[i+1]) == 0 then
    redis.call('ZADD', KEYS[1], 0, ARGV[i])
  end
end
local excess = redis.call('ZCARD', KEYS[1]) - 1 - max
if excess > 0 then
  local boundary = redis.call('ZRANGE', KEYS[1], excess, excess)[1]
  redis.call('ZREMRANGEBYRANK', KEYS[1], 0, excess)
  redis.call('ZADD', KEYS[1], 0, '!' .. boundary)
end
return 1
`

var addFeedIndex = redis.NewScript(appendFeedIndex)

type IndexedVideo struct {
	Member string
	ID     uint
}

func (c *Client) WriteAuthorTimeline(ctx context.Context, author uint, max int64, initialize bool, videos []IndexedVideo) (bool, error) {
	args := make([]any, 0, 2+2*len(videos))
	flag := "0"
	if initialize {
		flag = "1"
	}
	args = append(args, flag, max)
	for _, video := range videos {
		args = append(args, video.Member, video.ID)
	}
	ok, err := addFeedIndex.Run(ctx, c.rdb, []string{
		c.Key(feedindex.AuthorTimelineKey, author), c.Key(feedindex.DeletedVideosKey),
	}, args...).Int()
	return ok == 1, err
}

// Recheck the exact activation period inside Redis so expired or replaced
// markers cannot leave a hole in a newer Inbox period.
var pushFeedInbox = redis.NewScript(`
local since = redis.call('GET', KEYS[3])
if not since or tonumber(since) > tonumber(ARGV[5]) then return 0 end
table.remove(ARGV, 5)
` + appendFeedIndex)

func (c *Client) PushFeedInboxes(ctx context.Context, users []uint, max int64, video IndexedVideo, publishedAt int64) error {
	keys := make([]string, len(users))
	for i, user := range users {
		keys[i] = c.Key(feedindex.ActiveKey, user)
	}
	active, err := c.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return err
	}
	write := func() error {
		_, err := c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
			for i, value := range active {
				if value == nil {
					continue
				}
				pushFeedInbox.EvalSha(ctx, pipe, []string{
					c.Key(feedindex.InboxKey, users[i]), c.Key(feedindex.DeletedVideosKey), keys[i],
				}, "0", max, video.Member, video.ID, publishedAt)
			}
			return nil
		})
		return err
	}
	err = write()
	if redis.HasErrorPrefix(err, "NOSCRIPT") {
		if err := pushFeedInbox.Load(ctx, c.rdb).Err(); err != nil {
			return err
		}
		return write()
	}
	return err
}

func (c *Client) DeleteFeedVideo(ctx context.Context, author, id uint, member string) error {
	return c.deleteFeedVideo(ctx, id, member, c.Key(feedindex.AuthorTimelineKey, author), c.Key(feedindex.GlobalTimelineKey))
}

func (c *Client) DeleteFollowingFeedVideo(ctx context.Context, author, id uint, member string) error {
	return c.deleteFeedVideo(ctx, id, member, c.Key(feedindex.AuthorTimelineKey, author))
}

func (c *Client) DeleteGlobalFeedVideo(ctx context.Context, id uint, member string) error {
	return c.deleteFeedVideo(ctx, id, member, c.Key(feedindex.GlobalTimelineKey))
}

func (c *Client) deleteFeedVideo(ctx context.Context, id uint, member string, timelines ...string) error {
	_, err := c.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.SAdd(ctx, c.Key(feedindex.DeletedVideosKey), id)
		for _, key := range timelines {
			pipe.ZRem(ctx, key, member)
		}
		pipe.Del(ctx, c.Key("video:detail:id=%d", id), c.Key("video:entity:%d", id))
		return nil
	})
	return err
}

var addGlobalFeedVideo = redis.NewScript(`
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 0 then
  redis.call('ZADD', KEYS[1], 0, ARGV[1])
  redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -tonumber(ARGV[3])-1)
end
return 1
`)

func (c *Client) AddGlobalFeedVideo(ctx context.Context, video IndexedVideo) error {
	return addGlobalFeedVideo.Run(ctx, c.rdb, []string{
		c.Key(feedindex.GlobalTimelineKey), c.Key(feedindex.DeletedVideosKey),
	}, video.Member, video.ID, feedindex.GlobalTimelineLimit).Err()
}

type FeedRange struct {
	Key    string
	Before string
}

type FeedRangeResult struct {
	Members   []string
	Ready     bool
	Truncated string
	More      bool
}

func (c *Client) ReadFeedRanges(ctx context.Context, ranges []FeedRange, count int) ([]FeedRangeResult, error) {
	if len(ranges) == 0 {
		return nil, nil
	}
	commands := make([]*redis.StringSliceCmd, len(ranges))
	common := reverseLexRange(ranges[0].Before, int64(count))
	_, err := c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, source := range ranges {
			lex := common
			if source.Before != ranges[0].Before {
				lex = reverseLexRange(source.Before, int64(count))
			}
			commands[i] = pipe.ZRevRangeByLex(ctx, source.Key, lex)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]FeedRangeResult, len(ranges))
	for i, command := range commands {
		members := command.Val()
		if n := len(members); n != 0 {
			if boundary, ready := strings.CutPrefix(members[n-1], feedindex.Ready); ready {
				out[i] = FeedRangeResult{Members: members[:n-1], Ready: true, Truncated: boundary}
			} else if n == count {
				out[i] = FeedRangeResult{Members: members, Ready: true, More: true}
			}
		}
	}
	return out, nil
}

func (c *Client) MarkFeedSetsReady(ctx context.Context) error {
	_, err := c.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.SAdd(ctx, c.Key(feedindex.PullRequiredKey), feedindex.Ready)
		pipe.SAdd(ctx, c.Key(feedindex.DeletedVideosKey), feedindex.Ready)
		return nil
	})
	return err
}

const authorRepairKey = "feed:v2:author_timeline_repair"

func (c *Client) QueueAuthorRepairs(ctx context.Context, authors []any) error {
	return c.rdb.SAdd(ctx, c.Key(authorRepairKey), authors...).Err()
}

func (c *Client) PendingAuthorRepairs(ctx context.Context, count int64) ([]string, error) {
	return c.rdb.SRandMemberN(ctx, c.Key(authorRepairKey), count).Result()
}

func (c *Client) FinishAuthorRepair(ctx context.Context, author uint) error {
	return c.rdb.SRem(ctx, c.Key(authorRepairKey), author).Err()
}
