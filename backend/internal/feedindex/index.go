package feedindex

import (
	"fmt"
	"strconv"
)

const (
	GlobalTimelineKey       = "feed:index:global"
	GlobalTimelineLimit     = 1000
	followingTimestampWidth = 13
	videoIDWidth            = 20
	MaxTimestamp            = 9_999_999_999_999
)

// FollowingMember 将毫秒时间戳和视频 ID 编码为固定宽度字符串。
// ZSET 分数统一设为零，按字典序反向读取便可得到最新候选。
func FollowingMember(publishedAtMS int64, videoID uint) (string, error) {
	if publishedAtMS < 0 || publishedAtMS > MaxTimestamp || videoID == 0 {
		return "", fmt.Errorf("candidate outside following member format: timestamp=%d video=%d", publishedAtMS, videoID)
	}
	return fmt.Sprintf("%0*d:%0*d", followingTimestampWidth, publishedAtMS, videoIDWidth, videoID), nil
}

func ParseFollowingMember(member string) (int64, uint, error) {
	if len(member) != followingTimestampWidth+1+videoIDWidth || member[followingTimestampWidth] != ':' {
		return 0, 0, fmt.Errorf("invalid following member %q", member)
	}
	publishedAtMS, timeErr := strconv.ParseUint(member[:followingTimestampWidth], 10, 64)
	videoID, ok := parseFixedVideoID(member[followingTimestampWidth+1:])
	if timeErr != nil || !ok {
		return 0, 0, fmt.Errorf("invalid following member %q", member)
	}
	return int64(publishedAtMS), videoID, nil
}

func PopularityMember(videoID uint) string {
	return fmt.Sprintf("%0*d", videoIDWidth, videoID)
}

func ParsePopularityMember(member string) (uint, error) {
	if id, ok := parseFixedVideoID(member); ok {
		return id, nil
	}
	return 0, fmt.Errorf("invalid popularity member %q", member)
}

func parseFixedVideoID(member string) (uint, bool) {
	if len(member) != videoIDWidth {
		return 0, false
	}
	id, err := strconv.ParseUint(member, 10, strconv.IntSize)
	return uint(id), err == nil && id != 0
}

const (
	PopularityMinuteFormat = "200601021504"
	PopularityBucketKey    = "hot:video:minute:%s"
	PopularitySnapshotKey  = "hot:video:minute_snapshot:%s"
)

const (
	AuthorTimelineKey = "feed:index:author:%d"
	InboxKey          = "feed:index:inbox:%d"
	FollowingKey      = "feed:index:following:%d"
	ActiveKey         = "feed:index:active:%d"
	PullRequiredKey   = "feed:index:pull_required_authors"
	DeletedVideosKey  = "feed:index:deleted_videos"
	AuthorRepairKey   = "feed:index:author_repair"
	Ready             = "!"
)
