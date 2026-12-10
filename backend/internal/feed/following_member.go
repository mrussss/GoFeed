package feed

import "feedsystem_video_go/internal/feedindex"

const maxFollowingTimestamp = feedindex.MaxTimestamp

// FollowingMember 编码同分 ZSET 使用的复合成员。
func FollowingMember(publishedAtMS int64, videoID uint) (string, error) {
	return feedindex.FollowingMember(publishedAtMS, videoID)
}

func ParseFollowingMember(member string) (int64, uint, error) {
	return feedindex.ParseFollowingMember(member)
}
