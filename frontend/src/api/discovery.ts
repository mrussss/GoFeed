import { postJson } from './client'
import type { Account, FeedVideoItem, Video } from './types'
export type Meta = {
  tags: string[] | null
  video_id: number
  author: Account
  comment_count: number
  is_following: boolean
}
export function metadata(video_ids: number[]) {
  return postJson<{ items: Meta[] }>('/video/displayMeta', { video_ids })
}
export async function exploreTopics() {
  const { tags } = await postJson<{ tags: { name: string }[] }>('/search/all', {
    topics_only: true,
    limit: 8,
  })
  return tags.map((t) => t.name)
}
export function topicPath(name: string) {
  return '/topic/' + encodeURIComponent(name)
}
export function search(keyword: string) {
  return postJson<{ users: Account[]; videos: Video[]; tags: { name: string }[] }>('/search/all', {
    keyword,
    limit: 30,
  })
}
export function topic(tag_name: string) {
  return postJson<{ video_list: FeedVideoItem[] }>('/feed/listByTag', { tag_name, limit: 50 })
}
export function profile(account_id: number) {
  return postJson<{
    account: Account
    total_likes: number
    video_count: number
    follower_count: number
    vlogger_count: number
  }>('/account/getProfile', { account_id })
}
export function relation(vlogger_id: number) {
  return postJson<{ is_following: boolean }>(
    '/social/isFollowing',
    { vlogger_id },
    { authRequired: true },
  )
}
export function removeVideo(id: number) {
  return postJson('/video/delete', { id }, { authRequired: true })
}
export function asFeed(v: Video): FeedVideoItem {
  return {
    ...v,
    author: { id: v.author_id, username: v.username },
    is_liked: false,
    create_time: Date.parse(v.create_time) / 1000,
  }
}
export function media(url?: string) {
  return url?.replace(/^https?:\/\/[^/]+\/static\//, '/static/') || ''
}
export function tags(text = '') {
  return [...new Set(text.match(/#[\p{L}\p{N}_]+/gu) || [])]
}
