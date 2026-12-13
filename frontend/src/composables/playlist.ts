import { onUnmounted } from 'vue'
import type { FeedVideoItem } from '../api/types'

type Playlist = {
  items: FeedVideoItem[]
  more?: boolean
  loadMore?: () => Promise<void>
  error?: string
}

// 历史记录只保存引用。列表离开 KeepAlive 缓存后，链接仍能作为单条详情播放。
const lists = new Map<number, Playlist>()
let sequence = 0
export function registerPlaylist(list: Playlist) {
  const playlist = ++sequence
  lists.set(playlist, list)
  onUnmounted(() => lists.delete(playlist))
  return (id: number) => ({ path: '/video/' + id, state: { playlist } })
}

export function currentPlaylist() {
  return lists.get(history.state?.playlist)
}
