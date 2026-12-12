import { computed, reactive } from 'vue'
import { ApiError } from '../api/client'
import * as likeApi from '../api/like'
import type { LikeCommand } from '../api/like'
import { useAuthStore } from '../stores/auth'
import { useSocialStore } from '../stores/social'
import { useToastStore } from '../stores/toast'

type LikeItem = { id: number; is_liked: boolean; likes_count: number }
type Pending = { intent: LikeCommand; beforeLiked: boolean; beforeCount: number; uncertain: boolean }
type Saved = { pending?: Pending }
const sending = reactive<Record<string, boolean>>({})
const displays = reactive<Record<string, { liked: boolean; count: number; acceptedAt?: number }>>({})
const storageKey = (accountId: number, videoId: number) =>
  `gofeed:like-command:v1:${accountId}:${videoId}`

function readSaved(key: string): Saved {
  const raw = localStorage.getItem(key)
  if (!raw) return {}
  const saved = JSON.parse(raw) as Saved
  const intent = saved.pending?.intent
  if (
    intent &&
    (!/^[0-9a-f]{32}$/.test(intent.request_id) ||
      !Number.isSafeInteger(intent.video_id) ||
      intent.video_id <= 0 ||
      typeof intent.desired_liked !== 'boolean')
  ) {
    throw new Error('本地点赞请求损坏，请检查浏览器存储')
  }
  return saved
}

export function useLikeFollow(needLogin: () => void) {
  const auth = useAuthStore()
  const social = useSocialStore()
  const toast = useToastStore()

  const likeBusy = computed(() => {
    const prefix = `gofeed:like-command:v1:${auth.claims?.account_id}:`
    return Object.fromEntries(
      Object.entries(sending)
        .filter(([key]) => key.startsWith(prefix))
        .map(([key, busy]) => [key.slice(prefix.length), busy]),
    )
  })
  const followBusy = reactive<Record<string, boolean>>({})

  // 页面收到 Feed 或详情时同步点赞状态。延迟返回的读取不能覆盖待确认的操作，
  // 也不能立刻覆盖本会话刚受理的乐观状态。
  function protectLike(item: LikeItem, fromRead = false) {
    const accountId = auth.claims?.account_id
    if (!accountId) return item
    const key = storageKey(accountId, item.id)
    let display = displays[key]
    if (!display) {
      try {
        const pending = readSaved(key).pending
        if (pending)
          display = displays[key] = {
            liked: pending.intent.desired_liked,
            count: Math.max(0, pending.beforeCount + (pending.intent.desired_liked ? 1 : -1)),
          }
      } catch {
        /* 本地持久化不可用时，用户发起新操作会收到明确的错误提示。 */
      }
    }
    // 命令受理后短暂保留乐观状态，之后由新查询同步服务端结果。
    // 受理结果仍未知的命令保留原 request_id，直至重试得到明确结果。
    if (
      fromRead &&
      display?.acceptedAt !== undefined &&
      (item.is_liked === display.liked || Date.now() - display.acceptedAt >= 60_000)
    ) {
      delete displays[key]
      return item
    }
    if (display) {
      item.is_liked = display.liked
      item.likes_count = display.count
    }
    return item
  }

  async function toggleLike(item: LikeItem) {
    if (!auth.isLoggedIn) return needLogin()
    const accountId = auth.claims?.account_id
    if (!accountId) return
    const key = storageKey(accountId, item.id)
    if (sending[key]) return
    sending[key] = true
    let saved: Saved | undefined
    let pending: Pending | undefined
    let wasUncertain = false
    let sent = false
    try {
      saved = readSaved(key)
      pending = saved.pending
      wasUncertain = !!pending?.uncertain
      if (!pending) {
        const bytes = crypto.getRandomValues(new Uint8Array(16))
        const requestId = Array.from(bytes, (n) => n.toString(16).padStart(2, '0')).join('')
        pending = {
          intent: {
            request_id: requestId,
            video_id: item.id,
            desired_liked: !item.is_liked,
          },
          beforeLiked: item.is_liked,
          beforeCount: item.likes_count,
          uncertain: true,
        }
        saved = { pending }
      }
      // 先持久化请求，再更新页面和发送。页面意外关闭后，下次点击仍可重试原操作。
      localStorage.setItem(key, JSON.stringify(saved))
      displays[key] = {
        liked: pending.intent.desired_liked,
        count: Math.max(0, pending.beforeCount + (pending.intent.desired_liked ? 1 : -1)),
      }
      protectLike(item)
      sent = true
      await likeApi.sendCommand(pending.intent, accountId)
      localStorage.removeItem(key)
      displays[key]!.acceptedAt = Date.now()
      if (auth.claims?.account_id === accountId)
        toast.info(pending.intent.desired_liked ? '已点赞，正在同步' : '已取消点赞，正在同步')
    } catch (e) {
      const definite = e instanceof ApiError && e.status >= 400 && e.status < 500 && e.status !== 408
      if (saved && pending) {
        if (definite && !wasUncertain) {
          // 同步监听器运行期间保留回滚状态，避免从持久化数据恢复已经拒绝的乐观操作。
          displays[key] = {
            liked: pending.beforeLiked,
            count: pending.beforeCount,
            acceptedAt: Date.now(),
          }
          try {
            localStorage.removeItem(key)
          } catch {
            /* 删除失败时，待确认请求仍保留在本地存储。 */
          }
          if (auth.claims?.account_id === accountId) protectLike(item)
        }
        // 网络错误、5xx 或先前结果未知时保留待处理请求，下次点击继续重试同一请求。
      }
      if (auth.claims?.account_id === accountId) {
        toast.error(
          !sent || (definite && !wasUncertain)
            ? e instanceof Error
              ? e.message
              : String(e)
            : '接收结果未知，再次点击将重试原操作',
        )
      }
    } finally {
      sending[key] = false
    }
  }

  async function toggleFollow(authorId: number) {
    if (!auth.isLoggedIn) return needLogin()
    const key = String(authorId)
    if (followBusy[key]) return
    followBusy[key] = true
    try {
      if (social.isFollowing(authorId)) {
        await social.unfollow(authorId)
        toast.info('已取关')
      } else {
        await social.follow(authorId)
        toast.success('已关注')
      }
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : String(e)
      toast.error(msg)
    } finally {
      followBusy[key] = false
    }
  }

  async function share(item: { id: number }) {
    const url = `${location.origin}/video/${item.id}`
    try {
      await navigator.clipboard.writeText(url)
      toast.success('链接已复制')
    } catch {
      window.prompt('复制链接', url)
    }
  }

  return { likeBusy, followBusy, toggleLike, protectLike, toggleFollow, share }
}
