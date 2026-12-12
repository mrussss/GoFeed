import { ref, watch } from 'vue'
import { API_BASE, postJson } from './client'
import { useAuthStore } from '../stores/auth'
export type Notice = {
  username: string
  avatar_url?: string
  id: number
  sender_id: number
  target_id: number
  type: string
  content: string
  is_read: boolean
  created_at: string
}
export const unread = ref(0),
  revision = ref(0)
export const list = () =>
  postJson<{ notifications: Notice[] }>('/notification/list', {}, { authRequired: true })
export async function mark(id?: number) {
  await postJson('/notification/markRead', { id }, { authRequired: true })
  revision.value++
}
// 令牌更新时关闭原连接。断流期间以数据库为准，重连后重新加载。
export function subscribe() {
  const auth = useAuthStore()
  watch(
    () => auth.token,
    (token, _, cleanup) => {
      unread.value = 0
      if (!token) return
      const controller = new AbortController()
      let timer = 0
      async function sync() {
        try {
          const res = await postJson<{ count: number }>(
            '/notification/unreadCount',
            {},
            { authRequired: true },
          )
          if (!controller.signal.aborted) unread.value = res.count
        } catch {
          /* 下一次轮询补偿 */
        }
      }
      async function connect() {
        try {
          const r = await fetch(API_BASE + '/notification/stream', {
            headers: { Authorization: 'Bearer ' + token },
            signal: controller.signal,
          })
          if (!r.ok || !r.body) throw Error()
          const reader = r.body.getReader()
          revision.value++
          const decoder = new TextDecoder()
          let pending = ''
          for (;;) {
            const { done, value } = await reader.read()
            if (done) break
            pending += decoder.decode(value, { stream: true })
            const events = pending.split('\n\n')
            pending = events.pop() || ''
            if (events.some((event) => event.startsWith('data:'))) revision.value++
          }
        } catch {
          /* 网络中断时重连 */
        }
        if (!controller.signal.aborted) {
          revision.value++
          timer = window.setTimeout(connect, 8000)
        }
      }
      const stop = watch(revision, sync, { immediate: true })
      const poll = window.setInterval(() => {
        if (!document.hidden) void sync()
      }, 30000)
      cleanup(() => {
        controller.abort()
        clearInterval(poll)
        clearTimeout(timer)
        stop()
      })
      void connect()
    },
    { immediate: true },
  )
}
