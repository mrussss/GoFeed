import { postJson } from './client'
import type { Comment } from './types'
export type Cursor = { created_at: string; id: number }
export const comments = (video_id: number, cursor?: Cursor) =>
  postJson<{ items: Comment[]; total: number; next_cursor?: Cursor }>('/comment/list', {
    video_id,
    cursor,
  })
export const publish = (video_id: number, content: string) =>
  postJson<{ comment: Comment; avatar_url: string }>(
    '/comment/publish',
    { video_id, content },
    { authRequired: true },
  )
export const remove = (comment_id: number) =>
  postJson('/comment/delete', { comment_id }, { authRequired: true })
