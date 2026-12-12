import { defineStore } from 'pinia'
import { ref } from 'vue'
import * as api from '../api/social'
import { useAuthStore } from './auth'
export const useSocialStore = defineStore('social', () => {
  const status = ref<Record<number, boolean>>({})
  const auth = useAuthStore()
  async function set(id: number, value: boolean) {
    const me = auth.claims?.account_id
    await (value ? api.follow : api.unfollow)(id)
    if (me === auth.claims?.account_id) status.value[id] = value
  }
  return {
    status,
    clear: () => (status.value = {}),
    isFollowing: (id: number) => status.value[id] === true,
    follow: (id: number) => set(id, true),
    unfollow: (id: number) => set(id, false),
  }
})
