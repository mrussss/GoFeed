<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useRouter, useRoute } from 'vue-router'
import {
  House,
  UsersRound,
  Compass,
  UserRound,
  Search,
  Plus,
  Bell,
  Settings,
  Mail,
  LogOut,
  Hash,
  Keyboard,
  X,
} from 'lucide-vue-next'
import { useAuthStore } from '../stores/auth'
import { useSocialStore } from '../stores/social'
import { useToastStore } from '../stores/toast'
import { findById, logout } from '../api/account'
import { subscribe, unread } from '../api/notification'
import { listLatest } from '../api/feed'
import { tags } from '../api/discovery'
import type { Account } from '../api/types'
import UserAvatar from './UserAvatar.vue'
const auth = useAuthStore(),
  social = useSocialStore(),
  toast = useToastStore(),
  router = useRouter(),
  route = useRoute()
const user = ref<Account>(),
  q = ref(''),
  menu = ref(false),
  help = ref<HTMLDialogElement>(),
  topics = ref<string[]>([])
const id = computed(() => auth.claims?.account_id)
const links = computed(() => [
  { icon: House, name: '推荐', to: '/' },
  { icon: UsersRound, name: '关注', to: '/following' },
  { icon: Compass, name: '发现', to: '/discover' },
  { icon: UserRound, name: '我的', to: id.value ? '/u/' + id.value : '/account' },
])
watch(
  () => route.fullPath,
  () => {
    menu.value = false
    q.value = String(route.query.q || '')
  },
  { immediate: true },
)
watch(id, () => {
  social.clear()
  user.value = undefined
  if (!id.value && route.meta.requiresAuth)
    router.replace({ path: '/account', query: { redirect: route.fullPath } })
})
watch(
  [id, () => route.path, () => auth.token],
  async () => {
    const current = id.value
    if (current)
      try {
        const a = await findById(current)
        if (current === id.value) user.value = a
      } catch {
        user.value = undefined
      }
  },
  { immediate: true },
)
listLatest({ limit: 15 })
  .then(
    (r) =>
      (topics.value = [...new Set(r.video_list.flatMap((v) => tags(v.description).slice(0, 1)))].slice(
        0,
        5,
      )),
  )
  .catch(() => {})
subscribe()
function search() {
  if (!q.value.trim()) return toast.info('输入作品、创作者或话题')
  router.push({ path: '/search', query: { q: q.value.trim().replace(/^#/, '') } })
}
async function leave() {
  try {
    await logout()
  } catch {
    toast.error('退出请求失败，已清除本地登录信息')
  } finally {
    menu.value = false
    auth.clearTokens()
    router.replace('/')
  }
}
</script>
<template>
  <header>
    <RouterLink class="brand" to="/" aria-label="GoFeed 首页"
      ><svg width="36" height="36" viewBox="0 0 36 36" fill="none">
        <path d="M12 5Q4 1 4 10V26Q4 35 12 31L30 21Q35 18 30 15Z" fill="currentColor" />
        <path
          d="M13 13L22 18L13 23"
          stroke="#141517"
          stroke-width="3.6"
          stroke-linecap="round"
          stroke-linejoin="round"
        /></svg
      ><strong>GoFeed</strong></RouterLink
    >
    <form class="search row" @submit.prevent="search">
      <input
        v-model="q"
        maxlength="64"
        aria-label="全站搜索"
        placeholder="搜索作品、创作者、话题"
      /><button class="icon" aria-label="搜索"><Search /></button>
    </form>
    <div class="row toolbar">
      <RouterLink to="/video" aria-label="发布视频" class="primary btn"
        ><Plus /> <span>发布视频</span></RouterLink
      >
      <RouterLink to="/notifications" class="icon" aria-label="通知"
        ><Bell /><small v-if="unread" class="badge">{{
          unread > 99 ? '99+' : unread
        }}</small></RouterLink
      >
      <button v-if="id" class="icon" aria-label="账号菜单" @click="menu = !menu">
        <UserAvatar :user="user" />
      </button>
      <RouterLink
        v-else
        class="btn signin"
        :to="{ path: '/account', query: { redirect: route.fullPath } }"
        >登录</RouterLink
      >
    </div>
  </header>
  <nav>
    <RouterLink
      v-for="l in links"
      :key="l.name"
      :to="l.to"
      :title="l.name"
      :class="{ active: route.path === l.to }"
      ><component :is="l.icon" /><span>{{ l.name }}</span></RouterLink
    >
    <div v-if="topics.length" class="topics">
      <small>探索话题</small
      ><RouterLink v-for="tag in topics" :key="tag" :to="'/topic/' + encodeURIComponent(tag.slice(1))"
        ><Hash :size="17" />{{ tag.slice(1) }}</RouterLink
      >
    </div>
    <div class="foot">
      <button @click="help?.showModal()"><Keyboard /> 快捷键</button><small>GoFeed · 演示社区</small>
    </div>
  </nav>
  <div v-if="menu" class="shade" @click="menu = false"></div>
  <div v-if="menu" class="menu">
    <b>{{ user?.username }}</b
    ><RouterLink to="/messages"><Mail /> 私信</RouterLink
    ><RouterLink to="/settings"><Settings /> 设置</RouterLink
    ><button @click="leave"><LogOut /> 退出登录</button>
  </div>
  <dialog ref="help">
    <button class="icon" style="float: right" aria-label="关闭" @click="help?.close()"><X /></button>
    <h2>观看快捷键</h2>
    <p>上 / 下方向键　切换作品</p>
    <p>空格键　播放或暂停</p>
    <p>M　静音或开启声音</p>
    <p>双击画面　点赞</p>
  </dialog>
  <main><slot /></main>
</template>
