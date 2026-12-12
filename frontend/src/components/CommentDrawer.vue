<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { X, Send, Trash2 } from 'lucide-vue-next'
import { useAuthStore } from '../stores/auth'
import { useToastStore } from '../stores/toast'
import * as api from '../api/comment'
import type { Comment } from '../api/types'
import UserAvatar from './UserAvatar.vue'
const props = defineProps<{ id: number }>()
const emit = defineEmits<{ close: []; login: []; count: [n: number] }>()
const auth = useAuthStore(),
  toast = useToastStore()
const items = ref<Comment[]>([]),
  total = ref(0),
  cursor = ref<api.Cursor>(),
  busy = ref(false),
  loading = ref(false),
  error = ref(''),
  draft = ref(''),
  body = ref<HTMLElement>()
async function load() {
  loading.value = true
  error.value = ''
  try {
    const page = await api.comments(props.id, cursor.value)
    cursor.value = page.next_cursor
    items.value.push(...page.items)
    total.value = page.total
    emit('count', total.value)
  } catch (e) {
    error.value = String(e)
  } finally {
    loading.value = false
  }
}
async function send() {
  if (!auth.isLoggedIn) return emit('login')
  if (!draft.value.trim() || busy.value) return
  busy.value = true
  try {
    const result = await api.publish(props.id, draft.value.trim())
    items.value.unshift({ ...result.comment, avatar_url: result.avatar_url })
    emit('count', ++total.value)
    draft.value = ''
    body.value?.scrollTo(0, 0)
  } catch (e) {
    toast.error(String(e))
  } finally {
    busy.value = false
  }
}
async function remove(id: number) {
  if (!confirm('确定删除这条评论？')) return
  busy.value = true
  try {
    await api.remove(id)
    items.value = items.value.filter((x) => x.id !== id)
    emit('count', --total.value)
  } catch (e) {
    toast.error(String(e))
  } finally {
    busy.value = false
  }
}
onMounted(load)
</script>
<template>
  <aside class="stack">
    <div class="row between">
      <h2>
        评论 <small>{{ total }}</small>
      </h2>
      <button class="icon" aria-label="关闭评论" @click="emit('close')"><X /></button>
    </div>
    <section ref="body">
      <article v-for="c in items" :key="c.id" class="row">
        <RouterLink :to="'/u/' + c.author_id"
          ><UserAvatar :user="{ ...c, id: c.author_id }"
        /></RouterLink>
        <div>
          <RouterLink class="muted" :to="'/u/' + c.author_id">{{ c.username }}</RouterLink>
          <p>{{ c.content }}</p>
          <small>{{ new Date(c.created_at).toLocaleDateString() }}</small>
        </div>
        <button
          v-if="c.author_id === auth.claims?.account_id"
          :disabled="busy"
          aria-label="删除评论"
          @click="remove(c.id)"
        >
          <Trash2 :size="15" />
        </button>
      </article>
      <div v-if="loading" class="state">加载中…</div>
      <button v-else-if="error || cursor" class="btn" @click="load">
        {{ error ? '加载失败，点击重试' : '更多评论' }}
      </button>
      <div v-else-if="!items.length" class="state">还没有评论，来说点什么吧</div>
    </section>
    <form class="row" @submit.prevent="send">
      <input
        v-model="draft"
        :disabled="busy || loading"
        maxlength="500"
        placeholder="写下你的评论…"
        aria-label="评论内容"
      /><button class="icon primary" aria-label="发送评论" :disabled="busy || loading">
        <Send :size="19" />
      </button>
    </form>
  </aside>
</template>
<style scoped>
aside {
  width: clamp(320px, 26vw, 400px);
  padding: 20px;
  border-radius: 18px;
  background: var(--panel);
  z-index: 10;
}
section {
  flex: 1;
  overflow: auto;
  overscroll-behavior: contain;
}
article {
  align-items: flex-start;
  padding: 14px 0;
}
article div {
  flex: 1;
}
article p {
  margin: 5px 0;
}
article small {
  font-size: 12px;
}
@media (max-width: 1050px) {
  aside {
    position: fixed;
    inset: auto 0 0;
    width: 100%;
    height: 58dvh;
    z-index: 30;
    box-shadow: 0 -10px 45px #0006;
    padding-bottom: calc(18px + env(safe-area-inset-bottom));
    border-radius: 18px 18px 0 0;
  }
}
</style>
