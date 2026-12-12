<script setup lang="ts">
import { ref, onMounted, onUnmounted, nextTick } from 'vue'
import { useRoute } from 'vue-router'
import { RefreshCw, Send, ArrowLeft } from 'lucide-vue-next'
import { getAllFollowers, getAllVloggers } from '../api/social'
import { findById } from '../api/account'
import { sendMessage, listMessages } from '../api/message'
import type { Account, DirectMessage } from '../api/types'
import UserAvatar from '../components/UserAvatar.vue'
import { useToastStore } from '../stores/toast'
const id = Number(useRoute().params.peerId),
  toast = useToastStore()
const users = ref<Account[]>([]),
  peer = ref<Account>(),
  msgs = ref<DirectMessage[]>([]),
  draft = ref(''),
  body = ref<HTMLElement>(),
  busy = ref(false),
  error = ref(''),
  loading = ref(true)
let timer = 0
async function load() {
  if (!id) return
  try {
    const rows = (await listMessages(id)).messages.reverse()
    if (rows[rows.length - 1]?.id !== msgs.value[msgs.value.length - 1]?.id) {
      msgs.value = rows
      await nextTick()
      if (body.value) body.value.scrollTop = body.value.scrollHeight
    }
    error.value = ''
  } catch (e) {
    error.value = String(e)
  }
}
async function init() {
  try {
    const all = [...(await getAllVloggers()).vloggers, ...(await getAllFollowers()).followers]
    if (id) {
      peer.value = await findById(id)
      all.unshift(peer.value)
      await load()
    }
    users.value = [...new Map(all.map((a) => [a.id, a])).values()]
  } catch (e) {
    error.value = String(e)
  } finally {
    loading.value = false
  }
}
onMounted(() => {
  void init()
  timer = window.setInterval(() => {
    if (peer.value && !document.hidden && !busy.value) void load()
  }, 15000)
})
onUnmounted(() => clearInterval(timer))
async function send() {
  if (busy.value || !draft.value.trim()) return
  busy.value = true
  try {
    await sendMessage(id, draft.value.trim())
    draft.value = ''
    await load()
  } catch (e) {
    toast.error(String(e))
  } finally {
    busy.value = false
  }
}
</script>
<template>
  <div class="page chat row" :class="{ talk: id }">
    <div class="contacts stack">
      <h2>私信联系人</h2>
      <small>来自关注与粉丝</small>
      <RouterLink v-for="u in users" :key="u.id" class="row" :to="'/messages/' + u.id"
        ><UserAvatar :user="u" />{{ u.username }}</RouterLink
      >
      <p v-if="!users.length && !loading">从作者主页发起私信</p>
    </div>
    <section class="box stack">
      <div v-if="peer" class="row">
        <RouterLink class="icon" to="/messages" aria-label="联系人"><ArrowLeft /></RouterLink
        ><RouterLink :to="'/u/' + id" class="row"
          ><UserAvatar :user="peer" />{{ peer.username }}</RouterLink
        ><button class="icon" aria-label="刷新消息" @click="load"><RefreshCw :size="17" /></button>
      </div>
      <div v-if="error" role="alert">{{ error }} <button @click="init">重试</button></div>
      <div v-if="!peer" class="state">{{ loading ? '加载中…' : '选择联系人，开始聊天' }}</div>
      <template v-else
        ><div ref="body" class="thread stack">
          <small>{{ msgs.length ? '最近 50 条消息' : '发送第一条消息吧' }}</small>
          <div v-for="m in msgs" :key="m.id" :class="{ mine: m.from_id !== id }">
            <p>{{ m.content }}</p>
            <small>{{ new Date(m.created_at).toLocaleString() }}</small>
          </div>
        </div>
        <form class="row" @submit.prevent="send">
          <input v-model="draft" maxlength="1000" placeholder="输入消息…" :disabled="busy" /><button
            class="btn primary"
            :disabled="busy || !draft.trim()"
          >
            <Send />{{ busy ? '发送中' : '发送' }}
          </button>
        </form></template
      >
    </section>
  </div>
</template>
<style scoped>
.chat {
  height: var(--height);
  align-items: stretch;
  max-width: 1120px;
}
.contacts {
  width: 240px;
  overflow: auto;
}
.router-link-active {
  color: var(--lime);
}
section,
.thread {
  flex: 1;
}
.thread {
  overflow: auto;
}
.thread p {
  padding: 10px 14px;
  border-radius: 14px;
  background: var(--soft);
  width: fit-content;
  max-width: 80%;
  white-space: pre-wrap;
}
.mine {
  text-align: right;
}
.mine p {
  margin-left: auto;
  color: #151711;
  background: var(--lime);
}
@media (max-width: 740px) {
  .talk .contacts,
  .chat:not(.talk) section {
    display: none;
  }
  .contacts {
    width: 100%;
  }
}
</style>
