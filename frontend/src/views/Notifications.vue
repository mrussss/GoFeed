<script setup lang="ts">
import UserAvatar from '../components/UserAvatar.vue'
import { ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { CheckCheck, Check } from 'lucide-vue-next'
import { list, mark, revision, unread, type Notice } from '../api/notification'
import { useToastStore } from '../stores/toast'
const notices = ref<Notice[]>([]),
  busy = ref(true),
  error = ref(''),
  router = useRouter(),
  toast = useToastStore()
async function load() {
  try {
    notices.value = (await list()).notifications
    error.value = ''
  } catch (e) {
    error.value = String(e)
  } finally {
    busy.value = false
  }
}
watch(revision, load, { immediate: true })
async function read(n?: Notice, go = false) {
  try {
    if (!n?.is_read) await mark(n?.id)
    if (go && n) router.push(n.type === 'follow' ? '/u/' + n.sender_id : '/video/' + n.target_id)
  } catch (e) {
    toast.error(String(e))
  }
}
</script>
<template>
  <div class="page" style="max-width: 920px">
    <div class="row between">
      <h1>
        通知 <small>{{ unread }} 未读</small>
      </h1>
      <button class="btn" :disabled="!unread" @click="read()"><CheckCheck />全部已读</button>
    </div>
    <div class="state" v-if="busy || error || !notices.length">
      {{ error || (busy ? '加载中…' : '还没有收到通知')
      }}<button v-if="error" class="btn" @click="load">刷新</button>
    </div>
    <div v-for="n in notices" :key="n.id" class="row person">
      <button
        class="row"
        style="flex: 1; justify-content: start; text-align: left"
        @click="read(n, true)"
      >
        <UserAvatar :user="{ id: n.sender_id, username: n.username, avatar_url: n.avatar_url }" />
        <span
          ><b :class="{ fresh: !n.is_read }">{{ n.username || '用户' }}</b> · {{ n.content
          }}<br /><small>{{ new Date(n.created_at).toLocaleString() }}</small></span
        ></button
      ><button v-if="!n.is_read" class="btn" @click="read(n)"><Check />标为已读</button>
    </div>
  </div>
</template>

<style scoped>
.fresh {
  color: var(--lime);
}
</style>
