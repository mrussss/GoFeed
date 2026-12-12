<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { Mail, Settings, Plus, X } from 'lucide-vue-next'
import { profile, relation, asFeed } from '../api/discovery'
import { getAllFollowers, getAllVloggers } from '../api/social'
import { listByAuthorId } from '../api/video'
import { listMyLikedVideos } from '../api/like'
import { useAuthStore } from '../stores/auth'
import { useSocialStore } from '../stores/social'
import { useLikeFollow } from '../composables/useLikeFollow'
import type { Account, FeedVideoItem } from '../api/types'
import VideoGrid from '../components/VideoGrid.vue'
import UserAvatar from '../components/UserAvatar.vue'
import People from '../components/People.vue'
const route = useRoute(),
  router = useRouter(),
  auth = useAuthStore(),
  social = useSocialStore()
const id = Number(route.params.id),
  mine = id === auth.claims?.account_id
const data = ref<Awaited<ReturnType<typeof profile>>>(),
  items = ref<FeedVideoItem[]>([]),
  likes = ref(false),
  error = ref(''),
  busy = ref(false),
  initial = ref(false)
const dialog = ref<HTMLDialogElement>(),
  people = ref<Account[]>([]),
  title = ref(''),
  problem = ref(''),
  waiting = ref(false)
const login = () => router.push({ path: '/account', query: { redirect: route.fullPath } })
const { followBusy, toggleFollow } = useLikeFollow(login)
const count = computed(
  () => (data.value?.follower_count || 0) + Number(social.isFollowing(id)) - Number(initial.value),
)
async function load() {
  busy.value = true
  error.value = ''
  try {
    data.value = await profile(id)
    if (!mine && auth.isLoggedIn) initial.value = social.status[id] = (await relation(id)).is_following
    items.value = ((likes.value ? await listMyLikedVideos() : await listByAuthorId(id)) || []).map(
      asFeed,
    )
  } catch (e) {
    error.value = String(e)
  } finally {
    busy.value = false
  }
}
async function relations(fans: boolean) {
  if (!auth.isLoggedIn) return login()
  title.value = fans ? '粉丝' : '关注'
  people.value = []
  problem.value = ''
  waiting.value = true
  dialog.value?.showModal()
  try {
    people.value = fans ? (await getAllFollowers(id)).followers : (await getAllVloggers(id)).vloggers
  } catch (e) {
    problem.value = String(e)
  } finally {
    waiting.value = false
  }
}
onMounted(load)
function selectLiked(value: boolean) {
  likes.value = value
  void load()
}
</script>
<template>
  <div class="page">
    <template v-if="data">
      <section class="row wrap">
        <UserAvatar :user="data.account" :size="104" />
        <div style="flex: 1; min-width: 190px">
          <h1>{{ data.account.username }}</h1>
          <div class="row wrap stats">
            <span>{{ data.total_likes }} <small>获赞</small></span
            ><button @click="relations(false)">{{ data.vlogger_count }} <small>关注</small></button
            ><button @click="relations(true)">{{ count }} <small>粉丝</small></button
            ><span>{{ data.video_count }} <small>作品</small></span>
          </div>
          <p class="muted">{{ data.account.bio || '还没有填写简介' }}</p>
        </div>
        <div v-if="mine" class="row">
          <RouterLink to="/settings" class="btn"><Settings />编辑资料</RouterLink
          ><RouterLink to="/video" class="btn primary">创作中心</RouterLink>
        </div>
        <div v-else class="row">
          <button
            class="btn"
            :class="{ primary: !social.isFollowing(id) }"
            :disabled="followBusy[id]"
            @click="toggleFollow(id)"
          >
            <Plus v-if="!social.isFollowing(id)" />{{
              social.isFollowing(id) ? '已关注' : '关注'
            }}</button
          ><RouterLink v-if="auth.isLoggedIn" class="btn" :to="'/messages/' + id"
            ><Mail />私信</RouterLink
          >
        </div>
      </section>
      <div class="tabs">
        <button :class="{ chosen: !likes }" :disabled="busy" @click="selectLiked(false)">作品</button
        ><button v-if="mine" :class="{ chosen: likes }" :disabled="busy" @click="selectLiked(true)">
          喜欢
        </button>
      </div>
    </template>
    <div v-if="busy" class="state">加载中…</div>
    <div v-else-if="error" class="state">{{ error }}<button class="btn" @click="load">重试</button></div>
    <VideoGrid v-else-if="items.length" :items="items" :manage="mine && !likes" @deleted="load" />
    <div v-else class="state">
      {{ likes ? '还没有喜欢的作品' : '还没有发布作品'
      }}<RouterLink class="btn" :to="mine && !likes ? '/video' : '/discover'">{{
        mine && !likes ? '发布作品' : '去发现'
      }}</RouterLink>
    </div>
    <dialog ref="dialog">
      <div class="row between">
        <h2>{{ title }}</h2>
        <button class="icon" aria-label="关闭" @click="dialog?.close()"><X /></button>
      </div>
      <People :users="people" />
      <p v-if="!people.length">{{ waiting ? '加载中…' : problem || '暂无用户' }}</p>
    </dialog>
  </div>
</template>
<style scoped>
section {
  gap: 28px;
  padding: 24px 0 30px;
}
.stats {
  margin: 12px 0;
  gap: 20px;
  font-weight: 650;
}
.stats small {
  font-weight: 400;
}
@media (max-width: 740px) {
  section {
    gap: 16px;
    padding: 8px 0;
  }
  .stats {
    gap: 8px;
    font-size: 13px;
  }
}
</style>
