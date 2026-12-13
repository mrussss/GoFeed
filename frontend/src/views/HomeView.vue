<script setup lang="ts">
import { computed, ref, onMounted, onUnmounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import {
  Heart,
  MessageCircle,
  Forward,
  ChevronUp,
  ChevronDown,
  Plus,
  Check,
  Film,
  X,
  Info,
} from 'lucide-vue-next'
import { currentPlaylist } from '../composables/playlist'
import { useVideoFeed } from '../composables/useVideoFeed'
import { useLikeFollow } from '../composables/useLikeFollow'
import { useAuthStore } from '../stores/auth'
import { useSocialStore } from '../stores/social'
import { useToastStore } from '../stores/toast'
import { getDetail } from '../api/video'
import { isLiked } from '../api/like'
import { metadata, asFeed, media, tags, topicPath, type Meta } from '../api/discovery'
import UserAvatar from '../components/UserAvatar.vue'
import VideoPlayer from '../components/VideoPlayer.vue'
import CommentDrawer from '../components/CommentDrawer.vue'
const route = useRoute(),
  router = useRouter(),
  auth = useAuthStore(),
  social = useSocialStore(),
  toast = useToastStore()
const { currentState: state, tab, ensureTabLoaded, loadMoreIfNeeded } = useVideoFeed()
const detail = Number(route.params.id),
  following = route.path === '/following'
tab.value = following ? 'following' : 'recommend'
const list = detail ? currentPlaylist() : undefined
const start = list?.items.findIndex((v) => v.id === detail) ?? -1
const playlist = start >= 0 ? list : undefined
const index = ref(Math.max(start, 0)),
  open = ref(false),
  muted = ref(true),
  player = ref<InstanceType<typeof VideoPlayer>>(),
  info = ref<HTMLDialogElement>()
const item = computed(() => state.value.items[index.value])
const meta = ref<Record<number, Meta>>({}),
  counts = ref<Record<number, number>>({})
const author = computed(
  () => item.value && (meta.value[item.value.id]?.author || item.value.author),
)
type Credit = {
  source_page: string
  source_title: string
  license_name: string
  license_url: string
  original_author: string
  modifications: string
}
const credits = ref<Record<string, Credit>>({})
const credit = computed(() => item.value && credits.value[item.value.play_url])
function login() {
  router.push({
    path: '/account',
    query: { redirect: item.value ? '/video/' + item.value.id : route.fullPath },
  })
}
const { toggleLike, protectLike, likeBusy, toggleFollow, followBusy, share } = useLikeFollow(login)
async function load() {
  if (!route.params.id) return ensureTabLoaded()
  if (playlist) {
    state.value.items = playlist.items
    return
  }
  if (!Number.isSafeInteger(detail) || detail <= 0) {
    state.value.error = '作品不存在'
    return
  }
  state.value.loading = true
  state.value.error = ''
  try {
    const v = asFeed(await getDetail(detail))
    if (auth.isLoggedIn) v.is_liked = (await isLiked(detail)).is_liked
    protectLike(v, true)
    state.value.items = [v]
  } catch (e) {
    state.value.error = String(e)
  } finally {
    state.value.loading = false
  }
}
watch([() => state.value.items.length, index], async () => {
  const account = auth.claims?.account_id
  if (playlist && item.value && meta.value[item.value.id]) return
  const ids = state.value.items
    .slice(Math.max(0, index.value - 10), index.value + 40)
    .filter((v) => !meta.value[v.id])
    .map((v) => v.id)
  if (!ids.length) return
  try {
    const r = await metadata(ids)
    if (account !== auth.claims?.account_id) return
    for (const m of r.items) {
      meta.value[m.video_id] = m
      social.status[m.author.id] ??= m.is_following
    }
  } catch {
    /* 展示数据失败时仍允许播放 */
  }
})
const checkingLike = ref(false)
watch(item, async (v, _, onCleanup) => {
  if (!playlist || !v || !auth.isLoggedIn) return
  let active = true
  onCleanup(() => {
    active = false
  })
  checkingLike.value = true
  try {
    const result = await isLiked(v.id)
    if (active) {
      v.is_liked = result.is_liked
      protectLike(v, true)
    }
  } catch {
    if (active) toast.info('点赞状态加载失败')
  } finally {
    if (active) checkingLike.value = false
  }
})
let disposed = false
let advancing = false
let locked = 0,
  startY = 0
async function move(n: number) {
  if (advancing || (detail && !playlist) || !item.value || info.value?.open) return
  const next = index.value + n
  if (next < 0) return
  if (playlist && next >= playlist.items.length) {
    if (!playlist.more) return toast.info('已经看到最后一条')
    advancing = true
    try {
      await playlist.loadMore?.()
    } finally {
      advancing = false
    }
    if (disposed) return
    if (!playlist.items[next]) return toast.info(playlist.error || '正在加载…')
  } else if (next >= state.value.items.length) {
    if (!state.value.hasMore) return toast.info('已经看到最后一条')
    await loadMoreIfNeeded(index.value)
    if (!state.value.items[next]) return toast.info(state.value.error || '正在加载…')
  }
  if (document.activeElement instanceof HTMLButtonElement) document.activeElement.blur()
  index.value = next
  if (playlist)
    void router.replace({
      path: '/video/' + item.value!.id,
      state: { playlist: history.state.playlist },
    })
  else void loadMoreIfNeeded(next)
}
function wheel(e: WheelEvent) {
  if (Math.abs(e.deltaY) < 13 || Date.now() < locked) return
  locked = Date.now() + 460
  void move(Math.sign(e.deltaY))
}
function swipe(e: TouchEvent) {
  const dy = startY - e.changedTouches[0]!.clientY
  if (Math.abs(dy) > 60) void move(Math.sign(dy))
}
function keys(e: KeyboardEvent) {
  if (
    e.target instanceof HTMLInputElement ||
    e.target instanceof HTMLTextAreaElement ||
    info.value?.open
  )
    return
  if (e.key === 'Escape') {
    if (open.value) open.value = false
    else if (playlist) router.back()
  }
  if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
    e.preventDefault()
    void move(e.key === 'ArrowUp' ? -1 : 1)
  }
  if (e.code === 'Space' && !(e.target instanceof HTMLButtonElement)) {
    e.preventDefault()
    player.value?.toggle()
  }
  if (e.key.toLowerCase() === 'm') muted.value = !muted.value
}
onMounted(() => {
  void load()
  window.addEventListener('keydown', keys)
  fetch('/credits.json')
    .then((r) => r.json())
    .then((data) => (credits.value = data))
    .catch(() => {})
})
onUnmounted(() => {
  disposed = true
  window.removeEventListener('keydown', keys)
})
</script>
<template>
  <div v-if="item && author" class="watch">
    <section
      class="stage"
      @wheel.prevent="wheel"
      @touchstart="startY = $event.touches[0]!.clientY"
      @touchend="swipe"
    >
      <div class="film">
        <button v-if="playlist" class="icon exit" aria-label="返回列表" @click="router.back()">
          <X />
        </button>
        <div
          class="blur"
          :style="{ backgroundImage: 'url(' + JSON.stringify(media(item.cover_url)) + ')' }"
        ></div>
        <VideoPlayer
          :key="item.id"
          ref="player"
          :item="item"
          :muted="muted"
          @sound="muted = !muted"
          @like="!checkingLike && !item.is_liked && toggleLike(item)"
        />
        <div class="caption">
          <div class="row">
            <RouterLink class="row by" :to="'/u/' + author.id"
              ><UserAvatar :user="author" :size="40" />{{ author.username }}</RouterLink
            >
            <button
              v-if="auth.claims?.account_id !== author.id"
              :disabled="followBusy[author.id]"
              class="follow btn"
              :class="{ primary: !social.isFollowing(author.id) }"
              @click="toggleFollow(author.id)"
            >
              <component :is="social.isFollowing(author.id) ? Check : Plus" />{{
                social.isFollowing(author.id) ? '已关注' : '关注'
              }}
            </button>
          </div>
          <h2>{{ item.title }}</h2>
          <p>{{ item.description?.replace(/#[\p{L}\p{N}_]+/gu, '').trim() }}</p>
          <div class="row tagrow">
            <RouterLink
              v-for="t in meta[item.id]?.tags ??
              tags(item.title + ' ' + (item.description || '')).map((t) => t.slice(1))"
              :key="t"
              :to="topicPath(t)"
              >#{{ t }}</RouterLink
            >
            <button v-if="credit" @click="info?.showModal()"><Info :size="14" />素材来源</button>
          </div>
        </div>
      </div>
      <div class="rail">
        <button
          :class="{ liked: item.is_liked }"
          :disabled="checkingLike || likeBusy[item.id]"
          :aria-label="item.is_liked ? '取消点赞' : '点赞'"
          @click="toggleLike(item)"
        >
          <span><Heart :fill="item.is_liked ? 'currentColor' : 'none'" /></span
          >{{ item.likes_count }}
        </button>
        <button aria-label="评论" :class="{ selected: open }" @click="open = !open">
          <span><MessageCircle /></span
          >{{ counts[item.id] ?? meta[item.id]?.comment_count ?? '评论' }}
        </button>
        <button aria-label="分享" @click="share(item)">
          <span><Forward /></span>分享
        </button>
        <template v-if="!detail || playlist"
          ><i /><button aria-label="上一条" :disabled="!index" @click="move(-1)">
            <span><ChevronUp /></span></button
          ><button aria-label="下一条" @click="move(1)">
            <span><ChevronDown /></span></button
        ></template>
      </div>
      <video
        v-if="state.items[index + 1]"
        :src="media(state.items[index + 1]?.play_url)"
        hidden
        preload="metadata"
      />
    </section>
    <CommentDrawer
      v-if="open"
      :key="item.id"
      :id="item.id"
      @close="open = false"
      @login="login"
      @count="counts[item.id] = $event"
    />
    <dialog ref="info">
      <button class="icon" style="float: right" aria-label="关闭" @click="info?.close()">
        <X />
      </button>
      <div v-if="credit" class="stack">
        <h2>素材来源</h2>
        <a :href="credit.source_page" target="_blank" rel="noopener">{{ credit.source_title }}</a>
        <p>原作者 · {{ credit.original_author }}</p>
        <a :href="credit.license_url" target="_blank" rel="noopener">{{
          credit.license_name
        }}</a><small>{{ credit.modifications }}视频和封面沿用原许可。站内创作者为虚构角色。</small>
      </div>
    </dialog>
  </div>
  <div v-else class="state" style="height: var(--height)">
    <Film :size="42" /><template v-if="state.loading">正在加载作品…</template
    ><template v-else-if="state.error"
      >{{ state.error }}<button class="btn" @click="load">重试</button></template
    ><template v-else
      >{{ following ? '关注创作者，在这里看新作品' : '这里还没有视频'
      }}<RouterLink class="btn primary" :to="following ? '/discover' : '/video'">{{
        following ? '去发现' : '发布作品'
      }}</RouterLink></template
    >
  </div>
</template>
<style scoped>
.watch {
  height: var(--height);
  padding: 18px 24px 24px 12px;
  display: flex;
  gap: 18px;
  justify-content: center;
}
.stage {
  min-width: 0;
  flex: 1;
  max-width: 1440px;
  display: flex;
  gap: 18px;
  align-items: center;
  touch-action: pan-x;
  position: relative;
}
.film {
  position: relative;
  flex: 1;
  height: 100%;
  border-radius: 20px;
  overflow: hidden;
  background: #111;
}
.blur {
  position: absolute;
  inset: -10%;
  background-size: cover;
  background-position: center;
  filter: blur(45px) brightness(0.39) saturate(0.82);
}
.exit {
  position: absolute;
  top: 12px;
  left: 12px;
  z-index: 5;
  background: #1119;
}
.film:after {
  content: '';
  position: absolute;
  inset: 40% 0 0;
  pointer-events: none;
  background: linear-gradient(transparent, #0001 24%, #000a 92%, #000b);
}
.caption {
  position: absolute;
  bottom: 70px;
  left: 26px;
  right: 24px;
  z-index: 1;
  pointer-events: none;
  text-shadow: 0 1px 4px #0008;
}
.caption a,
.caption button {
  pointer-events: auto;
}
.by {
  font-weight: 650;
  font-size: 17px;
  gap: 10px;
}
.follow {
  font-size: 13px;
  height: 30px;
  padding: 0 12px;
  gap: 3px;
  border-radius: 9px;
}
.follow svg {
  width: 16px;
}
h2 {
  margin: 14px 0 3px;
  font-size: 21px;
}
.caption p,
.caption h2 {
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}
.caption p {
  font-size: 14px;
  color: #eeeeef;
}
.tagrow {
  margin-top: 8px;
  color: var(--lime);
  font-size: 14px;
  flex-wrap: wrap;
  max-height: 48px;
  overflow: hidden;
}
.tagrow button {
  font-size: 12px;
  color: #ddd;
  gap: 4px;
}
.rail {
  display: grid;
  justify-items: center;
  gap: 17px;
}
.rail button {
  display: grid;
  justify-items: center;
  gap: 5px;
  font-size: 13px;
  font-weight: 600;
}
.rail span {
  background: var(--soft);
  width: 51px;
  height: 51px;
  display: grid;
  place-items: center;
  border-radius: 50%;
  transition: background 0.16s;
}
.rail button:hover span {
  background: #34373e;
}
.rail svg {
  width: 25px;
  height: 25px;
}
.rail i {
  width: 28px;
  border-top: 1px solid var(--line);
  margin: 6px 0;
}
.liked {
  color: var(--pink);
}
.selected,
dialog a {
  color: var(--lime);
}
@media (max-width: 740px) {
  .watch {
    padding: 0;
  }
  .film {
    border-radius: 0;
  }
  .caption {
    bottom: 52px;
    left: 16px;
    right: 56px;
  }
  .caption h2 {
    font-size: 17px;
    margin: 9px 0 2px;
  }
  .caption p {
    font-size: 13px;
  }
  .by {
    font-size: 15px;
  }
  .rail {
    position: absolute;
    bottom: 62px;
    right: 9px;
    z-index: 2;
    gap: 14px;
  }
  .rail span {
    background: #15161b85;
    width: 41px;
    height: 41px;
  }
  .rail i,
  .rail i ~ button {
    display: none;
  }
  .rail button {
    text-shadow: 0 1px 3px black;
  }
}
</style>
