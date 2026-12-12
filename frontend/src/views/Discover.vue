<script setup lang="ts">
import { computed, ref, onMounted } from 'vue'
import { useRoute } from 'vue-router'
import { RefreshCw, SearchX } from 'lucide-vue-next'
import VideoGrid from '../components/VideoGrid.vue'
import People from '../components/People.vue'
import { search, topic, asFeed, tags } from '../api/discovery'
import { listLatest, listLikesCount, listByPopularity } from '../api/feed'
import type { FeedVideoItem, Account, FeedTimeCursor } from '../api/types'
const route = useRoute(),
  query = String(route.query.q || '').trim(),
  tag = String(route.params.tag || ''),
  searching = route.path === '/search'
const tabs = searching ? ['视频', '用户', '话题'] : ['最新', '热榜', '点赞榜']
const tab = ref(searching ? 0 : route.query.tab === 'hot' ? 1 : route.query.tab === 'likes' ? 2 : 0)
const items = ref<FeedVideoItem[]>([]),
  users = ref<Account[]>([]),
  topics = ref<string[]>([]),
  error = ref(''),
  busy = ref(false),
  more = ref(false)
const count = computed(() =>
  searching && tab.value === 1
    ? users.value.length
    : searching && tab.value === 2
      ? topics.value.length
      : items.value.length,
)
let time: FeedTimeCursor | undefined,
  likes: Partial<Parameters<typeof listLikesCount>[0]> = {},
  hot: Parameters<typeof listByPopularity>[0] = { limit: 20, as_of: 0, offset: 0 }
async function load(reset = true) {
  if (busy.value) return
  if (reset) {
    items.value = []
    users.value = []
    topics.value = []
    more.value = false
    time = undefined
    likes = {}
    hot = { limit: 20, as_of: 0, offset: 0 }
  }
  busy.value = true
  error.value = ''
  try {
    if (searching) {
      if (!query) throw Error('请输入搜索关键词')
      const r = await search(query)
      items.value = r.videos.map(asFeed)
      users.value = r.users
      topics.value = r.tags.map((t) => t.name)
    } else if (tag) items.value = (await topic(tag)).video_list
    else if (tab.value === 0) {
      const r = await listLatest(time ? { limit: 20, ...time } : { limit: 20 })
      items.value.push(...r.video_list)
      more.value = r.has_more
      time = { latest_time: r.next_time, id_before: r.next_id_before }
      topics.value = [
        ...new Set(
          items.value.flatMap((v) =>
            tags(v.description)
              .slice(1, 2)
              .map((t) => t.slice(1)),
          ),
        ),
      ].slice(0, 8)
    } else if (tab.value === 1) {
      const r = await listByPopularity(hot)
      items.value.push(...r.video_list)
      more.value = r.has_more
      hot = {
        limit: 20,
        as_of: r.as_of,
        offset: r.next_offset,
        latest_before: r.next_latest_before,
        latest_id_before: r.next_latest_id_before,
        latest_popularity: r.next_latest_popularity,
      }
    } else {
      const r = await listLikesCount({ limit: 20, ...likes })
      items.value.push(...r.video_list)
      more.value = r.has_more
      likes = { likes_count_before: r.next_likes_count_before, id_before: r.next_id_before }
    }
  } catch (e) {
    error.value = String(e)
  } finally {
    busy.value = false
  }
}
onMounted(() => load())
</script>
<template>
  <div class="page">
    <div class="row between">
      <h1>{{ searching ? '搜索「' + query + '」' : tag ? '# ' + tag : '发现' }}</h1>
      <button class="icon" aria-label="刷新" :disabled="busy" @click="load()">
        <RefreshCw :size="19" />
      </button>
    </div>
    <div v-if="!tag" class="tabs">
      <template v-for="(name, i) in tabs" :key="name"
        ><button v-if="searching" :class="{ chosen: tab === i }" @click="tab = i">{{ name }}</button
        ><RouterLink
          v-else
          :class="{ chosen: tab === i }"
          :to="['/discover', '/discover?tab=hot', '/discover?tab=likes'][i]!"
          >{{ name }}</RouterLink
        ></template
      >
    </div>
    <p v-else class="muted" style="margin: 8px 0 24px">最近发布 · 最多展示 50 条作品</p>
    <div v-if="topics.length && (searching ? tab === 2 : !tab)" class="chips">
      <RouterLink v-for="t in topics" :key="t" :to="'/topic/' + encodeURIComponent(t)"
        ># {{ t }}</RouterLink
      >
    </div>
    <People v-if="searching && tab === 1" :users="users" />
    <VideoGrid v-else-if="!searching || !tab" :items="items" :rank="!searching && tab !== 0" />
    <div class="state" v-if="error">{{ error }}<button class="btn" @click="load()">重试</button></div>
    <div v-else-if="busy" class="state">加载中…</div>
    <div v-else-if="!count" class="state">
      <SearchX />{{ searching ? '没有匹配结果，试试其他关键词或分类' : '暂无作品'
      }}<RouterLink to="/" class="btn">去看推荐</RouterLink>
    </div>
    <button v-else-if="more" class="btn more" @click="load(false)">加载更多</button>
  </div>
</template>
