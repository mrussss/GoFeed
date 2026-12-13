<script setup lang="ts">
import { ref, watch } from 'vue'
import { Heart, Trash2, Film } from 'lucide-vue-next'
import { metadata, media, removeVideo } from '../api/discovery'
import type { FeedVideoItem, Account } from '../api/types'
import { useToastStore } from '../stores/toast'
import UserAvatar from './UserAvatar.vue'
import { registerPlaylist } from '../composables/playlist'
const props = defineProps<{
  items: FeedVideoItem[]
  more?: boolean
  loadMore?: () => Promise<void>
  error?: string
  manage?: boolean
  rank?: boolean
}>()
const videoLink = registerPlaylist(props)
const emit = defineEmits<{ deleted: [id: number] }>()
const users = ref<Record<number, Account>>({}),
  broken = ref<Record<number, boolean>>({}),
  busy = ref(false),
  toast = useToastStore()
watch(
  () => props.items.map((v) => v.id),
  async (ids) => {
    const missing = ids.filter((id) => !users.value[id])
    while (missing.length)
      try {
        const r = await metadata(missing.splice(0, 50))
        for (const m of r.items) users.value[m.video_id] = m.author
      } catch {
        break
      }
  },
  { immediate: true },
)
async function remove(v: FeedVideoItem) {
  if (!confirm('确认删除《' + v.title + '》？删除后无法恢复。')) return
  busy.value = true
  try {
    await removeVideo(v.id)
    emit('deleted', v.id)
    toast.success('已删除作品')
  } catch (e) {
    toast.error(String(e))
  } finally {
    busy.value = false
  }
}
</script>
<template>
  <div :class="rank ? 'ranking' : 'grid'">
    <article v-for="(v, i) in items" :key="v.id">
      <b v-if="rank" class="rank">{{ String(i + 1).padStart(2, '0') }}</b>
      <RouterLink :to="videoLink(v.id)" class="cover" :aria-label="v.title"
        ><img
          v-if="!broken[v.id]"
          loading="lazy"
          :src="media(v.cover_url)"
          alt=""
          @error="broken[v.id] = true"
        /><Film v-else /><span v-if="!rank"
          ><Heart :size="16" />{{ v.likes_count }}</span
        ></RouterLink
      >
      <section>
        <RouterLink :to="videoLink(v.id)" class="title">{{ v.title }}</RouterLink>
        <RouterLink class="row muted" :to="'/u/' + v.author.id"
          ><UserAvatar :size="24" :user="users[v.id] || v.author" />{{
            users[v.id]?.username || v.author.username
          }}</RouterLink
        >
      </section>
      <span v-if="rank" class="row"><Heart :size="18" />{{ v.likes_count }}</span>
      <button v-if="manage" class="icon" :disabled="busy" aria-label="删除作品" @click="remove(v)">
        <Trash2 :size="18" />
      </button>
    </article>
  </div>
</template>
<style scoped>
.grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(202px, 1fr));
  gap: 30px 20px;
}
article {
  min-width: 0;
  position: relative;
}
.cover {
  display: grid;
  place-items: center;
  aspect-ratio: 3/4;
  border-radius: 15px;
  overflow: hidden;
  position: relative;
  background: var(--soft);
}
.cover img {
  position: absolute;
  width: 100%;
  height: 100%;
  object-fit: cover;
  transition: transform 0.25s;
}
.cover:hover img {
  transform: scale(1.04);
}
.cover span {
  position: absolute;
  inset: auto 0 0;
  display: flex;
  align-items: center;
  gap: 6px;
  background: linear-gradient(transparent, #000a);
  padding: 40px 13px 12px;
  font-size: 13px;
  color: white;
}
.title {
  font-size: 15px;
  font-weight: 600;
  line-height: 1.45;
  margin: 12px 0 8px;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}
section .row {
  gap: 7px;
}
.icon {
  position: absolute;
  top: 9px;
  right: 9px;
  background: #0d1015b0;
  width: 34px;
  height: 34px;
}
.ranking article {
  display: flex;
  align-items: center;
  gap: 24px;
  border-bottom: 1px solid var(--line);
  padding: 14px 0;
}
.ranking .cover {
  width: 110px;
  aspect-ratio: 1.45;
  flex-shrink: 0;
}
.ranking section {
  flex: 1;
}
.rank {
  color: var(--muted);
  font-size: 20px;
}
article:nth-child(-n + 3) .rank {
  color: var(--lime);
}
@media (max-width: 740px) {
  .grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 20px 12px;
  }
  .ranking article {
    gap: 10px;
  }
  .ranking .cover {
    width: 66px;
    aspect-ratio: 0.8;
  }
  .ranking span {
    gap: 4px;
  }
  .title {
    font-size: 14px;
  }
}
</style>
