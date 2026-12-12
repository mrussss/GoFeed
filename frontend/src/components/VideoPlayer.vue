<script setup lang="ts">
import { ref, watch, onMounted, onUnmounted, onBeforeUnmount } from 'vue'
import { Play, Pause, Volume2, VolumeX, Maximize, RotateCcw } from 'lucide-vue-next'
import type { FeedVideoItem } from '../api/types'
import { media } from '../api/discovery'
const props = defineProps<{ item: FeedVideoItem; muted: boolean }>()
const emit = defineEmits<{ sound: []; like: [] }>()
const el = ref<HTMLVideoElement>(),
  paused = ref(false),
  failed = ref(false),
  loading = ref(true),
  position = ref(0),
  duration = ref(0)
let timer = 0
function play() {
  if (!document.hidden)
    el.value?.play().catch(() => {
      paused.value = true
    })
}
function toggle() {
  if (el.value?.paused) play()
  else el.value?.pause()
}
function press() {
  clearTimeout(timer)
  timer = window.setTimeout(toggle, 240)
}
function double() {
  clearTimeout(timer)
  emit('like')
}
function visibility() {
  if (document.hidden) el.value?.pause()
}
function stamp(t: number) {
  return Math.floor(t / 60) + ':' + String(Math.floor(t % 60)).padStart(2, '0')
}
watch(
  () => props.muted,
  (v) => {
    if (el.value) el.value.muted = v
  },
)
onMounted(() => {
  document.addEventListener('visibilitychange', visibility)
  play()
})
onBeforeUnmount(() => el.value?.pause())
onUnmounted(() => {
  clearTimeout(timer)
  document.removeEventListener('visibilitychange', visibility)
})
defineExpose({ toggle })
function playing() {
  paused.value = false
  loading.value = false
}
function retry() {
  failed.value = false
  el.value?.load()
  play()
}
</script>
<template>
  <div class="player" @click="press" @dblclick="double">
    <video
      ref="el"
      :src="media(item.play_url)"
      :poster="media(item.cover_url)"
      playsinline
      loop
      :muted="muted"
      @loadedmetadata="duration = el?.duration || 0"
      @timeupdate="position = el?.currentTime || 0"
      @canplay="loading = false"
      @waiting="loading = true"
      @pause="paused = true"
      @playing="playing"
      @error="failed = true"
    />
    <button v-if="failed" class="center btn" @click.stop="retry"><RotateCcw /> 无法播放，重试</button>
    <span v-else-if="loading" class="center">加载中…</span>
    <button v-else-if="paused" class="center resume" aria-label="播放" @click.stop="play">
      <Play fill="white" :size="32" />
    </button>
    <div class="controls row" @click.stop @dblclick.stop>
      <button :aria-label="paused ? '播放' : '暂停'" @click="toggle">
        <component :is="paused ? Play : Pause" fill="currentColor" />
      </button>
      <input
        type="range"
        aria-label="进度"
        min="0"
        :max="duration"
        step="0.1"
        :value="position"
        @input="el && (el.currentTime = +($event.target as HTMLInputElement).value)"
      />
      <span>{{ stamp(position) }} / {{ stamp(duration) }}</span>
      <button :aria-label="muted ? '开启声音' : '静音'" @click="emit('sound')">
        <component :is="muted ? VolumeX : Volume2" />
      </button>
      <button aria-label="全屏" @click="el?.requestFullscreen()"><Maximize /></button>
    </div>
  </div>
</template>
<style scoped>
.player,
video {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  object-fit: contain;
}
.player {
  cursor: pointer;
}
.center {
  position: absolute;
  left: 50%;
  top: 50%;
  translate: -50% -50%;
  background: #1119;
  border-radius: 12px;
  padding: 12px;
  z-index: 2;
}
.resume {
  width: 72px;
  height: 72px;
  border-radius: 50%;
}
.controls {
  position: absolute;
  inset: auto 0 0;
  padding: 12px 24px 17px;
  font-size: 12px;
  font-variant-numeric: tabular-nums;
  z-index: 3;
  gap: 16px;
}
.controls input {
  flex: 1;
  min-width: 0;
  accent-color: white;
  height: 4px;
  cursor: pointer;
}
.controls svg {
  width: 19px;
}
.controls button {
  min-height: 32px;
}
@media (hover: hover) {
  .controls {
    opacity: 0;
    transition: opacity 0.18s;
  }
  .player:hover .controls,
  .player:focus-within .controls,
  .player:has(.resume) .controls {
    opacity: 1;
  }
}
@media (max-width: 740px) {
  .controls {
    padding: 4px 14px;
    gap: 10px;
  }
}
</style>
