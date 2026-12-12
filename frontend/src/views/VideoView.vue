<script setup lang="ts">
import { onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { RouterLink, useRouter } from 'vue-router'

import VideoGrid from '../components/VideoGrid.vue'
import { asFeed } from '../api/discovery'
import { UploadCloud, ImagePlus, Play } from 'lucide-vue-next'
import type { FeedVideoItem } from '../api/types'
import { ApiError } from '../api/client'
import * as videoApi from '../api/video'
import type { Video } from '../api/types'
import { useAuthStore } from '../stores/auth'
import { useToastStore } from '../stores/toast'
import SparkMD5 from 'spark-md5'

const works = ref<FeedVideoItem[]>([]),
  failed = ref(false),
  worksError = ref('')
async function reload() {
  try {
    works.value = (await videoApi.listByAuthorId(auth.claims!.account_id!)).map(asFeed)
    worksError.value = ''
  } catch (e) {
    worksError.value = String(e)
  }
}
onMounted(reload)
function drop(e: DragEvent) {
  const file = e.dataTransfer?.files[0]
  if (!busy.value && file) publishForm.video = file
}
const router = useRouter()
const auth = useAuthStore()
const toast = useToastStore()

const busy = ref(false)
const stage = ref('')
const published = ref<Video | null>(null)

const player = ref<HTMLVideoElement>()
function capture() {
  const v = player.value
  if (!v?.videoWidth) return toast.info('等待预览加载后再选帧')
  const canvas = document.createElement('canvas')
  canvas.width = v.videoWidth
  canvas.height = v.videoHeight
  canvas.getContext('2d')?.drawImage(v, 0, 0)
  canvas.toBlob(
    (blob) => {
      if (blob) publishForm.cover = new File([blob], 'frame.jpg', { type: 'image/jpeg' })
      else toast.error('选帧失败，请手动上传封面')
    },
    'image/jpeg',
    0.91,
  )
}
const videoInput = ref<HTMLInputElement | null>(null)
const coverInput = ref<HTMLInputElement | null>(null)

const publishForm = reactive({
  title: '',
  description: '',
  video: null as File | null,
  cover: null as File | null,
})

const preview = reactive({
  videoUrl: '',
  coverUrl: '',
})

const uploadProgress = reactive({
  uploadedBytes: 0,
  totalBytes: 0,
  percent: 0,
})

function setPreviewVideo(file: File | null) {
  if (preview.videoUrl) URL.revokeObjectURL(preview.videoUrl)
  preview.videoUrl = file ? URL.createObjectURL(file) : ''
}

function setPreviewCover(file: File | null) {
  if (preview.coverUrl) URL.revokeObjectURL(preview.coverUrl)
  preview.coverUrl = file ? URL.createObjectURL(file) : ''
}

watch(
  () => publishForm.video,
  (f) => {
    setPreviewVideo(f)
    clearCover()
  },
)

watch(
  () => publishForm.cover,
  (f) => setPreviewCover(f),
)

onUnmounted(() => {
  setPreviewVideo(null)
  setPreviewCover(null)
})

function pickVideo(e: Event) {
  const input = e.target as HTMLInputElement
  publishForm.video = input.files?.[0] ?? null
}

function pickCover(e: Event) {
  const input = e.target as HTMLInputElement
  publishForm.cover = input.files?.[0] ?? null
}

function openVideoPicker() {
  videoInput.value?.click()
}

function openCoverPicker() {
  coverInput.value?.click()
}

function clearVideo() {
  publishForm.video = null
  if (videoInput.value) videoInput.value.value = ''
}

function clearCover() {
  publishForm.cover = null
  if (coverInput.value) coverInput.value.value = ''
}

function resetProgress() {
  uploadProgress.uploadedBytes = 0
  uploadProgress.totalBytes = 0
  uploadProgress.percent = 0
}

// 每次读取 2 MiB 计算文件的 MD5，避免一次加载整部视频。
async function computeFileMD5(file: File): Promise<string> {
  const chunkSize = 2 << 20
  const spark = new SparkMD5.ArrayBuffer()
  for (let offset = 0; offset < file.size; offset += chunkSize) {
    const end = Math.min(offset + chunkSize, file.size)
    const buf = await file.slice(offset, end).arrayBuffer()
    spark.append(buf)
  }
  return spark.end()
}

// 计算单个分片的 MD5，供服务端校验。
async function computeChunkMD5(blob: Blob): Promise<string> {
  const buf = await blob.arrayBuffer()
  const spark = new SparkMD5.ArrayBuffer()
  spark.append(buf)
  return spark.end()
}

const CHUNK_SIZE = 5 << 20 // 5 MB
const MAX_CONCURRENT = 3
const MAX_RETRIES = 3

async function uploadVideoChunked(file: File): Promise<videoApi.UploadResponse> {
  const totalChunks = Math.ceil(file.size / CHUNK_SIZE)
  const fileHash = await computeFileMD5(file)

  stage.value = '初始化上传'
  const initRes = await videoApi.initChunkUpload({
    filename: file.name,
    file_size: file.size,
    chunk_size: CHUNK_SIZE,
    total_chunks: totalChunks,
    file_hash: fileHash,
  })

  const uploadId = initRes.upload_id
  const uploadedSet = new Set(initRes.uploaded_chunks)

  uploadProgress.totalBytes = file.size
  uploadProgress.uploadedBytes = uploadedSet.size * CHUNK_SIZE
  // 最后一个分片可能不足标准大小。
  if (uploadedSet.has(totalChunks - 1)) {
    uploadProgress.uploadedBytes -= CHUNK_SIZE
    uploadProgress.uploadedBytes += file.size - (totalChunks - 1) * CHUNK_SIZE
  }
  uploadProgress.percent =
    uploadProgress.totalBytes > 0
      ? Math.round((uploadProgress.uploadedBytes / uploadProgress.totalBytes) * 100)
      : 0

  // 只上传服务端尚未收到的分片。
  const pending: number[] = []
  for (let i = 0; i < totalChunks; i++) {
    if (!uploadedSet.has(i)) {
      pending.push(i)
    }
  }

  if (pending.length === 0) {
    stage.value = '合并文件'
    return videoApi.completeChunkUpload(uploadId)
  }

  stage.value = uploadedSet.size ? '继续上传' : '上传视频'

  // 限制上传分片的并发请求数。
  let idx = 0
  const advanceProgress = (chunkIndex: number) => {
    const chunkBytes = chunkIndex === totalChunks - 1 ? file.size - chunkIndex * CHUNK_SIZE : CHUNK_SIZE
    uploadProgress.uploadedBytes += chunkBytes
    uploadProgress.percent = Math.round((uploadProgress.uploadedBytes / uploadProgress.totalBytes) * 100)
  }

  const uploadOne = async (chunkIndex: number): Promise<void> => {
    const start = chunkIndex * CHUNK_SIZE
    const end = Math.min(start + CHUNK_SIZE, file.size)
    const blob = file.slice(start, end)
    const chunkHash = await computeChunkMD5(blob)

    let lastErr: unknown
    for (let attempt = 0; attempt < MAX_RETRIES; attempt++) {
      try {
        stage.value = (attempt ? '重试' : '上传') + '分片 ' + (chunkIndex + 1) + ' / ' + totalChunks
        await videoApi.uploadChunk(uploadId, chunkIndex, chunkHash, blob)
        advanceProgress(chunkIndex)
        return
      } catch (e) {
        lastErr = e
      }
    }
    throw lastErr
  }

  await new Promise<void>((resolve, reject) => {
    let active = 0
    let done = false

    const next = () => {
      if (done) return
      if (idx >= pending.length && active === 0) {
        resolve()
        return
      }
      while (active < MAX_CONCURRENT && idx < pending.length) {
        const ci = pending[idx++] as number
        active++
        uploadOne(ci)
          .then(() => {
            active--
            next()
          })
          .catch((e) => {
            done = true
            reject(e)
          })
      }
    }
    next()
  })

  stage.value = '合并文件'
  return videoApi.completeChunkUpload(uploadId)
}

async function onPublish() {
  if (busy.value) return
  if (!auth.isLoggedIn) {
    toast.error('请先登录')
    await router.push('/account')
    return
  }

  const title = publishForm.title.trim()
  const description = publishForm.description.trim()
  if (!title) {
    toast.error('请输入标题')
    return
  }
  if (!publishForm.video) {
    toast.error('请选择MP4 视频文件')
    return
  }
  if (!publishForm.cover) {
    toast.error('请选择封面图片（jpg/png/webp）')
    return
  }

  busy.value = true
  failed.value = false
  stage.value = ''
  published.value = null
  resetProgress()
  try {
    stage.value = '正在校验视频'
    if (publishForm.video.size > 200 * 1024 * 1024) throw Error('视频不能超过 200 MiB')
    const videoRes =
      publishForm.video.size <= CHUNK_SIZE
        ? await videoApi.uploadVideo(publishForm.video)
        : await uploadVideoChunked(publishForm.video)
    uploadProgress.percent = 100

    stage.value = '上传封面'
    const coverRes = await videoApi.uploadCover(publishForm.cover!)

    const coverUrl = coverRes.url || coverRes.cover_url || ''
    const playUrl = videoRes.url || videoRes.play_url || ''
    if (!coverUrl || !playUrl) {
      toast.error('未收到上传结果，请重试')
      return
    }

    stage.value = '发布视频'
    const res = await videoApi.publishVideo({
      title,
      description,
      play_url: playUrl,
      cover_url: coverUrl,
    })

    published.value = res
    void reload()
    toast.success('已发布')

    publishForm.title = ''
    publishForm.description = ''
    clearVideo()
    clearCover()
  } catch (e) {
    const msg = e instanceof ApiError ? e.message : String(e)
    failed.value = true
    toast.error(msg)
  } finally {
    busy.value = false
    stage.value = ''
    resetProgress()
  }
}
</script>
<template>
  <div class="page studio stack">
    <h1>创作中心</h1>
    <div v-if="published" class="box row wrap">
      <h2>发布成功</h2>
      <RouterLink :to="'/video/' + published.id" class="primary btn">查看作品</RouterLink
      ><button @click="published = null" class="btn">继续发布</button>
    </div>
    <div class="workplace" v-else>
      <form class="stack" @submit.prevent="onPublish">
        <input hidden type="file" accept="video/mp4" ref="videoInput" @change="pickVideo" />
        <input
          hidden
          type="file"
          accept="image/jpeg,image/png,image/webp"
          ref="coverInput"
          @change="pickCover"
        />
        <button
          class="drop stack"
          type="button"
          @click="openVideoPicker"
          @drop.prevent="drop"
          @dragover.prevent
          :disabled="busy"
        >
          <UploadCloud :size="36" /><b>{{ publishForm.video?.name || '拖入视频，或点击选择文件' }}</b
          ><small>{{
            publishForm.video
              ? (publishForm.video.size / 1048576).toFixed(1) + ' MiB · 点击更换'
              : 'MP4 · 最大 200 MiB · 支持分片续传'
          }}</small>
        </button>
        <label
          >作品标题<input
            v-model="publishForm.title"
            required
            maxlength="100"
            placeholder="给作品起个名字"
            :disabled="busy"
        /></label>
        <label
          >描述与话题<textarea
            v-model="publishForm.description"
            rows="4"
            maxlength="255"
            placeholder="写下画面背后的故事，用 #话题 帮助更多人发现"
            :disabled="busy"
          ></textarea>
        </label>
        <div class="row wrap">
          <button class="btn" type="button" :disabled="busy" @click="openCoverPicker">
            <ImagePlus />{{ preview.coverUrl ? '更换封面' : '选择封面' }}</button
          ><button v-if="preview.videoUrl" type="button" class="btn" :disabled="busy" @click="capture">
            用当前帧</button
          ><img v-if="preview.coverUrl" :src="preview.coverUrl" width="62" alt="封面预览" /><small v-else
            >JPG、PNG 或 WebP</small
          >
        </div>
        <div v-if="busy">
          {{ stage }} · {{ uploadProgress.percent }}%<progress
            max="100"
            :value="uploadProgress.percent"
          />
        </div>
        <button
          class="primary btn"
          :disabled="busy || !publishForm.title.trim() || !publishForm.video || !publishForm.cover"
        >
          {{ busy ? '发布中…' : failed ? '重试发布' : '发布作品' }}
        </button>
      </form>
      <div class="stack preview">
        <h3>作品预览</h3>
        <div class="phone">
          <video
            ref="player"
            v-if="preview.videoUrl"
            controls
            playsinline
            :src="preview.videoUrl"
            :poster="preview.coverUrl"
          /><img v-else-if="preview.coverUrl" :src="preview.coverUrl" alt="作品封面" /><Play
            v-else
            :size="42"
          />
        </div>
      </div>
    </div>
    <h2>我的作品</h2>
    <VideoGrid v-if="works.length" :items="works" manage @deleted="reload" /><small v-else>{{
      worksError || '发布后，可以在这里管理你的作品。'
    }}</small>
  </div>
</template>
<style scoped>
.studio {
  max-width: 1160px;
  gap: 30px;
}
.workplace {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 32%;
  gap: 6%;
  padding-bottom: 34px;
  border-bottom: 1px solid var(--line);
}
.drop {
  background: #b9f56a07;
  border: 1.5px dashed #7f9266;
  border-radius: 16px;
  padding: 30px;
  gap: 10px;
}
.drop svg {
  color: var(--lime);
}
.drop b {
  max-width: 100%;
}
label input,
label textarea {
  margin-top: 8px;
}
.preview {
  align-items: center;
}
.phone {
  aspect-ratio: 9/16;
  width: min(100%, 285px);
  background: #08090b;
  color: #676b73;
  border-radius: 24px;
  display: grid;
  place-items: center;
  overflow: hidden;
  position: relative;
  box-shadow: 0 0 0 5px #25272c;
}
.phone video,
.phone img {
  position: absolute;
  width: 100%;
  height: 100%;
  object-fit: contain;
}
progress {
  width: 100%;
  accent-color: var(--lime);
}
@media (max-width: 740px) {
  .workplace {
    grid-template-columns: 1fr;
    gap: 24px;
  }
  .phone {
    width: 190px;
  }
}
</style>
