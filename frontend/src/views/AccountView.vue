<script setup lang="ts">
import { ref, onMounted, computed } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { Camera, KeyRound, LogOut } from 'lucide-vue-next'
import { useAuthStore } from '../stores/auth'
import { useToastStore } from '../stores/toast'
import * as api from '../api/account'
import type { Account } from '../api/types'
import UserAvatar from '../components/UserAvatar.vue'
const auth = useAuthStore(),
  toast = useToastStore(),
  route = useRoute(),
  router = useRouter()
const settings = route.path === '/settings',
  register = route.path.endsWith('/register'),
  change = route.path.endsWith('/change-password')
const title = settings ? '编辑资料' : register ? '创建账号' : change ? '修改密码' : '登录 GoFeed'
const name = ref(''),
  password = ref(''),
  old = ref(''),
  bio = ref(''),
  user = ref<Account>(),
  busy = ref(false),
  error = ref(''),
  photo = ref<File>(),
  preview = ref('')
const target = String(route.query.redirect || '/')
const redirect = /^\/(?![\\/])/.test(target) && !target.startsWith('/account') ? target : '/'
const invalid = computed(() => busy.value || (settings && !user.value))
onMounted(async () => {
  if (settings)
    try {
      const a = await api.findById(auth.claims!.account_id!)
      user.value = a
      name.value = a.username
      bio.value = a.bio || ''
    } catch (e) {
      error.value = String(e)
    }
})
function pick(e: Event) {
  photo.value = (e.target as HTMLInputElement).files?.[0]
  if (photo.value) {
    const reader = new FileReader()
    reader.onload = () => (preview.value = String(reader.result))
    reader.readAsDataURL(photo.value)
  }
}
async function leave() {
  try {
    await api.logout()
  } catch {
    toast.info('已退出本地账号')
  } finally {
    auth.clearTokens()
    router.replace('/')
  }
}
async function submit() {
  if (invalid.value) return
  error.value = ''
  busy.value = true
  try {
    if (change) {
      await api.changePassword(old.value, password.value)
      auth.clearTokens()
      toast.success('密码已更新，请重新登录')
      await router.replace('/account')
    } else if (settings && user.value) {
      if (name.value.trim() !== user.value.username) {
        auth.setToken((await api.rename(name.value.trim())).token)
        user.value.username = name.value.trim()
      }
      if (photo.value) await api.uploadAvatar(photo.value)
      await api.updateProfile({ bio: bio.value.trim() })
      toast.success('资料已保存')
      await router.push('/u/' + user.value.id)
    } else {
      if (register) await api.register(name.value.trim(), password.value)
      const r = await api.login(name.value.trim(), password.value)
      auth.setTokens(r.token, r.refresh_token!)
      await router.replace(redirect)
    }
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  } finally {
    busy.value = false
  }
}
</script>
<template>
  <div class="account page">
    <form class="box stack" @submit.prevent="submit">
      <h1>{{ title }}</h1>
      <label v-if="settings" class="row photo"
        ><UserAvatar
          :size="76"
          :user="preview ? { id: 0, username: name, avatar_url: preview } : user" /><Camera
          :size="19" />更换头像<input
          type="file"
          hidden
          accept="image/png,image/jpeg,image/webp"
          @change="pick"
      /></label>
      <label v-if="!change"
        >用户名<input
          v-model="name"
          required
          maxlength="32"
          autocomplete="username"
          placeholder="输入用户名"
      /></label>
      <label v-if="settings"
        >个人简介<textarea
          v-model="bio"
          maxlength="255"
          rows="3"
          placeholder="写几句关于自己"
        ></textarea>
      </label>
      <label v-if="change"
        >原密码<input v-model="old" required type="password" autocomplete="current-password"
      /></label>
      <label v-if="!settings"
        >{{ change ? '新密码' : '密码'
        }}<input
          v-model="password"
          required
          type="password"
          :autocomplete="register || change ? 'new-password' : 'current-password'"
          placeholder="输入密码"
      /></label>
      <p v-if="error" class="error" role="alert">{{ error }}</p>
      <button class="primary btn" :disabled="invalid">
        {{
          busy
            ? '请稍候…'
            : settings
              ? '保存修改'
              : register
                ? '注册并登录'
                : change
                  ? '确认修改'
                  : '登录'
        }}
      </button>
      <div v-if="settings" class="row between">
        <RouterLink class="row" to="/account/change-password"><KeyRound :size="17" />修改密码</RouterLink
        ><button type="button" @click="leave"><LogOut :size="17" />退出登录</button>
      </div>
      <RouterLink
        v-else-if="!change"
        class="muted"
        :to="{ path: register ? '/account' : '/account/register', query: route.query }"
        >{{ register ? '已有账号？去登录' : '没有账号？立即注册' }}</RouterLink
      >
    </form>
  </div>
</template>
<style scoped>
.account {
  max-width: 540px;
  padding-top: clamp(22px, 8vh, 110px);
}
form {
  gap: 22px;
  padding: clamp(22px, 4vw, 40px);
}
label {
  font-size: 14px;
  color: #ccc;
}
label input,
label textarea {
  margin-top: 9px;
  color: white;
}
.photo {
  cursor: pointer;
}
.muted {
  text-align: center;
}
</style>
