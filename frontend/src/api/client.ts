import { useAuthStore } from '../stores/auth'
import { reportError } from '../utils/error-reporter'

export class ApiError extends Error {
  status: number
  payload?: unknown
  override toString() {
    return this.message
  }

  constructor(message: string, status: number, payload?: unknown) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.payload = payload
  }
}

type ApiErrorBody = { error?: string }

export const API_BASE = (import.meta.env.VITE_API_BASE as string | undefined) ?? '/api'

let isRefreshing = false
// 并发请求遇到令牌过期时共享一次刷新，避免多次请求同时更新会话。
let refreshPromise: Promise<string | null> | null = null

async function request(input: string, init: RequestInit) {
  try {
    return await fetch(input, init)
  } catch {
    throw new ApiError('网络连接失败，请检查网络后重试', 0)
  }
}

async function tryRefresh(): Promise<string | null> {
  const auth = useAuthStore()
  if (!auth.refreshToken) return null
  if (isRefreshing) return refreshPromise
  isRefreshing = true
  const refreshAccountToken = auth.token
  refreshPromise = (async () => {
    try {
      const res = await request(`${API_BASE}/account/refresh`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ refresh_token: auth.refreshToken }),
      })
      if (!res.ok) {
        if (auth.token === refreshAccountToken) auth.clearTokens()
        return null
      }
      const data = await res.json()
      // 刷新期间可能切换账号，丢弃属于旧会话的响应。
      if (auth.token !== refreshAccountToken) return null
      auth.setToken(data.token)
      return data.token as string
    } catch {
      if (auth.token === refreshAccountToken) auth.clearTokens()
      return null
    } finally {
      isRefreshing = false
    }
  })()
  return refreshPromise
}

export async function postJson<T>(
  path: string,
  body: unknown,
  options?: { authRequired?: boolean; timeoutMs?: number; expectedAccountId?: number },
): Promise<T> {
  const auth = useAuthStore()
  const token = auth.token
  const refreshAtStart = auth.refreshToken

  if (options?.authRequired && !token) {
    throw new ApiError('请先登录', 401)
  }

  const ensureAccount = () => {
    if (options?.expectedAccountId && auth.claims?.account_id !== options.expectedAccountId) {
      throw new ApiError('登录账号已切换，请在原账号重试', 401)
    }
  }
  ensureAccount()
  const controller = new AbortController()
  const timer = options?.timeoutMs
    ? window.setTimeout(() => controller.abort(), options.timeoutMs)
    : undefined
  try {
    const headers: Record<string, string> = { 'Content-Type': 'application/json' }
    if (token) headers.Authorization = `Bearer ${token}`

    const res = await request(`${API_BASE}${path}`, {
      method: 'POST',
      headers,
      signal: controller.signal,
      body: JSON.stringify(body ?? {}),
    })

    if (options?.expectedAccountId && auth.claims?.account_id !== options.expectedAccountId) {
      throw new ApiError('原账号操作接收结果未知', 0, { status: 'unknown' })
    }
    if (res.status === 401 && token && path !== '/account/refresh' && path !== '/account/login') {
      // 同一批过期请求共享刷新结果，避免迟到的 401 清掉新会话。
      if (auth.refreshToken !== refreshAtStart) throw new ApiError('登录状态已变化，请重试', 401)
      const newToken = auth.token !== token ? auth.token : await tryRefresh()
      if (newToken) {
        ensureAccount()
        headers.Authorization = `Bearer ${newToken}`
        const retryRes = await request(`${API_BASE}${path}`, {
          method: 'POST',
          headers,
          signal: controller.signal,
          body: JSON.stringify(body ?? {}),
        })
        if (options?.expectedAccountId && auth.claims?.account_id !== options.expectedAccountId) {
          throw new ApiError('原账号操作接收结果未知', 0, { status: 'unknown' })
        }
        return await handleResponse<T>(retryRes, path, options?.expectedAccountId)
      }
    }

    return await handleResponse<T>(res, path, options?.expectedAccountId)
  } finally {
    if (timer !== undefined) window.clearTimeout(timer)
  }
}

export async function postForm<T>(
  path: string,
  body: FormData,
  options?: { authRequired?: boolean },
): Promise<T> {
  const auth = useAuthStore()
  const token = auth.token
  const refreshAtStart = auth.refreshToken

  if (options?.authRequired && !token) {
    throw new ApiError('请先登录', 401)
  }

  const headers: Record<string, string> = {}
  if (token) headers.Authorization = `Bearer ${token}`

  const res = await request(`${API_BASE}${path}`, {
    method: 'POST',
    headers,
    body,
  })

  if (res.status === 401 && token) {
    if (auth.refreshToken !== refreshAtStart) throw new ApiError('登录状态已变化，请重试', 401)
    const newToken = auth.token !== token ? auth.token : await tryRefresh()
    if (newToken) {
      headers.Authorization = `Bearer ${newToken}`
      const retryRes = await request(`${API_BASE}${path}`, {
        method: 'POST',
        headers,
        body,
      })
      return handleResponse<T>(retryRes, path)
    }
  }

  return handleResponse<T>(res, path)
}

async function handleResponse<T>(res: Response, path: string, expectedAccountId?: number): Promise<T> {
  const auth = useAuthStore()
  const text = await res.text()
  if (expectedAccountId && auth.claims?.account_id !== expectedAccountId) {
    throw new ApiError('原账号操作接收结果未知', 0, { status: 'unknown' })
  }
  let data: unknown = null
  if (text) {
    try {
      data = JSON.parse(text)
    } catch {
      data = text
    }
  }

  if (!res.ok) {
    if (res.status === 401) auth.clearTokens()
    const msg =
      data && typeof data === 'object' && (data as ApiErrorBody).error
        ? String((data as ApiErrorBody).error)
        : `请求失败 (${res.status})`
    const errors: Record<number, string> = {
      401: path === '/account/login' ? '用户名或密码不正确' : '请重新登录',
      403: '没有操作权限',
      404: '内容不存在或已删除',
      429: '操作频繁，稍后再试',
      500: '服务出现错误，请稍后重试',
      503: '服务繁忙，请稍后重试',
    }
    const validation: Record<string, string> = {
      'username already exists': '用户名已被使用',
      'invalid file size': '文件大小不符合要求',
      'only .mp4 is allowed': '请选择 MP4 视频',
      'content is required': '内容不能为空',
    }
    const apiErr = new ApiError(errors[res.status] || validation[msg] || msg, res.status, data)
    reportError(apiErr, { path, status: res.status })
    throw apiErr
  }

  return data as T
}
