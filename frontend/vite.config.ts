import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// Vite 配置参考 https://vite.dev/config/
export default defineConfig({
  plugins: [vue()],
  server: {
    proxy: {
      "/static": "http://127.0.0.1:8080",
      '/api': {
        // 使用 IPv4，避免 Windows 将 localhost 解析到 ::1 而无法连接后端。
        target: 'http://127.0.0.1:8080',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ''),
      },
    },
  },
})
