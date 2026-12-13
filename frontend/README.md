# 🎨 GoFeed 前端

Vue 3、TypeScript 和 Pinia 实现的短视频前端，包含视频浏览、作品发布、账号和社交页面。服务关系见[系统架构](../docs/architecture/README.md)。

## 📱 页面

| 路由 | 页面 | 说明 |
|------|------|------|
| `/` | 推荐页 | 沉浸式短视频播放，按时间倒序浏览。旧路径 `/feed` 会重定向到此页。 |
| `/following` | 关注流 | 登录后浏览关注作者的作品。 |
| `/discover` | 发现 | 最新、热榜与点赞榜，支持刷新与加载更多。旧路径 `/hot` 跳转到热榜。 |
| `/search`、`/topic/:tag` | 搜索与话题 | 搜索视频、用户和话题。侧栏和视频描述共用话题页。 |
| `/video` | 发布页 | 登录后上传视频与封面并发布作品。视频按 5 MiB 分片，最多并发上传 3 个分片，每片最多尝试 3 次，重新选择同一文件时可续传。 |
| `/video/:id` | 视频详情 | 视频播放、点赞、评论抽屉、作者信息。 |
| `/account` | 账号页 | 登录、个人信息、粉丝/关注入口。 |
| `/account/register` | 注册页 | 创建账号。 |
| `/account/change-password` | 改密页 | 使用旧密码修改密码。 |
| `/settings` | 设置页 | 改名、退出登录、跳转改密。 |
| `/u/:id` | 用户主页 | 用户作品、本人的喜欢、粉丝/关注列表、关注/取关、私信入口。 |
| `/messages` | 私信联系人 | 从一级导航进入，选择聊天对象。 |
| `/messages/:peerId` | 私信会话 | 查看最近 50 条私信并发送消息。 |

## ✨ 前端能力

- Pinia 持有 access token 与 refresh token，并用浏览器的 `localStorage` 恢复会话。
- API 客户端在收到 `401` 时尝试刷新会话，刷新成功后重试原请求。
- 发布页使用 `spark-md5` 计算文件 MD5 与分片 MD5。
- [列表播放](src/composables/playlist.ts)沿来源顺序切换，发现和榜单沿用原游标加载下一页。返回时复用最近三个列表页面并恢复滚动位置。刷新页面或直接打开分享链接时播放单条详情。
- 推荐流与关注流使用服务端返回的 Unix 毫秒和视频 ID 游标翻页。关注流需要登录。 [Feed 客户端](src/api/feed.ts) · [首页 Feed 状态](src/composables/useVideoFeed.ts)
- 点赞操作会先把请求 ID 和目标状态保存在本地并即时更新界面。收到 `202` 后提示异步应用，接收结果未知时再次点击会重试原操作。后续读取会逐步恢复数据库中的状态。 [点赞交互](src/composables/useLikeFollow.ts)
- 请求默认以 `/api` 开头，Vite 开发代理将请求转发到 `http://127.0.0.1:8080` 并移除该前缀。`VITE_API_BASE` 可覆盖客户端的请求基址。 [Vite 配置](vite.config.ts) · [请求封装](src/api/client.ts)

## 🚀 开发启动

使用 Node.js 22。先按[仓库本地开发说明](../README.md#本地开发)启动依赖、API 和 Worker。使用 `start.sh` 时可加 `START_FRONTEND=0`，再在 `frontend/` 下单独启动 Vite。

```bash
npm ci
npm run dev
```

## 📦 构建

```bash
npm run build
```

构建产物位于 `dist/`。Docker Compose 中前端容器使用 [Nginx](nginx.conf) 托管页面，并将 `/api/` 和 `/static/` 请求转发到后端。
