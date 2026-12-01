# 系统架构与模块设计

[返回文档首页](../README.md)

GoFeed 由 Vue 前端、Go API 和 Go Worker 组成。API 同步处理应用请求，Worker 处理点赞命令和视频分发。默认 Compose 同时编排 MySQL、Redis 和 RabbitMQ。 [部署配置](../../docker-compose.yml)

```mermaid
flowchart LR
    Client[浏览器] --> UI[Vue 前端]
    UI -->|HTTP /api| API[Go API]
    API -->|业务读写和 Outbox| DB[(MySQL)]
    API -->|缓存与索引查询| Redis[(Redis)]
    API -->|上传和媒体读取| Media[(本地目录 / 容器卷)]
    DB -->|待投递记录| Worker[Go Worker]
    Worker -->|发布消息| MQ[RabbitMQ]
    MQ -->|点赞命令与视频事件| Worker
    Worker -->|应用点赞| DB
    Worker -->|时间线和关注索引| Redis
    API -->|评论与关注事件| MQ
    MQ -->|通知消费| API
```

## 进程与模块

| 位置 | 职责 |
| --- | --- |
| [`frontend/src/`](../../frontend/src/) | 页面、路由、请求封装、登录状态和播放交互。开发环境由 Vite 代理 `/api`，容器内由 Nginx 代理。 |
| [`backend/cmd/`](../../backend/cmd/)、[`backend/internal/http/`](../../backend/internal/http/) | 启动 Gin API，连接依赖、执行数据表迁移、装配业务路由和鉴权。API 进程还运行评论与关注通知消费者，提供 SSE 通知接口。 |
| [`account/`](../../backend/internal/account/)、[`social/`](../../backend/internal/social/)、[`message/`](../../backend/internal/message/) | 账号和会话、关注关系与私信。 |
| [`video/`](../../backend/internal/video/) | 视频与封面上传、分片会话、发布与删除、话题、评论和点赞。 |
| [`feed/`](../../backend/internal/feed/)、[`feedindex/`](../../backend/internal/feedindex/) | 最新、关注、点赞榜、热榜和话题流。负责查询、候选归并、分页和视频组装。 |
| [`backend/cmd/worker/`](../../backend/cmd/worker/)、[`worker/`](../../backend/internal/worker/) | 启动点赞 Relay、分区消费、视频 Outbox 投递、全局时间线和关注流消费者。 |

MySQL 保存账号、视频、关注、互动、私信、通知和待投递记录。Redis 保存缓存、时间线、关注流候选、热榜和分片会话。RabbitMQ 负责 API 与 Worker 的异步消息传递。媒体文件由 API 写入运行目录，Compose 为上传目录挂载数据卷。 [API 路由](../../backend/internal/http/router.go) · [Worker 入口](../../backend/cmd/worker/main.go)

## 主要链路

1. **视频发布。** 前端先上传媒体，再调用发布接口。API 在 MySQL 事务中保存视频、话题关系和视频 Outbox，事件携带发布时确定的分发策略。Worker 投递后，消费者更新全局时间线，并按策略写入粉丝 Inbox 或作者 Outbox。 [发布事务](../../backend/internal/video/video_service.go) · [关注流分发](../../backend/internal/worker/following_fanout.go)
2. **Feed 读取。** 最新流优先读取 Redis 时间线候选。关注流读取粉丝 Inbox 和所关注作者的 Outbox，归并去重后核验视频和关注关系，再批量组装视频与点赞状态。两种流都用毫秒时间和视频 ID 组成翻页游标。 [Feed 服务](../../backend/internal/feed/service.go) · [关注流读取](../../backend/internal/feed/following.go)
3. **用户互动。** 点赞请求先把命令持久化，由 Worker 批量应用。评论和关注在 API 中同步写入 MySQL，提交后触发通知。私信也由 API 直接写入 MySQL。 [点赞入口](../../backend/internal/video/like_handler.go) · [评论服务](../../backend/internal/video/comment_service.go) · [关注服务](../../backend/internal/social/service.go)

异常行为和数据一致性边界见[可靠性与故障处理](../engineering/README.md)。前端页面、开发代理和打包配置见[前端说明](../../frontend/README.md)。
