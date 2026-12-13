# 🧩 系统架构与模块设计

[返回文档首页](../README.md) · [发布、点赞与关注流流程图](paths.md)

GoFeed 由 Vue 前端、Go API 和 Go Worker 组成。默认 Compose 同时编排 MySQL、Redis 和单节点 Kafka，`kafka-topics` 在应用启动前初始化 Topic。 [部署配置](../../docker-compose.yml)

```mermaid
flowchart LR
    Client[浏览器] --> UI[Vue 前端]
    UI -->|HTTP /api| API[Go API]
    API -->|业务读写和 Outbox| DB[(MySQL)]
    API -->|缓存与索引查询| Redis[(Redis)]
    API -->|上传和媒体读取| Media[(本地目录 / 容器卷)]
    DB -->|待投递记录| Worker[Go Worker]
    Worker -->|投递视频事件| MQ[Kafka]
    MQ -->|点赞命令与视频事件| Worker
    Worker -->|批量应用点赞| DB
    Worker -->|投影时间线、Inbox 和删除标记| Redis
    API -->|点赞命令、评论与关注事件| MQ
    MQ -->|通知消费| API
```

## 🧱 进程与模块

| 位置 | 职责 |
| --- | --- |
| [`frontend/src/`](../../frontend/src/) | 页面、路由、请求封装、登录状态和播放交互。开发环境由 Vite 代理 `/api`，容器内由 Nginx 代理。 |
| [`backend/cmd/`](../../backend/cmd/)、[`backend/internal/http/`](../../backend/internal/http/) | 启动 Gin API，连接依赖、执行数据表迁移、装配业务路由和鉴权。API 进程还运行评论与关注通知消费者，提供 SSE 通知接口。 |
| [`account/`](../../backend/internal/account/)、[`social/`](../../backend/internal/social/)、[`message/`](../../backend/internal/message/) | 账号和会话、关注关系与私信。 |
| [`video/`](../../backend/internal/video/) | 视频与封面上传、分片会话、发布与删除、话题与评论，包含视频事务 Outbox 和 Relay。 |
| [`feed/`](../../backend/internal/feed/)、[`feedindex/`](../../backend/internal/feedindex/) | 最新、关注、点赞榜、热榜和话题流。负责投影、索引修复、候选归并、分页与视频组装。 |
| [`like/`](../../backend/internal/like/) | 点赞受理、关系查询、RequestID 幂等及批事务。 |
| [`notification/`](../../backend/internal/notification/) | Kafka 通知、MySQL 通知列表与 SSE 连接。 |
| [`infra/`](../../backend/internal/infra/)、[`middleware/`](../../backend/internal/middleware/) | Kafka、Redis 客户端及 HTTP 鉴权、限流。 |
| [`backend/cmd/worker/`](../../backend/cmd/worker/) | 启动点赞分区消费者、视频 Outbox Relay、全局时间线与关注流消费者，并维护关注流索引。 |

MySQL 保存账号、视频、关注、互动、私信、通知、视频 Outbox 和点赞幂等记录。Redis 保存缓存、时间线、关注 Inbox、热榜和分片会话。媒体由 API 写入 `.run/uploads/`，Compose 使用 `backend_uploads` 数据卷。API 和 Worker 使用 Kafka。启动前需要设置有效的 Broker 地址。 [API 入口](../../backend/cmd/main.go) · [Worker 入口](../../backend/cmd/worker/main.go) · [升级步骤](../engineering/upgrade.md)

## 🔀 主要链路

1. **视频分发。** API 在 MySQL 事务中保存视频、话题关系和视频 Outbox，事件携带发布时确定的 Push/Pull 策略。Worker 投递到 `gofeed.video.events`，两个消费组分别更新全局时间线和关注流索引。所有作品都进入作者时间线，Push 作品还写入活跃粉丝的 Inbox。删除事件更新删除标记并移除时间线成员。 [发布事务](../../backend/internal/video/video_service.go) · [Outbox Relay](../../backend/internal/video/outbox.go) · [Kafka 投影](../../backend/internal/feed/projection.go)
2. **Feed 读取。** 最新流优先读取 Redis 全局时间线。关注流暖路径归并 Inbox 和需要 Pull 的作者时间线，冷路径读取全部关注作者的时间线。读取用少量候选起步，按需补拉，过滤删除项并核验作者与发布时间，遇到缺失、裁剪或读取失败时可回源 MySQL。两种流都使用 Unix 毫秒与视频 ID 组成翻页游标。 [最新流](../../backend/internal/feed/latest.go) · [关注流](../../backend/internal/feed/following_redis.go) · [实体缓存](../../backend/internal/feed/entity_cache.go)
3. **点赞。** API 在 Kafka 确认接收后返回 `202`。命令按视频 ID 分区，同一 Worker 内的四个消费者分区独立处理。每批先按账号与请求 ID 去重，再合并同一点赞关系的写入，多个视频的计数增量用一条 `CASE` 更新。 [点赞入口](../../backend/internal/like/handler.go) · [Kafka 消费](../../backend/internal/like/consumer.go) · [MySQL 批事务](../../backend/internal/like/batch.go)
4. **通知与私信。** 评论和关注由 API 同步写入 MySQL，提交后发通知事件。API 内的 Kafka 消费者负责将通知落库并通过 SSE 推送。私信由 API 直接读写 MySQL。评论中的提及通知直接落库。 [通知消费](../../backend/internal/notification/kafka.go) · [私信处理](../../backend/internal/message/handler.go)

异常行为和数据一致性边界见[可靠性与故障处理](../engineering/README.md)。前端页面、开发代理和打包配置见[前端说明](../../frontend/README.md)。
