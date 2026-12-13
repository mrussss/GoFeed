# 🛡️ 可靠性与故障处理

[本地运行、启动参数与数据恢复](local.md) · [返回文档首页](../README.md) · [系统架构与模块设计](../architecture/README.md) · [Kafka 配置与升级步骤](upgrade.md)

## 📨 写入与消息投递

| 场景 | Kafka 路径 | 实现 |
| --- | --- | --- |
| 点赞受理与重试 | Kafka 确认后返回 `202 Accepted`。确认失败时返回 `503`，重试应复用原 `request_id` 和参数。Worker 以账号和请求 ID 去重，冲突请求会记录日志并跳过，已删除或不存在的视频记为 `invalid_video`。 | [点赞处理器](../../backend/internal/like/handler.go) · [幂等事务](../../backend/internal/like/batch.go) |
| 点赞消费与重放 | 同一视频固定进入同一分区，稳定状态下四个组成员各负责一个分区。Worker 批量提交点赞关系、幂等记录和计数，尽力失效视频实体缓存，再提交 Offset。数据库失败会从已提交 Offset 恢复，缓存失效失败由指标和缓存 TTL 反映。 | [点赞消费者](../../backend/internal/like/consumer.go) · [Kafka 消费封装](../../backend/internal/infra/kafka/kafka.go) |
| 视频投递与重放 | 发布或删除与视频 Outbox 在同一个 MySQL 事务中提交。Relay 收到 Kafka 确认后更新 Outbox 状态。消费者完成 Redis 投影后提交 Offset。无效的点赞命令和视频事件由消费者发往对应的 DLQ。 | [视频事务](../../backend/internal/video/video_service.go) · [Relay](../../backend/internal/video/outbox.go) · [视频消费](../../backend/internal/feed/projection.go) |
| 通知发送异常 | 评论和关注先提交业务数据，再尝试发布通知事件。API 进程消费通知 Topic，在落库后向订阅者发送 SSE。慢连接缓冲满时跳过实时推送，客户端可查询通知列表。通知 Topic 重投可能产生重复记录。排查时分别核对业务记录、发布日志和通知组 Lag。 | [评论服务](../../backend/internal/video/comment_service.go) · [关注服务](../../backend/internal/social/service.go) · [通知消费](../../backend/internal/notification/kafka.go) |

## 🔐 会话与限流

- 登录、注册、改密和常规业务限流在 Redis 故障时放行。改密独立限流为每 IP 每分钟 10 次，仍需提供旧密码。若面向外部流量部署，可在入口代理部署独立限流。
- 登录失败统一返回 `401` 和凭据错误。改密在同一条 MySQL 更新中写入新密码并撤销数据库中的访问与刷新会话，随后尝试清理 Redis 会话。若 Redis 清理失败，已缓存的旧访问令牌仍受 JWT 的 15 分钟期限限制；刷新会校验 MySQL 会话。
- 点赞写入只从 Redis 核对会话。Redis 不可用时返回 `503`，缓存未命中时返回 `401`，客户端可尝试刷新会话。普通鉴权路径可用 MySQL 回源。通知入口在请求建立时核对会话，已有 SSE 连接在断开或服务关闭时退订。SSE 支持 Authorization 请求头，也兼容旧版查询参数。 [鉴权实现](../../backend/internal/middleware/jwt/jwt.go) · [限流实现](../../backend/internal/middleware/ratelimit/ratelimit.go)

## 🚦 Feed 回源与过载保护

- 关注流的 Redis 查询按阶段使用 **50 ms** 超时。首次激活、游标早于活跃区间或 Hybrid 路径不足一页时，改读全部关注作者的 Redis 时间线。若完整路径仍遇到缺失索引、裁剪边界、Redis 错误或耗尽候选补拉次数，则回源 MySQL。缺失的作者时间线可进入后台修复。 [关注流读取](../../backend/internal/feed/following_redis.go)
- API 的 MySQL 连接池最多打开 **16** 个连接，最多保留 **8** 个空闲连接。受预算约束的 Feed 回源和重建查询最多 **8** 个并发、**8** 个排队，等待上限 **20 ms**，每次查询期限 **250 ms**。超出回源准入预算时，Feed Handler 返回 `503`。 [连接池](../../backend/cmd/main.go) · [读取预算](../../backend/internal/feed/read_budget.go) · [错误映射](../../backend/internal/feed/handler.go)
- 视频在 MySQL 提交后经异步投影进入时间线，Relay 或消费积压时，满页也可能暂时缺少尚未投影的作品。新关注关系会使关注列表缓存失效，Push 历史作品的 Inbox 可见性取决于当时的投影。Redis READY 缺失时，Worker 会从 MySQL 恢复作者时间线、历史 Pull 作者和删除标记。 [投影](../../backend/internal/feed/projection.go) · [索引回填](../../backend/internal/feed/index_maintenance.go)

登录用户的 Feed 卡片可能查询点赞状态。读预算只覆盖显式接入的路径，关注关系等查询还有各自的约束。单 Worker 负责 Outbox Relay 和索引维护，默认 Compose 使用单 Broker。异步消费位点、Redis READY 和通知重复投递需要在排查时分别检查。

## 🔍 排查入口

| 现象 | 先核对什么 |
| --- | --- |
| API 无法访问 | 查看 `docker compose ps -a`、`docker compose logs backend kafka-topics` 和 `GET /healthz`。健康端点确认 API 可响应，依赖状态从 Compose 和启动日志核对。 |
| 点赞已经受理，计数尚未更新 | 查看 `like-applier-v2` 各分区 Lag 和 Worker 日志。用账号及请求 ID 查询 `like_request_dedup` 并核对 MySQL 点赞关系与计数。若数据库已更新，检查视频实体缓存和 `gofeed_like_cache_delete_failures`。 |
| 视频发布后关注流暂时未出现 | 核对视频 Outbox 状态、`following-index-v2` Lag、作者时间线与活跃 Inbox，再检查关注关系和 Redis READY。最新流另看 `global-timeline-v2`。 |
| Feed 延迟或 `503` 增多 | 对照 Redis 时延、SQL 回源量和 MySQL 连接池压力。本机开发配置下，诊断端口为 API `localhost:6060` 和 Worker `localhost:6061`。 |

从仓库根目录查看 Kafka 消费组与分区积压。

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 --all-groups --describe
```

RabbitMQ 的 Command Outbox、Revision 和队列确认机制可在历史验收中查阅。 [V1 可靠点赞实验](../experiments/reports/GoFeed_可靠点赞落地与验收.md)
