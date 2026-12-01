# 可靠性与故障处理

[返回文档首页](../README.md) · [系统架构与模块设计](../architecture/README.md)

## 写入与消息投递

| 场景 | 当前行为 | 实现或验证 |
| --- | --- | --- |
| 点赞请求重试 | API 将命令写入 MySQL Command Outbox 后返回 `202 Accepted`。相同账号以同一个 `request_id` 重试同一命令，会返回原受理结果。请求内容冲突时返回 `409`。 | [点赞处理器](../../backend/internal/video/like_handler.go) · [仓储](../../backend/internal/video/like_repo.go) |
| RabbitMQ 发布失败 | Relay 等待发布确认后才标记已投递。失败记录继续留在 Outbox，后续轮询可以重试。发布确认后若写标记失败，消息可能被重复投递。 | [点赞 Relay](../../backend/internal/worker/commandrelay.go) · [视频 Relay](../../backend/internal/worker/outboxworker.go) |
| 点赞消费失败或重复投递 | 点赞命令按视频分区。Worker 按 Revision 跳过过期或重复状态，在同一事务更新点赞关系与计数，提交后尝试失效缓存并确认消息。数据库错误时保留未确认消息供重投。 | [批处理实现](../../backend/internal/worker/likebatchworker.go) · [集成用例](../../backend/internal/worker/like_pipeline_test.go) |
| 视频分发失败 | 全局时间线和关注流使用独立消费者。临时失败会关闭当前连接，等待未确认消息重投。关注流对可识别的非法消息和 Redis 键类型错误尝试隔离，隔离发布确认后再确认原消息。 | [视频消费](../../backend/internal/worker/video_consumer.go) · [关注流集成用例](../../backend/internal/worker/following_pipeline_test.go) |
| 通知发送异常 | 评论和关注的业务数据先提交，随后发布通知事件。排查时分别核对业务写入与通知链路。 | [评论服务](../../backend/internal/video/comment_service.go) · [关注服务](../../backend/internal/social/service.go) · [通知消费者](../../backend/internal/worker/notificationworker.go) |

## Feed 回源与过载保护

- 关注流的 Redis 批量候选查询使用 **50 ms** 超时。Redis 不可用或查询失败时，回源 MySQL。候选不足时，查询 MySQL 补齐并合并结果。 [关注流读取](../../backend/internal/feed/following.go)
- API 的 MySQL 连接池最多打开 **16** 个连接，最多保留 **8** 个空闲连接。Feed 回源和重建查询最多 **8** 个并发执行、**8** 个排队，等待上限 **20 ms**。受查询封装约束的单次 SQL 使用 **250 ms** 期限。超过回源准入预算时，Feed Handler 返回 `503`。 [连接池](../../backend/cmd/main.go) · [读取预算](../../backend/internal/feed/read_budget.go) · [错误映射](../../backend/internal/feed/handler.go)
- 关注流存在一个已复现的边界。Redis 返回足够多的有效候选时，服务会直接返回该页。某条较新视频如果尚未进入索引，可能落在下一页游标之前，后续翻页也无法补回。 [严格断言](../../backend/internal/feed/following_evidence_test.go) · [复现输出](../perf-evidence/measured/full-index-coverage.txt)

## 排查入口

| 现象 | 先核对什么 |
| --- | --- |
| API 无法访问 | 查看 Compose 服务状态与 API 日志，用 `GET /healthz` 确认 API 能响应，再核对依赖连接。 |
| 点赞已经受理，计数尚未更新 | 用请求 ID 查 Command Outbox 的发布状态，再看对应队列的等待和未确认消息、Worker 日志，以及数据库中的应用 Revision。 |
| 视频已发布，关注流暂时未出现 | 依次查看视频 Outbox、关注流分发队列、对应 Inbox 或作者 Outbox，再核对关注关系和读取回源。 |
| Feed 延迟或 `503` 增多 | 同时检查 Redis 查询时延和 MySQL 连接池压力。开发配置下可用 API `6060` 和 Worker `6061` 的 pprof 区分请求侧与消费侧开销。 |

故障注入、恢复和过载对照见[实验索引](../experiments/README.md)，逐轮结果见[证据速查](../perf-evidence/README.md#按问题查证据)。
