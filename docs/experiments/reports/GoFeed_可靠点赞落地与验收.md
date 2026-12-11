# 可靠点赞落地与验收

> 标注为「原实验副本」的路径保留供追溯。公开材料见[证据索引](../../perf-evidence/README.md#历史材料来源)。

| 项目 | 记录 |
| --- | --- |
| 日期 | 2026-11-18（S3 与 A2-1 落地） |
| 代码版本 | 候选 `484b7a4`、正式 S3 `c07498f`、A2-1 `e90f3c0` |
| 范围 | Worker、Relay、最终业务回归与旧 MQ 拓扑切换 |
| 类型与结论 | S3 复测通过，A2-1 降低标记 SQL 开销。两项实验的吞吐口径分别记录。 |

## 1. 环境与输入

### S3 Worker 环境与输入

正式 S3 在隔离 Compose 使用 MySQL 8.0.46、RabbitMQ 3.13.7、Redis 7.4.11 和 Go 1.24.5。历史矩阵与正式回归的轮次口径见结果部分。

### 最终验收版本

基线包含正式 S3 提交 `c07498f` 和 A2-1 提交 `e90f3c0`。本次复用已完成的性能实验，并以最终代码执行关键业务回归和工程检查。

### A2-1 Relay 验收设置

原 mixed 数据生成器与种子，50 RPS、8 秒预热并排空、30 秒正式测量。使用隔离 Compose、相同服务镜像和 2 CPU / 2 GiB 配额，MySQL 8.0.46、RabbitMQ 3.13.7、Go 1.24.5、k6 2.4.0。业务构建沿用 S3，计时仅加入实验副本；现有脚本副本更换本机隔离端口。

现有历史的 mixed 对照为 CacheB-S3。正式基线的活跃发布、Confirm、标记及峰值接近历史，且 Outbox 同样持续积压。历史本轮原始记录的负载进程和排空耗时约 31.21 + 20.64 秒，基线为 33.09 + 15.28 秒；从测量启动到排空合计约 51.85 和 48.37 秒。核对了 CSV 哈希、到达率、服务镜像、配额和配置，基线测量进程结束较晚且 Relay 活跃处理较快，排空单项的差异无需重复基线。

## 2. 方法与步骤

### 最终架构

```mermaid
flowchart TD
    HTTP["HTTP 点赞与取消点赞"] --> A1["MySQL 事务写入 Command Outbox 并分配 Revision"]
    A1 --> Accepted["提交后返回 HTTP 202"]
    A1 --> Relay["单 Relay 按待处理 ID 顺序发布"]
    Relay --> Hash["按 hash(video_id) % 4 选择路由键"]
    Hash --> RMQ["RabbitMQ 持久化 Direct Exchange 与四个固定分区"]
    RMQ --> Confirm["Relay 逐条等待 Publisher Confirm，每 50 条或轮末标记 published_at"]
    RMQ --> Worker["每个分区一个 Batch Worker，最多 50 条或等待 20 ms"]
    Worker --> DB["MySQL 事务：批内归并 Revision、批量锁行、CASE 更新、按视频聚合 Delta"]
    DB --> Cache["COMMIT 后尽力失效 Redis 双 Key，TTL 兜底"]
    Cache --> Ack["ACK"]
```

#### 可靠命令受理

客户端的 `request_id` 与账号共同确定请求身份。同一个请求重复到达时返回原命令，对相同 ID 的不同意图返回冲突。MySQL 在同一事务中分配服务端 Revision 并写入 Outbox。HTTP 202 表示意图已经持久化。单 Relay 保留持久投递、Mandatory、Confirm 和 Return 检查。只批量标记已确认的 ID，标记失败可用原消息身份重投。

#### 异步批量处理

按 `video_id` 路由使同一个视频的计数更新集中在一个消费者，减少多个分区争用同一视频行。批内按账号和视频保留最高 Revision，经现有唯一复合索引批量锁定关系，使用 CASE 更新并按真实状态变化聚合 Delta。过期或重复投递跳过，状态相同只推进 Revision。关系和视频计数在同一事务提交，零净 Delta 跳过计数写入。

#### 缓存一致性

COMMIT 后失效详情 Key 和 Feed 实体 Key，再 ACK。Redis 失效失败时由 60 秒 Redis TTL 兜底，Feed 实体还有既有的 5 秒进程缓存。关注页整页缓存允许计数短暂陈旧，已应用点赞状态在读取时查询。TTL 是缓存的存活配置，采样所得陈旧窗口受观测间隔与并发回填影响。

### A2-1 的基准版本

基线为 `feat/like-reliable-ingress` 的 `c07498f`。沿用 S3 四分区和业务双 Key 缓存。

### A2-1 实现与故障边界

`commandrelay.go` 继续按 ID 查询最早的最多 100 条 pending 命令，单 Relay 按查询顺序发布并逐条等待 Confirm。每攒齐 50 个确认 ID，执行一次 `UPDATE command_outbox SET published_at = NOW(3) WHERE id IN (…) AND published_at IS NULL`，轮次末尾刷新余量。等待 Confirm 时没有持有 MySQL 事务，现有 Persistent、Mandatory、Confirm 和 Return 检查沿用原实现。

发布失败时先写入本轮已经确认的前缀，再返回发布错误。若退出时上下文已经取消，已确认前缀最多用 3 秒尝试落库。SQL 失败时 pending 行可用原 CommandID、MessageId 与消息体重投。检查 `RowsAffected`，发生异常时返回实际标记数量与错误。Worker 继续用 Revision 保证重复投递的计数幂等。

### S3 Worker 实现

- `backend/internal/middleware/rabbitmq/commandMQ.go` 将 FNV-1a 64 的哈希输入由两个大端 uint64（账号和视频）改为一个大端 uint64（视频），再对 4 取模。同一视频的点赞和取消点赞由同一分区消费。Relay、消费者现有的分区校验和实验发布器继续调用同一个函数。四个持久化队列、交换机和消息格式沿用原配置。
- `backend/internal/video/like_repo.go` 按 `(video_id, account_id)` 合并到最高 Revision，排序后用一次 tuple IN 和 `SELECT … FOR UPDATE` 锁定已有关系。过期与重复 Revision 跳过，未分配的 Revision 使事务失败。一次 `CASE id` 更新推进有效 Revision，只有状态确实发生变化的行才更新时间。按视频汇总真实 Delta，对非零净值执行一次带非负约束的原子计数更新。
- `backend/internal/worker/commandrelay_test.go` 固定四个分区的哈希向量，覆盖同视频不同账号和跨字节的视频 ID。
- `backend/internal/worker/likebatchworker_test.go` 扩展混合 CASE 更新、多视频、净 Delta 为零和真实四分区测试。四分区测试通过独立发布连接同时向热点视频发送命令，检查实际队列分布、重复投递和最终计数。
- `backend/internal/worker/like_pipeline_test.go` 用真实 AMQP 投递、ACK 和关闭 channel 后的排空验证替换滞后的管理端 ACK 计数断言。
- 本页的 S3 Worker 各节记录这次正式落地与验证。

单个 MySQL 事务覆盖关系锁定、Revision 校验、CASE 更新和视频计数。Worker 保留 50 条或 20ms 的批次限制。事务失败时回滚，RabbitMQ channel 关闭后未 ACK 消息可以重投。成功时按 **COMMIT → 现有 Redis 双 Key 失效 → ACK** 执行。缓存失效失败记录日志后继续 ACK。Worker 不写 `created_at` 或 `next_revision`。

候选归档的 79 个文件均通过 `environment.json` 中的 SHA-256 校验，基线为 `484b7a4`。正式版沿用候选的分区算法和批量 SQL，继续使用原 C 阶段的双 Key 缓存路径、TTL 和单 Relay。性能仪表只加在隔离构建上。生产者与原实验发布器的调用签名保持兼容。复测用的仓库、Worker 和发布器与矩阵单热点 S3 归档逐文件比对，只有共享分区函数的注释与未使用账号参数的写法有差异。

## 3. 结果与证据

### 哪些结论有实验支持

- **A2-1** 在 mixed 50 HTTP RPS 的一次基线与一次优化对照中，Relay 活跃发布由 31.08 升至 84.21 条每秒，标记 SQL 由 1,351 降至 32 次，Outbox 峰值由 529 降至 103。优化轮新增 1,350 条命令全部 ACK，停压后 3.23 秒确认排空。84.21 是 Relay 非空轮次的速率。HTTP P99 从 68.60 升至 119.40 ms，单次对照无法归因。这些结果支持本项目 50 RPS 的受理目标，容量上限和 HTTP 尾延迟仍未确定。 [A2 验收记录](#a2-1-relay-验收设置)
- **S3** 复用 36 轮 SQL × 分区对照。相对 S0，uniform、Zipf、单热点的显式 SQL/ACK 分别从 2.989、2.798、2.053 降至 2.268、1.095、0.089。单热点 60,000 条全部进入一个分区，历史采样的行锁等待中位数由 3,203 降至 0，事务 P95 由 93.36 降至 28.73 ms。正式版三个代表场景全部通过在线和独立离线对账。该结果验证了已测负载下的 SQL 降本与热点竞争改善，单分区的容量上限仍未测定。 [S3 验收记录](#s3-worker-环境与输入)
- **缓存** 保留双 Key。历史双 Key 的热点 Feed 陈旧 P95 上界估计约 6.18 秒。统一 Key 在正式复测的回源量基本持平。静态与计数拆分采用 1 秒 TTL 时，热点回源中位数由 405 降到 58，分散的读多写少场景从 2,230 增到 5,277。拆分对热点有收益，但额外读取与回源代价取决于工作负载。正式版复用已验证的双 Key 失效和 TTL。

### A2-1 性能对照

| 指标 | 逐条标记 | 批量标记 |
|---|---:|---:|
| HTTP 202/s（按配置的 30 秒） | 50.03 | 50.00 |
| HTTP P95 / P99（ms） | 49.82 / 68.60 | 43.94 / 119.40 |
| Relay 活跃发布（条/s） | 31.08 | 84.21 |
| Publisher Confirm 平均（ms/条） | 10.89 | 11.24 |
| MySQL 标记平均（ms/条） | 21.28 | 0.63 |
| 标记 SQL 次数 | 1,351 | 32 |
| MySQL 标记平均（ms/次 SQL） | 21.28 | 26.68 |
| Outbox Pending 峰值 | 529 | 103 |
| MQ Ready / Unacked 采样峰值 | 0 / 3 | 0 / 4 |
| Worker ACK/s（测量窗口） | 27.11 | 42.46 |
| 停压至确认排空（秒） | 15.28 | 3.23 |

Relay 活跃速率以完整轮次处理时间计算，包含等待 Confirm 和写标记，轮询间的空闲不计入。mixed 每十次请求有一次幂等重试，50 HTTP RPS 对应约 45 条新命令/s。优化轮共有 1,350 条正式测量新命令，全部 ACK。Outbox 在测量期内周期性回落，采样峰值 103，最终归零。两轮的最终 Ready、Unacked、pending 和未应用 Revision 均为 0，在线与独立离线对账均通过。

HTTP P99 在优化轮升高。原始采样显示约第 4 秒有一组请求延迟集中升高，另有一个客户端样本约 1.51 秒，服务端记录的该轮请求最大耗时约 250 ms。两轮所有正式请求都返回 202，无丢弃迭代。单次对照无法确定尾延迟变化是否由批量标记引起。

### A2-1 正确性与结论

`commandrelay_test.go` 覆盖 50+5 两次 SQL、空轮次无写入、发布失败时确认前缀落库、批量更新失败整体回滚并保持原投递身份、RowsAffected 异常。真实 RabbitMQ 验证持久消息、Confirm、Return、NACK 和重连，并将标记失败重投的两条实际投递交给 Worker，验证关系、Revision 和视频计数只应用一次。

真实 MySQL、RabbitMQ 和 Redis 集成用例在 `go test -count=1 ./...` 与 `go test -race -count=1 ./...` 中均实际执行并通过。`gofmt`、`go vet ./...`、`go build ./...`、`git diff --check` 通过。

**达到 50 RPS 验收目标，建议冻结 A2。** Relay 活跃速率超过 55 条/s，Outbox 已无持续积压。批量标记之后 Confirm 是 Relay 活跃时间的主要开销，现有目标无需 A2-2。本次共两次正式运行，基线与优化后各一次，未执行诊断复测。

本机实验归档位于 `data/perf/a2-acceptance/`，包含原始样本、复测汇总 `metrics.json` 和验收时导出的补丁。

### S3 集成测试与工程检查

隔离 Compose 使用 MySQL 8.0.46、RabbitMQ 3.13.7、Redis 7.4.11 和 Go 1.24.5。常规与 race 测试分别使用独立的 A2、Batch、端到端 vhost 和临时 MySQL schema。

| 验证 | 结果 |
|---|---|
| 固定哈希向量及实际发布 | 常规与 race 的独立测试进程均命中相同向量。热点视频 59 条 LIKE、UNLIKE 和重复命令全部进入分区 2，其余三个分区各处理一个视频。最终计数为 4、1、1、1。 |
| Revision、批处理与计数 | 首次点赞、取消、连续反转、过期和乱序、批内重复、同状态推进、多用户及多视频均通过。混合 CASE 检查了时间戳和 Revision 水位，净 Delta 为零的视频跳过计数更新。 |
| 故障与重投 | 在第二个视频计数更新处注入失败，关系与已更新的第一个视频完整回滚且未 ACK。真实 RabbitMQ 验证回滚时重投、提交后 ACK 失败时重投且不重复计数。 |
| HTTP、A1/A2、缓存 | 真实验证 HTTP 202、Outbox、Relay Confirm / Return / NACK、消费者重连、缓存失效和 Redis 故障回源。 |
| 工程检查 | `gofmt`、`go test -count=1 ./...`、`go test -race -count=1 ./...`、`go vet ./...` 和 `go build ./...` 通过，集成用例均实际执行。 |

最初的 race 测试暴露了旧端到端用例依赖累计、延迟采样的 ACK 统计，出现提前读到旧消息和等待超时。改用真实 broker 投递与排空检查后，最终常规与 race 全套均通过。

### S3 MySQL 执行计划

在 MySQL 8.0.46 的隔离基线数据集上，用实际 tuple 参数执行 `EXPLAIN FORMAT=JSON`。1 个关系键为 `const`，5 个键、50 个单视频键、50 个跨视频键均为 `range`，每组估算扫描行数与键数相同。全部使用 `idx_like_video_account` 的 `video_id` 和 `account_id` 两列。现有表的主键为 `id`，关系锁定使用既有唯一复合索引，没有全表扫描或新增索引。

### S3 代表性性能回归

三种场景各跑一轮，采用原固定数据集、意图生成器、15 秒预热、60 秒统计窗口及相同的分析器。三个场景的 CSV 校验和、归一化意图 SHA-256 和分区计数均与原矩阵对应场景一致。Go、MySQL、RabbitMQ 与 Redis 使用原版本，服务配额保持 2 CPU / 2 GiB。数据列为本次 / 原 S3，原值为三轮中位数，Ready 为原三轮最大采样值。显式 SQL 不计 BEGIN 和 COMMIT。

| 场景（命令/s） | Worker ACK/s | 显式 SQL/ACK | 事务 P95（ms） | 行锁等待次数 | 分区 Ready 峰值 |
|---|---:|---:|---:|---:|---:|
| uniform / 100 | 100.017 / 100.000 | 2.255 / 2.268 | 37.334 / 35.564 | 0 / 0 | 0 / 0 |
| zipf / 400 | 400.083 / 399.933 | 1.080 / 1.095 | 45.100 / 44.274 | 0 / 0 | 0 / 0 |
| single / 800 | 798.450 / 798.100 | 0.087 / 0.089 | 29.603 / 28.729 | 0 / 0 | 48 / 47 |

三轮分别完整 ACK 7,500、30,000、60,000 条命令。Outbox、Revision、逐视频计数和 broker 排空均通过在线及独立离线对账。单热点 60,000 条都进入分区 2，三轮无观测到的行锁等待、死锁或锁超时。复测与原 S3 表现一致，各场景 SQL/ACK 差异低于 3%，事务 P95 增幅约 1.9% 至 5.0%，单热点 Ready 峰值比原样本最大值多 1 条。

原历史统计和本次采样保存在工作区。 [原始实验报告](GoFeed_点赞性能与方案对照.md) · 复测汇总（原实验副本 `data/perf/s3-acceptance/metrics.json`） · 执行计划（原实验副本 `data/perf/s3-acceptance/explain.log`）

### 第一阶段关键业务回归

| 路径 | 实测结果 |
|---|---|
| 视频及展示 | 发布两条视频，详情与最新流返回正确视频。核对响应中的 `is_liked`、`likes_count` 与 MySQL，关注流和热门流返回的对应状态与计数正确。前端沿用现有字段绑定，本轮回归以实际 HTTP 响应为准。 |
| 点赞 | 点赞、取消、同 RequestID 重试、不同 RequestID 的同目标操作及快速连续切换通过。重复取消保持 0，最后一条 Revision 对应的计数为 1。九条唯一命令全部标记，四个分区 Ready 和 Unacked 归零。 |
| 评论 | 创建、列表计数及删除通过，列表从 0 到 1 再到 0。发现原 Comment Worker 用两个独立 SQL 提交评论及 MySQL 热度，后者故障重试会留下重复评论。修复为共享事务并沿用原有重试。真实 MySQL 注入热度写入失败，第一笔评论回滚，解除故障后重试仅插入一条，点赞计数始终为 1。 |
| 关注 | 八个并发关注只有一个成功，MySQL 唯一键保护关系。重复关注保持一条，粉丝数和关注数各为 1。取消后两者归零，关注流刷新；实现无需修改。 |
| 热榜 | 现有点赞榜按 `likes_count` 排序，热榜读取 Redis 滚动热度，空榜可读 MySQL 热度。点赞和取消点赞正确更新计数，保持正式版热度口径。评论使 Redis 窗口和 MySQL 热度各增加一次，热门流返回对应视频及当前点赞状态。热榜实现无需修改。 |

回归使用独立 MySQL 8.0.46、RabbitMQ 3.13.7 和 Redis 7.4.11，运行真实 API 与 Worker。首次故障注入因 MySQL 客户端语句分隔符配置在执行前中断，调整脚本后从已验证的点赞状态继续，已通过的业务步骤未重跑。评论删除移除评论记录，现有热度仍记录已发生互动。评论数按详情评论列表核对。

最终全量只执行一轮。常规和 Race 测试均启用真实集成用例。`go test -count=1 ./...`、`go test -race -count=1 ./...`、`go vet ./...`、`go build ./...` 与 `git diff --check` 全部通过。

### 第二阶段轻量精修

#### 评论与关注

- **评论只同步写 MySQL。** 复用 `CreateComment` 事务，插入评论和 MySQL 累计热度 +1 一起提交。写入失败时回滚，热度窗口、作者通知和提及通知均无操作。提交后尽力失效详情与 Feed 实体 Key、直接增加 Redis 分钟热度、发布作者通知并写入 @mention。删除同步执行，保留作者校验，目标不存在返回 404。删除只影响评论列表，累计热度保留。移除了 CommentMQ 的异步业务写入及失败回退分支。
- **关注关系只由同步服务写入。** 联合唯一索引仲裁并发关注，重复键返回 HTTP 409。关注和取关成功后沿用关注流缓存失效。取关只有 MySQL 删除路径，关注成功后通过 MQ 尽力通知。取消了旧 SocialWorker 的二次写库，延迟到达的旧取关消息在新版没有业务消费者。
- **通知延续原拓扑。** `notification.comment` 仍绑定 `comment.events` 的 `comment.publish`，`notification.social` 仍绑定 `social.events` 的 `social.follow`。两者由 API 中的 NotificationWorker 写通知并推送 SSE。@mention 沿用提交后直接写通知表，列表和未读数可读取。MQ 故障不影响已经提交的业务。

#### 热榜

MySQL `videos.popularity` 累计已发生的热度，评论列表与数量来自 `comments`。Redis 记录近 60 分钟的派生分数，以分钟 ZSET、`ZINCRBY`、聚合快照和 `as_of + offset` 分页。当前热度主要来自评论互动，点赞只更新 `likes_count`，其排序入口是点赞榜。热榜页面按热度排序，同时展示点赞数和点赞状态，和 API 口径一致。

每个成功评论只有一次应用侧 Redis 更新路径。原 PopularityWorker 静默忽略 Redis 写入错误，MQ 回退还存在重复应用非幂等增量的窗口。移除热度 MQ 和 Worker 后，应用直接做带超时的双 Key 失效及增量，记录 Redis 错误。热度允许短暂陈旧、丢失或故障时写入结果不确定，由现有缓存期限和 MySQL 降级承接。热榜降级改用 MySQL 复合游标继续翻页，即使 Redis 恢复也不在同一结果序列中切回快照。前端保存降级游标，避免反复加载第一页。

#### 旧 MQ 拓扑切换

1. 核对实际使用的 vhost、连接、队列绑定和 Ready / Unacked。维护期间停止所有旧 API 写入与独立发布器，禁止新版 API 同时接入。保留旧消费者排空。旧关注事件可能把已由 API 同步写好的关系回退，排空前保存停写时的 MySQL 关注关系，对照排空前后的受影响关系并在维护期修正，确认计数及缓存。
2. 用旧版 CommentWorker 在原 `comment.events` 业务队列消费旧写入消息。用旧版 SocialWorker 和 PopularityWorker 处理各自旧队列。保留已有通知消费者排空通知。旧评论消息不得重新发布到通知 exchange。发现失败记录或死信时先核对或归档，由运维确认处理，避免重放导致重复副作用。
3. 流量仍停写时，确认旧业务队列 `comment.events`、`social.events`、`video.popularity.events` 的 Ready 和 Unacked 均为零，停止所有旧业务消费者，复核无旧发布者。管理员在对应 vhost 取消旧业务队列绑定，分别是同名 exchange 上的 `comment.*`、`social.*`、`video.popularity.*`。确认空且无消费者后才可选删除队列。归档并处理已退役的业务 DLQ，解除其在共享 `dlx.events` 上的 `#` 绑定，保留 `notification.*` 的业务与死信绑定。禁止 Purge 或删除非空队列。
4. 保留两个通知 exchange、队列和精确 routing key。启动新版 API/Worker，核对只有通知队列匹配评论及关注发布，再恢复流量。回退也需停写并协调整套版本切换，核对队列和关系后再恢复。

程序不会创建、解绑或删除已退役的业务队列。现有开发和历史实验 broker 仅做只读检查，切换时仍需由部署操作确认最新状态。

#### 第二阶段集成验证

隔离环境使用真实 API、Worker、MySQL、RabbitMQ 和 Redis。触发器故障注入证明评论和累计热度完整回滚，失败后没有缓存失效或通知。成功后立即可查，删除后立即消失。验证作者通知与关注通知的 SSE、@mention 列表、未读数和标记已读。并发重复关注只写一条，取关及重新关注即时反映在关注流，旧删除和取关路由无绑定。全新 vhost 只声明原有的通知拓扑及仍在使用的队列。

验证 Redis 窗口准确计入评论、热榜有序翻页和 MySQL 降级分页。Redis/MQ 不可达时，评论、关注和取关仍完成，提及通知仍可读。点赞重试保持原命令、取消正常归零，热度分数保持原值。第一阶段点赞性能实验与全面回归沿用原记录，本阶段无压测。最终执行一次全量 Go 测试与 Race（真实集成用例已启用）、`go vet`、`go build`、前端 `npm run build` 和 `git diff --check`，均通过。

## 4. 限制与复现

### S3 切换与适用范围

开发 broker 的默认 vhost 检查时没有 `like.commands.*` 队列或连接。既有实验 broker 的默认 vhost 和 CacheB-S3 vhost 均核对了四个分区，Ready 与 Unacked 全为 0。业务服务的切换留给部署执行，本次在新建的隔离 Compose 和 vhost 启用 S3。

实际升级时先停止旧入口接收新请求和任何独立旧发布器，保留旧 Worker 处理积压，直到 Outbox pending 与四个分区的 Ready、Unacked 均为 0。停掉包含旧 Relay 的 Worker 后复查队列和发布连接，再统一启动新版 Worker 并恢复入口。回退采用同样的排空顺序。现有队列和持久化数据可以沿用。本次创建的 Compose、vhost、数据库、Redis 容器及卷已随隔离环境清理。

同一热门视频集中到一个分区，单个消费者的上限仍需更高档位验证。Worker 隔离负载通过 A1 分配 Revision、直接向 RabbitMQ 发送命令，端到端吞吐仍受现有单 Relay 约束。管理端 Ready 采用周期采样，可能漏掉短时峰值。

### S3 提交改动规模

`6 files changed, 230 insertions(+), 75 deletions(-)`

### 面试说明与冻结决定

- **怎么解释 202 和重复投递？** 202 表示意图已提交，UI 可以乐观展示。发布标记失败或 COMMIT 后 ACK 失败都可能重投，关系 Revision 让重放不产生第二次计数。
- **为什么把同视频路由到同一个分区？** 计数行以视频为单位，按视频归属消费者可以压低同一热点行的竞争。跨视频仍由四个分区并行处理。批量 SQL 进一步减少关系操作。
- **为什么没有继续优化？** 50 RPS 受理与最终排空已经验证。当前工作量下，多 Relay 或更复杂的 Worker 会引入额外协调成本，现有实验不足以证明需要承担这些成本。
- **为什么深入点赞？** 点赞高频且热点集中，适合验证乱序处理、幂等和批处理。评论和关注的写入语义与竞争特征不同，同步事务足以覆盖评论写入和累计热度的提交边界。
- **为什么到此冻结？** 项目面向本科后端求职，目标是展示从业务问题、并发控制到实验验证的闭环。继续扩展生产级架构的边际收益已经较低。

**亮点二正式冻结，不再继续扩展。**
