# GoFeed V2 性能实验

V1 基线为 `d2d62f4ba78f4a799a0f4de2a26016bb6b26a8a7`。对照组调用仓库保留的 V1 路径，使用相同的 Go 工具链、数据形状、分页大小和 API 连接池。下面均为本次实测。 [Feed 逐轮结果](../perf-evidence/v2/feed-rounds.csv) · [Fanout 逐轮结果](../perf-evidence/v2/fanout-rounds.csv) · [点赞逐轮结果](../perf-evidence/v2/like-rounds.csv)

## Following 读路径

每位作者 12 条视频，30% 是 Pull 作者。每页 10 条，预热 3 次，每个变体测 3 轮，每轮 40 次单并发调用。在服务层计时，包含批量点赞状态查询。每次返回顺序均与同一快照的 MySQL 查询对照。表中延迟是三轮 P95 的中位数。

| 关注作者数 | V1 P95（ms） | V2 Pure Pull P95（ms） | V2 Hybrid P95（ms） | V1 / Pure Pull / Hybrid Lex 命令数 |
| ---: | ---: | ---: | ---: | --- |
| 50 | 3.35 | 2.79 | 5.33 | 51 / 50 / 17 |
| 500 | 6.98 | 4.16 | 3.98 | 501 / 500 / 152 |
| 5,000 | 32.93 | 19.21 | 10.62 | 5,001 / 5,000 / 1,502 |
| 10,000 | 37.43 | 39.54 | 19.17 | 10,001 / 10,000 / 3,002 |

10,000 作者时，Hybrid 的候选传输从 33,011 条降到 9,012 条，Redis 出站从约 1.40 MB 降到 0.59 MB，Go 分配从 9.35 MB 降到 4.54 MB，P95 下降约 49%。相同条件下 Pure Pull 读取所有来源，出站约 1.44 MB，Go 分配约 10.43 MB。50 作者时 Pure Pull 的 P95 最低。以上各组的 V1 暖路径为每请求 3 条 SQL，V2 为 1 条 `BatchGetLiked`。

实现中让首次结果直接作为归并输入，复用同一 Pipeline 的游标参数。调整前后各测三轮，10,000 作者的 Pure Pull Go 分配中位值从 12.67 MB 降至 10.43 MB，Hybrid 从 5.05 MB 降至 4.54 MB。 [调整前逐轮结果](../perf-evidence/v2/feed-before-allocation-tuning.csv)

## 发布分发

固定 5,000 粉丝，每批 500，从投影函数开始计时，到索引写入完成。每个活跃比例和变体各三轮。延迟为三轮中位数，单位 ms。

| 活跃比例 | V1 Push Inbox 写入 | V2 Hybrid Inbox 写入 | V1 Push | V2 Pure Pull | V2 Hybrid |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10% | 5,000 | 500 | 32.39 | 0.59 | 25.88 |
| 30% | 5,000 | 1,500 | 38.05 | 1.02 | 39.63 |
| 60% | 5,000 | 3,000 | 32.84 | 0.43 | 50.36 |
| 90% | 5,000 | 4,500 | 43.88 | 0.94 | 78.78 |

V2 两种模式都另写一份作者时间线。Hybrid 各组扫描全部 5,000 粉丝，执行 10 批活跃标记 MGET。高活跃比例下，筛选与 Redis 脚本的成本超过节省的写入延迟。Pure Pull 在发布侧最省，端到端策略选择还取决于读取规模和发布读写比。 [分发逐轮数据](../perf-evidence/v2/fanout-rounds.csv)

## 热点点赞

每轮 2 万条 HTTP 请求，目标发送节奏 800 次/秒，并发上限 128。每轮使用单个热点视频和 1,000 个测试会话，每个会话交替点赞和取消。受理速率根据真实发送及响应耗时计算，应用进度由 MySQL 幂等表或 V1 Revision 独立统计。

| 版本 | 完整记录轮次 | 实际受理速率（次/秒） | HTTP P95（ms） | 发送结束时已应用 | 发送后排空 | API SQL/受理 |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| V2 | 3 | 799.8–799.9 | 4.69–5.22 | 19,968 | 0.115–0.120 秒，轮询采样 | 0 |
| V1 | 2 | 221.5–250.6 | 1,130–1,287 | 599–4,650 | 等待 90 秒后仍有积压 | 6 |

V2 三轮各受理和应用 20,000 条，全部按账号检查最终点赞状态，并独立核对视频计数。最后一轮后检查 Kafka 消费组，已使用分区 Lag 为零。V1 在并发上限处被限速，第二轮开始时还存在上一轮积压，第三轮达到整组测试时限而没有完整样本。这两轮量化的是本地 V1 饱和行为。Kafka 的全 ISR 确认和 RabbitMQ 的持久消息 Publisher Confirm 都运行在单节点，各自的磁盘持久化语义按默认代理设置，表中没有副本容灾结果。 [点赞逐轮数据](../perf-evidence/v2/like-rounds.csv)

## 故障与正确性验证

- Kafka 位点提交前故意中断，事务完成的点赞命令重放后没有重复计算。发起第二个消费者，验证批次执行中再平衡后的关系与计数。
- 在真实 Redis 上让第二批粉丝 Inbox 写入失败。第一批已存在，恢复后重新处理事件，各索引候选没有重复。
- 完整本地 API 与 Worker 冒烟覆盖发布 Outbox、关注通知、点赞和删除。停止 Kafka 时点赞写入返回 `503`。Broker 重启后保留消费位点和消息，恢复后受理的反向命令在该次测试约 1.8 秒后应用。
- 通过 SQL 对照、单元测试和真实依赖集成测试验证同毫秒的排他游标、删除候选、裁剪后回源、作者索引缺失、重新激活及 Pull → Push 的历史读取。

## 环境与复现

- Intel Core i9-14900HX，Docker Desktop 分配 8 vCPU、约 11.7 GiB RAM。Go 1.24.5，MySQL 8.0.46，Redis 7.4.11，Kafka 4.3.1，RabbitMQ 3.13.7，Docker Compose 5.5.1。
- MySQL API 测量连接池为 16/8。MySQL `innodb_flush_log_at_trx_commit=1`。Redis AOF 使用 `everysec`，淘汰策略为 `noeviction`。Feed 数据生成器、正确性 Oracle 和采样器同在 Go 测试中。Feed 为请求串行测量，40 样本适合检查趋势，尾部与多并发容量仍需专项测量。
- 每个可独立复现的实验使用空的专用 MySQL schema 和可丢弃的 Redis、Kafka。运行前设置 `GOFEED_V2_MYSQL_DSN`、`GOFEED_V2_REDIS_ADDR`、`GOFEED_V2_REDIS_PASSWORD` 和 `GOFEED_V2_KAFKA`。V1 点赞对照另需在本机 5672 启动基线 Compose 的 RabbitMQ，并设置 `GOFEED_V2_RABBIT_USER`、`GOFEED_V2_RABBIT_PASSWORD`。

```bash
cd backend
go test ./internal/worker -run '^TestKafkaV2' -count=1 -v
GOFEED_V2_PERF=1 go test ./internal/worker -run '^TestV2(Feed|Fanout)Performance$' -count=1 -v
GOFEED_V2_LIKE_PERF=v2 go test ./internal/worker -run '^TestV2LikePerformance$' -count=1 -v
GOFEED_V2_LIKE_PERF=v1 go test ./internal/worker -run '^TestV2LikePerformance$' -timeout=8m -count=1 -v
```

[性能测试实现](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/worker/v2_performance_test.go) · [点赞流量与对账实现](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/worker/v2_like_performance_test.go)
