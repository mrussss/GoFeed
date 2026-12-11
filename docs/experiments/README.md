# 📊 性能实验与数据

[返回文档首页](../README.md) · [证据速查](../perf-evidence/README.md#按问题查证据)

本目录收录封版前的正式测量。当前实现参见[系统架构](../architecture/README.md)。比较结果时，先核对被测提交、数据规模、负载、缓存状态、计时边界和统计方式。

| 主线 | 报告与证据 |
| --- | --- |
| 混合分发与 Fanout | [Kafka Fanout 批次对照](gofeed-v2-fanout-integration.md) · [逐轮数据](../perf-evidence/fanout-integration/burst-rounds.csv) · [早期 V1 策略对照](reports/GoFeed_实验总验收与已知边界.md) |
| Kafka 点赞受理与落库 | [同步 MySQL 与 Kafka HTTP 对照](gofeed-resume-like-http-comparison.md) · [正式数据、对账与复现](../perf-evidence/resume-experiments/README.md#正式运行) |
| Redis 关注流读取 | [Pure Pull 与 Hybrid 暖路径 HTTP 对照](gofeed-resume-feed-read-comparison.md) · [正式数据、对账与复现](../perf-evidence/resume-experiments/README.md#正式运行) |

<a name="历史源码与脚本"></a>

## 🗂️ 历史源码与脚本

每份实验报告记录被测版本及负载。整理前的 `30e6277d2fe2b875fc4347a095f913f8898ad7f1` 包含旧 RabbitMQ 链路、V1 候选核验、跨 Broker Fanout 集成和 V2 HTTP 对照测试装配。可从独立工作树取得这些入口，按报告里的被测提交和覆盖配置构建各组。

```bash
git worktree add --detach ../GoFeed-experiment 30e6277d2fe2b875fc4347a095f913f8898ad7f1
```

根目录实验校验清单包含旧测试源码和原版报告，从这个工作树的根目录核验。正式点赞和 Feed 对照另有[独立核算方法](../perf-evidence/resume-experiments/README.md#复现和独立核算)，可直接使用归档请求数据验证结果。

| 保存情况 | 材料 |
| --- | --- |
| Git 中可取回 | 历史 Go 测试与 Kafka/RabbitMQ 对照的公开源码、逐轮 CSV、两份 HTTP 对照的压缩请求数据、统计工具和校验清单。 [证据索引](../perf-evidence/README.md) |
| 需原实验副本 | 初始 CSV 生成和导入、V1 变体构建工具、早期 k6 运行器及部分原始请求、环境配置和构建产物。旧 `tools/` 路径中的脚本未进入归档提交；三个目录保留使用记录。 [CSV 基线工具](../../tools/baseline/README.md) · [V1 变体工具](../../tools/bench/README.md) · [早期 k6](../../tools/k6/README.md) |

<a name="gofeed-v2"></a>

## 🧪 GoFeed V2

| 专项 | 报告与证据 |
| --- | --- |
| V2 初版端到端链路 | [Kafka First 点赞、活跃粉丝分发和 Redis First 实测](gofeed-v2.md) |
| 分区数与 Fanout 批次 | [Kafka 分区与 Fanout 批次对照](gofeed-v2-partition-fanout.md) · [Fanout 默认批次集成验证](gofeed-v2-fanout-integration.md) |
| 点赞消费者与 MySQL 批事务 | [点赞 SQL 吞吐与消费者调度](gofeed-v2-like-throughput.md) · [优化版 HTTP 容量](gofeed-v2-like-http-capacity.md) |
| 同一 V2 主线的点赞 HTTP 对照 | [同步 MySQL 与 Kafka 受理](gofeed-resume-like-http-comparison.md) · [逐轮 HTTP 证据](../perf-evidence/resume-experiments/README.md#正式运行) |
| 同一 V2 主线的关注流 HTTP 对照 | [Pure Pull 与 Hybrid 暖路径](gofeed-resume-feed-read-comparison.md) · [逐轮 HTTP 证据](../perf-evidence/resume-experiments/README.md#正式运行) |

## 📏 项目初始基线

- [基线测试准备](baseline/GoFeed基线测试准备.md)汇总当时的服务与依赖、Feed API 源码检查和验证步骤。
- [基线数据集设计](baseline/GoFeed基线数据集设计.md)汇总 v1/v2 的共同规格和后续细化，并标明实际采用的生成器版本。
- [基线数据导入与核验](baseline/GoFeed基线数据导入与核验.md)串联真实表结构与时区检查、小档数据导入及提交前后的验证结果。
- [原项目性能基线](baseline/GoFeed原项目性能基线报告.md)单独保留六轮匿名最新 Feed 的实际负载、逐轮结果与采样限制。

## ⚖️ V1 改造专项对照

| 专项 | 基准组与改造组 | 报告与证据 |
| --- | --- | --- |
| 可靠点赞 | Worker 在相同场景下对照 S0 与 S3。Relay 的 A2 批量标记另有 HTTP 对照，两组分别统计。 | [性能与方案对照](reports/GoFeed_点赞性能与方案对照.md) · [落地与验收](reports/GoFeed_可靠点赞落地与验收.md) · [Worker 逐轮数据](../perf-evidence/historical/like-worker-rounds.csv) |
| 关注流混合分发 | 设计与验收记录原始关注流、策略改造与单事件分发成本。跨策略综合成本、小作者直接对照和空 Outbox 诊断各有自己的版本与场景。 | [混合分发设计与验收](reports/GoFeed_关注流混合分发设计与验收.md) · [混合策略逐轮数据](../perf-evidence/measured/hybrid-rounds.csv) · [读取诊断](reports/GoFeed_Hybrid_Push读取收益诊断报告.md) · [小作者直接对照](reports/GoFeed_小V_PushPull直接对照实验.md) |
| Feed 读取治理 | Latest 和 Following 有专项改造前后对照。连接池、回源预算和 Redis 故障恢复分别有独立实验。 | [读取改造与验收](reports/GoFeed_Feed读取改造与验收.md) · [连接池和预算实验](reports/GoFeed_模块4_MySQL连接池与Feed预算专项实验.md) · [历史轮次说明](../perf-evidence/README.md#历史材料来源) |
| Following 候选完整性 | 复现满页漏项，对照 A、原 B、单语句 B，并核验范围扫描和并发快照。 | [优化与验收](reports/GoFeed_Following候选完整性优化与验收.md) · [逐轮数据](../perf-evidence/following-coverage/measured/rounds.csv) |

V1 的跨专题结论、正确性边界和测量限制见实验总验收。当前运行行为见可靠性文档。部分完整历史归档与工具存放在原实验机。 [V1 实验总验收](reports/GoFeed_实验总验收与已知边界.md) · [现行可靠性与故障处理](../engineering/README.md) · [实验证据索引](../perf-evidence/README.md)

空 Outbox 诊断与小作者直接对照各自固定一个 V1 基准，运行器要求实验仓库的本地 `main` 指向对应提交。可在新克隆的副本先切到 detached HEAD，再用 `git branch -f main <报告指定的提交>` 设置副本引用。脚本从 `main` 导出历史源码，副本工作树保留当前的归档运行器。也可直接查阅归档数据和校验清单。 [空 Outbox 复现说明](../perf-evidence/hybrid-push-diagnostic/README.md) · [小作者对照复现说明](../perf-evidence/small-v-direct/README.md)
