# 性能实验与数据

[返回文档首页](../README.md) · [证据速查](../perf-evidence/README.md#按问题查证据)

本目录按实验问题索引历史报告。比较结果时，先核对被测提交、数据规模、负载、缓存状态、计时边界和统计方式。整个项目的初始基线与专项实验的基准组各有明确的适用范围。

## GoFeed V2

[Kafka First 点赞、活跃粉丝分发和 Redis First 实测](gofeed-v2.md)包含逐轮数据、饱和结果和复现命令。 [Kafka 分区与 Fanout 批次对照](gofeed-v2-partition-fanout.md) · [Fanout 默认批次集成验证](gofeed-v2-fanout-integration.md) · [点赞 SQL 吞吐与 Consumer 调度](gofeed-v2-like-throughput.md) · [点赞优化版 HTTP 容量](gofeed-v2-like-http-capacity.md)

## 项目初始基线

- [基线测试准备](baseline/GoFeed基线测试准备.md)汇总当时的服务与依赖、Feed API 源码检查和验证步骤。
- [基线数据集设计](baseline/GoFeed基线数据集设计.md)汇总 v1/v2 的共同规格和后续细化，并标明实际采用的生成器版本。
- [基线数据导入与核验](baseline/GoFeed基线数据导入与核验.md)串联真实表结构与时区检查、小档数据导入及提交前后的验证结果。
- [原项目性能基线](baseline/GoFeed原项目性能基线报告.md)单独保留六轮匿名最新 Feed 的实际负载、逐轮结果与采样限制。

## 改造专项对照

| 专项 | 基准组与改造组 | 报告与证据 |
| --- | --- | --- |
| 可靠点赞 | Worker 在相同场景下对照 S0 与 S3。Relay 的 A2 批量标记另有 HTTP 对照，两组分别统计。 | [性能与方案对照](reports/GoFeed_点赞性能与方案对照.md) · [落地与验收](reports/GoFeed_可靠点赞落地与验收.md) · [Worker 逐轮数据](../perf-evidence/historical/like-worker-rounds.csv) |
| 关注流混合分发 | 设计与验收记录原始关注流、策略改造与单事件分发成本。跨策略综合成本、小作者直接对照和空 Outbox 诊断各有自己的版本与场景。 | [混合分发设计与验收](reports/GoFeed_关注流混合分发设计与验收.md) · [混合策略逐轮数据](../perf-evidence/measured/hybrid-rounds.csv) · [读取诊断](reports/GoFeed_Hybrid_Push读取收益诊断报告.md) · [小作者直接对照](reports/GoFeed_小V_PushPull直接对照实验.md) |
| Feed 读取治理 | Latest 和 Following 有专项改造前后对照。连接池、回源预算和 Redis 故障恢复分别有独立实验。 | [读取改造与验收](reports/GoFeed_Feed读取改造与验收.md) · [连接池和预算实验](reports/GoFeed_模块4_MySQL连接池与Feed预算专项实验.md) · [历史轮次说明](../perf-evidence/README.md#历史材料来源) |
| Following 候选完整性 | 复现满页漏项，对照 A、原 B、单语句 B，并核验范围扫描和并发快照。 | [优化与验收](reports/GoFeed_Following候选完整性优化与验收.md) · [逐轮数据](../perf-evidence/following-coverage/measured/rounds.csv) |

跨专题的结论、正确性边界和测量限制见[实验总验收与已知边界](reports/GoFeed_实验总验收与已知边界.md)。约束、原始或逐轮输出、运行方法和校验清单见[实验证据索引](../perf-evidence/README.md)。历史报告引用的部分完整归档存放在本机 `data/`，对应工具有一部分也只存在于本机。

从当前 `main` 单分支干净克隆时，空 Outbox 诊断引用的 `e9f1e4f` 和小作者直接对照引用的 `71f9713` 不随该分支取得。重新运行需要能访问对应历史提交的仓库，保留的结果和校验清单可直接查阅。 [空 Outbox 复现说明](../perf-evidence/hybrid-push-diagnostic/README.md) · [小作者对照复现说明](../perf-evidence/small-v-direct/README.md)
