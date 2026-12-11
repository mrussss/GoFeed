# 实验总验收与已知边界

| 项目 | 记录 |
| --- | --- |
| 日期 | 2026-11-22（报告归档） |
| 代码版本 | `33e3cfa`，后端与 `689490b` 一致 |
| 范围 | 三项改造证据、混合策略成本、关注规模与正确性复现 |
| 类型与结论 | 分发写放大和点赞热点降本有直接证据，归档实验复现了原关注流的满页漏项。 |

本次基准为 `main` 的 `33e3cfa8a40e9415f24efd28f052964b1be7fd93`，GitHub `refs/heads/main` 返回同一 SHA。基准的后端与 `689490bbfbf7360690aefb22c2243c372fbcc3eb` 一致。本次新增实验测试、证据和忽略规则，保留人工审核。

**可以开始简历定稿。** 混合分发的写放大与可靠点赞的热点降本可冻结。读侧的缓存、超时和回源治理已有面试证据，Following 满页漏项已在后续专项通过回归。 [Following 候选完整性优化与验收](GoFeed_Following候选完整性优化与验收.md)

## 1. 环境与输入

### A. 既有实验与公开证据

| 亮点 | 技术主张 | 对应源码 | 已有实验 | 能否用于简历 | 缺失证据 |
| --- | --- | --- | --- | --- | --- |
| 混合分发 | 低粉作者写粉丝 Inbox，高粉作者只写 Author Outbox。首次 10,000 分流，Push 达 11,000 转 Pull，Pull 降至 9,000 转 Push。发布事务固化策略，重投沿用快照。 | [配置](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/config/loadconfig.go#L29)、[作者锁与状态机](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/video/author_feed.go#L29)、[发布事务](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/video/video_service.go#L41)、[Relay](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/worker/outboxworker.go#L36)、[分发与隔离](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/worker/following_fanout.go) | 公开 CSV 记录 14 次单事件成本测量，集成用例覆盖重投及隔离。本次补两类混合负载。 | 可以量化写放大和候选索引内存。 | 阈值最优性、并发发布和真实图谱未验证。Following 历史覆盖缺口见 C。 |
| 可靠点赞 | 202 持久受理、服务端 Revision、单 Relay 逐条 Confirm 并批量标记、按视频四分区、应用真实状态变化、提交后失效缓存并 ACK。 | [受理与批量事务](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/video/like_repo.go#L90)、[路由](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/middleware/rabbitmq/commandMQ.go#L40)、[Relay](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/worker/commandrelay.go#L39)、[Worker](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/worker/likebatchworker.go#L37) | [36 轮 S0–S3](../../perf-evidence/historical/like-worker-rounds.csv)、[正式版三场景各一轮](../../perf-evidence/historical/like-s3-acceptance.json)、[A2-1 单次配对](../../perf-evidence/historical/like-a2.json)、故障与重投用例。 | 可以量化隔离 Worker 的 SQL/ACK 和事务 P95，以及 50 HTTP RPS 下 Relay 标记成本。 | 单分区饱和点、HTTP 最大容量和 HTTP 尾延迟改善尚未建立。 |
| Feed 读取与治理 | 多路归并、复合游标、批量组装、L1/Redis/MySQL、Singleflight。API 16/8 连接池及回源查询预算。 | [Following](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/feed/following.go#L11)、[游标和查询](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/feed/repo.go)、[缓存](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/feed/service.go#L36)、[预算](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/internal/feed/read_budget.go)、[连接池](https://github.com/mrussss/GoFeed/blob/33e3cfa8a40e9415f24efd28f052964b1be7fd93/backend/cmd/main.go#L29) | [模块 4](GoFeed_模块4_MySQL连接池与Feed预算专项实验.md)、[模块 6](GoFeed_Feed读取改造与验收.md)、历史最终后端专项、本次 6 轮及 SQL 分页基准。 | 可以描述连接周转、容量边界和故障治理。 | 修复前满页缓存可漏掉更靠前的视频。后续专项通过分页回归，并测量了核验 SQL 开销。 |

#### 正式实现、历史构建与候选

- Phase B 文档中的旧 Following 读路径属于当时版本。当前读取 Inbox 及所有已关注作者的 Outbox，保留当前为 Push 的作者在曾经 Pull 时的旧视频。历史单事件探针直接强制事件策略。本次纯策略只通过测试夹具修改阈值，Hybrid 用正式 9,000 / 10,000 / 11,000。
- 点赞正式采用 S3 按视频分区与批量 SQL、A2-1 批量发布标记，保留双 Key 缓存。统一 Key 和静态/计数拆分是候选。800 commands/s 为隔离 Worker 输入，A1 分配 Revision 后由实验发布器投递 RabbitMQ，绕过 HTTP 及正式单 Relay 的吞吐瓶颈。
- 正式 API 池为 16 Open / 8 Idle，Worker 有独立池。回源和重建 SQL 的 Semaphore 每进程 8 执行 / 8 等待，入场最多 20 ms，查询期限 250 ms。关注关系、存在性核验和点赞状态等常态 SQL 走共享池。100 ms Pipeline 与直接 MySQL 是临时对照变体。
- 模块 6 对照为 `c628b0f` 与 `25ea6b5`，新版仍用全量 Feed SQL 预算。1,000 账号、10,000 视频、20,000 关注、100,000 点赞，10 VU、20 秒，各三轮。暖 Latest 有效 RPS 中位数 5,103.37 → 7,029.61。50 作者暖 Following 为 1,935.17 → 926.45。该版本与当前生产配置的历史关系已确定，这些结果不作为最终后端性能提升数字。故障停启执行业务过程已有历史 k6 记录。

#### GitHub 引用检查

对 GitHub 已确认的 SHA 检查 Git 树，解析了五份重点报告与 A2/S3 报告的相对链接。Phase B 的 [成本 CSV](../../../test/following-hybrid-cost.csv)、报告间引用及已跟踪源码在 GitHub 存在。点赞实验的 `data/perf/` 引用、模块 4 的 CSV、补丁和脚本、S3 的 metrics 和 EXPLAIN 都位于本机，GitHub 树未跟踪对应路径。报告代码块中的 `tools/bench/` 也只在本地。模块 6 用文字说明本地路径，逐轮数据确实存在。基线 ZIP 主要包含原项目基线数据和生成器。逐项材料、校验值与运行方法见[证据目录](../../perf-evidence/README.md)。

## 2. 方法与步骤

分发读写成本采用隔离环境和固定图谱，对每组保留预检、正式轮次及纳入条件。读取规模测试采用进程内 Handler，并对 SQL 排序、响应游标与非成功请求分别核对。两项实验的完整方法随对应结果记录。

## 3. 结果与证据

### B. Hybrid 综合读写成本

#### 执行方式与轮次

在独立 MySQL、Redis、RabbitMQ 上执行，作者粉丝分别为 1,000 和 12,000，低粉作者的粉丝是后者的子集。种子 `20261116` 固定图谱、发布和读取序列。两位作者发布量相同，读取样本在共同关注者与全体粉丝中各抽取一半。三组用同样的视频 ID、时间戳、清理、预热和断言。每轮先发 6 条视频、读两次过门禁，再正式执行 8 发布/96 读取或 48 发布/12 读取。发布走真实 MySQL 事务、正式 Relay 和真实 MQ Fanout，测试每次立即触发 Relay，等候选写完后再执行下一条操作。读取走正式 Service。该串行负载旨在隔离读写成本，同时避免把积压波动归因于策略。

发布事务 P50 到 Publish 返回为止。异步时间从事务返回至最后一批 Redis 候选写完，包含 Relay/MQ/Fanout，结束点早于最终 ACK 及部分 Push 的尾页查询。可见时间是事务返回到共同粉丝的首屏首次观察到新视频，包含实际读探测。读 P95 为进程内 Service 用时，成功读取速率的分母是各次 Service 调用时长之和。没有测发布或读取的网络 HTTP 延迟，也没有测 MQ 积压 P99。逐轮 CSV 另保留包括发布、断言和探测的操作序列速率。读 SQL 仅取测量调用的 GORM Trace，排除独立校验查询。

**次数偏差。** 读多 Pure Push 尝试 4 次。第一次预热时全局时间线写入污染完成计数，未进入计时。第二次完成正式序列后，索引审计误把全局时间线当成异常候选键。后两次通过。按执行前采用的口径将预热门禁失败也计入上限，整套续跑使这一格超出三次上限一次。保留两条有效测量，但下表对该格只使用第 3 次尝试，第 4 次不参与结论。其他五格各 2 次并通过。总计 **14 次尝试、13 次进入正式测量、12 次输出有效值、11 次纳入比较**。测量失败的第 2 次没有导出完整指标。 [尝试台账](../../perf-evidence/measured/hybrid-attempts.csv) · [有效逐轮数据](../../perf-evidence/measured/hybrid-rounds.csv)

#### 实测结果

延迟及速率取各格轮次中位数，P95 括号为轮间最小–最大。候选写命令为成功执行的 `ZADD` 加 `ZREMRANGEBYRANK`，内存为候选键 `MEMORY USAGE` 之和，包括预热留下的 6 条视频。

| 负载 | 策略 | 纳入轮数 | Redis 写命令 | 索引字节 | 发布事务 P50 ms | 提交至 Redis 完成 P50 ms | 提交至观察可见 P50 ms | 读取 P95 ms | 成功读/读取秒 | 读 SQL/请求 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 读多 | Pure Push | 1 | 104,000 | 5,600,000 | 18.13 | 10.20 | 31.41 | 3.79 | 366.99 | 3.63 |
| 读多 | Pure Pull | 2 | 16 | 912 | 18.33 | 2.51 | 27.92 | 3.59（2.95–4.23） | 381.90 | 3.63 |
| 读多 | Hybrid | 2 | 8,008 | 440,456 | 17.84 | 2.57 | 28.44 | 3.56（3.30–3.81） | 375.87 | 3.63 |
| 写多 | Pure Push | 2 | 624,000 | 18,080,000 | 19.43 | 17.41 | 42.20 | 5.17（4.48–5.86） | 369.88 | 3.17 |
| 写多 | Pure Pull | 2 | 96 | 2,832 | 18.26 | 2.33 | 27.69 | 3.58（3.31–3.84） | 383.90 | 3.17 |
| 写多 | Hybrid | 2 | 48,048 | 1,401,416 | 18.05 | 3.37 | 25.66 | 3.59（2.53–4.66） | 438.77 | 3.17 |

每次读取比较独立 SQL 排序的 ID、游标和 `has_more`。每次发布抽查一名共同粉丝的首位可见性，轮末逐键检查 Redis 索引成员和实际键数量。有效轮均通过。

Hybrid 在两种负载都比 Pure Push 少 **92.3%** 候选写命令。写多场景中既保留了普通作者 Inbox，也把候选键内存从 18,080,000 B 降到 1,401,416 B，提交后写完明显更快。相对 Pure Pull，Hybrid 的写入约多 500 倍，候选索引也更大。两者读 P95 的轮间范围重叠，成功读速率的排名随负载变化。该固定图谱的每个读者只关注一至两位作者，而且正式读取为保证切换历史仍检查所有已关注作者的 Outbox。

当前证据证明了 **用远低于 Pure Push 的成本保留普通作者的 Inbox**。若目标只看写命令与内存，本次结果支持 Pure Pull。在所测业务分布下，没有充分证据认定 Hybrid 整体优于 Pure Pull。三条阈值是可解释的工程配置，实验未搜索最优阈值。

### C. 大关注规模与分页边界

**后续验收（2026-12-02）。** 本节保留修复前的规模数据和失败复现。候选完整性检查现已通过严格回归，最终采用单条范围查询。A/B 取舍、MySQL 开销和并发可见性见专项报告。 [Following 候选完整性优化与验收](GoFeed_Following候选完整性优化与验收.md)

#### 最终后端实测

每格 1 轮，合计 6 轮，轮内约 8 秒。每位作者三条视频，混合 Inbox 和 Outbox，Inbox 裁到 1,000。正式 16/8 连接池、50 ms Redis 期限与回源 Semaphore，测试会话启用 Prepared Statement。通过原 Following HTTP handler 的进程内请求记录器，以固定读者 ID 模拟 1 或 10 VU，省去 JWT 和网络开销。每轮用独立 SQL 排序预检首三页，使用真实响应游标串联。计时轮重复首屏并验证每个 200 的 IDs、顺序、游标和 `has_more`。历史最终后端 5,000/10,000 作者、10 VU 已有各两轮 50 ms k6 实测，因此未追加本次轮次。 [本次逐轮 CSV](../../perf-evidence/measured/following-scale-rounds.csv)

| 作者 / VU | Pipeline 均值 ms | Pipeline 超时率 | 整页 SQL / 请求 | P95 / P99 ms | 成功请求/s | SQL/请求 | Go 进程 CPU | 采样峰值 RSS MiB | 分配 KiB/请求 | 请求 / 非 200 / 契约错 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 500 / 1 | 1.69 | 0% | 0% | 6.16 / 7.25 | 241.84 | 3.00 | 36.7% | 40.5 | 421.81 | 1,935 / 0 / 0 |
| 500 / 10 | 7.98 | 0% | 0% | 17.56 / 20.95 | 807.17 | 3.00 | 191.7% | 48.8 | 423.78 | 6,461 / 0 / 0 |
| 5,000 / 1 | 10.70 | 0% | 0% | 22.51 / 26.45 | 59.69 | 3.00 | 62.0% | 48.2 | 3,793.54 | 479 / 0 / 0 |
| 5,000 / 10 | 46.70 | 89.27% | 88.13% | 130.42 / 142.43 | 97.01 | 2.98 | 181.0% | 84.1 | 3,412.83 | 792 / 9 / 0 |
| 10,000 / 1 | 21.52 | 0% | 0% | 38.93 / 51.40 | 31.70 | 3.00 | 59.2% | 57.8 | 7,812.94 | 254 / 0 / 0 |
| 10,000 / 10 | 45.45 | 100% | 100% | 115.95 / 125.26 | 100.36 | 3.00 | 328.8% | 119.9 | 6,496.88 | 812 / 0 / 0 |

Pipeline 均值来自 go-redis 执行 Hook，覆盖写入及响应解码，命令构造在 Hook 前也占用超时预算。超时以 Pipeline 尝试做分母。整页 SQL 的分子为进入 GORM 的完整 Following 查询，分母为所有请求。5,000 / 10 VU 时 707 次超时、698 次实际整页查询、9 次非 200，当前采样未细分这 9 次的 HTTP 状态。P95/P99 计所有请求，吞吐只计通过契约校验的 200。CPU 的 100% 为一个逻辑核，RSS 每 100 ms 采样，分配取累计 Go 分配差，三者包含同进程夹具及测量开销。合计 10,733 次请求，9 次非 200，0 次 200 契约错误。每格单轮不适合判定两个大档的细小性能差异。

历史最终后端 50 ms 两轮中，5,000 / 10 VU 超时率 80.77%–93.21%，10,000 / 10 VU 为 99.17%–100.00%，与本次呈现同一量级。100 ms 缓解 5,000 档超时但此档 P95 未改善。10,000 档在 100 ms 仍几乎全部超时。另有历史 10,000 / 10 VU 各两轮直查对照。直接 MySQL 的成功吞吐中位 181.23/s 对 77.30/s，MySQL CPU 约 708% 对 275%，两对的 HTTP 503 均上升。可保留大关注数为容量边界，暂无证据要求立即更改索引架构。 [Pipeline 历史数据](../../perf-evidence/historical/following-50-vs-100ms.csv) · [直查历史数据](../../perf-evidence/historical/following-direct-mysql.csv)

#### 正确性与明确缺陷

| 验证项 | 实际证据 |
| --- | --- |
| Inbox/Outbox 混合与重复候选 | `TestFollowingHybridMySQL` 通过，包含同一视频从两个索引返回。本次 B 校验成员集合，C 校验六格首屏。 |
| 同毫秒连续分页 | 已有测试直接检查同毫秒视频分页。本次每格预检使用响应游标连续比较独立 SQL 首三页，核对顺序、游标和 `has_more`。 |
| 阈值切换后的旧视频 | 发布用例验证跨阈值时旧事件保留快照。读侧用例验证当前 Push 作者的旧 Pull Outbox 与新 Inbox 候选合并。 |
| 删除和取消关注 | 已有 Following 用例先缓存实体，再删除视频及取消关注，断言返回排除相应陈旧成员。另有详情与列表失效回归。 |
| 裁剪和未索引历史 | 范围裁剪及候选不足补齐已有用例。新增满页复现发现缓存足够时会错过较新的未索引候选。 |

**复现结果。** 同一作者的四条视频时间相同，独立 MySQL 排序为 `80113, 80112, 80111, 80110`。Redis 缺 `80113`，其余三个去重后正好等于 `limit+1`。真实 MySQL 加测试 Redis 的接口服务第一页返回 `80112, 80111`，第二页返回 `80110`。实现验证这三个候选后提前返回，较新的缺项位于下一游标之前，后续翻页也无法看到。新关注、延迟分发、切换或裁剪造成的索引缺项都可能形成相同形状，线上发生频率未测。 [严格复现测试](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/following_evidence_test.go) · [失败输出](../../perf-evidence/measured/full-index-coverage.txt)

**最小修复。** 缺乏可信覆盖证明时，在满页也检查 MySQL。可探测当前游标下、排在第 `limit+1` 个候选之前、且不属于已验证候选的关注视频。若存在，则走已有受预算保护的整页查询。也可先用完整 MySQL 复核保证正确，再调整读取开销。补充包括缺项恰好影响 `has_more` 的断言，修复后复跑该测试，并在 500 作者 / 10 VU 一格验证新增 SQL 和 P95。本次未改业务读路径。

## 4. 限制与复现

### D. 复现证据与交付

- 新增本报告、[证据目录](../../perf-evidence/README.md)、[Hybrid 成本测试](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/worker/following_cost_evidence_test.go)、[Following 规模测试](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/following_scale_evidence_linux_test.go)和[严格分页复现](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/following_evidence_test.go)。修改 [`.gitignore`](../../../.gitignore) 纳入报告和证据路径。证据目录包含 CSV 提取器、历史 k6 脚本、仪表补丁和故障注入脚本。历史 CSV 行来自本地原始数据或逐轮汇总，本次 CSV 直接来自测试输出。
- GitHub 原有公开原始数据包括 Phase B 成本 CSV，其一次性成本探针在已检查材料中未找到。完整 Worker 原始日志、k6 fixture、逐轮 SQL 快照、构建归档及含凭据配置仍在本地。阶段 B 第 2 次尝试的数值未导出，阶段 B 未采集生产轮询、HTTP 延迟与 MQ 积压数据。证据包只保存必要子集，目前也在工作区。未提交、推送或合并。
- 实验轮次为 B 14 次尝试（13 次进入正式测量，12 次有效，11 次按上限纳入），C 六格各 1 轮，亮点二延用历史材料、没有新增压测。严格分页断言执行 1 次并复现遗漏。
- 功能回归使用真实 MySQL、RabbitMQ 和隔离 Redis。最终一轮全量 Go 测试有 110 个测试或子测试通过，3 个新增 opt-in 测试按默认关闭，1 个既有子测试失败并使父测试失败。真实 NACK、Fanout 写入后断连、点赞重连及事务失败重投通过。`TestPublishFollowingMySQL/global_timeline` 先前通过，最终一轮已观察到目标 Redis 成员，但 Latest 首屏未包含该标题。该用例只等两条指定成员，未验证队列排空或 MySQL Top 10，无法据此判定排序缺陷。`go vet ./...` 通过。 [重点回归状态](../../perf-evidence/measured/regression-status.tsv)

### E. 冻结和简历定稿

| 亮点 | 工程与面试判断 | 冻结决定 |
| --- | --- | --- |
| 混合分发 | 写放大与策略震荡是真实矛盾。源码、状态机、实际 MQ 和候选写入指标足以讲清阈值、快照、隔离与业务成本，支持 10 分钟追问。 | **可以冻结，无须继续开发。** Following 的全量读正确性由亮点三单独验收。 |
| 可靠点赞 | 可深入解释 202、Revision、Confirm 后重投、同视频行竞争、批量 SQL、缓存失效与 ACK。历史配对、正式复测及故障证据支撑 10 分钟面试。 | **可以冻结，无须继续开发。** |
| Feed 读取与治理 | 可讲多路归并、游标、缓存击穿、回源隔离与共享池竞争，证据足够支撑 10 分钟追问。修复前的分页缺项直接影响结果完整性。 | 后续专项已完成正确性回归与开销验证。 |

#### 每项建议数字

1. **混合分发。** 12,000 粉丝作者的单视频异步分发，从全量 Push 到单作者 Outbox，Redis 写命令 **24,000 → 2**。历史 Push 三轮 88.839–99.063 ms，中位 91.619 ms；Pull 四轮 0.288–0.569 ms，中位 0.405 ms，含一轮历史补测。命令数比亚毫秒时延稳定。可选第二组为本次写多负载的 **624,000 → 48,048** 条候选写命令，两组各两轮。两者都限定于给定图谱和候选分发，无法外推到生产 HTTP 容量。
2. **可靠点赞。** 隔离单视频热点输入 **800 commands/s**，S0/S3 各三轮，显式 SQL/ACK 中位 **2.053 → 0.089**，事务 P95 中位 **93.36 → 28.73 ms**。SQL/ACK 范围为 2.0521–2.0562 对 0.0870–0.0888，事务 P95 范围为 86.14–103.52 对 28.43–29.01 ms。显式 SQL 不计事务边界。正式 S3 单轮 798.45 ACK/s 并对账 60,000 命令。可选 50 HTTP RPS、8 秒预热、30 秒 mixed 单配对中，Relay 标记 SQL **1,351 → 32**，活跃发布 31.08 → 84.21 条/s。活跃发布排除轮询空闲，优化轮 HTTP P99 升高，不能认为 HTTP 尾延迟改善。
3. **Feed 读取与治理。** 历史模块 4 的 Following 10 VU、暖首屏、20 秒连接池对照各三轮。在同一历史预算范围下，默认池改为 16/8，新建连接数中位 **10,030 → 13**，成功请求 P95 **18.41 → 11.70 ms**。支持连接周转的局部决策，简历应明确实验范围。大关注规模的单轮数字可用作面试边界，避免用旧模块 6 数据概括最终代码性能。

简历可以定稿，三条分别聚焦写放大、热点 SQL 开销、故障和数据库保护。Following 满页漏项的修复和验证收录在后续专项。 [Following 候选完整性优化与验收](GoFeed_Following候选完整性优化与验收.md)
