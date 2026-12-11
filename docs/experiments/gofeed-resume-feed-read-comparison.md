# GoFeed V2 Pure Pull 与 Hybrid Feed HTTP 对照

基准为 `e894c9e99094c0c1dce629b2c47472ea5505ec01`。本实验测量同一 V2 读实现的候选读取、Redis 出站、分配、SQL 和 HTTP 尾延迟。既有 V2 规模实验在服务层串行读取，本轮补 100 个关注作者的并发 HTTP 证据。历史 Fanout 和回源保护实验独立保留。 [V2 规模数据](gofeed-v2.md#following-读路径) · [Feed 读取验收](reports/GoFeed_Feed读取改造与验收.md)

## 设计与口径

- 共 100 个关注作者，每个 100 条视频，95 个普通作者、5 个 Pull 作者。三个测试用户共享关注图谱。每页 20 条，循环读取同一快照的三页。两臂使用相同数据、时间戳、Redis 索引、用户、游标和访问顺序。
- 两臂走 `FeedService.EnableFollowingV2` 开启的正式 Following 实现，包括 Redis Pipeline、多源归并、按需补读、实体缓存和带预算的 MySQL 回源。测试写入已有的 ActiveKey 来选择分支。Pure Pull 让请求游标早于活跃起点，直接读取关注作者时间线。Hybrid 使用合法暖 Inbox 和 PullRequired 集合，从 Inbox 加 Pull 作者时间线开始，在候选无法确认时继续走生产回退。
- 两臂共享真实 TCP HTTP 入口和 JWT 鉴权。每个变体测 50 / 100 VU，各三轮。每轮 30 秒闭环负载，等待窗口内启动的请求完成。组别按轮次交替。每轮清理实体 L1 和 Redis 实体缓存，使用同一组页面预热。
- 初始数据源从 Redis Lex Pipeline 的初始命令数实测，后续 Lazy Refill 另计。命令数覆盖追加读，候选数计入 Redis 已返回的元素并剔除就绪或裁剪元数据。出站字节取隔离 Redis 进程 `total_net_output_bytes` 增量，含认证与其他命令。按每次已发 HTTP 请求归一。
- 通过 GORM 统计总 SQL，并单独计数完整 Feed 页面回源和视频实体回源。总数还包含 `BatchGetLiked`。Go 分配为同一个 Go 进程内前后 `runtime.MemStats` 差额除以请求数，覆盖服务端和驱动端的 HTTP/Oracle 分配。
- 正常性能轮内逐请求校验所有 200 响应的 ID 顺序、重复、双字段游标和 has_more。独立原生 MySQL 查询按 `create_time DESC, id DESC` 生成参考序列，设置同毫秒跨页边界。任何 Oracle 不符的性能轮均排除。HTTP P50/P95/P99 按成功且通过 Oracle 的实际响应样本计算。
- 窗口外检查末页、Lazy Refill、裁剪 Inbox、丢失作者索引和悬空候选。无元数据提示的活跃成员丢失另作负控，检验读链路能否识别投影缺口。

## 执行环境

本机 Intel Core i9-14900HX，WSL2，Go 1.24.5，`GOMAXPROCS=8`。Docker VM 8 vCPU、约 11.7 GiB RAM。MySQL 8.0.46、16/8 连接池、持久性配置保持默认提交刷盘。Redis 7.4.11，AOF `everysec`，`noeviction`。这里只运行读链路所需的 MySQL 和 Redis。

## 正式结果

三轮中位数如下，括号内为最小–最大。各轮完整 P50/P95/P99、Redis 和 SQL 绝对计数以及百分比见归档。

| VU | 方案 | 成功 RPS | HTTP P99，ms | 初始源/请求 | Lex 读取/请求 | Pipeline/请求 | 候选/请求 | Redis 出站 B/请求 | Go B/请求 | Go allocs/请求 | SQL/请求 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 | Pure Pull | 2,256.04（2,211.99–2,359.40） | 39.795（33.920–40.336） | 100 | 100 | 1.0 | 300 | 14,783 | 173,476 | 2,100 | 1.000 |
| 50 | Hybrid | 3,120.41（3,074.81–3,253.05） | 27.897（25.841–32.944） | 6 | 12 | 2.0 | 130 | 7,957 | 109,867 | 1,226 | 1.000 |
| 100 | Pure Pull | 2,514.63（2,513.58–2,560.71） | 60.570（60.209–61.821） | 100 | 100 | 1.0 | 300 | 14,784 | 173,005 | 2,099 | 1.000 |
| 100 | Hybrid | 3,709.64（3,605.31–3,713.75） | 43.832（41.443–46.963） | 6 | 12 | 2.0 | 130 | 7,958 | 109,511 | 1,226 | 1.000 |

- **候选和网络。** Hybrid 实际初始读 6 个源，Lazy Refill 再读一轮，实测 12 条 Lex 命令/请求。Pure Pull 一次发出 100 条，候选较分散，本实验未观察到追加 Lex 批次。100 VU 时候选从 300 降至 130，下降 **56.7%**，Redis 出站下降 **46.2%**。Hybrid 多了一次 Pipeline，仍减少实际读取和传输。
- **HTTP 和分配。** 50 VU 成功吞吐增加 **38.3%**，P99 下降 **29.9%**。100 VU 成功吞吐增加 **47.5%**，P99 下降 **27.6%**，Go 分配字节下降 **36.7%**，分配次数下降 **41.6%**。这些变化限定于 95 Push / 5 Pull、预热前三页的负载。
- **SQL 和稳定性。** 12 轮共取得 **1,047,695** 个 HTTP 200，全部逐页通过 Oracle，HTTP 503、传输错误、完整页回源和视频实体回源均为零。两组每请求均执行一条点赞状态查询，因此这次暖负载没有观察到 SQL 减少。可将候选数、出站、P99 和分配列入简历指标。

## 故障对账与范围

Pure Pull 和 Hybrid 的末页均返回正确的 `has_more=false`。裁剪 Inbox 和悬空候选按独立 Oracle 返回正确页面，缺失作者时间线触发一次完整页 MySQL 回源并恢复正确页面。普通 Hybrid 读的第二批 Lex 调用同时提供 Lazy Refill 的运行证据。

短轮和正式运行的故障注入均复现了同一个边界。删除 Inbox 中一条应排首位的有效成员并保留索引元数据后，Hybrid 返回 HTTP 200 满页但漏掉这条视频。V2 会依据索引就绪状态和裁剪边界决定回退。该缺口未改变元数据，候选仍可凑满，现有路径因而接受该页。故障样本在计时前单独记录，恢复完整索引后才开始轮次统计。若要宣称索引静默损坏时仍能完整分页，则需针对该缺口修复并复验。 [生产分支验收条件](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/following_v2.go#L46)

两臂复用同一 V2 实现。Hybrid 额外查询 PullRequired，Pure Pull 将游标置于活跃边界前并绕过该分支，所以结果涵盖完整路径切换。新结果回答固定 100 作者的暖读成本，写侧成本继续参考单视频覆盖 12,000 粉丝时 Redis 写命令 **24,000 → 2** 的独立历史证据。 [混合分发历史数据](reports/GoFeed_关注流混合分发设计与验收.md#3-结果与证据)

[逐轮 CSV](../perf-evidence/resume-experiments/feed/full-20261209T084736Z-186292/rounds.csv) · [三轮汇总](../perf-evidence/resume-experiments/feed/full-20261209T084736Z-186292/summary.csv) · [变化百分比](../perf-evidence/resume-experiments/feed/full-20261209T084736Z-186292/comparison.csv) · [Oracle 快照](../perf-evidence/resume-experiments/feed/full-20261209T084736Z-186292/oracle-pages.json) · [环境与配置](../perf-evidence/resume-experiments/feed/full-20261209T084736Z-186292/environment.txt) · [原始日志](../perf-evidence/resume-experiments/feed/full-20261209T084736Z-186292/run.log)

## 复现

```bash
bash docs/perf-evidence/resume-experiments/feed/run.sh smoke
bash docs/perf-evidence/resume-experiments/feed/run.sh full
```

原始归档、汇总代码和独立核算命令见 [实验数据索引](../perf-evidence/resume-experiments/README.md)。[Go 实验入口](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/read_comparison_test.go)
