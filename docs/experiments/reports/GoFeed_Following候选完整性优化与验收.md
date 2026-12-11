# Following 候选完整性优化与验收

[返回实验报告索引](../README.md) · [实验证据索引](../../perf-evidence/README.md)

| 项目 | 记录 |
| --- | --- |
| 日期 | 2026-12-02 |
| 代码版本 | 本地 `e375de91fd5822a4110b1ed6e8674ac24643ef05` 及隔离副本中的修复、对照和优化补丁 |
| 范围 | Redis 候选满页缺项、MySQL 核验执行计划、并发数据可见性 |
| 类型与结论 | 采用单条有界范围查询完成方案 B 的两项核验。暖缓存 SQL 从 4 条降至 3 条，配对样本 MySQL CPU 时间每请求下降约 7%。 |

## 1. 环境与输入

WSL2 本机独立实例，MySQL 8.0.46、Redis 6.0.16、Go 1.24.5。沿用规模测试夹具，30,000 条视频、每位作者 3 条，测量用户关注 500 位作者。混合 Redis Inbox 和 Author Outbox。正式测量用 10 个闭环并发请求重复访问暖缓存首屏，每页 10 条，每轮约 8 秒。每轮先以独立 MySQL 排序校验前三页，计时阶段逐次校验 ID、顺序、游标和 `has_more`。

使用进程内 HTTP handler、Prepared Statement、MySQL 16/8 连接池和 50 ms Redis 子期限。P95/P99 是应用端请求延迟。SQL 次数来自实际执行 SQL 的日志，MySQL CPU 时间来自隔离实例进程计数差值，按请求归一。优化轮次与上轮历史数据按各自的配对比较。 [夹具与断言](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/following_scale_evidence_linux_test.go) · [逐轮 CSV](../../perf-evidence/following-coverage/measured/rounds.csv) · [原始统计输出](../../perf-evidence/following-coverage/measured/rounds.log)

## 2. 问题与对照方案

原实现核验 Redis 提供的每条候选，满 `limit+1` 后直接使用。原始严格断言中，MySQL 顺序为 `[80113, 80112, 80111, 80110]`，Redis 缺少 `80113`，分页游标跨过了它。 [修复前严格断言](../../perf-evidence/measured/full-index-coverage.txt)

| 方案 | 满批候选时的 MySQL 读法 | 实测取舍 |
| --- | --- | --- |
| A | 按复合键排序，用 `LIMIT 1 OFFSET limit` 取真实预读位，再比较完整排序键 | SQL 短。刷新统计后仍读取 1,500 条视频进行 Top-N 排序。夹具导入后、手动刷新统计前曾扫描 30,000 条视频并作约 28,511 次关注关系查找。 |
| 原 B | 批量核验候选 ID 和时间，然后查当前页内预读位之前是否存在候选集合以外的视频 | 首屏用作者时间覆盖索引，带游标的窄页用时间索引。暖缓存总计 4 条 SQL。 |
| B 的标量 `EXISTS` 原型 | 在批量核验的投影中带上一次完整性探测 | 暖缓存为 3 条 SQL。计划仍有候选点查和作者范围扫描，CPU 时间没有稳定下降。 |
| 最终 B | 读当前排他游标之下且不早于 Redis 预读位的区间，包含预读位，只取 `id, create_time`，最多 `limit+2` 行 | 同一结果集验证候选 ID、时间与缺项。不需要在 SQL 中排序，也省去单独的候选点查。候选不足时沿用批量 `IN` 核验和已有整页回源。 |

最终 B 若读到 `limit+2` 行，说明区间内有额外记录。行数未超过 `limit+1` 时，只有全体候选 ID 与时间均匹配才继续使用 Redis 结果，否则执行整页回源。MySQL 实测为 `DATETIME(3)`，与 Redis 毫秒时间戳精度一致，同毫秒按 ID 区分。 [实现](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/following.go#L53) · [查询](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/feed/repo.go#L66)

## 3. 结果与证据

A/B 在刷新统计后各两轮，A 的 P95 为 13.28–13.70 ms，B 为 13.35–13.59 ms。手动刷新统计前的单次对照为 81.52／13.07 ms。A 加用 B 的首屏提示可稳定走作者索引，仍需排序。确定保留 B 后，再用相同负载按最终 B、原 B、原 B、最终 B 顺序各测两轮。 [逐轮数据](../../perf-evidence/following-coverage/measured/rounds.csv) · [执行计划](../../perf-evidence/following-coverage/measured/explain-analyze.txt)

| 最终配对指标 | 原 B | 最终 B |
| --- | ---: | ---: |
| 首屏 P95 ms | 12.24–12.82 | 12.32–12.35 |
| 首屏 P99 ms | 14.24–15.18 | 14.22–14.34 |
| 成功请求/s | 1,084–1,126 | 1,122–1,150 |
| MySQL CPU 时间 ms/请求 | 1.662–1.704 | 1.563–1.569 |
| SQL/请求 | 4 | 3 |
| 核验 SQL 首屏 `Rows examined` | 2,022 | 2,000 |
| HTTP 错误／整页回源／分页断言错 | 0／0／0 | 0／0／0 |

首屏主要开销是扫描 500 条关注关系和 1,500 条视频索引记录。节省的 22 行来自 11 个候选各一次视频和关系点查。最终 B 的带游标样本继续使用时间索引范围扫描。行构造器在同一窄页样本使执行计划退化到作者优先，约从 0.035 ms 增至 0.99 ms。时间优先覆盖索引在密集首屏有收益，稀疏首屏却需检查约 2.85 万行。已有 `socials(follower_id, vlogger_id)`；实验覆盖索引仅建在隔离库，最终版沿用现有生产索引。 [索引和范围对照](../../perf-evidence/following-coverage/measured/explain-analyze.txt)

## 4. 正确性与复查

原严格回归、连续翻页、最新／中间／预读位缺项、同毫秒排序、`has_more`、`next_cursor` 和全量测试均通过。双连接实验在读语句进行中提交删除与插入，该语句读到提交前的记录，下一条语句读到提交后的记录。保证范围为单条核验语句。A 的并发样本中，删除一个中间候选并插入一条更近的视频后，第 `limit+1` 条仍相同，因此可能漏掉新视频。 [测试及并发实验输出](../../perf-evidence/following-coverage/measured/verification.txt)

在隔离实例预建空的 `gofeed_read_test` 库，设置含 `parseTime=true` 的 `FEED_READ_TEST_DSN` 和 `C_TEST_REDIS_ADDR`。从 `backend/` 运行。

```bash
GOFEED_CHECK_INDEX_COVERAGE=1 go test -count=1 -v ./internal/feed -run '^TestFollowing(FullIndexPageCoverageMySQL|CoverageAcrossPagesMySQL|CandidateWindowSnapshotMySQL|HybridMySQL)$'
GOFEED_FOLLOWING_SCALE=1 go test -count=1 -v ./internal/feed -run '^TestFollowingScaleEvidence$/^500$/^10$'
```

专项对照的临时构建在原测试上补采 SQL 计时和进程 CPU，并在各变体间复用同一份数据库夹具。归档保存了对应原始输出。复查变体时，可在隔离副本中用 `git apply --unidiff-zero -R` 反向应用优化补丁得到原 B，再从原 B 用 `git apply --unidiff-zero` 应用 A 的实验补丁。两轮本机数据支持封版，也保留了首屏仍随关注作者及其历史视频规模增长的限制。 [原 B 至最终 B 补丁](../../perf-evidence/following-coverage/b-vs-window.patch) · [原 B 至 A 补丁](../../perf-evidence/following-coverage/a-vs-b.patch)
