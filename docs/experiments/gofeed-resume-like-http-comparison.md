# GoFeed 同步直写与 Kafka 点赞 HTTP 对照

基准为 `e894c9e99094c0c1dce629b2c47472ea5505ec01`。本实验补充同一生产事务在逐请求同步提交与 Kafka K2 批量提交下的容量差异。K0/K1/K2、SQL 改写、历史容量筛查和故障重放沿用既有证据。 [点赞调度与事务对照](gofeed-v2-like-throughput.md) · [既有 Kafka 容量实验](gofeed-v2-like-http-capacity.md)

## 设计与口径

- 同步臂在测试路由复用生产 LikeHandler、JWT、Redis 限流和 `ApplyKafkaLikes`。每个请求一笔事务，提交后按生产规则删除视频详情和实体缓存键，再响应 202。
- Kafka 臂使用生产路由、Producer 和 `worker.RunKafkaLikes`。四个独立 Consumer 共用 `like-applier-v2`，按 video_id 分区。每分区批量执行同一事务，事务成功后失效缓存并提交 Offset。HTTP 202 对应 Broker 确认。
- 两臂使用相同 JWT 会话、256 个视频、确定性 RequestID 和带状态切换的命令输入。每个账号的请求保持顺序。两臂共享 16/8 的 MySQL 连接池设置、相同 API 鉴权和每账号每分钟 30 次限流。每轮清理实验关系、幂等表、视频计数和限流计数，预热后重置业务表。Kafka 从完全排空的位点开始。
- 矩阵为 Hot-skew 400 / 1,200 / 2,000、Mixed 1,200、Hot 1,200 命令/秒，各三对，共 30 个试验臂。Mixed 均匀分布于 256 个视频，Hot 全部指向一个视频，Hot-skew 以约 80% 概率集中到三个热点，一组 Like/Unlike 序列沿用同一视频。
- 两臂共用 30 秒计划到达窗口和 384 个在途请求上限，每 10 ms 按目标速率调度。到窗末还在客户端等待的命令记为未发出。发出数、窗口内 202、窗末 MySQL 已提交幂等记录数与最终落库数分别记录。同步臂饱和后，两臂实际发出总数会不同，报告比较相同到达目标和受控并发下的实际处理能力。
- HTTP 延迟仅统计 202，用实际请求的 nearest-rank 分位数，再汇总三轮分位数的中位数。它包含客户端发起 HTTP 后的等待，同步组还包含事务与缓存失效。请求发出前的排队由原始 `scheduled_ns` 和 `dispatch_ns` 记录。两臂 HTTP P99 描述各自协议的响应阶段。
- 窗口 Applied RPS 以独立 MySQL 连接在第 30 秒附近读取已提交幂等表数，除以实际快照时间。完整 Applied RPS 用最终独立查询落库量除以窗口和排空结束中的较晚时间。Kafka Lag 约每 500 ms 采样，排空采用组提交位点与分区尾端一致的时刻，每约 40 ms 轮询。同步臂排空按窗末到最后响应计算。
- SQL 调用数含驱动探针记录的 Begin、事务查询与执行、Commit。MySQL 错误数来自本次隔离 schema 在 Performance Schema 中的语句错误增量，百分比按记录的 SQL 调用数归一。InnoDB 行锁次数和累计时间取同库轮前轮后全局计数增量。

## 执行环境

本机 Intel Core i9-14900HX，WSL2，Go 1.24.5，`GOMAXPROCS=8`。Docker VM 8 vCPU、约 11.7 GiB RAM。MySQL 8.0.46，`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`、binlog 开启。Redis 7.4.11，AOF `everysec`，`noeviction`。Kafka 4.3.1 单 Broker，点赞 topic 四分区、复制因子 1。

## 正确性

对每轮受理的 RequestID 查验幂等记录，比较关系表每对视频和账号的最终状态，并用 SQL 重新聚合核对每个视频的 `likes_count`。Kafka 检查每分区消费位点完全追平，并核对四分区新记录总量。Like → Unlike → Like 单独验证。故障重启与批次重放参考现有 K2 集成验收。 [V2 故障与正确性验证](gofeed-v2.md#故障与正确性验证)

## 正式结果

表内速率为三轮各自窗末 MySQL 记录快照的中位数，括号为最小–最大。HTTP P99 和 SQL 调用量为各轮统计量的中位数。完整 Applied RPS、P50/P95、窗口内受理、尾端 Lag、HTTP 及 MySQL 错误等见 CSV。

| 目标到达（条/秒） | 窗口落库（同步 → Kafka，条/秒） | 成功 HTTP P99（同步 → Kafka，ms） | SQL 调用/命令（同步 → Kafka） | Kafka 峰值 Lag 中位（最大） | Kafka 排空秒数中位（最大） |
| --- | ---: | ---: | ---: | ---: | ---: |
| Hot-skew 400 | 156.1（155.9–160.4） → 399.3（399.2–399.3） | 10,192.7 → 5.186 | 7.756 → 1.519 | 45（56） | 0.086（0.087） |
| Hot-skew 1,200 | 151.1（141.3–154.6） → 1,198.0（1,196.8–1,198.0） | 10,449.3 → 6.242 | 7.749 → 0.508 | 127（151） | 0.089（0.089） |
| Hot-skew 2,000 | 150.6（147.0–151.1） → 1,995.1（1,987.0–1,996.5） | 10,401.5 → 6.609 | 7.749 → 0.304 | 380（669） | 0.091（0.172） |
| Mixed 1,200 | 455.8（444.0–471.6） → 1,197.5（1,197.5–1,198.4） | 3,622.8 → 6.684 | 7.759 → 0.520 | 131（573） | 0.088（0.088） |
| Hot 1,200 | 53.4（52.8–55.0） → 1,198.0（1,197.9–1,198.7） | 26,585.5 → 6.192 | 8.000 → 0.164 | 188（348） | 0.047（0.088） |

30 臂全部通过最终对账，合计验证 632,761 条已受理命令。15 个 Kafka 臂最终 Lag 均为零。Hot 1,200 的第二个 Kafka 臂出现 32 个 Redis 会话验证 503，占该轮 0.089%，其余 35,968 条已受理命令全部应用。其他轮次未记录 HTTP 错误。实验 schema 的 MySQL 语句错误增量均为零。

- **Hot-skew 2,000。** Kafka 三轮各受理和落库 60,000 条，完整 Applied RPS 为 1,988.6–1,994.1 条/秒。窗口落库中位为 1,995.1 条/秒，峰值 Lag 最高 669，最慢约 0.172 秒排空。每条命令 SQL 调用从 7.749 降到 0.304，减少 **96.1%**。这是适合写入简历的稳定三轮证据。
- **数据库竞争。** 同步 Hot 1,200 三轮行锁等待次数中位为 1,986，累计等待中位约 550 秒。累计等待时间横跨多个并发事务。Kafka 单热点全部走同一分区，三轮 MySQL 行锁等待增量均为零。Mixed 同步的锁等待次数中位为 569，窗口落库中位约 456 条/秒。热点同步吞吐与明显增加的行锁等待共同出现。Kafka 的分区内串行批次和 CASE 计数更新共同减少竞争与 SQL 调用。
- **解释边界。** 同步组最慢一轮 P99 约 27.3 秒，包含事务与连接排队。Kafka 的毫秒级 P99 计到 Broker 确认。简历可用真实落库和 SQL 指标，HTTP 响应适合作为带协议说明的补充。同步组在相同到达请求序列下先耗尽在途上限，实际发出量低于计划量，例如 Hot-skew 2,000 同步三轮各发出 4,794–4,915 条。容量结论限定于本机、单 Broker、给定窗口、负载与并发上限。

[逐轮 CSV](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/rounds.csv) · [三轮汇总](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/summary.csv) · [变化百分比](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/comparison.csv) · [Lag 采样](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/lag-samples.csv) · [环境与配置](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/environment.txt) · [原始日志与对账](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/run.log)

暂停前的超时样本和恢复过程的短轮保留在证据目录。正式 Go 执行正常结束，过程中更新的外层归档脚本在收尾遇到 EOF。随后用完整正式日志重新运行收集器，并从压缩的原始请求重新核算分位数和验收计数。 [原始请求与复核目录](../perf-evidence/resume-experiments/like/full-20261209T082854Z-181953/)

## 复现

```bash
bash docs/perf-evidence/resume-experiments/like/run.sh smoke
bash docs/perf-evidence/resume-experiments/like/run.sh full
```

原始归档、汇总代码和独立核算命令见 [实验数据索引](../perf-evidence/resume-experiments/README.md)。[Go 实验入口](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/video/like_http_comparison_test.go)
