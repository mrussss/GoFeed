# GoFeed V2 点赞事务与 Kafka 调度对照

基线提交为 `36998f0`。所有 Kafka 组固定 `video_id` 的 FNV-1a 分区规则与 4 个分区，独立 Topic 隔离每次实验。SQL 原实现继续作为服务默认。实验通过同一个事务实现切换计数更新方式。 [上一轮分区对照](gofeed-v2-partition-fanout.md)

## MySQL 直连

不经过 Kafka 和 Redis。直接调用 `ApplyKafkaLikes`，对照 50、100、200 条每批和 1、2、4、8 个并发事务。单热点组所有命令指向同一视频。多视频组使用 256 个视频，各并发执行链写不同的目标集合。每项测两轮各 2 秒，另对代表性配置补 12 秒持续输入。每个试验结束后都校验幂等记录、关系状态和视频计数。

| 每批条数 | 单热点 1 并发 | 单热点 2 并发 | 单热点 4 并发 | 单热点 8 并发 | 多视频 1 并发 | 多视频 2 并发 | 多视频 4 并发 | 多视频 8 并发 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 | 1,770 | 2,011 | 1,998 | 1,939 | 930 | 1,624 | 2,697 | 3,192 |
| 100 | 2,894 | 3,146 | 3,049 | 2,771 | 1,182 | 1,180 | 3,640 | 5,038 |
| 200 | 3,869 | 4,455 | 4,611 | 4,698 | 1,336 | 1,678 | 6,181 | 9,122 |

表中为实际提交的命令数每秒，取两轮中位数。读写探针测客户端到 SQL 驱动的调用时间，SELECT 在驱动返回结果对象时结束，应用层遍历结果的时间仍计入事务总耗时。COMMIT 在驱动的 `Tx.Commit()` 上单列计时。行锁使用隔离 MySQL 实例的 InnoDB 行锁全局计数差值。SELECT 的时间同时包含执行和等待，不将 SQL 客户端计时直接解释为纯行锁等待。 [MySQL 行锁状态变量](https://dev.mysql.com/doc/refman/8.0/en/server-status-variables.html)

- **单热点、50 条、1 并发**。没有行锁等待。COMMIT P95 约 27.18 ms，约占已计时 SQL 调用总耗时的 57%。隔离环境把 redo 提交刷盘从 1 改成 2 后，COMMIT P95 为 13.00 ms，吞吐从约 1,770 升到 2,837，`sync_binlog` 保持原值。这个单轮诊断确认提交持久化的影响，服务测量仍采用刷盘值 1。
- **单热点、50 条、4 并发**。视频 `FOR UPDATE` P95 约 104.13 ms，关系 `FOR UPDATE` P95 约 1.31 ms。两秒窗口内，InnoDB 累计行锁等待中位数为 5,825 ms，计入多个并发事务的重叠等待。
- **多视频、50 条、1 并发**。单次计数 UPDATE P95 约 0.97 ms，但每笔事务约有 37.5 次计数 UPDATE，累计约占已计时 SQL 调用总耗时的 48%。幂等检查、幂等写入、视频锁、关系锁和 Upsert 继续复用原事务。合并计数更新能减少调用数，单热点事务本来就只更新一条视频计数。

12 秒持续输入中，200 条/8 并发时单热点提交 **7,586 条/秒**，多视频提交 **16,827 条/秒**。50 条时，单热点/1 并发约 **2,199 条/秒**，多视频/4 并发约 **3,281 条/秒**。较长窗口与 2 秒窗口结果差异较大，应以各自窗口和批量条件解读。这些是测试范围内已观察到的处理能力，未继续扩大批次和并发以寻找绝对上限。

[MySQL 吞吐逐轮数据](../perf-evidence/like-throughput/sql-throughput.csv) · [SQL 阶段耗时与次数](../perf-evidence/like-throughput/sql-stages.csv) · [事务 P95/P99](../perf-evidence/like-throughput/sql-transaction-latency.csv)

## Kafka 调度

K0 使用原先的全局 Poll 50 与跨分区提交屏障。K1 将全局 Poll 提到 200，保留屏障，按分区顺序切成最多 50 条的 SQL 事务。K2 启动同一消费组的四个独立 Consumer，等稳定态每个成员各认领一个分区后计时。每个 Consumer 保留原来的 50 条/20 ms 收批与提交顺序，共享组协调器负责分区重新分配。K2 在稳定态没有跨分区的应用层提交屏障。 [franz-go 消费与 Offset 管理](https://github.com/twmb/franz-go/blob/master/docs/producing-and-consuming.md)

每个用例通过 Kafka Broker 提供两种负载。混合组从 256 个视频采样，热点组有约 50% 流量集中到一个视频。每 20 条会给同一用户与视频发送一组三连操作，最终逐条核验幂等记录和点赞状态，并核对视频计数。Kafka 用例保留 MySQL 提交后的 Redis 批量删除。延迟从构造 Producer record 到观察 MySQL 提交，Lag 用已确认发送数减消费组已提交 Offset，约每 250ms 采样。结果含发送窗口及其后半段的 Applied RPS、排空、P95/P99 和锁等待。HTTP 接入不参与这轮对照。

两种负载均以 2,400 条/秒发送 12 秒，表中为两轮中位数。

| 负载 | 调度 | 窗口 Applied RPS | 后半段 Applied RPS | 窗口末 Lag | 可见延迟 P95（ms） | 排空（秒） |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 多视频 | K0 | 1,071 | 1,150 | 15,596 | 14,678 | 13.26 |
| 多视频 | K1 | 1,111 | 1,225 | 15,142 | 14,010 | 12.28 |
| 多视频 | K2 | 2,385 | 2,402 | 250 | 888 | 0.10 |
| 50% 单热点 | K0 | 1,348 | 1,463 | 12,427 | 8,341 | 7.99 |
| 50% 单热点 | K1 | 1,442 | 1,606 | 11,350 | 6,710 | 7.10 |
| 50% 单热点 | K2 | 2,094 | 2,303 | 3,647 | 2,347 | 2.10 |

扩大 Poll 有小幅收益，分区独立推进的收益更大。多视频用例里，K2 的平均 SQL 批次约 41.9 条，低于 K0 的 48.3 条，却在窗口内多处理约 1,314 条/秒。K2 已接近该组输入，不代表 MySQL 或 K2 达到吞吐上限。50% 单热点下，K2 仍有明显 Lag。

独立推进用例在 P0 完成 MySQL 提交后暂停它。其他三分区分别提交到 1，P0 仍为 0。注入错误使 P0 消费者退出并重新加入后，最终位点为 `3 | 1 | 1 | 1`。重放的请求由幂等表消重，同一关系的 Like/Unlike/Like 最终状态正确。压测中有一次 K0 热点首轮的发送超过 Producer 截止时间，该用例单独重跑，对照表使用完整重跑样本。

[Kafka 逐轮数据，含 P95/P99、Lag、事务批大小和行锁等待](../perf-evidence/like-throughput/kafka-throughput.csv)

## SQL 合并及综合对照

计数候选先按视频聚合非零 Delta，再用一条 `UPDATE videos ... CASE id ... END WHERE id IN (...)` 更新多个视频。单视频命中原 UPDATE。仍在同一已持有视频行锁的事务内执行，保留幂等读写、旧状态比较和批量关系写入。正确性用例核对正负 Delta、同视频净变化为零、重复和冲突 RequestID、无效视频终态，以及各批次返回的缓存失效 ID。

直连配对结果取两轮中位数。热点组两套策略实际 SQL 相同，差异反映本轮波动。多视频组在所有测量的批次和并发组合下都减少了 SQL 调用。

| 直连多视频 | 原 SQL Applied RPS | 合并 UPDATE Applied RPS | 每事务计数 UPDATE 次数 |
| --- | ---: | ---: | ---: |
| 50 条，1 并发 | 955 | 1,731 | 37.49 → 1 |
| 50 条，4 并发 | 2,829 | 3,937 | 37.49 → 1 |
| 200 条，1 并发 | 1,317 | 3,556 | 150 → 1 |
| 200 条，4 并发 | 6,837 | 12,361 | 48 → 1 |

综合用例在 3,200 条/秒、10 秒发送窗口下比较 K0/K2 与原/合并 SQL 的四种组合。每种组合有两种负载和两轮，实际对账包括有序状态与计数。此档为实验输入速率，排空和后半段 Applied RPS 用来区分真实业务吞吐与 Producer 受理。

| 调度 | SQL | 多视频 Applied RPS | 多视频窗口末 Lag | 50% 单热点 Applied RPS | 50% 单热点窗口末 Lag |
| --- | --- | ---: | ---: | ---: | ---: |
| K0 | 原 SQL | 1,072 | 20,746 | 1,244 | 19,024 |
| K0 | 合并 UPDATE | 1,752 | 14,246 | 1,781 | 13,932 |
| K2 | 原 SQL | 3,163 | 491 | 2,481 | 6,988 |
| K2 | 合并 UPDATE | 3,174 | 159 | 2,602 | 5,950 |

表中 Applied RPS 是完整发送窗口的两轮中位数。在 K0 上，SQL 合并独立带来多视频约 63% 和 50% 单热点约 43% 的窗口吞吐收益。保持原 SQL 切换到 K2 时，多视频约提升 195%，50% 单热点约提升 99%。两项合并后，多视频接近 3,200 的输入速率，此时 SQL 合并主要缩短可见延迟和积压，P95 从约 1,073 ms 降到 877 ms，窗口末 Lag 从 491 降到 159。50% 单热点在 K2 上进一步提高约 5% 的窗口吞吐，P95 从约 3,829 ms 降到 3,106 ms。两项优化的边际收益随负载和先启用的优化变化。

累计完成 88 个 SQL 用例和 28 个 Kafka 吞吐用例，Kafka 共受理并核对 857,600 条命令。除了 2,400 档的一次发送超时，3,200 档有三个原 SQL/K2 用例在首跑出现 Producer 投递超时，三个同条件用例重跑均完整通过。表格以完整样本计算吞吐，短窗口与投递超时都限制了长期容量和可用性结论。 `go vet` 与 Go race 测试均通过。

实验结论支持把 K2 和合并 UPDATE 分开评估上线。K2 的稳态实验依赖消费组四个成员，生产启用前还需验证多 Worker 副本下的组成员调度和长时间服务波动。正式链路现已采用 K2 与自适应合并 UPDATE；本报告数据保留为切换前基线。 [完整 Kafka 数据](../perf-evidence/like-throughput/kafka-throughput.csv)

## 复现环境

Go 1.24.5，MySQL 8.0.46，Redis 7.4.11，Kafka 4.3.1 单 Broker，`GOMAXPROCS=8`。脚本创建专用 Compose 项目，MySQL 使用 `gofeed_like_lab`，复现前确认环境可丢弃。所有运行完成后汇总 CSV。若某个压测用例在发送阶段超时，可以同条件按子测试名重跑，将该次输出保存为 `kafka-retry-*.log`，汇总时只用它补充缺失组。

```bash
bash docs/perf-evidence/like-throughput/run.sh sql
bash docs/perf-evidence/like-throughput/run.sh kafka
bash docs/perf-evidence/like-throughput/run.sh combined K2
python3 docs/perf-evidence/like-throughput/collect.py .run/like-throughput
```

[MySQL 测量实现](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/video/like_throughput_sql_test.go) · [Kafka 调度与重放用例](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/video/like_throughput_kafka_test.go) · [综合对照](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/video/like_throughput_sql_variant_test.go)
