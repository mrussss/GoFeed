# Fanout 默认批次集成验证

上一轮单次投影实验将 2,000 选为候选。本轮从真实发布事务开始，用实际 Broker、生产 Fanout 消费器与独立 Redis 验证批次调整。 [上一轮批次实验](gofeed-v2-partition-fanout.md)

## 结论

默认批次由 500 调整为 2,000。实际 Broker 链路共通过 18 组。Kafka 常规组在两路 Fanout 并发下，41 条积压的排空时间中位数降低约 16%。每次 Pipeline 更大，整体 Pipeline 往返减少约 74%。监测到的 Heap 峰值随批次增加，GC 次数降低。Fanout 仍扫描全部粉丝，反向索引的净收益需要扣除 Feed 激活和关注变更带来的维护成本。

## 实测结果

每列为各组重复轮次的中位数。Heap 使用十进制 MB，GC 为排空阶段的累计次数。

| 场景 | 批次 | 排空（秒） | Redis Pipeline 次数 | Pipeline P95（ms） | Heap 峰值（MB） | GC 次数 | MySQL 等待次数 | MySQL 累计等待（ms） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Kafka，常规 Worker 连接池 | 500 | 3.68 | 484 | 8.26 | 4.53 | 127 | 0 | 0 |
| Kafka，常规 Worker 连接池 | 2,000 | 3.07 | 124 | 33.83 | 7.41 | 99 | 0 | 0 |
| Kafka，Worker 池限制为 1 | 500 | 3.74 | 484 | 6.28 | 4.73 | 126 | 2 | 3.41 |
| Kafka，Worker 池限制为 1 | 2,000 | 3.07 | 124 | 32.90 | 8.81 | 97 | 4 | 11.23 |
| RabbitMQ 兼容路径 | 500 | 1.99 | 526 | 2.79 | 4.14 | 104 | 0 | 0 |
| RabbitMQ 兼容路径 | 2,000 | 1.71 | 166 | 10.91 | 5.85 | 84.5 | 0 | 0 |

Kafka 的最大 Inbox Pipeline 从 450 增至 1,800 条 Redis 命令，观测到两路同时执行。RabbitMQ 的兼容路径每个 Inbox 候选写入和裁剪各用一条命令，其最大 Pipeline 从 1,000 增至 4,000。两条链路的工作语义和 Broker 提交条件不同，表内按同一链路对照批次。

候选批次的故障组在真实 Redis 写入后触发重投，Kafka 与 RabbitMQ 分别在 4.15 和 2.49 秒内排空，最终 Inbox 与时间线通过核验。常规 Worker 池未观察到连接等待；限制为单连接时，候选批次增加了等待次数和耗时，整批排空仍更快。这些结果覆盖短时 41 条发布积压，尚未验证长时间持续发布和四路同时运行大 Pipeline 的 Heap 峰值。 [全部逐轮数据](../perf-evidence/fanout-integration/burst-rounds.csv)

需要按部署配置回退时，可显式指定原批次。配置加载回归测试覆盖默认和显式覆盖两种情况。

```yaml
following_fanout:
  batch_size: 500
```

## 方法

- 8 位作者各有 6,000 粉丝，在并发的发布 goroutine 中各发布 5 条。V2 设 90% 粉丝活跃，均匀分布在各页。第 9 位作者有 12,000 粉丝，发布 1 条。正常策略在事务中为前 40 条生成 Push 快照，为第 41 条生成 Pull 快照。
- 先暂停两个消费者，确认 41 条视频事件经过真实 Outbox Relay 已获 Broker 确认，再启动 Following 与全局时间线消费者。Kafka 等待两个消费组的位点追平。RabbitMQ 验证实际积压为 41 条，并检查消费者关闭后 Following 队列仍为空。
- Kafka 常规组使用 Worker 的无连接数上限配置，另有 1 连接的压力组以诱发池等待。发布服务使用独立 MySQL 池。两组各对照三轮，每轮交替批次执行顺序。RabbitMQ 对照两轮，采用兼容消费者的全量 Push 语义。
- 在候选批次下，Kafka 和 RabbitMQ 各运行一次故障组。第一次满足条件的 Inbox Pipeline 写入 Redis 后，注入一次错误。等待消费者重连和积压排空，再核验最终索引。
- Kafka 核验活跃 Inbox 每个含 40 条候选，非活跃 Inbox 为空。RabbitMQ 全量 Push 下每个粉丝 Inbox 含 40 条。两条链路都核验全局时间线和 Pull 索引，检查第 41 条视频没有被推入 Inbox。
- 排空阶段每 25 ms 采样进程 `HeapAlloc` 和 Worker MySQL 池连接数。原始数据保留起点与实际采样峰值，包含测试进程运行时开销。Redis Pipeline P95 量化客户端每次 Pipeline 的耗时，包含 Redis 处理及响应。故障组独立于性能对照。

12,000 粉丝用例在本轮走的是正常 Pull 路径。上一轮同规模的强制 Push 是独立压力场景。

## 复现

隔离环境使用 8 vCPU 的 Docker VM、Go 1.24.5、MySQL 8.0、Redis 7、Kafka 4.3.1 和 RabbitMQ 3。脚本在专用 Compose 项目中启动服务。

```bash
bash docs/perf-evidence/fanout-integration/run.sh
```

[集成测试](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/worker/v2_fanout_batch_integration_test.go)
