# V2 运行验证记录

隔离实验使用 MySQL、Redis 和单节点 Kafka。测试代码包含受理、重放、逐账号对账和 Feed 排序 Oracle。[性能数据与复现命令](../../experiments/gofeed-v2.md)

| 验证 | 结果 |
| --- | --- |
| `go vet ./...` 和 `go test -race -count=1 ./...` | 通过 |
| 前端 `npm run build`，Compose `config --quiet`，`bash -n start.sh` | 通过 |
| `TestKafkaV2Pipeline` | 真实依赖下通过。历史快照回填、策略切换、裁剪及 Key 丢失后的分页、重复和冲突 RequestID、终态拒绝以及 Redis DEL 故障均通过。 |
| `TestKafkaV2UncommittedReplay` | MySQL 提交后注入 Offset 提交前的中断。重放时 Delta 为零，计数只应用一次。 |
| `TestKafkaV2PartialFollowingProjectionIsReplayable` | 第二批 Inbox 写入故障。修复后重放，已成功的第一批没有重复候选。 |
| `TestKafkaV2RebalanceDuringBatch` | 批处理期间第二个消费者加入。再平衡后两条命令均已处理，最终视频计数正确。 |
| 停止并重启隔离 Kafka 容器 | 停止时 HTTP 返回 503。重启后原有位点和消息仍存在，新命令在该次测试约 1.8 秒内应用。 |
| 本地 API 和 Worker 二进制 | 发布 Outbox、活跃粉丝 Inbox、Following、关注通知以及删除均通过。 |

V2 热点实验最后一轮后，已使用的 Kafka 分区消费 Lag 为零。所有 60,000 条已受理命令都进入幂等表，最终关系和视频计数独立对账通过。
