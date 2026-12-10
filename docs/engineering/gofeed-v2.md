# GoFeed V2 运行与迁移

> 历史迁移记录，适用于重构前的部署。当前升级步骤见 [Kafka 配置与数据升级](upgrade.md)。

开发基线为 `origin/main` 的 `d2d62f4ba78f4a799a0f4de2a26016bb6b26a8a7`。旧版实验和实现材料保留在原目录。[性能对照与复现命令](../experiments/gofeed-v2.md)

## 运行

默认 Compose 启动单节点 Kafka KRaft，并由 `kafka-topics` 初始化 Topic。两个主 Topic 固定四分区，消息键是视频 ID 的八字节大端编码，分区使用 FNV-1a 64 对四取模。Kafka 客户端开启幂等发送和全 ISR 确认。消费者在 Redis 投影或 MySQL 批事务成功后提交 Offset，失败时从已提交 Offset 重新消费。应用处理并提交后才释放再平衡。点赞 Topic 由同一 Worker 进程内的四个独立 Consumer 组成同一消费组，稳定态每个成员认领一个分区并独立提交 Offset；单个分区阻塞不会拖住其他分区。Kafka 不可用时，写入请求最多等待 3 秒的 Broker 确认，超时重试沿用原 RequestID。单 Broker 的复制因子为 1，节点和数据卷故障的恢复能力取决于基础设施备份。

| Topic | 消费组 | 职责 |
| --- | --- | --- |
| `gofeed.like.commands` | `like-applier-v2` | 批量去重、更新点赞关系与计数、删除实体缓存 |
| `gofeed.video.events` | `global-timeline-v2` | 更新全局时间线 |
| `gofeed.video.events` | `following-index-v2` | 更新作者时间线、活跃 Inbox 和删除标记 |
| `gofeed.notifications` | `notifications-v2` | 保留评论、关注通知的落库与 SSE |
| `gofeed.like.commands.dlq`、`gofeed.video.events.dlq` | 运维检查 | 记录无效消息的原始消息和位置 |

默认运行一个 Worker 实例。该进程拥有视频 Outbox Relay 和 Redis 初始回填，保证视频事件按 Outbox 顺序发布。使用 Kafka 工具查看消费积压。

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 --all-groups --describe
```

## 已有 V1 部署切换

1. 先阻断 V1 点赞、发布、删除、评论和关注的写入。继续运行旧 Worker 和通知消费者，等 MySQL 中待发布的有效 Outbox 和 RabbitMQ 的 ready/unacked 队列排空。检查所有分区的点赞计数与关系对账结果。
2. 给 MySQL 和 Redis 做快照，停止旧 API、Worker。等 Kafka 和 Topic 初始化完成。用 V2 API 初始化表结构，暂时保持外部写入阻断。
3. 下列 SQL 将最近 30 天已排空的 V1 受理记录导入 V2 幂等表。这样旧客户端重试时仍使用原记录及参数。已有 Kafka V2 请求记录优先保留。

   ```sql
   INSERT INTO like_request_dedup (account_id, request_id, video_id, desired_liked, result, created_at)
   SELECT account_id, request_id, video_id, desired_liked, 'applied', created_at
   FROM command_outbox
   WHERE published_at IS NOT NULL
     AND created_at >= CURRENT_TIMESTAMP - INTERVAL 30 DAY
   ON DUPLICATE KEY UPDATE result = like_request_dedup.result;
   ```

4. 启动 V2 Worker。确认日志出现 `following indexes ready`。Worker 在 Redis READY 缺失时从 MySQL 回填作者时间线、历史 Pull 作者和删除标记。旧视频若缺少发布时间，优先使用发布 Outbox 时间，两者均缺失时使用固定旧日期。抽查 Push、Pull、策略切换和冷请求，然后观察视频 Outbox 和两组 Kafka Lag 归零。
5. 恢复 V2 写入。Like/Unlike 的 `202` 表示 Kafka 已确认。请求重试复用同一个 `request_id`。已删除或不存在的视频会由 Worker 记录终态。会话缓存缺失时由客户端刷新 Token，Redis 会话缓存不可用时点赞写入返回 `503`。关注流仍走受控 SQL 回源。

V1 Redis 索引和 Like Revision 字段在回滚窗口内保留。默认部署已经移除 RabbitMQ 服务。需要临时回滚时，先阻断 V2 写入并排空各 Kafka 消费组，再恢复旧消费者和旧 API。V1 索引缺少切换后的视频，恢复前使用 SQL 路径或重建。V1 的命令表与 V2 幂等表各有独立历史，直接回滚的旧路由无法识别仅在 V2 受理过的 RequestID。切换后已发生业务写入时，需要保留 V2 幂等入口或先处理这部分客户端重试。旧代码和数据库字段的删除属于部署后的独立变更。

## 一致性与恢复

- 截断边界和 READY 写在候选 ZSET 的最低成员中。删除候选后边界仍然有效。读到边界会执行全量 SQL 分页查询。缺失的作者时间线进入有界后台修复，修复前该页从 SQL 读取。一个索引的 READY 和候选由同一脚本维护，满批候选依赖该写入约束。
- 活跃标记存 24 小时，普通访问只刷新有效期。首次激活请求和游标早于活跃区间时从所有作者时间线读取。Hybrid 短页也从全部作者时间线重读。Push-only 新关注历史没有 Inbox 回填承诺。
- 关注缓存有效期为 30 秒，关注和取关提交后立即失效。并发回填旧关系的窗口至多一个有效期。已取消关注的候选通过当前缓存中的作者集合过滤。
- 视频发布和删除与视频 Outbox 同事务。发布可见性随 Relay、消费者积压和每个事件的粉丝扫描而变化。积压未清空时，仍可能出现短暂缺项。可以在独立环境重放相同 Kafka 记录核验索引。
- 删除事件写 Tombstone，并从相应时间线移除成员。Feed 在使用 L1 前检查删除标记。删除标记保留在 MySQL 视频删除 Outbox 中，供 Redis 数据丢失后的重建。
- 点赞计数以 MySQL 为准。多视频批次先按视频聚合非零 Delta，再用一条 `CASE id` UPDATE 提交；只改变一个视频时保留原单行 UPDATE。计数更新仍位于已持有视频行锁的同一事务内。提交后尽力删除视频实体缓存，失败时仍提交 Offset。旧值受 Redis 实体缓存 60 秒及 API L1 5 秒的有效期约束。Worker 的诊断端口 `/debug/vars` 暴露 `gofeed_v2_like_cache_del_failures`。
- V2 幂等记录保留 30 天。部署前设定主 Topic 的保留期，新建 Compose Topic 默认使用 30 天。已有 Topic 的参数可用 `kafka-configs.sh` 查看和调整。
