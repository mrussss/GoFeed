# Kafka 配置与数据升级

全新部署可直接使用默认 Compose。已有部署升级前，确认原有版本使用 Kafka 并且 API、Worker 连接相同的 MySQL、Redis 和 Kafka 实例。如果仍在运行旧 RabbitMQ 版本，先按历史迁移步骤排空旧命令与队列并迁入幂等记录。 [历史迁移步骤](gofeed-v2.md#已有-v1-部署切换)

## Kafka 消费位置

| Topic | 消费组 | 职责 |
| --- | --- | --- |
| `gofeed.like.commands` | `like-applier-v2` | 独立消费四个分区，提交批事务并失效缓存 |
| `gofeed.video.events` | `global-timeline-v2` | 投影全局时间线 |
| `gofeed.video.events` | `following-index-v2` | 投影作者时间线、活跃 Inbox 和删除标记 |
| `gofeed.notifications` | `notifications-v2` | 通知落库并向本 API 进程中的 SSE 连接推送 |

沿用消费组 ID 与 Topic，可以从原分区 Offset 接续。保留 Kafka 数据卷及配置。两个主 Topic 各有四个分区，按视频 ID 的八字节大端键做 FNV-1a 64 哈希。生产者等待全 ISR 确认，本地单 Broker 的复制因子为 1。无效点赞命令或视频事件可以在相应的 `.dlq` Topic 排查。

## Redis 索引改名

1. 停止 API 和 Worker，保留 Kafka、MySQL、Redis 及各自数据卷。备份 Redis。Compose 部署可以执行 `docker compose stop backend worker`。
2. 在仓库根目录运行检查和迁移。将连接参数换成 API 使用的 Redis 地址与 DB。启用认证时，通过 `REDISCLI_AUTH` 提供密码。

   ```bash
   bash scripts/migrate-feed-redis.sh --check -h 127.0.0.1 -p 6379 -n 0
   bash scripts/migrate-feed-redis.sh --apply -h 127.0.0.1 -p 6379 -n 0
   ```

3. 更新并启动 API、Worker，检查健康接口与 Kafka Lag。抽查最新流、关注流翻页和视频删除后的可见性。

脚本保留原值、类型和 TTL，移动范围包括当前的全局及作者时间线、活跃 Inbox、关注关系缓存、活跃标记、删除标记、历史 Pull 作者集合、修复队列和热榜分钟数据。Feed 索引统一使用 `feed:index:`，避开更早版本的 `feed:inbox:`。现有认证、会话和实体缓存沿用全局 `v1:` 前缀。

预检会在目标键冲突时停下，保留目标数据供核对。中断后，保持应用停止并重跑检查，已成功移动的键会从计划中消失。如果需要在恢复流量前回退，在服务停止时恢复备份。恢复业务写入后回退时，应保留新写入并单独合并 Redis 状态，避免直接覆盖整个实例。

## MySQL 历史点赞结构

应用启动时迁移当前模型，补齐旧点赞记录缺失的 `updated_at`。旧 `command_outbox` 与 `likes.next_revision`、`likes.applied_revision` 需要独立清理。MySQL DDL 会隐式提交，升级前保留可恢复的备份并确认已排空旧消息。若还有旧 RequestID 处于重试窗口，先按历史迁移说明导入相应的幂等记录。

在回滚窗口结束后，检查表和列是否存在。确认没有旧进程使用时，可先归档旧表，再移除已存在的列。如果只存在其中一列，仅执行对应的 `DROP COLUMN`。

```sql
RENAME TABLE command_outbox TO archived_command_outbox;
ALTER TABLE likes DROP COLUMN next_revision, DROP COLUMN applied_revision;
```

`outbox_msgs` 保存现行视频发布与删除事件，也是恢复删除标记的来源。早期记录缺少事件 ID 时，继续用原有 `legacy-outbox-<id>` 规则生成标识，便于追溯。`like_request_dedup` 保存当前 Kafka 点赞幂等记录。两张表在升级中继续使用。
