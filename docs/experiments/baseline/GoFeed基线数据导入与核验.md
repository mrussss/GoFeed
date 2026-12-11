# 基线数据导入与核验

> 标注为「原实验副本」的路径保留供追溯。公开材料见[证据索引](../../perf-evidence/README.md#历史材料来源)。

| 项目 | 记录 |
| --- | --- |
| 日期 | 2026-11-16 |
| 代码版本 | 初始基线阶段。原始核验和导入记录未单独记录代码 SHA。 |
| 范围 | 基线四表结构、时间解释、独立 MySQL 的小档 CSV 导入与回读 |
| 类型与结论 | 只读核验与实际导入。独立库成功导入 131,000 行，提交前后完整性核验通过。导入时 Redis 时间线保持为空。 |

先在原项目运行环境做只读检查，确认表结构和潜在时区错位问题。随后在独立基线环境固定 UTC 并执行导入。两个阶段分别使用各自的容器和数据卷。

## 1. 环境与输入

### 原项目 MySQL 与 API 的现场状态

| 项目 | 实际结果 |
|---|---|
| MySQL 版本 | **8.0.46** |
| 查询数据库 | `feedsystem` |
| 四张核心表 | 均存在 |
| 存储引擎 | 均为 InnoDB |
| 排序规则 | 均为 `utf8mb4_0900_ai_ci` |

当次连接的是现有 `feedsystem_video_go-mysql-1` 容器，没有初始化数据库。

当次检查时，现有 `feedsystem_video_go-backend-1` 状态为 **exited**，退出码为 127。

- 容器配置中未设置 `TZ`。
- 因容器未运行，未执行容器内 `date`、`date -u`。
- 没有启动 API，也没有通过运行入口获取信息。
- **API 进程实际 Local 时区尚未验证。** 不能仅凭未设置 `TZ` 就认定一定使用 UTC。

宿主机实测为 UTC+08:00，但宿主机时区不能代替 API 容器时区。

### 独立基线库与 CSV 映射

在现有独立测试模块中新增 import.go（原实验副本 `tools/baseline/import.go`）、import_test.go（原实验副本 `tools/baseline/import_test.go`），扩展命令入口，增加 MySQL 驱动依赖及 go.sum；未修改业务代码、原始 Compose 或基线 Compose。使用方法见 IMPORT.md（原实验副本 `tools/baseline/IMPORT.md`）。

默认 `-import` 是 dry-run，必须显式传入 `-apply` 才写入。CSV 完整性使用原 ReadDataset/Validate 校验，包括表头、Hash、文件大小、行数、关联及唯一性。四张核心表的实际 SHOW CREATE TABLE、information_schema 字段类型、必要索引和约束已在导入前核对。

| CSV | 目标表 | 处理 |
|---|---|---|
| accounts.csv | accounts | 显式保存原始 ID、用户名、密码 Hash；Token 等为空字符串 |
| videos.csv | videos | 显式保存原始 ID、作者、内容、UTC 发布时间、点赞与热度计数 |
| socials.csv | socials | 显式保存原始 ID、关注者与作者 ID |
| likes.csv | likes | 显式保存原始 ID、视频与账号 ID、UTC 点赞时间 |
| authors.csv | 不导入 | 200 位作者的类型/产量元数据，仅用于校验 |

模型对照来源：[Account](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/account/entity.go)、[Video](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/video_entity.go)、[Social](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/social/entity.go)、[Like](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/like_entity.go)。四表字段及模型的核心约束匹配，时间列均为 datetime(3)，InnoDB，联合唯一约束存在，未发现数据库外键或触发器。

## 2. 方法与步骤

### 原项目表结构、精度与时区核验

<details>
<summary>展开四张表的实际 SHOW CREATE TABLE</summary>

以下为数据库返回的实际结构，仅调整了展示换行。

```sql
CREATE TABLE `accounts` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `username` varchar(191) DEFAULT NULL,
  `password` longtext,
  `token` longtext,
  `refresh_token` longtext,
  `avatar_url` varchar(512) DEFAULT NULL,
  `bio` varchar(255) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uni_accounts_username` (`username`)
) ENGINE=InnoDB AUTO_INCREMENT=2
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

```sql
CREATE TABLE `videos` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `author_id` bigint unsigned NOT NULL,
  `username` varchar(255) NOT NULL,
  `title` varchar(255) NOT NULL,
  `description` varchar(255) DEFAULT NULL,
  `play_url` varchar(255) NOT NULL,
  `cover_url` varchar(255) NOT NULL,
  `create_time` datetime(3) DEFAULT NULL,
  `likes_count` bigint NOT NULL DEFAULT '0',
  `popularity` bigint NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  KEY `idx_videos_author_id` (`author_id`),
  KEY `idx_videos_create_time` (`create_time` DESC),
  KEY `idx_videos_popularity_time_id`
    (`popularity` DESC,`create_time` DESC),
  KEY `idx_videos_likes_count_id` (`likes_count` DESC)
) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

```sql
CREATE TABLE `socials` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `follower_id` bigint unsigned NOT NULL,
  `vlogger_id` bigint unsigned NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_social_follower_vlogger`
    (`follower_id`,`vlogger_id`),
  KEY `idx_social_follower` (`follower_id`),
  KEY `idx_social_vlogger` (`vlogger_id`)
) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

```sql
CREATE TABLE `likes` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `video_id` bigint unsigned NOT NULL,
  `account_id` bigint unsigned NOT NULL,
  `created_at` datetime(3) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_like_video_account` (`video_id`,`account_id`)
) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

</details>

| 字段 | 实际类型 | DATETIME_PRECISION | 可空 | 默认值 |
|---|---|---:|---|---|
| `videos.create_time` | `datetime(3)` | **3** | YES | NULL |
| `likes.created_at` | `datetime(3)` | **3** | YES | NULL |

两列均支持毫秒，能够保存当前 CSV 的三位小数秒。导入工具仍需显式填写时间，不能依赖默认值。

实际索引已通过 `information_schema.STATISTICS` 复核：

- 四表均以 `id` 为主键。
- 用户名唯一约束存在。
- 关注关系 `(follower_id,vlogger_id)` 联合唯一约束存在。
- 点赞关系 `(video_id,account_id)` 联合唯一约束存在。
- 视频作者、发布时间、热度和点赞数索引均存在，具体列顺序见上面的实际 DDL。
- 两个名称包含 `_id` 的视频索引，**实际显式列均不包含 `id`**。
- `likes.account_id` 没有独立索引。
- 所有查到的索引均可见，没有索引前缀截断。

`TABLE_CONSTRAINTS`、`KEY_COLUMN_USAGE` 和 `REFERENTIAL_CONSTRAINTS` 查询确认：**四张表均没有实际外键约束**。因此孤儿关联、自关注等仍需要导入工具和校验器保证。

| 项目 | 实际值 |
|---|---|
| `@@global.time_zone` | `SYSTEM` |
| `@@session.time_zone` | `SYSTEM` |
| `@@system_time_zone` | `CST` |
| MySQL 容器配置的 `TZ` | `Asia/Shanghai` |

同一次查询结果：

```text
NOW(3)            = 2026-11-16 15:43:56.938
UTC_TIMESTAMP(3)  = 2026-11-16 07:43:56.938
```

由实际时间差确认，**当次 MySQL 查询会话使用 UTC+08:00**，不只是根据含义可能有歧义的 `CST` 缩写推断。

这里检查的是当次 MySQL 客户端连接的会话时区，不能代表其他连接曾经或将来设置的会话时区。

CSV 的逻辑时间明确为 UTC，实际采用无时区后缀的字符串，例如：

```text
videos.create_time = 2026-11-10 12:47:53.987
likes.created_at   = 2026-11-10 13:34:31.867
```

清单参考时间为 `2026-11-16T00:00:00Z`。输出实现见 csv.go（原实验副本 `tools/baseline/csv.go`）。

后端 DSN 使用：

```text
parseTime=True&loc=Local
```

见 [db.go 第 17 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/db/db.go#L17)。本机已有 MySQL 驱动文档也明确：`loc` 决定 Go `time.Time` 的时区解释，**不会修改 MySQL 的 `time_zone`**。

具体影响：

- 当前两列是 **DATETIME**，保存的是日期时间数值，本身不携带时区。直接导入字符串时，MySQL 不会因为会话是 UTC+8 就自动把它转换为 UTC。
- 如果 API 的 Local 为 UTC，读取这些 UTC 数值时，语义可以一致。
- 如果 API 的 Local 为 Asia/Shanghai，同一个 `12:47:53.987` 会被解释为北京时间，对应 `04:47:53.987Z`，与 CSV 原意相差 **8 小时**。
- 这种差异会影响 Unix 时间输出、分页游标、Redis 时间线 score，以及与当前时间相关的判断。
- 如果后续使用 Go 导入工具解析 CSV 后再写库，也必须核对解析时区与驱动序列化时区，避免写入时发生偏移。

| 项目 | 判断 |
|---|---|
| 核心表结构与字段容量 | 可用于当前小档 CSV |
| 毫秒时间精度 | 通过 |
| 唯一约束及索引 | 已取得实际结果 |
| 数据库外键兜底 | 不存在，继续依赖工具校验 |
| CSV 与 API 时间解释一致性 | **尚未通过，API 运行时区未验证** |
| 当前库是否可直接覆盖或导入 | 当次未作此授权或判断，应使用隔离测试库 |

当时建议导入阶段统一采用 **UTC 的解析、存储约定和 Go 读取语义**，并抽查一条已知时间：比较 CSV 原值、数据库读回值及 API 输出的 Unix 毫秒是否一致。无需重新生成现有 CSV，也不需要因此修改业务架构。
### 独立基线库的导入前检查

下列条件均通过后才执行 INSERT：

- Compose project 为 `gofeed-baseline`，运行的 MySQL 容器为 `gofeed-baseline-mysql-1`。
- 数据目录挂载专属 `gofeed-baseline_mysql_data`，卷标签 project 匹配。
- 连接端点固定 `127.0.0.1:23307`。容器内外查询的 server_uuid 一致，为 `012a68f6-e194-11f1-9ea6-2a0be94ac354`；hostname 与 Docker 记录一致。
- 库名为 `feedsystem`，这是基线独立实例中的库，**未连接原项目实例的同名库**。
- Backend、Worker 均属于基线项目，配置 TZ=UTC、连接内部 mysql 服务。
- 驱动显式使用 loc=UTC、parseTime=true；global/session time_zone 均为 +00:00。
- 四张核心表行数均为 0。
- 所有 CSV 完整性校验通过，实际 DDL 与映射匹配。

Dry-run 实际耗时 **851 ms**，无 INSERT。正式执行时重新检查容器身份，取得连接级导入锁，并在事务内再次检查四表为空。

## 3. 结果与证据

### 正式导入

实际执行：

```bash
cd tools/baseline
go run . -import -data ../../data/baseline/small
go run . -import -apply -data ../../data/baseline/small -batch-size 500
```

导入顺序为 accounts → videos → socials → likes。全部使用参数化批量 INSERT，每批最多 500 行，合计 **262 条 INSERT、一个事务提交**。无逐行提交，无覆盖、忽略冲突或删除操作。

| 表 | 实际行数 | ID 范围 |
|---|---:|---|
| accounts | 1,000 | 1～1,000 |
| videos | 10,000 | 1～10,000 |
| socials | 20,000 | 1～20,000 |
| likes | 100,000 | 1～100,000 |
| 总计 | **131,000** | 全部保留 CSV 原始 ID |

耗时（程序内部计时，不含 go run 编译启动）：

- 批量 INSERT：**6.409 秒**。
- INSERT + 提交前验证 + COMMIT：**7.854 秒**。
- 全流程，含 CSV 校验、前置检查及提交后验证：**9.101 秒**。

这些是本次导入耗时，不是 Feed 性能基线。

### 提交前与提交后验证

两个阶段均通过：

| 检查项 | 实际结果 |
|---|---|
| 四表行数与 ID 范围 | 与 CSV 一致 |
| 视频作者孤儿关联 | 0 |
| 关注关系账号孤儿关联 | 0 |
| 点赞账号/视频孤儿关联 | 0 |
| 重复关注关系 | 0 |
| 重复点赞关系 | 0 |
| 自关注关系 | 0 |
| videos.likes_count 与实际点赞数不一致 | 0 |
| 基础快照 popularity 与点赞数不一致 | 0 |
| 点赞早于视频发布或时间为空 | 0 |
| 视频冗余作者名与账号不一致 | 0 |

UTC 时间抽样读回结果：

| 表 | ID | 数据库按 UTC 读回 | 与 CSV 对比 |
|---|---:|---|---|
| videos | 1 | 2026-11-10T12:47:53.987Z | 一致 |
| videos | 5,000 | 2026-11-03T00:43:26.593Z | 一致 |
| videos | 10,000 | 2026-09-27T01:22:12.579Z | 一致 |
| likes | 1 | 2026-11-10T13:34:31.867Z | 一致 |
| likes | 50,000 | 2026-09-06T10:29:52.211Z | 一致 |
| likes | 100,000 | 2026-11-15T23:54:41.008Z | 一致 |

以上验证的是独立导入工具的 UTC 驱动读回；本次没有调用业务 Feed 接口进行 API 输出验证。

测试结果：`go test -v ./...` 全部通过（2.122 秒），`go vet ./...` 通过。新增目标安全拒绝与 SQL 映射测试均为不连接数据库的单元测试。导入后再次执行 dry-run，工具按预期报告 `ABORT: accounts has 1000 rows; no cleanup or overwrite allowed`，在任何 INSERT 前拒绝继续，没有清理数据。

### 导入后的 Redis 状态

只读检查目标为 `gofeed-baseline-redis-1`，已核验项目和专属 Redis 卷：

```text
DB 0:
TYPE  v1:feed:global_timeline = none
ZCARD v1:feed:global_timeline = 0
DBSIZE = 0
```

因此数据库导入后，Redis 时间线尚不存在；这是离线导入未执行发布副作用的正常结果。

现有源码机制：

1. [feed/service.go 第 149 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L149)：Redis 不可用或读取时间线失败时，最新 Feed 可以回源数据库。
2. [feed/service.go 第 163 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L163)：Redis 正常但 ZSET 为空时，listLatest 通过 singleflight 从 MySQL 查询最新最多 1000 条，并用视频 ID/Unix 毫秒重建时间线，之后重新查询。无需伪造 MQ 事件。
3. [feed/service.go 第 202 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L202)：已有非空时间线不会在这里自动做全量纠错；超过热点范围的冷数据仍可回源数据库。
4. [outboxworker.go 第 17 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/worker/outboxworker.go#L17)：OutboxPoller 只处理 pending 消息，不扫描历史视频。此次未创建 Outbox，自然不会触发发布链路初始化缓存。

**本次没有调用 Feed、写入 Redis、构造 MQ 事件或额外执行初始化。**

后续建议：冷缓存场景保留当前状态，单独记录首次请求的重建成本；暖缓存场景先安排一次不计入压测的匿名 listLatest，再只读检查 ZCARD 应为 1000、成员应为数据库最新 1000 条、score 应为 Unix 毫秒，然后按固定请求预热实体缓存。当前只报告方案，尚未执行。现有机制未检查重建 ZAdd 错误，后续必须读回核验，不能只依据接口 200 判定预热成功。

## 4. 限制与复现

- 下一步需要安排 Feed 查询功能验证和冷热缓存准备，再开展 k6 压测；当前仍为冷缓存状态。
- Redis 最近一小时互动热榜未初始化；数据库累计 popularity 不等于 Redis 窗口热度。具体热榜场景需单独确定，不在本轮随意灌分数。
- CSV 中媒体 URL 仍是占位路径，未准备真实媒体文件；不影响记录导入，播放/下载测试前需补齐资源。
- Token 为空，登录类测试前需要准备账号池；本次未执行登录或生成 Token。
- 本次只向独立基线库导入四表，未操作原项目数据库，未修改业务代码、原始 Compose 或执行 Git Commit/Push；未执行 TRUNCATE、DROP 或删除数据。
- 导入后五个基线服务仍全部 healthy。

**结论：数据库层的小档数据准备完成，可进入 Feed 功能验证与缓存场景准备；尚未开始压测。**

后续压测的 Redis 时间线已存在，压测前的实际缓存状态与导入完成时分开记录。 [原项目性能基线报告](GoFeed原项目性能基线报告.md)
