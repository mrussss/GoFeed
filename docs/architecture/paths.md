# 三条核心链路

[系统总览](README.md) · [故障与重放](../engineering/README.md) · [性能对照](../experiments/README.md)

<a name="publish"></a>

## 视频发布与混合分发

```mermaid
flowchart TD
    API[Go API 校验本人上传的文件] --> TX[MySQL 事务写视频、话题关联与 Video Outbox]
    TX -->|提交后| Relay[Worker Relay 读取待投递事件]
    Relay --> K[Kafka gofeed.video.events]
    K -->|确认后| Mark[Relay 标记已投递]
    K --> Global[全局消费组更新 Redis 最新流]
    K --> Follow[关注流消费组读取事件中的分发模式]
    Follow -->|普通作者 Push| Push[写作者时间线]
    Push --> Scan[按关注关系 ID 分批扫描粉丝]
    Scan --> Inbox[Redis Pipeline 更新活跃粉丝 Inbox]
    Follow -->|大 V Pull 或模式缺失| Pull[标记作者需要拉取]
    Pull --> Timeline[写作者时间线，读取时归并]
```

发布时记录分发模式，消费积压时沿用当时的决策。初始阈值为 10,000，已进入 Push 的作者到 11,000 才切为 Pull，Pull 作者回落到 9,000 才切回。这样粉丝数在临界值附近变化时不会频繁切换。分批投影失败后可以重放，时间线成员由发布时间和视频 ID 确定。

[阈值决策](../../backend/internal/video/author_feed.go) · [事务](../../backend/internal/video/video_service.go) · [Relay](../../backend/internal/video/outbox.go) · [投影与重放](../../backend/internal/feed/projection.go)

<a name="like"></a>

## 点赞受理与落库

```mermaid
flowchart TD
    HTTP[HTTP 点赞或取消，携带请求 ID 和目标状态] --> API[Go API 鉴权与校验]
    API --> K[按视频 ID 写入 Kafka 分区]
    K -->|确认| Accepted[HTTP 202]
    K --> Worker[Worker 分区内串行合批]
    Worker -->|格式错误| DLQ[隔离到死信队列]
    Worker --> Batch[按账号和请求 ID 去重]
    Batch --> TX[MySQL 事务检查幂等记录，合并关系并更新计数]
    TX -->|提交成功| Cache[尽力失效缓存]
    Cache --> Offset[提交 Kafka Offset]
    TX -->|事务失败| Retry[从已提交 Offset 恢复]
    Retry --> Worker
```

同一视频进入同一分区，减少并发更新热点计数行的竞争。幂等记录、点赞关系和计数在同一事务中提交。若数据库提交后进程退出，重放时已应用的请求不会再次累加计数。客户端在受理结果未知时复用原请求 ID 和参数。缓存失效失败时仍有 TTL 窗口。

[受理](../../backend/internal/like/handler.go) · [消费](../../backend/internal/like/consumer.go) · [批事务](../../backend/internal/like/batch.go) · [Offset 提交](../../backend/internal/infra/kafka/kafka.go)

<a name="read"></a>

## Redis 优先的关注流读取

```mermaid
flowchart TD
    Req[查询关注作者，解析时间与视频 ID 游标] --> Active{活跃区间内且索引就绪吗}
    Active -->|是| Warm[Redis Inbox 与需 Pull 的作者时间线]
    Active -->|否| Cold[Redis 全部关注作者时间线]
    Warm --> Merge[每路先取 3 条，最大堆归并并按需补拉]
    Cold --> Merge
    Merge --> Cache[按 ID 批量读取进程缓存和 Redis 实体]
    Cache -->|实体缺失| Miss[Singleflight 合并同批 MySQL 回源]
    Miss --> Check[按候选顺序组装并校验]
    Cache -->|命中| Check
    Check -->|暖路径不足一页| Cold
    Check -->|可用| Page[附加用户点赞状态，返回页面与复合游标]
    Cold -->|索引缺失或裁剪导致不可用| DB[受预算限制的 MySQL 关注流查询]
    Req -->|Redis 不可用| DB
    DB --> Page
```

第一次激活用户时 Inbox 还没有历史内容，冷路径从作者时间线补齐。回源预算限制并发与等待队列，避免 Redis 故障耗尽数据库连接。即使静态实体全部命中，登录用户的点赞状态仍可能访问 MySQL。

[候选选择](../../backend/internal/feed/following_redis.go) · [实体缓存](../../backend/internal/feed/entity_cache.go) · [回源预算](../../backend/internal/feed/read_budget.go) · [分页组装](../../backend/internal/feed/service.go)
