# GoFeed V2 优化版点赞链路容量

基线为 `9382d88`。本轮只测上一轮选出的 **K2 + 合并计数 UPDATE**。Kafka 保持 `video_id` 和四分区，消费组稳定后四个成员各处理一个分区，每分区最多 50 条、等待 20 ms。MySQL 在一个事务内写关系、幂等记录和计数，事务后删除 Redis 缓存并提交 Offset。 [上一轮独立 A/B](gofeed-v2-like-throughput.md)

## 端到端容量

多视频在 **4,200 条/秒** 下持续 45 秒，189,000 条全部受理并对账通过。接近饱和时实际落库约 **4,300–4,450 条/秒**。4,400 档曾完整受理，另一次复测出现 193 个会话缓存 503。提高到 4,600 档，即便 HTTP 全部受理，后半段 Lag 仍持续增长。纯单热点两次在 **1,800 条/秒** 完整受理并保持 Lag 平稳，2,000 档开始持续积压，后半段落库约 **1,930 条/秒**。

| 负载 | 输入／秒 | 发送时长 | HTTP 拒绝 | 后半段落库／秒 | Lag 中点 → 窗口末 | HTTP P95 / P99 | 状态可见 P95 | 排空 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 多视频 | 4,200 | 45 s | 0 | 4,187 | 360 → 665 | 5.74 / 7.65 ms | 784 ms | 0.25 s |
| 多视频 | 4,400 | 24 s | 0 | 4,363 | 1,131 → 1,883 | 5.93 / 7.95 ms | 734 ms | 0.58 s |
| 多视频 | 4,400 | 40 s | 193 | 4,448 | 2,007 → 682 | 6.03 / 9.47 ms | 663 ms | 0.25 s |
| 多视频 | 4,600 | 34 s | 0 | 4,265 | 5,209 → 10,428 | 5.60 / 7.36 ms | 2,409 ms | 2.55 s |
| 多视频 | 4,800 | 28 s | 0 | 4,450 | 2,871 → 7,271 | 5.79 / 7.46 ms | 1,894 ms | 1.82 s |
| 多视频 | 5,400 | 24 s | 3,459 | 4,304 | 10,992 → 23,839 | 6.21 / 8.24 ms | 5,158 ms | 5.43 s |
| 纯单热点 | 1,800 | 28 s | 0 | 1,782 | 164 → 164 | 4.54 / 5.54 ms | 515 ms | 0.21 s |
| 纯单热点 | 1,800 | 40 s | 0 | 1,803 | 150 → 50 | 4.58 / 5.62 ms | 452 ms | 0.08 s |
| 纯单热点 | 2,000 | 34 s | 0 | 1,932 | 3,500 → 4,700 | 4.55 / 5.62 ms | 2,355 ms | 2.22 s |
| 纯单热点 | 2,200 | 28 s | 0 | 1,936 | 6,100 → 9,950 | 4.79 / 5.79 ms | 4,417 ms | 4.82 s |

## 测量口径

- 请求通过真实 TCP HTTP 进入 GoFeed 路由。JWT 缓存会话鉴权、Redis 用户限流、Broker 全副本确认和 HTTP 202 均走原入口。K2 和 CASE UPDATE 已进入正式点赞链路，本轮容量结论可直接作为生产实现的基线。
- 多视频组在 256 个视频间均匀分配。纯单热点组只写一个视频，连续轮次交替点赞与取消。同一账号的后续 HTTP 发送等待前一条响应。每组用独立会话账号，避免触发上一组用户限流的残留计数。
- 先跑 8 秒阶梯筛查，再在边界附近跑持续窗口。稳定档要求完整受理和对账，后半段 Applied RPS 达同段受理的 98%，Lag 增量不超过约 0.3 秒的输入。此阈值容纳 Offset 提交和 0.5 秒采样的波动。Applied 指 MySQL 已提交的唯一命令数，HTTP 202 只计 Broker 受理。
- Lag 为 Kafka 日志尾端减消费组已提交 Offset。每半秒采样各分区的 Lag 和 MySQL 已提交数量。HTTP 延迟测请求到响应；可见延迟测创建 Kafka record 到 MySQL 事务返回。分区占用率以发送窗口后半段内的 SQL 事务调用时间除以该段时长。
- 单机实验把 API、消费者和压测客户端放在同一个 Go 1.24.5 测试进程，`GOMAXPROCS=8`。MySQL 8.0.46、Redis 7.4.11、Kafka 4.3.1 运行于 8 vCPU 的 Docker VM。MySQL 连接池上限为 16，redo 提交刷盘为 1。Kafka 单 Broker、复制因子 1。结果按本地短时持续容量解读。
- 每个用例排空后逐条核对 HTTP 接受命令的幂等记录，再核对点赞关系的最终状态与每个视频计数。初轮持续试验的 5,400 档有 702 个 HTTP 401，Kafka 收件数与 HTTP 202 数一致，旧校验器在该用例跳过了对账。复测的校验器可以在部分 HTTP 拒绝时对已接受的请求继续对账。
- 5,400 档复测有 3,456 个 JWT 校验 401 和 3 个会话缓存 503。余下 126,141 条全部对账通过。当前压测记录了 HTTP 错误类别，JWT 校验具体失败原因尚未定位。HTTP 延迟只统计返回 202 的请求。

## MySQL 提交阶段先达到饱和

- **多视频。** 在 4,600 和 4,800 次/秒的全受理用例里，四个分区均有数据，各自约 96% 的后半段时间在等待 SQL 事务返回。满批上限为 50 条，两档实际平均每批均约 49.9 条。MySQL 驱动的 COMMIT 调用占累计事务时间约 70%，P95 为 44–46 ms。计数 UPDATE P95 约 2.3–2.5 ms，Redis DEL P95 约 1.1–1.3 ms。两档 InnoDB 行锁等待累计分别为 292 ms 和 401 ms，远小于累计 COMMIT 时间。两档 HTTP 均全部返回 202，队列在压测后半段继续增长。
- **纯单热点。** 2,200 次/秒时 61,600 条全部路由到同一分区和消费循环，另外三个分区空闲。该分区约 95% 的后半段时间在 SQL 事务里；COMMIT P95 为 25.9 ms，约占累计事务时间 65%，InnoDB 行锁等待为 0。每批恰好 50 条。现有分区规则让这条热点的事务串行推进，吞吐取决于这一个消费循环的批次提交速度。
- 此处 COMMIT 计时是客户端观察到的驱动调用耗时，包含数据库提交等待和往返。上一轮在同配置下单独改变 redo 刷盘方式后，提交变快且单热点吞吐随之提高，为持久化开销提供了独立证据。本轮使用刷盘值 1。 [刷盘对照](gofeed-v2-like-throughput.md#mysql-直连)

分来源数据见 [吞吐与延迟](../perf-evidence/like-capacity/cases.csv)、[分阶段耗时](../perf-evidence/like-capacity/stage-times.csv)、[分区占用率](../perf-evidence/like-capacity/partition-saturation.csv) 和 [Lag 时间序列](../perf-evidence/like-capacity/lag-samples.csv)。

## 复现

脚本启动隔离 Compose 项目。复现会清空专用库 `gofeed_like_lab` 的点赞实验表，实验 Kafka 组必须已排空。

```bash
bash docs/perf-evidence/like-capacity/run.sh screen
bash docs/perf-evidence/like-capacity/run.sh sustained
bash docs/perf-evidence/like-capacity/run.sh refine 'mixed:4400:40,mixed:4600:34,hot:1800:40,hot:2000:34,mixed:5400:24'
bash docs/perf-evidence/like-capacity/run.sh confirm
python3 docs/perf-evidence/like-capacity/collect.py .run/like-capacity
```

复测和 45 秒确认轮均通过对账，`go vet ./...` 和 `go test -race -count=1 ./...` 通过。 [HTTP 容量测试](https://github.com/mrussss/GoFeed/blob/30e6277d2fe2b875fc4347a095f913f8898ad7f1/backend/internal/video/like_http_capacity_test.go)
