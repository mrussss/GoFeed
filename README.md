<h1 align="center">🎬 GoFeed</h1>

<p align="center"><strong>面向短视频的 Go Feed 系统，聚焦关注流分发、异步点赞写入与高并发读取。</strong></p>

<p align="center">
  <code>Go 1.24</code> · <code>Gin</code> · <code>GORM</code> · <code>Vue 3</code> · <code>TypeScript</code> · <code>MySQL</code> · <code>Redis</code> · <code>Kafka</code>
</p>

<p align="center">
  <a href="#演示">🎬 实机演示</a> ·
  <a href="#快速启动">🚀 快速启动</a> ·
  <a href="#系统架构">🧩 系统架构</a> ·
  <a href="#性能实验">📊 性能实验</a> ·
  <a href="https://github.com/mrussss/GoFeed/actions/workflows/ci.yml"><img align="middle" src="https://github.com/mrussss/GoFeed/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
</p>

<a name="演示"></a>

## 🎬 实机演示

| 推荐流与话题入口 | 发布与封面预览 |
| --- | --- |
| [![首页](docs/engineering/screens/home.jpg)](docs/engineering/screens/home.jpg) | [![创作中心](docs/engineering/screens/studio.jpg)](docs/engineering/screens/studio.jpg) |

**18 秒实机录屏** · 登录 → 关注作者 → 上传并发布视频 → 切换作品 → 点赞

![GoFeed 实机操作](docs/engineering/screens/tour.gif)

[发现](docs/engineering/screens/discover.jpg) · [评论展开](docs/engineering/screens/comments.jpg) · [搜索结果](docs/engineering/screens/search.jpg) · [作者主页](docs/engineering/screens/profile.jpg) · [手机观看](docs/engineering/screens/mobile.jpg) · [画面来源与许可](tools/demo/credits.md)

## 🎯 核心设计

### 01 · 混合推拉分发

粉丝越多，发布时逐一推送的成本越高。反过来，如果每次打开关注流都要遍历全部作者，读取成本又会随关注数增长。

GoFeed 将所有作品写入作者时间线。普通作者的作品还会推送到活跃粉丝的收件箱（Inbox），大 V 的作品则在读取时合并。系统以 10,000 名粉丝为初始分界，后续用 9,000 和 11,000 两个阈值避免频繁切换。[查看分发流程](docs/architecture/paths.md#publish)

### 02 · Kafka First 点赞

热门视频的点赞集中更新同一行计数，容易引发行锁竞争。Go API 按视频 ID 将命令写入 Kafka，收到确认后返回 `202 Accepted`。同一视频进入同一分区，Worker 每批最多处理 50 条，最多等待 20 ms。

Worker 按账号和 `request_id` 去重，在同一笔 MySQL 事务中写入幂等记录、点赞关系和计数。事务提交后，Worker 尝试清除相关缓存，再提交 Kafka Offset。即使此时发生重放，已处理的请求也不会重复计数。[查看点赞与重放流程](docs/architecture/paths.md#like)

### 03 · Redis First 关注流读取

用户再次打开关注流时，系统优先归并 Inbox 和需要拉取的作者时间线。每路先取 3 条候选，用最大堆按时间和视频 ID 排序，按需补取。首次访问、翻到活跃期之前或候选不足一页时，系统改查全部关注作者的时间线。

选出候选后，系统依次查询进程内缓存和 Redis，用 Singleflight 合并重复的批量回源请求。索引缺失或 Redis 异常时，系统限制回源并发和等待时间，保护 MySQL 连接池。[查看读取流程](docs/architecture/paths.md#read)

<a name="性能实验"></a>

## 📊 性能实验

| 对照实验 | 测试负载 | 主要结果 |
| --- | --- | --- |
| [V1 混合分发](docs/experiments/reports/GoFeed_实验总验收与已知边界.md) | 历史混合读写、写多两种负载，Hybrid 对比 Pure Push | 候选写命令减少 **92.3%** |
| [V2 Kafka Fanout](docs/experiments/gofeed-v2-fanout-integration.md) | 41 条发布积压，常规连接池，每批扫描 500 → 2,000 条关注关系 | 排空时间中位数 **3.68 → 3.07 秒**，Pipeline 次数 **484 → 124** |
| [V2 Kafka 点赞](docs/experiments/gofeed-resume-like-http-comparison.md) | Hot-skew 目标到达率 2,000 条/秒，Kafka 对比同步写入 | 每条命令 SQL 调用 **7.749 → 0.304（−96.1%）**，完整落库吞吐 **1,988.6–1,994.1 条/秒** |
| [V2 Redis Feed](docs/experiments/gofeed-resume-feed-read-comparison.md) | 95 Push / 5 Pull，预热前三页，100 VU，Hybrid 对比 Pure Pull | 成功吞吐 **+47.5%**，P99 延迟 **−27.6%**，候选读取量 **−56.7%**，Redis 出站流量 **−46.2%** |

<details>
<summary>实验环境、统计口径与异常记录</summary>

- **环境** · V2 点赞与关注流 HTTP 对照使用单机 i9-14900HX、WSL2、Go 1.24.5（`GOMAXPROCS=8`）。Docker VM 配置 8 vCPU、约 11.7 GiB 内存，运行 MySQL 8.0.46 和 Redis 7.4.11。点赞实验另用 Kafka 4.3.1 单 Broker。
- **点赞** · 以 `e894c9e` 为基准，Hot-skew 2,000 三轮各受理并落库 60,000 条命令。SQL 调用由驱动探针统计，含事务开始、查询、执行和提交。
- **对账** · 30 组实验共核对 632,761 条已受理命令，15 组 Kafka 实验最终 Lag 均为零。Hot 1,200 的第二轮 Kafka 实验中，Redis 会话验证返回了 32 次 HTTP `503`。
- **关注流** · 同样的 95 Push / 5 Pull 配比下，50 VU 时成功吞吐提升 **38.3%**。各轮结果仅适用于报告所列版本、负载和统计窗口。

</details>

[实验报告与复现步骤](docs/experiments/README.md) · [逐轮 CSV、原始日志与校验清单](docs/perf-evidence/README.md)

<a name="系统架构"></a>

## 🧩 系统架构

```mermaid
flowchart LR
    Browser[浏览器] --> Frontend[Vue 3 前端]
    Frontend -->|HTTP /api| API[Go API]
    API -->|业务读写与 Outbox| MySQL[(MySQL)]
    API -->|缓存与 Feed 索引查询| Redis[(Redis)]
    API -->|媒体上传和读取| Media[(本地目录或 Docker 卷)]
    MySQL -->|待投递视频事件| Worker[Go Worker]
    Worker -->|Relay 投递| MQ[Kafka]
    MQ -->|点赞命令和视频事件| Worker
    Worker -->|批量应用点赞| MySQL
    Worker -->|更新 Feed 索引和失效缓存| Redis
    API -->|点赞命令、评论和关注事件| MQ
    MQ -->|通知事件| API
```

- **Go API** 使用 Gin 和 GORM，处理 HTTP 请求、JWT 鉴权、媒体上传和 Feed 查询。评论和关注同步写入 MySQL，提交后发布通知事件。通知消费者与 SSE 接口运行在 API 进程内。
- **Go Worker** 投递 MySQL Outbox 中的视频事件，通过 Kafka 消费组维护 Redis 时间线与 Inbox，并批量应用点赞。
- **Vue 前端** 通过 `/api` 访问后端。开发时由 Vite 代理，容器部署时由 Nginx 代理。

## ✨ 主要功能

- **连续播放** · 推荐流按发布时间倒序展示，关注流只看已关注作者。从喜欢、作品、话题、搜索或榜单进入播放器，可沿原列表切换，按 `Esc` 返回。
- **发现与搜索** · 浏览最新作品、热榜和点赞榜。搜索「旅行」或「#旅行」，都能进入与侧栏、视频描述相同的话题页。
- **创作与管理** · 上传 MP4，支持分片续传、预览、选帧或上传封面。发布时可添加话题，发布后可在个人主页管理作品。
- **互动与消息** · 点赞、评论、关注作者，查看粉丝列表，从侧栏进入私信。通知中心支持未读计数、标记已读和 SSE 重连。

**播放快捷键** · 滚轮、上下滑动或 `↑` `↓` 切换作品，空格暂停或继续，`M` 切换静音。

<a name="快速启动"></a>

## 🚀 快速启动

安装 Docker Compose 后，在仓库根目录执行以下命令。默认配置使用公开开发凭据，端口仅绑定本机回环地址。[环境变量模板](.env.example)

```bash
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

| 入口 | 默认地址 |
| --- | --- |
| 视频站点 | <http://127.0.0.1:5173> |
| Go API | <http://127.0.0.1:8080> |
| MySQL / Redis | 本机 `127.0.0.1:3307` / `127.0.0.1:6379` |
| Kafka | 本机 `127.0.0.1:9092`，Compose 网络内 `kafka:19092` |

[默认 Compose](docker-compose.yml) 启动前端、API、Worker、MySQL、Redis 和 Kafka。上传的媒体文件保存在 `backend_uploads` 卷，由 API 通过 `/static/` 提供访问。

### 第一次体验

新环境没有视频。可以[导入 100 条开放许可视频](docs/engineering/local.md#恢复演示站内容)，也可以自己发布一条。

1. 注册账号，点击「发布视频」，选择 MP4 和封面，填写标题，在描述中加入 `#旅行`。
2. 发布后，打开「我的 → 作品」播放视频，或搜索「旅行」进入话题页。
3. 用另一个账号关注作者并点赞，分别到「关注」和「我的 → 喜欢」查看结果。

[数据卷、配置与排障](docs/engineering/local.md)

<a name="本地开发"></a>

### 🛠️ 本地开发

使用 Go 1.24.5、Node.js 22 和 Docker Compose。在仓库根目录执行开发脚本。

```bash
bash start.sh
```

脚本启动 Compose 依赖，在本机运行 API、Worker 和 Vite。[分步启动、环境覆盖与 Kafka 检查](docs/engineering/local.md#本地启动参数)

## 📚 项目结构与源码导读

| 源码导读 | 按执行顺序阅读 |
| --- | --- |
| 发布视频 | [发布事务](backend/internal/video/video_service.go) → [Outbox Relay](backend/internal/video/outbox.go) → [Feed 投影](backend/internal/feed/projection.go) |
| 点赞 | [受理接口](backend/internal/like/handler.go) → [分区消费](backend/internal/like/consumer.go) → [批事务](backend/internal/like/batch.go) |
| 读取关注流 | [候选归并](backend/internal/feed/following_redis.go) → [实体缓存](backend/internal/feed/entity_cache.go) → [回源预算](backend/internal/feed/read_budget.go) |

| 路径 | 内容 |
| --- | --- |
| [`backend/cmd/`](backend/cmd/) | API 与 Worker 进程入口 |
| [`backend/internal/like/`](backend/internal/like/) | 点赞命令受理、分区消费、幂等与批事务 |
| [`backend/internal/video/`](backend/internal/video/) · [`backend/internal/feed/`](backend/internal/feed/) | 视频发布与事务 Outbox、时间线投影和 Feed 读取 |
| [`backend/internal/notification/`](backend/internal/notification/) · [`backend/internal/infra/`](backend/internal/infra/) | Kafka 通知、SSE 及 Kafka、Redis 客户端 |
| [frontend/](frontend/README.md) | Vue 页面、API 客户端、路由、前端开发与构建 |
| [docs/](docs/README.md) | [系统架构与模块设计](docs/architecture/README.md)、[可靠性与故障处理](docs/engineering/README.md) |
| [Postman](tools/postman/collection.json) | 手工接口调试集合 |
| `.github/workflows/` | CI 配置 |

## 📖 技术文档

[架构与模块](docs/architecture/README.md) · [工程与可靠性](docs/engineering/README.md) · [API 导览](docs/engineering/api.md) · [实验报告](docs/experiments/README.md) · [原始证据](docs/perf-evidence/README.md)

## ✅ 开发验证

[CI](.github/workflows/ci.yml) 在 PR 以及推送到 `main`、`master` 时运行。后端检查 Go 格式并执行 `go vet ./...` 和 `go test -race -count=1 ./...`，前端执行 `npm ci` 和 `npm run build`。本地配置默认在 `localhost:6060`（API）和 `localhost:6061`（Worker）提供 pprof。

CI 未运行完整 Compose 集成测试或 k6 压测。[本地验证与故障排查](docs/engineering/README.md)

### 运行限制

- 默认 Kafka 只有一个 Broker，媒体保存在本地目录或 Docker 卷，跨主机部署需另行安排容灾与共享存储。
- 视频投影和点赞异步完成。`202` 表示 Kafka 已确认接收，短时间内列表和计数可能尚未更新。
- 性能结果来自指定版本的单机对照实验，线上容量需按实际数据分布和资源重新验证。

<a name="授权"></a>

### 上游与许可证

上游项目为 [LeoninCS/feedsystem_video_go](https://github.com/LeoninCS/feedsystem_video_go)。[核查版本](https://github.com/LeoninCS/feedsystem_video_go/tree/7c1c27d179bf22246931d249267a57df8b5cca4b)未注明代码许可证，本仓库也未另行声明整体许可。复用或分发前请向相应权利人确认授权。

视频与封面遵循[各自的许可与署名要求](tools/demo/credits.md)。站内创作者为虚构角色。
