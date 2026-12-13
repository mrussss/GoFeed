<h1 align="center">🎬 GoFeed</h1>

<p align="center"><strong>面向短视频的 Go Feed 系统，聚焦关注流分发、异步点赞写入与高并发读取。</strong></p>

<p align="center">
  <code>Go 1.24</code> · <code>Gin</code> · <code>GORM</code> · <code>Vue 3</code> · <code>TypeScript</code> · <code>MySQL</code> · <code>Redis</code> · <code>Kafka</code>
</p>

<p align="center">
  <a href="#快速启动">🚀 快速启动</a> ·
  <a href="#系统架构">🧩 系统架构</a> ·
  <a href="#演示">🎬 实机演示</a> ·
  <a href="docs/experiments/README.md">📊 性能实验</a>
</p>

[![CI](https://github.com/mrussss/GoFeed/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mrussss/GoFeed/actions/workflows/ci.yml)

基于 [LeoninCS/feedsystem_video_go](https://github.com/LeoninCS/feedsystem_video_go) 二次开发。本仓库重新设计了关注流的混合推拉策略、Kafka 点赞批事务和 Redis 优先读取链路，补充故障验证、性能对照实验与 Vue 播放体验。[来源与授权](#授权)

<a name="演示"></a>

## 🎬 实机演示

| 推荐流与话题入口 | 发布与封面预览 |
| --- | --- |
| [![首页](docs/engineering/screens/home.jpg)](docs/engineering/screens/home.jpg) | [![创作中心](docs/engineering/screens/studio.jpg)](docs/engineering/screens/studio.jpg) |

**从登录到点赞，约 18 秒** · 在本地 Compose 环境用 Chrome 登录、关注作者、上传并发布视频，然后回到推荐流切换作品并点赞。

![GoFeed 实机操作](docs/engineering/screens/tour.gif)

[发现](docs/engineering/screens/discover.jpg) · [评论展开](docs/engineering/screens/comments.jpg) · [搜索结果](docs/engineering/screens/search.jpg) · [作者主页](docs/engineering/screens/profile.jpg) · [手机观看](docs/engineering/screens/mobile.jpg) · [画面来源与许可](tools/demo/credits.md)

## 🎯 项目亮点

- **关注流混合分发** · 全量推送会放大大 V 的发布成本，全量拉取则让读请求遍历所有作者。所有作品都写入作者时间线，Push 作品额外写入活跃粉丝的 Inbox。作者模式使用 9,000 / 10,000 / 11,000 三个阈值实现迟滞，Worker 默认每批扫描 2,000 条关注关系。历史 V1 混合负载下候选写命令比 Pure Push 少 **92.3%**。[分发图](docs/architecture/paths.md#publish)
- **Kafka First 点赞** · 为减少热点视频的行锁竞争，API 将写入交给分区消费者，Kafka 确认后返回 `202 Accepted`。同一视频固定进入四个分区之一，四个消费组成员各自每批最多处理 50 条、最多等待 20 ms。按账号与 `request_id` 幂等，批内合并目标状态，同一 MySQL 事务应用关系与计数，再尽力失效缓存并提交 Offset。提交后重放可按幂等记录跳过已应用命令。Hot-skew 2,000 下每条命令 SQL 调用比同步写入少 **96.1%**。[点赞图](docs/architecture/paths.md#like)
- **Redis First 关注流读取** · 为减少候选传输与重复查库，暖路径通过复合游标和最大堆归并 Inbox 与需 Pull 的作者时间线，每路先读 3 条，再按需补拉。首次打开、翻到活跃区间之前或暖路径不足一页时读取全部关注作者的时间线。实体依次查本地缓存和 Redis，Singleflight 合并重复的批量回源，登录态仍可能读 MySQL 获取点赞状态，索引缺失、裁剪或 Redis 异常时会受控回源。95 Push / 5 Pull、100 VU 时成功吞吐比 Pure Pull 高 **47.5%**。[读取图](docs/architecture/paths.md#read)

## 📊 性能实验

V2 两组 HTTP 对照在单机 i9-14900HX、WSL2、Go 1.24.5（`GOMAXPROCS=8`）上完成。Docker VM 配置 8 vCPU、约 11.7 GiB 内存，使用 MySQL 8.0.46 与 Redis 7.4.11，点赞实验另用 Kafka 4.3.1 单 Broker。SQL 调用按驱动探针统计，含事务开始、查询、执行和提交。V1 分发实验单独列出，不能据此推算当前生产容量。

| 专项 | 归档实测 |
| --- | --- |
| 混合分发 | 历史 V1 混合读写与写多负载中，Hybrid 相比 Pure Push 的候选写命令少 **92.3%**。接续的 Kafka Fanout 实验用 41 条发布积压对照 500 和 2,000 两种批次，常规连接池下排空中位数 **3.68 → 3.07 秒**、Pipeline 次数 **484 → 124**。 [V1 混合分发](docs/experiments/reports/GoFeed_实验总验收与已知边界.md) · [Kafka Fanout](docs/experiments/gofeed-v2-fanout-integration.md) |
| V2 Kafka 点赞 | 以 `e894c9e` 为基准，Hot-skew 2,000 场景的三轮各受理并落库 60,000 条，完整落库吞吐 **1,988.6–1,994.1 条/秒**，每条命令 SQL 调用 **7.749 → 0.304（−96.1%）**。30 臂共对账 632,761 条已受理命令，15 个 Kafka 臂最终 Lag 均归零。另一场景有一轮记录 32 次会话验证 `503`。 [点赞 HTTP 对照](docs/experiments/gofeed-resume-like-http-comparison.md) |
| V2 Redis Feed | 95 Push / 5 Pull、预热前三页、100 VU 时，Hybrid 相比 Pure Pull 成功吞吐 **+47.5%**，P99 **−27.6%**，读取候选 **−56.7%**，Redis 出站 **−46.2%**。50 VU 时成功吞吐 **+38.3%**。 [关注流 HTTP 对照](docs/experiments/gofeed-resume-feed-read-comparison.md) |

结果来自各报告所列版本、负载和统计窗口。[逐轮 CSV、原始日志与校验清单](docs/perf-evidence/README.md) · [性能实验总索引](docs/experiments/README.md)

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

**沿请求查看实现** · [发布与分发](docs/architecture/paths.md#publish) · [点赞受理与重放](docs/architecture/paths.md#like) · [关注流归并与回源](docs/architecture/paths.md#read)

## ✨ 主要功能

- **观看与互动** · 首页「推荐」按发布时间倒序排列，未启用个性化推荐。可切换到关注流，用滚轮、方向键或上下滑动切换作品，空格暂停，M 切换静音。从喜欢、作品、话题、搜索或榜单进入时，播放器沿原列表切换，按 Esc 返回。
- **发现与搜索** · 发现页展示最新作品、热榜（累计互动热度）和点赞榜。侧栏、搜索和视频话题共用发布时的关联数据。搜索支持带或不带 `#` 的关键词。
- **创作与管理** · 发布页支持 MP4 上传、分片续传、预览、选帧或上传封面、填写文案与话题。作者可以查看并删除自己的作品。
- **辅助功能** · 通知中心支持未读数、标记已读与 SSE 重连。侧栏可进入一对一私信，主页提供关注和粉丝列表，设置页可改名、换头像、编辑简介与改密。

<a name="快速启动"></a>

## 🚀 快速启动

使用 Docker Compose 从仓库根目录启动整套服务。默认配置面向单机开发与演示，使用公开开发凭据，宿主机端口只绑定回环地址。可在 `.env` 中设置 `MYSQL_ROOT_PASSWORD`、`MYSQL_DATABASE`、`REDIS_PASSWORD`、`JWT_SECRET` 和 `KAFKA_HOST_PORT`。 [环境变量模板](.env.example)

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

**第一次体验** · 新环境没有视频。注册账号，打开「发布视频」，选择 MP4、封面和标题，在描述里写入 `#旅行`。发布后可从「我的 → 作品」播放，或搜索「旅行」进入话题页。用第二个账号关注作者、点赞，再到「关注」和「我的 → 喜欢」查看结果。

[导入 100 条开放许可视频](docs/engineering/local.md#恢复演示站内容) · [数据卷、配置与排障](docs/engineering/local.md)

<a name="本地开发"></a>

### 🛠️ 本地开发

使用 Go 1.24.5、Node.js 22 和 Docker Compose。在仓库根目录执行开发脚本。

```bash
bash start.sh
```

脚本启动 Compose 依赖，在本机运行 API、Worker 和 Vite。[分步启动、环境覆盖与 Kafka 检查](docs/engineering/local.md#本地启动参数)

## 📚 项目结构

- **一次视频发布**从 [发布事务](backend/internal/video/video_service.go) 开始，[Outbox Relay](backend/internal/video/outbox.go) 投递事件，[Feed 投影](backend/internal/feed/projection.go) 更新作者时间线和活跃 Inbox。
- **一次点赞**从 [受理接口](backend/internal/like/handler.go) 等待 Kafka 确认，[消费者](backend/internal/like/consumer.go) 合批，[批事务](backend/internal/like/batch.go) 提交关系和计数。
- **一页关注流**由 [Redis 候选归并](backend/internal/feed/following_redis.go) 选出候选，[实体缓存](backend/internal/feed/entity_cache.go) 补齐视频信息，[读预算](backend/internal/feed/read_budget.go) 保护受限的 SQL 回源。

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

## 技术文档

[架构与模块](docs/architecture/README.md) · [工程与可靠性](docs/engineering/README.md) · [API 导览](docs/engineering/api.md)

性能实验涵盖 V2 点赞吞吐和 HTTP 容量、Fanout 批次、关注流读取，以及 V1 基线和专项对照。各项报告注明被测版本与负载。 [实验报告](docs/experiments/README.md) · [逐轮数据与复现](docs/perf-evidence/README.md)

## ✅ 开发验证

[CI](.github/workflows/ci.yml) 在 PR 以及推送到 `main`、`master` 时运行。后端检查 Go 格式并执行 `go vet ./...` 和 `go test -race -count=1 ./...`，前端执行 `npm ci` 和 `npm run build`。本地配置默认在 `localhost:6060`（API）和 `localhost:6061`（Worker）提供 pprof。

CI 未运行完整 Compose 集成测试或 k6 压测。[本地验证与故障排查](docs/engineering/README.md)

### 运行限制

- 默认 Kafka 只有一个 Broker，媒体保存在本地目录或 Docker 卷，跨主机部署需另行安排容灾与共享存储。
- 视频投影和点赞异步完成。`202` 表示 Kafka 已确认接收，短时间内列表和计数可能尚未更新。
- 性能结果来自指定版本的单机对照实验，线上容量需按实际数据分布和资源重新验证。

<a name="授权"></a>

### 上游与许可证

核对 [上游提交 7c1c27d](https://github.com/LeoninCS/feedsystem_video_go/tree/7c1c27d179bf22246931d249267a57df8b5cca4b) 时，未在文件树或 README 中找到明确的代码许可证。本仓库未为整个项目另行声明开源许可证。复用或分发前请向相应权利人确认授权。视频与封面按[逐条素材许可及署名](tools/demo/credits.md)处理，站内创作者为虚构角色。
