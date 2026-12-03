<h1 align="center">🎬 GoFeed</h1>

<p align="center"><strong>一个用 Go 和 Vue 3 构建的短视频应用，从视频发布到 Feed 分发。</strong></p>

<p align="center">
  <code>Go 1.24</code> · <code>Vue 3</code> · <code>TypeScript</code> · <code>MySQL</code> · <code>Redis</code> · <code>RabbitMQ</code>
</p>

<p align="center">
  <a href="#快速启动">🚀 快速启动</a> ·
  <a href="#系统架构">🧩 系统架构</a> ·
  <a href="#api-导览">🔌 API 导览</a> ·
  <a href="docs/experiments/README.md">📊 性能实验</a>
</p>

## 主要功能

- 🎥 **刷视频** · 沉浸式滚动播放，切换最新流、关注流、点赞榜与热榜，也可以按话题浏览。
- 📤 **发作品** · 上传视频和封面，大文件支持分片、校验、失败重试和断点续传。
- 💬 **找创作者** · 从作品进入作者主页，关注、点赞、评论，也可以向关注或粉丝列表中的用户发私信。
- 🔔 **接收通知** · 后端提供评论、`@提及` 和关注通知，支持查询未读数、标记已读和通过 SSE 接收事件。

## 🎯 项目亮点

- **关注流混合分发** · Worker 按发布时确定的策略写入粉丝 Inbox 或作者 Outbox。读取时归并两路候选并去重，用毫秒时间戳和视频 ID 组成游标，处理同一毫秒发布多条视频的情况。[分发与读取链路](docs/architecture/README.md#主要链路)
- **关注流回源与分页校验** · Redis 超时、候选不足或页内缺项时，回到 MySQL 查询整页。在测试账号关注 500 位作者的专项实验里，优化后的暖缓存首屏从每请求 4 条 SQL 降到 3 条。[实验条件与逐轮结果](docs/experiments/reports/GoFeed_Following候选完整性优化与验收.md)
- **点赞异步处理** · API 将点赞命令写入 MySQL Outbox 后返回 `202 Accepted`，客户端可用同一个 `request_id` 重试。Worker 按视频分区批量更新点赞关系和计数，并跳过过期或重复的状态更新。[写入与重试细节](docs/engineering/README.md#写入与消息投递)

## 快速启动

使用 Docker Compose 从仓库根目录启动整套服务。需要自定义账号密码、库名或 JWT 密钥时，可先复制 [.env.example](.env.example) 为 `.env` 并修改对应值。

```bash
docker compose up -d --build --wait
curl -fsS http://localhost:8080/healthz
```

| 入口 | 默认地址 |
| --- | --- |
| 视频站点 | <http://localhost:5173> |
| Go API | <http://localhost:8080> |
| RabbitMQ 管理台 | <http://localhost:15672>，凭据由 `RABBITMQ_USER` 和 `RABBITMQ_PASS` 配置 |

[默认 Compose](docker-compose.yml) 启动前端、API、Worker、MySQL、Redis 和 RabbitMQ。上传的媒体文件保存在 `backend_uploads` 卷，由 API 通过 `/static/` 提供访问。

**第一次体验**可以注册两个账号，先用其中一个关注另一个，再用作者账号发布视频。回到关注账号打开关注流，就可以试着刷到新作品、点赞和评论。

### 本地开发

使用 Go 1.24.5、Node.js 22 和 Docker Compose。在根目录启动依赖，等待就绪后运行开发脚本。

```bash
docker compose up -d --wait mysql redis rabbitmq
START_REDIS=0 START_RABBITMQ=0 CONFIG_PATH=configs/config.compose-local.yaml bash start.sh
```

[`start.sh`](start.sh) 在本机运行 Go API、Worker 和 Vite。脚本自身可启动 RabbitMQ 容器，也可调用本机的 `redis-server`。上面的命令统一使用 Compose 提供的依赖，本机 MySQL 通过 `3307` 访问。若修改了 Compose 的依赖凭据，也要在启动本机 API 和 Worker 的 shell 中导出对应环境变量，或更新 [本机配置](backend/configs/config.compose-local.yaml)。

也可以分别在三个终端从仓库根目录运行各进程：

```bash
cd backend && CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd
```

```bash
cd backend && CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd/worker
```

```bash
cd frontend && npm ci && npm run dev
```

## 系统架构

```mermaid
flowchart LR
    Browser[浏览器] --> Frontend[Vue 3 前端]
    Frontend -->|HTTP /api| API[Go API]
    API -->|业务读写与 Outbox| MySQL[(MySQL)]
    API -->|缓存与 Feed 索引查询| Redis[(Redis)]
    API -->|媒体上传和读取| Media[(本地目录或 Docker 卷)]
    MySQL -->|待投递命令和事件| Worker[Go Worker]
    Worker -->|Relay 投递| MQ[RabbitMQ]
    MQ -->|点赞命令和视频事件| Worker
    Worker -->|批量应用点赞| MySQL
    Worker -->|更新 Feed 索引和失效缓存| Redis
    API -->|评论和关注事件| MQ
    MQ -->|通知事件| API
```

- **Go API** 使用 Gin 和 GORM，处理 HTTP 请求、JWT 鉴权、媒体上传和 Feed 查询。评论和关注同步写入 MySQL，提交后发布通知事件。通知消费者与 SSE 接口运行在 API 进程内。
- **Go Worker** 投递 MySQL Outbox 中的点赞命令和视频事件，消费 RabbitMQ 消息，批量应用点赞，并维护 Redis 全局时间线和关注流索引。
- **Vue 前端** 通过 `/api` 访问后端。开发时由 Vite 代理，容器部署时由 Nginx 代理。

## API 导览

以下路径以 Go API 为准。通过前端入口访问时，使用 `/api` 前缀。

| 路径 | 功能 |
| --- | --- |
| `/account/*` | 注册、登录、刷新 Token、退出、改名改密、资料和个人主页 |
| `/video/*` | 普通与分片上传、封面、发布、删除、详情和作者作品 |
| `/feed/listLatest`、`/feed/listByFollowing` | 最新流与登录后的关注流。首屏省略游标，翻页时成对传入 `latest_time` 和 `id_before`，值来自上一页的 `next_time` 和 `next_id_before`。 |
| `/feed/listLikesCount`、`/feed/listByPopularity`、`/feed/listByTag` | 点赞榜、热榜和话题流 |
| `/like/*` | 点赞和取消点赞的异步受理、点赞状态、已赞视频 |
| `/comment/*`、`/social/*` | 发布和删除评论、`@username` 提及、关注与取关、粉丝和关注列表 |
| `/message/*`、`/notification/*` | 私信、通知列表、未读统计和标记已读。`GET /notification/stream` 提供 SSE 通知。 |

接口方法与鉴权以 [Gin 路由](backend/internal/http/router.go) 和 [通知路由](backend/internal/worker/ssehub.go) 为准。可导入 [Postman 集合](test/postman.json) 进行手工调试。集合里的旧 Feed 示例需要按上表调整游标字段。

## 目录与文档

| 路径 | 内容 |
| --- | --- |
| `backend/` | API 和 Worker 入口、业务模块、基础设施与 Go 测试 |
| [frontend/](frontend/README.md) | Vue 页面、API 客户端、路由、前端开发与构建 |
| [docs/](docs/README.md) | [系统架构与模块设计](docs/architecture/README.md)、[可靠性与故障处理](docs/engineering/README.md) |
| `test/` | Postman 集合及关注流分发实验数据 |
| `.github/workflows/` | CI 配置 |

📊 [性能实验报告](docs/experiments/README.md)记录了关注流推拉对照、Feed 读取治理和点赞链路的实验条件与结果。[实验证据](docs/perf-evidence/README.md)提供逐轮数据、日志、执行计划和复现方法。

## 开发验证

[CI](.github/workflows/ci.yml) 在 PR 以及推送到 `main`、`master` 时运行。后端执行 `go vet ./...` 和 `go test -race -count=1 ./...`，前端执行 `npm ci` 和 `npm run build`。本地配置默认在 `localhost:6060`（API）和 `localhost:6061`（Worker）提供 pprof。
