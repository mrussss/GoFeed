# GoFeed

GoFeed 是一个基于 Go 和 Vue 3 的短视频应用。用户可以浏览视频流、发布作品、关注创作者，并通过点赞、评论和私信互动。

## 主要功能

- **视频浏览** · 沉浸式播放，支持最新流、关注流、点赞榜、热榜和按话题浏览。
- **作品发布** · 视频和封面上传、分片上传与断点续传、作品管理。
- **账号与社交** · 注册登录、个人主页、关注与粉丝列表、点赞、评论和私信。
- **通知** · 后端提供评论、提及和关注通知，以及通知列表、未读统计和 SSE 接口。

## 快速启动

在仓库根目录运行 Docker Compose。需要自定义账号密码、库名或 JWT 密钥时，可先复制 [.env.example](.env.example) 为 `.env` 并修改对应值。

```bash
docker compose up -d --build
curl -fsS http://localhost:8080/healthz
```

| 入口 | 默认地址 |
| --- | --- |
| 视频站点 | <http://localhost:5173> |
| Go API | <http://localhost:8080> |
| RabbitMQ 管理台 | <http://localhost:15672>，凭据由 `RABBITMQ_USER` 和 `RABBITMQ_PASS` 配置 |

[默认 Compose](docker-compose.yml) 启动前端、API、Worker、MySQL、Redis 和 RabbitMQ。上传的媒体文件保存在 `backend_uploads` 卷，由 API 通过 `/static/` 提供访问。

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
| [docs/](docs/README.md) | 系统架构、模块设计、可靠性、故障处理和性能实验 |
| `test/` | Postman 集合及关注流分发实验数据 |
| `.github/workflows/` | CI 配置 |

## 开发验证

[CI](.github/workflows/ci.yml) 在 PR 以及推送到 `main`、`master` 时运行。后端执行 `go vet ./...` 和 `go test -race -count=1 ./...`，前端执行 `npm ci` 和 `npm run build`。本地配置默认在 `localhost:6060`（API）和 `localhost:6061`（Worker）提供 pprof。
