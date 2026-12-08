<h1 align="center">🎬 GoFeed</h1>

<p align="center"><strong>一个用 Go 和 Vue 3 构建的短视频应用，从视频发布到 Feed 分发。</strong></p>

<p align="center">
  <code>Go 1.24</code> · <code>Vue 3</code> · <code>TypeScript</code> · <code>MySQL</code> · <code>Redis</code> · <code>Kafka</code>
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

- **关注流混合分发** · 每条作品进入 Author Timeline，Push 作者额外写活跃粉丝 Inbox。暖路径归并 Inbox 与当前或曾经采用 Pull 的作者时间线。
- **Redis First 关注流读取** · 缓存关注作者列表，每路先拉 3 条，按复合游标和最大堆归并。时间线缺失或分页超出保留范围时，受控回源 MySQL。
- **Kafka First 点赞** · Kafka 确认接收后返回 `202 Accepted`。同一视频固定进入一个分区，Worker 按 RequestID 去重，并批量提交点赞关系和计数。

[V2 迁移说明](docs/engineering/gofeed-v2.md) · [V2 性能实验](docs/experiments/gofeed-v2.md)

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
| Kafka | 本机 `127.0.0.1:9092`，Compose 网络内 `kafka:19092` |

[默认 Compose](docker-compose.yml) 启动前端、API、Worker、MySQL、Redis 和 Kafka。上传的媒体文件保存在 `backend_uploads` 卷，由 API 通过 `/static/` 提供访问。

**第一次体验**可以注册两个账号，先用其中一个关注另一个，再用作者账号发布视频。回到关注账号打开关注流，就可以试着刷到新作品、点赞和评论。

### 本地开发

使用 Go 1.24.5、Node.js 22 和 Docker Compose。在根目录启动依赖，等待就绪后运行开发脚本。

```bash
bash start.sh
```

[`start.sh`](start.sh) 用 Compose 启动依赖，在本机运行 Go API、Worker 和 Vite。本机 MySQL 通过 `3307` 访问。修改依赖地址或凭据后，请同步更新 [本机配置](backend/configs/config.compose-local.yaml) 或环境变量。

也可以先运行 `docker compose up -d --wait mysql redis kafka-topics`，再分别启动三个进程。

```bash
cd backend && CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd
```

```bash
cd backend && CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd/worker
```

```bash
cd frontend && npm ci && npm run dev
```

#### 本地 Kafka

Kafka 由默认 Compose 启动，`kafka-topics` 负责创建应用 Topic。可在仓库根目录检查分区配置。

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe
```

本地 Kafka 使用单节点 KRaft 和明文连接，数据保存在 `kafka_data` 卷中。

## 系统架构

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

📊 [V1 性能实验报告](docs/experiments/README.md)记录了关注流推拉对照、Feed 读取治理和点赞链路的实验条件与结果。[实验证据](docs/perf-evidence/README.md)提供逐轮数据、日志、执行计划和复现方法。

## 开发验证

[CI](.github/workflows/ci.yml) 在 PR 以及推送到 `main`、`master` 时运行。后端执行 `go vet ./...` 和 `go test -race -count=1 ./...`，前端执行 `npm ci` 和 `npm run build`。本地配置默认在 `localhost:6060`（API）和 `localhost:6061`（Worker）提供 pprof。
