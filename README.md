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

GoFeed 重做了关注流分发与读取、点赞异步写入和相应的故障验证。

## 🎯 项目亮点

- **关注流混合分发** · 所有作品都写入作者时间线，Push 作品额外写入活跃粉丝的 Inbox。作者模式使用 9,000 / 10,000 / 11,000 三个阈值实现迟滞，Worker 默认每批扫描 2,000 条关注关系。
- **Kafka First 点赞** · Kafka 确认后返回 `202 Accepted`。同一视频固定进入四个分区之一，四个消费组成员各自每批最多处理 50 条、最多等待 20 ms。按账号与 `request_id` 幂等，批内合并目标状态，同一 MySQL 事务应用关系与计数，再尽力失效缓存并提交 Offset。
- **Redis First 关注流读取** · 暖路径通过复合游标和最大堆归并 Inbox 与需 Pull 的作者时间线，每路先读 3 条，再按需补拉。首次打开、翻到活跃区间之前或暖路径不足一页时读取全部关注作者的时间线。候选和静态视频实体受益于暖缓存，登录态仍可能读 MySQL 获取点赞状态，索引缺失、裁剪或 Redis 异常时会受控回源。

| 专项 | 归档实测 |
| --- | --- |
| 混合分发 | 历史 V1 混合读写与写多负载中，Hybrid 相比 Pure Push 的候选写命令少 **92.3%**。接续的 Kafka Fanout 实验用 41 条发布积压对照 500 和 2,000 两种批次，常规连接池下排空中位数 **3.68 → 3.07 秒**、Pipeline 次数 **484 → 124**。 [V1 混合分发](docs/experiments/reports/GoFeed_实验总验收与已知边界.md) · [Kafka Fanout](docs/experiments/gofeed-v2-fanout-integration.md) |
| Kafka 点赞 | 以 `e894c9e` 为基准，Hot-skew 2,000 场景的三轮各受理并落库 60,000 条，完整落库吞吐 **1,988.6–1,994.1 条/秒**，每条命令 SQL 调用 **7.749 → 0.304（−96.1%）**。30 臂共对账 632,761 条已受理命令，15 个 Kafka 臂最终 Lag 均归零。另一场景有一轮记录 32 次会话验证 `503`。 [点赞 HTTP 对照](docs/experiments/gofeed-resume-like-http-comparison.md) |
| Redis Feed | 95 Push / 5 Pull、预热前三页、100 VU 时，Hybrid 相比 Pure Pull 成功吞吐 **+47.5%**，P99 **−27.6%**，读取候选 **−56.7%**，Redis 出站 **−46.2%**。50 VU 时成功吞吐 **+38.3%**。 [关注流 HTTP 对照](docs/experiments/gofeed-resume-feed-read-comparison.md) |

结果来自各报告所列版本、负载和统计窗口。封版整理沿用这些原始记录。 [性能实验总索引](docs/experiments/README.md)

## ✨ 主要功能

- **观看与互动** · 首页「推荐」按发布时间倒序排列，未启用个性化推荐。可切换到关注流，用滚轮、方向键或上下滑动切换作品，空格暂停，M 切换静音。详情页复用播放器、点赞、评论及分享。
- **发现与搜索** · 发现页展示最新作品、热榜（累计互动热度）和点赞榜。搜索从 MySQL 查询视频、用户和话题，可进入话题流与作者主页。
- **创作与管理** · 发布页支持 MP4 上传、分片续传、预览、选帧或上传封面、填写文案与话题。作者可以查看并删除自己的作品。
- **消息与账号** · 通知中心支持未读数、标记已读与 SSE 重连。主页提供关注、粉丝和一对一文本私信入口，设置页可改名、换头像、编辑简介与改密。

![首页播放实拍](docs/engineering/screens/home.jpg)
![发现页实拍](docs/engineering/screens/discover.jpg)

[评论展开](docs/engineering/screens/comments.jpg) · [搜索结果](docs/engineering/screens/search.jpg) · [作者主页](docs/engineering/screens/profile.jpg) · [发布工作台](docs/engineering/screens/studio.jpg) · [手机观看](docs/engineering/screens/mobile.jpg) · [画面来源与许可](tools/demo/credits.md)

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

MySQL、Redis、Kafka 和上传文件保存在各自的命名卷，停止服务会保留这些数据。MySQL 已有数据卷时，修改 `MYSQL_ROOT_PASSWORD` 不会重置卷内密码。留空 `JWT_SECRET` 会生成进程临时密钥，重启后旧访问令牌失效，客户端可凭有效的 Refresh Token 换取新令牌。正式部署需配置稳定的高熵 JWT 密钥和独立凭据。

`/healthz` 检查 API 是否存活，Worker 健康检查确认进程存在。Compose 让 Worker 等待 API 完成 MySQL 迁移并开始服务，Kafka Offset 和 Redis READY 仍需分别查看。 [故障排查与运行边界](docs/engineering/README.md)

### 恢复演示站内容

当前开发实例已有 100 条作品。打开 [首页](http://127.0.0.1:5173/)，搜索「海」或进入 [发现](http://127.0.0.1:5173/discover)。登录 **随风看世界** 可查看 [关注流](http://127.0.0.1:5173/following)。在仓库根目录运行 `cat .run/demo-password` 获取本机随机密码。13 个演示账号共用此密码，仅限本地演示。另行注册账号即可独立体验发布与互动。

**新 clone 不包含视频、数据库或密码。** 在 Linux 上使用独立开发实例，先按上方命令启动 Compose，再准备 Go 1.24.5、Python 3.10+、支持 libx264 的 FFmpeg 和 ffprobe。首次运行需要访问 Wikimedia Commons，建议至少预留 3 GiB 空间。

```bash
python3 -m venv .run/demoenv
source .run/demoenv/bin/activate
python3 -m pip install requests 'Pillow>=10'
bash tools/demo/prepare.sh
```

脚本依次执行以下步骤。导入期间请勿同时使用演示账号登录，遇到限流会等待后继续。

1. `python3 tools/demo/prepare.py` 根据 [审核清单](tools/demo/sources.json) 下载并核对原件 SHA-256，转为无声 H.264 MP4，保留画面比例，提取封面。原件变化会中止，需重新审核。日常启动无需下载。
2. `bash tools/demo/accounts.sh` 在 API 容器中调用账号服务，创建或核验 12 名虚拟创作者和 1 名演示观众，生成原创头像。同名账号的密码或简介不符时停止。
3. `python3 tools/demo/seed.py 5` 先导入五条，随后 `python3 tools/demo/seed.py` 补齐。通过真实 API 上传、发布、关注、评论和点赞，等待 Worker 落库。保留同一实例的 `.run/demo-materials/state.json` 和密码即可续跑。发布状态不明时先核对作者作品与上传路径，避免清空状态重复发布。
4. `docker compose up -d --no-deps --build --wait frontend` 打包本实例按播放路径生成的 `frontend/public/credits.json`，随后 `python3 tools/demo/verify.py` 核对最新流分页、作品归属、媒体及封面哈希、Range、署名、头像和互动统计。

本次导入覆盖自然 16、旅行 15、科技 14、萌宠 14、美食 12、生活与城市 11、汽车 9、运动 9。48 条关注、73 条评论和 302 个点赞均为演示互动，与历史性能实验分开。作品页的「素材来源」可查看原作者、文件页、许可和处理说明。[逐条署名](tools/demo/credits.md) 收录 CC0 12 条、CC BY 32 条、CC BY-SA 56 条，视频与封面沿用各自原许可。

`.run/demo-materials/` 保存本机原件、分类成片、封面、头像、manifest.json 与 credits.md，本次筛选的淘汰记录在 rejected.json。站点从 Compose 的 `backend_uploads` 卷播放。备份时需同时保留数据卷、上传卷、对应的导入状态、密码及署名映射。请勿将密码和本地媒体提交到 Git，勿在压测实例上执行导入。

<a name="本地开发"></a>

### 🛠️ 本地开发

使用 Go 1.24.5、Node.js 22 和 Docker Compose。在仓库根目录执行开发脚本。

```bash
bash start.sh
```

脚本用 Compose 启动依赖，在本机构建并运行 Go API 和 Worker，同时启动 Vite。本机 Go 进程依次使用环境变量、根目录 `.env` 和 YAML 中的值。脚本会按 `KAFKA_HOST_PORT` 连接宿主机 Kafka，也可显式设置 `KAFKA_BROKERS`。`CONFIG_PATH` 相对于 `backend/`，显式配置文件缺失会终止启动。 [开发脚本](start.sh) · [本机配置](backend/configs/config.compose-local.yaml)

`START_KAFKA=0` 跳过 Compose 依赖启动，`START_REDIS=0` 可同时禁用脚本启动的独立 Redis。脚本启动的独立 Redis 随脚本退出，已经运行的 Redis 继续由原进程管理。默认保留 Compose 依赖，`STOP_DOCKER=1` 会停止该 Compose 项目的依赖容器。也可用 `START_FRONTEND=0` 或 `START_WORKER=0` 关闭相应进程。

也可以先在根目录启动依赖并初始化 Topic，再用三个终端分别从根目录启动应用进程。

```bash
docker compose up -d --wait mysql redis kafka
docker compose run --rm --no-deps kafka-topics
```

```bash
cd backend && GOFEED_ENV_FILE=../.env CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd
```

```bash
cd backend && GOFEED_ENV_FILE=../.env CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd/worker
```

```bash
cd frontend && npm ci && npm run dev
```

#### 📨 本地 Kafka

Kafka 由默认 Compose 启动，`kafka-topics` 负责创建应用 Topic。可在仓库根目录检查分区配置。

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe
```

本地 Kafka 使用单节点 KRaft 和明文连接。默认构建用国内 Go 代理，其他网络环境可通过后端镜像的 `GOPROXY` 和 `GOSUMDB` 构建参数覆盖，例如 `docker compose build --build-arg GOPROXY=https://proxy.golang.org,direct --build-arg GOSUMDB=sum.golang.org backend worker`。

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

<a name="api-导览"></a>

## 🔌 API 导览

以下路径以 Go API 为准。通过前端入口访问时，使用 `/api` 前缀。除 SSE 和健康检查等 GET 入口外，下表列出的应用接口使用 POST。

| 路径 | 功能 |
| --- | --- |
| `/account/*` | 注册、登录、刷新 Token、退出、改名改密、资料和个人主页 |
| `/video/*` | 普通与分片上传、封面、发布、删除、详情和作者作品 |
| `/feed/listLatest`、`/feed/listByFollowing` | 最新流与登录后的关注流。首屏传 `{"limit":10}`，翻页时成对传入 `latest_time`（Unix 毫秒）和 `id_before`，值来自上一页的 `next_time` 和 `next_id_before`。 |
| `/feed/listLikesCount`、`/feed/listByPopularity`、`/feed/listByTag` | 点赞榜、热榜和话题流 |
| `/like/*` | 点赞和取消点赞需要 `request_id`、`video_id`、`desired_liked`。同一操作重试时复用原请求字段。通过 `/like/isLiked` 和 `/like/listMyLikedVideos` 查询已应用的状态。 |
| `/comment/*`、`/social/*` | 发布和删除评论、`@username` 提及、关注与取关、粉丝和关注列表 |
| `/message/*`、`/notification/*` | 私信、通知列表、未读统计和标记已读。`GET /notification/stream` 提供 SSE 通知。 |

接口方法与鉴权以 [Gin 路由](backend/internal/http/router.go) 和 [通知路由](backend/internal/notification/sse.go) 为准。可导入 [Postman 集合](tools/postman/collection.json) 进行手工调试。最新流示例会保存并在下一次请求中使用复合游标。

## 📚 目录与文档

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

性能实验涵盖 V2 点赞吞吐和 HTTP 容量、Fanout 批次、关注流读取，以及 V1 基线和专项对照。各项报告注明被测版本与负载。 [实验报告](docs/experiments/README.md) · [逐轮数据与复现](docs/perf-evidence/README.md)

## ✅ 开发验证

[CI](.github/workflows/ci.yml) 在 PR 以及推送到 `main`、`master` 时运行。后端检查 Go 格式并执行 `go vet ./...` 和 `go test -race -count=1 ./...`，前端执行 `npm ci` 和 `npm run build`。本地配置默认在 `localhost:6060`（API）和 `localhost:6061`（Worker）提供 pprof。

### 业务接口补充

通过 Web 访问时路径前加 `/api`。以下均为 POST JSON，登录请求使用 `Authorization: Bearer <token>`。

| 路径 | 参数与约束 | 结果 |
|---|---|---|
| /account/changePassword | 登录后提交 old_password、new_password，密码非空且不超过 72 字节 | 撤销会话，需重新登录 |
| /account/refresh | refresh_token，数据库记录 7 天有效期，旧记录无有效期需重新登录 | 新访问令牌 |
| /account/updateProfile | 登录后传 bio，空串可清空，最多 255 字 | 更新简介 |
| /search/all | keyword 为 1–64 字，limit 默认 20、最高 30 | videos、users、tags，分别匹配标题或描述、用户名、话题名 |
| /video/displayMeta | video_ids 为 1–50 个正整数 | items 含 video_id、author、comment_count、is_following，匿名关注状态为 false |
| /social/isFollowing | 登录后传 vlogger_id | is_following |
| /comment/list | video_id，续页传上次 next_cursor 对象 | items 按时间、ID 倒序，每页 20 条，含 total、has_more、next_cursor |
| /comment/publish | 登录后传 video_id、content，去空白后 1–500 字 | comment、avatar_url |
| /message/send | 登录后传 to_id、content，限其他有效账号和 1–1000 字 | 新消息 |

普通上传和分片完成均返回同源 /static 路径。分片使用每片及整文件 MD5。发布仅接受本人上传的视频与封面，文件签名检查不保证所有编码都能在浏览器解码。删除作品时清理关联评论、点赞与标签关系，保留媒体文件以免误删复用资源。旧版 /comment/listAll 仍可用。
