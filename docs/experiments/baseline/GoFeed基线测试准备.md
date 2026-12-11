# 基线测试准备

| 项目 | 记录 |
| --- | --- |
| 日期 | 2026-11-16 |
| 代码版本 | 基线准备检查以 `7c1c27d179bf22246931d249267a57df8b5cca4b` 为准 |
| 范围 | 服务和依赖盘点、已有测试、最新 Feed 源码和 Postman 检查 |
| 类型与结论 | 静态核验。已确认基线启动条件和接口验证方案，当轮未启动服务或运行测试。 |

## 1. 环境与输入

### 服务与启动方式

[`docker-compose.yml`](../../../docker-compose.yml) 定义了 6 个服务：

| 服务 | 镜像或构建目标 | 宿主机端口 |
|---|---|---|
| MySQL | `mysql:8.0` | `3307 → 3306` |
| Redis | `redis:7-alpine` | `6379 → 6379` |
| RabbitMQ | `rabbitmq:3-management` | `5672`；管理端 `15672` |
| backend | backend Dockerfile 的 `api` 目标 | `8080` |
| worker | backend Dockerfile 的 `worker` 目标 | 无映射 |
| frontend | 前端构建产物，由 Nginx 托管 | `5173 → 80` |

完整启动方式：

```bash
docker compose up -d --build
```

API、Worker 均等待三项依赖健康后启动；前端仅声明依赖 backend。MySQL、Redis、RabbitMQ 和上传目录均使用命名卷，重启后会保留状态。Compose 未设置 CPU、内存配额。

后端入口及本地运行方式：

| 进程 | 入口 | 在 `backend/` 下执行 |
|---|---|---|
| API | [cmd/main.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/cmd/main.go) | `go run ./cmd` |
| Worker | [cmd/worker/main.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/cmd/worker/main.go) | `go run ./cmd/worker` |

两者通过 `CONFIG_PATH` 指定配置，默认读取 `configs/config.yaml`。

[`start.sh`](../../../start.sh) 默认启动本地 API、Worker、前端、本地 Redis，并通过 Compose 启动 RabbitMQ。需要注意：

- **脚本不启动 MySQL**，但默认选用 MySQL 端口为 `3307` 的 `config.compose-local.yaml`。
- 默认 Redis 启动命令未设置密码，配置文件却要求密码；检测已有 Redis 时也未传认证参数，可能造成检测或连接失败。
- Go 进程在 `backend/` 下调用 `godotenv.Load()`，不会自动读取仓库根目录的 `.env`；Compose 则会读取根目录 `.env`。
- **API 启动会调用 `AutoMigrate`，可能修改表结构**。Worker 入口不执行迁移。
- `/healthz` 只返回进程存活状态，不检查依赖或消费积压。

### 数据库、缓存和消息队列配置

配置文件：

- [config.yaml](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/configs/config.yaml)：本地默认配置。
- [config.compose-local.yaml](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/configs/config.compose-local.yaml)：本地进程连接 Compose 依赖。
- [config.docker.yaml](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/configs/config.docker.yaml)：容器内部连接。
- [loadconfig.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/config/loadconfig.go)：加载配置及环境变量覆盖。

| 项目 | 本地默认 | Compose 内部 | 宿主机连接 Compose |
|---|---|---|---|
| MySQL | `localhost:3306` | `mysql:3306` | `localhost:3307` |
| Redis | `localhost:6379`，DB 0 | `redis:6379`，DB 0 | `localhost:6379` |
| RabbitMQ | `localhost:5672` | `rabbitmq:5672` | `localhost:5672` |

- MySQL 默认库名 `feedsystem`、用户 `root`；DSN 使用 `utf8mb4`、`parseTime=True`、`loc=Local`。Compose 设置 `Asia/Shanghai` 和 `utf8mb4_0900_ai_ci`。代码未显式设置数据库连接池上限、空闲连接数或连接生命周期，见 [db.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/db/db.go)。
- Redis 启用密码认证；Compose 启用 AOF。业务 Key 默认前缀为 `v1:`，限流另用 `feedsystem:ratelimit:`。未发现 Compose 显式设置内存上限或淘汰策略。
- 当时的关注流整页缓存 TTL 为 24 小时，视频详情缓存 TTL 为 5 分钟。最新流的时间线和实体缓存见本页检查结果。
- RabbitMQ 使用默认 `/` vhost、持久化队列及持久化消息，包含点赞、关注、评论、热度、时间线和通知队列，代码提供死信处理。
- 密码、库名、连接地址等支持环境变量覆盖；配置优先级为环境变量覆盖 YAML。本报告不展开凭据值。
- API 在 Redis、MQ 初始化失败时可以降级启动；Worker 对 MySQL、MQ 连接进行重试。因此不能仅凭 API 健康检查成功认定基线依赖完整。

### 测试资源与当时缺项

静态定位到 **3 个 Go 测试文件，共 10 个测试函数**：

| 文件 | 已覆盖内容 |
|---|---|
| [pprof_test.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/observability/pprof_test.go) | pprof 路由、关闭状态及关闭操作，共 3 项 |
| [redis_test.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/middleware/redis/redis_test.go) | 计数器首次设置 TTL、后续递增不延长窗口，共 1 项 |
| [chunk_handler_test.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/chunk_handler_test.go) | 完整上传、断点续传、幂等、Hash 错误、分片不完整、状态查询，共 6 项 |

Redis 相关测试使用 miniredis；分片测试使用临时目录，不依赖真实 MySQL。**本次未执行，不能据此判断测试通过。**

其他现有资源：

- [Postman 集合](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/test/postman.json)包含手工请求和变量保存脚本，也含基线版本未注册的 `/like/getLikesCount`。最新流的使用方式见下文。
- [ci.yml](../../../.github/workflows/ci.yml)：后端配置 `go vet` 和 `go test -race -count=1 ./...`；前端执行安装和构建。前端未配置测试命令。
- 本地配置已启用 API `localhost:6060`、Worker `localhost:6061` 的 pprof；Docker 配置关闭 pprof，Compose 也未映射这些端口。
- 未发现 Feed、发布、关注、点赞核心调用链的自动化业务测试、数据库集成测试或 `Benchmark` 函数。

以下为仓库内缺项，不代表宿主机一定未安装相应软件：

| 缺项 | 后续用途 |
|---|---|
| 可重复的压测脚本 | 仓库未发现 k6、JMeter、Locust、wrk、Vegeta 等场景脚本 |
| 批量数据生成与校验脚本 | 生成账号、视频、关注关系、点赞分布，并验证数量及关联关系 |
| 数据快照及恢复流程 | 保证不同轮次从一致的数据、缓存和队列状态开始 |
| Token 和测试账号池管理 | 避免登录、注册限流及单账号写入限流干扰目标场景 |
| 核心业务正确性断言 | 验证分页、重复操作、发布可见性及点赞最终一致性 |
| 指标采集与结果归档 | 汇总吞吐、延迟分位数、错误率、429、资源消耗、缓存状态和 MQ 积压 |
| 异步完成度检查 | 记录 Outbox 排空、消息消费完成及数据库计数收敛时间 |
| 固定环境清单 | 记录镜像版本、资源配置、时区、连接池默认值及依赖健康状态 |

目前已完成代码层面的准备检查。**尚未确定数据规模、读写比例、并发模型、测试时长及冷热缓存场景，也未开始压测。**
## 2. 方法与步骤

### 关键接口和源码

路由注册统一位于 [router.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/http/router.go)。下列业务接口均为 **POST**；直接访问 API 时无 `/api` 前缀，通过前端 Nginx 访问时使用 `/api/...`。

| 业务 | API | 鉴权及主要参数 |
|---|---|---|
| 最新 Feed | `/feed/listLatest` | 可匿名；`limit`、`latest_time` |
| 点赞数排序 Feed | `/feed/listLikesCount` | 可匿名；`limit`、`likes_count_before`、`id_before` |
| 热度 Feed | `/feed/listByPopularity` | 可匿名；`limit`、`as_of`、`offset`，另有数据库回退游标 |
| 标签 Feed | `/feed/listByTag` | 可匿名；`tag_name`、`limit` |
| 关注 Feed | `/feed/listByFollowing` | 必须登录；`limit`、`latest_time` |
| 发布视频 | `/video/publish` | 必须登录；`title`、`description`、`play_url`、`cover_url` |
| 上传视频、封面 | `/video/uploadVideo`、`/video/uploadCover` | 必须登录；文件上传 |
| 分片上传 | `/video/chunk/init`、`/video/chunk/upload`、`/video/chunk/status`、`/video/chunk/complete` | 必须登录 |
| 关注、取关 | `/social/follow`、`/social/unfollow` | 必须登录；`vlogger_id` |
| 关注关系查询 | `/social/getAllFollowers`、`/social/getAllVloggers`、`/social/getCounts` | 必须登录 |
| 点赞、取消点赞 | `/like/like`、`/like/unlike` | 必须登录；`video_id` |
| 点赞查询 | `/like/isLiked`、`/like/listMyLikedVideos` | 必须登录 |

鉴权使用 `Authorization: Bearer <token>`。匿名和登录的验证方法见下文。

对应调用链：

| 业务 | Handler | Service | Repository |
|---|---|---|---|
| Feed | [feed/handler.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/handler.go) | [feed/service.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go) | [feed/repo.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/repo.go) |
| 视频发布 | [video_handler.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/video_handler.go)：`PublishVideo` | [video_service.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/video_service.go)：`Publish` | [video_repo.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/video_repo.go)；发布事务直接使用该 Repository 持有的 GORM DB |
| 关注 | [social/handler.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/social/handler.go) | [social/service.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/social/service.go) | [social/repo.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/social/repo.go) |
| 点赞 | [like_handler.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/like_handler.go) | [like_service.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/like_service.go) | [like_repo.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/like_repo.go)，并关联 VideoRepository |
| 分片上传 | [chunk_handler.go](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/chunk_handler.go) | 未单独拆分 | 直接操作 Redis 和上传文件 |

需要纳入基线口径的现有行为：

- 最新 Feed 的时间游标使用**毫秒**，关注 Feed 使用**秒**；`limit` 有效范围为 1～50，否则重置为 10。
- 发布事务写入视频、Outbox 消息及标签关联。Outbox 轮询、时间线消费和通知消费实际运行在 **API 进程**中。
- 独立 Worker 运行 Social、Like、Comment、Popularity 消费者，常规消费 Channel 的 QoS 为 50。
- 关注先同步写库，再失效缓存并发送 MQ 通知。
- 点赞正常路径通过 MQ 异步更新；发布消息失败时存在直接写库、更新 Redis 的回退。**HTTP 成功响应与最终落库完成需要分别统计。**
- Redis 正常时，点赞与取消点赞共享每账号 30 次/分钟限制，关注与取关共享每账号 20 次/分钟限制。Redis 不可用或限流操作出错时会放行，可能改变测试结果。

### 最新 Feed 调用链

| 层级 | 文件与函数 | 作用 |
|---|---|---|
| Router | [router.go 第 169 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/http/router.go#L169) `SetRouter` | 创建 Feed 的 Repository、Service、Handler，注册路由 |
| Middleware | [jwt.go 第 44 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/middleware/jwt/jwt.go#L44) `SoftJWTAuth` | 允许不携带认证头的匿名请求；携带认证头则验证 |
| Handler | [handler.go 第 19 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/handler.go#L19) `FeedHandler.ListLatest` | 解析 JSON、处理数量和毫秒游标、获取查看者 ID |
| Service | [service.go 第 149 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L149) `FeedService.ListLatest` | 时间线读取、空时间线重建、冷热数据拼接 |
| Repository | [repo.go 第 20 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/repo.go#L20) `FeedRepository.ListLatest` | 按发布时间倒序查询数据库 |
| 实体读取分支 | [service.go 第 36 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L36) `GetVideoByIDs` → [repo.go 第 93 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/repo.go#L93) `GetByIDs` | 根据时间线中的 ID 读取视频实体 |
| 响应构造 | [service.go 第 535 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L535) `buildFeedVideos` → [like_repo.go 第 65 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/video/like_repo.go#L65) `BatchGetLiked` | 组装作者、视频及当前用户点赞状态 |

另有 Gin 默认 Logger、Recovery 中间件。`listLatest` 未配置专属限流器。

### 按匿名、登录和 Postman 分别验证

匿名方式已确认：**不发送 Authorization 头即可**。

`SoftJWTAuth` 并不忽略错误 Token：

- 无认证头：匿名放行，查看者 ID 为 0。
- 认证头格式错误、Token 无效或过期：401。
- 签名有效但与保存的 Token 不匹配：401。

匿名 `BatchGetLiked` 会提前返回，不执行点赞 SQL；登录请求则批量查询当前用户的点赞记录。即使视频实体缓存已热，登录 `listLatest` 仍会走这条点赞查询路径。

合法登录入口：

```text
POST /account/login
JSON 字段：username、password
```

调用链：

- [AccountHandler.Login 第 116 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/account/handler.go#L116)
- [AccountService.Login 第 113 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/account/service.go#L113)
- [AccountRepository.Login 第 74 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/account/repo.go#L74)

后续可从已导入的测试账号中选择用户名，使用已约定的测试凭据正常登录。登录会校验密码、生成认证信息，并写入账号表及认证缓存，**不属于只读操作，该轮审查没有执行**。不能仅自行签名一个 JWT 就认为可以通过认证。

访问 Token 有效期为 15 分钟，见 [GenerateToken 第 42 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/auth/jwt.go#L42)。本报告不展示密码、Hash 或 Token。

已有请求：

- 文件：[test/postman.json 第 597 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/test/postman.json#L597)
- 位置：`Feed → List Latest Feed (save feedLatestTime)`
- 方法：POST
- 地址：`{{host}}/feed/listLatest`
- 参数：`{{feedLimit}}`、`{{feedLatestTime}}`
- 测试脚本：将响应 `next_time` 保存为 `feedLatestTime`。
- 当前未配置 Authorization，可用于匿名场景。

只读检查确认，替换分页变量后的请求体是合法 JSON。后续复用前需要：

1. 将 `host` 指向 `http://127.0.0.1:28080`，现有默认值为 8080。
2. 首屏将 `feedLatestTime` 设为 0，避免沿用旧游标。
3. 按**毫秒**理解分页；集合描述中的“unix seconds”与当前源码不符。
4. 登录场景单独设置认证；现有匿名 Feed 请求不会因为执行过登录就自动带上 Token。
5. 单独发送所需请求，不运行包含注册、发布等写操作的整个集合。

登录请求位于 [postman.json 第 60 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/test/postman.json#L60)：`Account → Login (save jwt_token)`。

## 3. 检查结果与待验证项

### 历史请求与响应契约

已确认：

- 方法：**POST**。
- 路径：**`/feed/listLatest`**。
- 基线访问地址：`http://127.0.0.1:28080/feed/listLatest`。
- 直接访问 Backend 不加 `/api` 前缀。
- 请求使用 JSON Body，而不是 URL 查询参数。
- JWT **可选**。

首屏请求体：

```json
{
  "limit": 10,
  "latest_time": 0
}
```

| 参数 | 类型 | 处理规则 |
|---|---|---|
| `limit` | Go `int` | 有效范围 1～50；未提供、≤0 或 >50 均重置为 **10** |
| `latest_time` | Go `int64` | 正数按 Unix **毫秒**解析；≤0 按首屏处理 |

因此，传 `limit=100` 会返回最多 10 条，而不是截断为 50 条。应发送合法 JSON，首屏也可以使用 `{}`；完全没有请求体可能产生解析错误。

响应结构定义见 [entity.go 第 10 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/entity.go#L10)。以下是结构说明，不是实际响应，也不是可直接提交的 JSON：

```text
{
  "video_list": [
    {
      "id": 数值,
      "author": {
        "id": 数值,
        "username": 字符串
      },
      "title": 字符串,
      "description": 字符串（为空时省略）,
      "play_url": 字符串,
      "cover_url": 字符串,
      "create_time": Unix秒,
      "likes_count": 数值,
      "is_liked": 布尔值
    }
  ],
  "next_time": Unix毫秒,
  "has_more": 布尔值
}
```

注意：

- 下一页应原样使用响应的 **`next_time`**，不能使用视频项中的秒级 `create_time`。
- 空结果由 Handler 规范化为 `video_list: []`，不是 `null`。
- `has_more` 仅通过“本页数量是否等于 limit”判断，没有额外查询下一条，因此不是严格的剩余数据证明。
- 默认最多 10 条，最大有效请求数量 50 条；实际返回可能更少。

### 时间线、请求合并与数据库回源

源码位置：[service.go 第 149 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L149)。

| 条件 | 已确认处理 |
|---|---|
| Redis 客户端不可用 | 调用 `listLatestFromDB` |
| 读取 ZSET 尾部失败 | 回退数据库 |
| Redis 正常、ZSET 为空 | 从数据库读取最新最多 1000 条，重建时间线，再递归调用 `ListLatest` |
| 请求游标不晚于时间线最旧记录 | 查询数据库冷数据，不回填时间线 |
| 请求落在热点范围 | 从 ZSET 获取视频 ID，再读取实体 |
| 热数据不足一页 | 尝试从数据库补足 |

Repository 对应的 SQL 语义如下，**不是本次捕获的运行 SQL**：

```sql
-- 首屏 / 空时间线重建，LIMIT 分别为请求数量 / 1000
SELECT * FROM videos
ORDER BY create_time DESC
LIMIT ?;

-- 带游标的数据库分页
SELECT * FROM videos
WHERE create_time < ?
ORDER BY create_time DESC
LIMIT ?;

-- 实体读取
SELECT * FROM videos WHERE id IN (...);
```

查询没有软删除或状态过滤，也没有 `id` 次级排序。同一毫秒的多条视频可能在分页边界遗漏，仍需后续实测。

Singleflight 使用的是 `FeedService.requestGroup`：

| 场景 | Key 格式 |
|---|---|
| 空时间线重建 | `v1:sf:fallback:global_timeline_rebuild` |
| 单视频实体回源 | `v1:sf:entity:<视频ID>` |
| 冷数据查询 | `v1:sf:cold:listLatest:<limit>:<毫秒游标>` |
| 冷热拼接 | `v1:sf:stitch:listLatest:<剩余数量>:<毫秒游标>` |

这些是**进程内 Singleflight 标识，不是写入 Redis 的锁 Key**。同一个 Service 实例中并发、同 Key 的执行会合并；不跨 API 进程协调，也不保存长期查询结果。

### Redis 时间线与失败行为

默认前缀来源：[redis.go 第 21 行](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/middleware/redis/redis.go#L21)。

| 项目 | 已确认格式 |
|---|---|
| Key | `v1:feed:global_timeline` |
| Member | 视频 ID 的十进制字符串 |
| Score | `CreateTime.UnixMilli()` 转为 float64 |
| 空时间线重建数量 | 最新最多 1000 条 |
| 重建写入超时 | 独立后台 Context，2 秒 |
| 重建设置 TTL | 没有 |

失败处理存在以下限制：

- 重建时数据库查询失败：返回错误，Handler 返回 500。
- 数据库无视频：返回空列表，`has_more=false`。
- **重建的 `ZAdd` 错误未检查**，随后仍递归重查。如果持续写失败而读取始终为空，存在反复递归重建风险。
- 热点分页的 ZSET 查询失败时直接返回错误，并非所有 Redis 错误都会回源。
- 部分实体查询错误、冷热拼接查询错误未完整向上返回，可能表现为返回数量不足。

**已有非空时间线不会自动完整纠错。** 没有全量对账、剔除全部无效成员或补齐所有缺失视频的逻辑。查询不足一页时回源补数据，也不等于修复 ZSET。

### 首次请求的缓存副作用

`listLatest` 不只访问时间线。

| 缓存 | 读取与写入行为 |
|---|---|
| 进程内视频缓存 | `GetVideoByIDs` 优先读取；回填时 TTL 为 5 秒 |
| `v1:video:entity:<ID>` | 本地未命中后 Redis MGET；数据库命中后异步 SET，TTL 为 1 小时 |
| `v1:account:<ID>` | 仅携带认证时检查；数据库认证回退成功后可能回填，TTL 为 24 小时 |

来源：[GetVideoByIDs](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/feed/service.go#L36)、[认证 check](https://github.com/LeoninCS/feedsystem_video_go/blob/7c1c27d179bf22246931d249267a57df8b5cca4b/backend/internal/middleware/jwt/jwt.go#L70)。

需要注意：

- Redis 实体回填是异步的，HTTP 响应结束不代表这些 SET 已全部完成。
- 虽然方法名为 `GetByIDs`，当前缓存未命中分支会对每个缺失 ID 分别发起数据库查询，并用 Singleflight 按 ID 合并。
- 最新 Feed 没有使用关注 Feed 的整页缓存，也没有读取视频详情缓存或热门榜窗口。
- 此调用链没有发布 MQ 消息、修改视频/点赞记录或增加热度的逻辑。

因此，**首次匿名请求也可能改变缓存状态**，不能直接视为已经预热的稳态请求。

### 当时待验证项

尚未验证：真实响应字段与排序、首屏数量、分页重复/遗漏、匿名与登录的 `is_liked`、首次 ZSET 重建结果、实体异步回填结果及请求耗时。

后续应将**匿名首次请求、匿名预热后请求、登录请求**分开记录。这一步属于当时的验证计划。

## 4. 限制与复现

以上接口、缓存和进程行为对应历史代码。正式导入环境见[基线数据导入与核验](GoFeed基线数据导入与核验.md)，实际执行的压测场景及结果见[原项目性能基线报告](GoFeed原项目性能基线报告.md)。
