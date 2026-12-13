# 本地运行与数据恢复

[快速启动](../../README.md#快速启动) · [运行边界与故障排查](README.md)

MySQL、Redis、Kafka 和上传文件保存在各自的命名卷，停止服务会保留这些数据。MySQL 已有数据卷时，修改 `MYSQL_ROOT_PASSWORD` 不会重置卷内密码。留空 `JWT_SECRET` 会生成进程临时密钥，重启后旧访问令牌失效，客户端可凭有效的 Refresh Token 换取新令牌。正式部署需配置稳定的高熵 JWT 密钥和独立凭据。

`/healthz` 检查 API 是否存活，Worker 健康检查确认进程存在。Compose 让 Worker 等待 API 完成 MySQL 迁移并开始服务，Kafka Offset 和 Redis READY 仍需分别查看。 [故障排查与运行边界](README.md)

### 恢复演示站内容

完成下方导入后，实例会有 100 条作品。打开 [首页](http://127.0.0.1:5173/)，搜索「海」或进入 [发现](http://127.0.0.1:5173/discover)。登录 **随风看世界** 可查看 [关注流](http://127.0.0.1:5173/following)。在仓库根目录运行 `cat .run/demo-password` 获取本机随机密码。13 个演示账号共用此密码，仅限本地演示。另行注册账号即可独立体验发布与互动。

**新 clone 不包含视频、数据库或密码。** 在 Linux 上使用独立开发实例，先按上方命令启动 Compose，再准备 Go 1.24.5、Python 3.10+、支持 libx264 的 FFmpeg 和 ffprobe。首次运行需要访问 Wikimedia Commons，建议至少预留 3 GiB 空间。

```bash
python3 -m venv .run/demoenv
source .run/demoenv/bin/activate
python3 -m pip install requests 'Pillow>=10'
bash tools/demo/prepare.sh
```

脚本依次执行以下步骤。导入期间请勿同时使用演示账号登录，遇到限流会等待后继续。

1. `python3 tools/demo/prepare.py` 根据 [审核清单](../../tools/demo/sources.json) 下载并核对原件 SHA-256，转为无声 H.264 MP4，保留画面比例，提取封面。原件变化会中止，需重新审核。日常启动无需下载。
2. `bash tools/demo/accounts.sh` 在 API 容器中调用账号服务，创建或核验 12 名虚拟创作者和 1 名演示观众，生成原创头像。同名账号的密码或简介不符时停止。对旧实例重跑此步，可在核验密码与完整旧简介后去掉预置简介前缀。
3. `python3 tools/demo/seed.py 5` 先导入五条，随后 `python3 tools/demo/seed.py` 补齐。通过真实 API 上传、发布、关注、评论和点赞，等待 Worker 落库。保留同一实例的 `.run/demo-materials/state.json` 和密码即可续跑。发布状态不明时先核对作者作品与上传路径，避免清空状态重复发布。
4. `docker compose up -d --no-deps --build --wait frontend` 打包本实例按播放路径生成的 `frontend/public/credits.json`，随后 `python3 tools/demo/verify.py` 核对最新流分页、作品归属、媒体及封面哈希、Range、署名、头像和互动统计。

本次导入覆盖自然 16、旅行 15、科技 14、萌宠 14、美食 12、生活与城市 11、汽车 9、运动 9。48 条关注、73 条评论和 302 个点赞均为演示互动，与历史性能实验分开。作品页的「素材来源」可查看原作者、文件页、许可和处理说明。[逐条署名](../../tools/demo/credits.md) 收录 CC0 12 条、CC BY 32 条、CC BY-SA 56 条，视频与封面沿用各自原许可。

`.run/demo-materials/` 保存本机原件、分类成片、封面、头像、manifest.json 与 credits.md，本次筛选的淘汰记录在 rejected.json。站点从 Compose 的 `backend_uploads` 卷播放。备份时需同时保留数据卷、上传卷、对应的导入状态、密码及署名映射。请勿将密码和本地媒体提交到 Git，勿在压测实例上执行导入。

### 本地启动参数

在仓库根目录执行 `bash start.sh`。脚本用 Compose 启动依赖，在本机构建并运行 Go API 和 Worker，同时启动 Vite。本机 Go 进程依次使用环境变量、根目录 `.env` 和 YAML 中的值。脚本会按 `KAFKA_HOST_PORT` 连接宿主机 Kafka，也可显式设置 `KAFKA_BROKERS`。`CONFIG_PATH` 相对于 `backend/`，显式配置文件缺失会终止启动。 [开发脚本](../../start.sh) · [本机配置](../../backend/configs/config.compose-local.yaml)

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
