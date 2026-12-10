# GoFeed 基线 CSV 生成与导入工具

这是初始性能基线独立 Go 工具的使用记录。复现需要原实验工具副本和 Go 1.22 或更新版本。默认生成和 CSV 校验在离线执行。`-import` 核对隔离基线 MySQL 的容器、数据卷和表结构，默认 dry-run，带 `-apply` 才写入。实际导入需要事先初始化基线数据库表。 [基线导入核验](../../docs/experiments/baseline/GoFeed基线数据导入与核验.md)

## 使用

从仓库根目录进入工具目录执行：

```bash
cd tools/baseline
go test -v ./...
go vet ./...
go run . -scale small
```

默认输出到仓库 `data/baseline/small/`。根目录已有 `.gitignore` 的 `data/` 规则覆盖全部数据文件；不要使用 `git add -f` 添加 CSV。

输出目录必须不存在，已有目录会直接报错，不覆盖、不删除。重复生成时指定新目录：

```bash
go run . -scale small -out ../../data/baseline/small-repeat
go run . -validate ../../data/baseline/small
```

扩展参数：

```bash
go run . -scale medium
# 2000 用户 / 20000 视频 / 40000 关注 / 200000 点赞
go run . -users 2000 -out ../../data/baseline/users-2000
# 固定参考时间及种子也可显式传入
go run . -seed 20261116 -reference 2026-11-16T00:00:00Z -out ../../data/baseline/custom
```

`-scale small` 为 1000/10000/20000/100000；`medium` 为 10000/100000/200000/1000000。`-users` 覆盖用户数，允许 1000～100000 且为 1000 的倍数，其他表依次为用户数的 10/20/100 倍。当前主要验收小档；中档参数可用，但本轮未实际生成完整中档文件。生成和校验会在内存中保留记录，大规模先评估内存与耗时。

`-validate` 只读取已有 CSV 和 manifest，检查表头、文件大小、SHA-256、行数，再重新校验关联和计数。它不会执行生成或数据库操作。SHA-256 用于检测文件意外变化，不作为防恶意篡改的签名。

## 文件及模型映射

| 文件 | 内容 | 小档数据行数（不含表头） |
|---|---|---:|
| accounts.csv | Account 模型字段，密码为固定 bcrypt Hash，Token/RefreshToken/头像/简介为空字符串 | 1000 |
| videos.csv | Video 模型字段，包括作者名、发布时间、点赞数和热度 | 10000 |
| socials.csv | Social 模型字段，关注者与被关注者 | 20000 |
| likes.csv | Like 模型字段，视频、账号及点赞时间 | 100000 |
| authors.csv | 作者 ID、测试类型、视频数；仅为测试元数据，不是待导入的业务表 | 200 |
| manifest.json | 配置、每 CSV 的大小/行数/Hash、作者与关注统计、热点统计、使用限制 | — |

字段核对来源：

- `backend/internal/account/entity.go`：ID 为 uint 主键，Username 唯一；`account/service.go` 的登录使用 bcrypt 校验。
- `backend/internal/video/video_entity.go`：作者 ID 非空且有索引；标题、作者名、播放/封面 URL 非空且长度至多 255；时间为 time.Time，点赞/热度 int64 默认 0。
- `backend/internal/social/entity.go`：FollowerID/VloggerID 非空，组合唯一；`social/service.go` 禁止自关注。
- `backend/internal/video/like_entity.go`：VideoID/AccountID 非空，组合唯一。
- 四类 Model 未声明外键或 DeletedAt。工具主动验证所有关系，不能依赖数据库替工具兜底。

这里的 CSV 字段对应原始基线模型。导入器会核对实际列名、整数类型、索引、唯一约束以及时间精度，可先运行 dry-run 查看基线库校验结果。V2 的 Kafka 和 Redis 索引复现入口见实验索引。 [V2 实验](../../docs/experiments/README.md#gofeed-v2)

## 第一版分布与简化

固定 `math/rand.New(rand.NewSource(20261116))`，单线程、固定生成顺序。相同版本、参数和运行环境下生成的 CSV 及 manifest 逐字节一致；不承诺不同算法版本或所有平台的浮点计算完全一致。不实现 256 位随机流或最大流。

- 80% 用户不发布；作者占 20%。作者中普通/中型/大 V 为 90%/9%/1%，每人分别发布 20/200/1400 条。小档为 180/18/2 位作者。
- 关注出度：10% 用户为 0，50% 为 10，30% 为 30，9% 为 50，1% 为 150，精确合计 20000。通过随机排列分配出度，避免 ID 小就更活跃。
- 作者组内使用指数 0.8 的 Zipf 权重，组权重普通/中型/大 V 为 70%/25%/5%。采用 Fenwick 树逐次加权无放回抽样，排除自己，保证精确关系总量。组权重是抽样偏好，**不要求最终入度比例恰好 70/25/5**；大出度用户选满部分热点作者后会转向其他作者。实际比例写入 manifest。
- 视频热点排序对普通/中型/大 V 使用 1/2/4 权重。1% 爆款、9% 热门、70% 普通有赞、20% 零赞；前三组分别分配全部点赞的 30%/40%/30%。组内采用 Zipf 权重、容量限制和最大余数分配，精确达到 100000 条。
- 非零组每视频先分配 1 赞，单视频最多 U-1；点赞用户中随机选 10% 为高活跃（权重 5），其他权重 1。不自赞、无重复，不要求先关注作者。
- 所有 videos.likes_count 从对应点赞配额赋值，再由独立校验器逐视频重新计数；没有评论/其他事件，因此初始 popularity=likes_count。

随机阶段顺序随工具版本固定。更改算法、增加阶段或改变参数可能改变后续全部记录，应重新生成并保留对应版本的工具和 manifest。

## 时间与内容

默认参考时间 `2026-11-16T00:00:00Z`，不使用当前系统时间造数。最近 1 小时/1 小时至 1 天/1 天至 7 天/7 至 180 天分别占 10%/20%/30%/40%；全球视频发布时间在毫秒级唯一，碰撞在同桶内按毫秒顺延。点赞时间不早于视频发布，且早于参考时间。

CSV 时间按 UTC 写为 `YYYY-MM-DD HH:mm:ss.SSS`。导入和回读使用 UTC，并验证时间列至少能保留毫秒。V2 的最新流和关注流使用 Unix 毫秒与视频 ID 组成的复合游标。 [当前 API 契约](../../README.md#api-导览)

统一测试密码为 `GoFeedBaseline123!`，使用预先冻结的 cost-10 bcrypt Hash，保证文件可重复；Hash 已用本机 crypt 的 bcrypt 实现验证与该密码匹配。全部账号共用密码仅用于隔离的测试数据。CSV 没有可用登录 Token，之后需要在隔离环境准备登录账号池。

播放地址 `/static/baseline/sample.mp4` 和封面地址 `/static/baseline/cover.jpg` 是本地夹具占位路径，**本工具不生成媒体文件**。当前数据可用于 API 记录查询；媒体播放/下载测试前需另行准备对应文件。标题不含 #标签，不生成标签、副表、Outbox、通知、评论或消息。

离线 CSV 生成仅写文件。独立基线库的实际导入、Redis 时间线状态和预热核验方式见[基线数据导入与核验](../../docs/experiments/baseline/GoFeed基线数据导入与核验.md)。初始数据规范与实际生成规则的区别见[基线数据集设计](../../docs/experiments/baseline/GoFeed基线数据集设计.md)。

## 校验与失败行为

导出前校验内存数据，导出后从实际 CSV 读回、核对 Hash 和逻辑完整性。测试包含：

- 精确表数量、主键、作者比例与产量、关注出度、零赞比例。
- 用户名唯一、关联存在、无重复关注/点赞、无自关注/自赞。
- 每视频点赞计数和初始热度、时间范围/精度/顺序及发布时间唯一性。
- 同种子两次生成的 CSV 和清单逐字节一致，CSV 读回不改变记录；不同种子改变记录。
- 人为破坏数量、关联、重复、计数和时间后拒绝数据；文件损坏、已有输出目录拒绝处理。
- 2000 用户的参数扩展和不可行配额/非法用户规模拒绝处理。

写入异常可能保留未完成目录用于排查；没有 manifest 或校验失败的数据不得导入。程序不会自行清理目录，修复后请换新 `-out`。

## 本轮实际结果（2026-11-16）

运行环境：Go 1.22.12 linux/amd64。`go test -v ./...` 全部通过，包测试耗时 1.746 秒；`go vet ./...` 通过。

正式执行 `go run . -scale small` 后，文件读回校验通过：

| 文件 | 字节数 |
|---|---:|
| accounts.csv | 86949 |
| videos.csv | 1470142 |
| socials.csv | 264406 |
| likes.csv | 3868576 |
| authors.csv | 3186 |
| manifest.json | 1685 |
| 合计 | 5694944（约 5.43 MiB） |

生成记录耗时 257 ms；含校验及写文件累计 482 ms；含 CSV 读回完整校验累计 723 ms。以上为程序内部计时，不包括 `go run` 编译启动，单次本机结果不是性能基线。

关注边实际分布：普通作者 14876、中型作者 4313、大 V 811；最高单作者粉丝数 649。零赞视频 2000，按最终点赞数排序的前 1% 视频合计获赞 40467（40.467%），体现热点分布。实际每文件 SHA-256 位于 `data/baseline/small/manifest.json`。
