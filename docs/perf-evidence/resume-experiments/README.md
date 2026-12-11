# 📊 GoFeed 简历对照实验归档

[返回性能实验证据索引](../README.md)

实测基于合入 V2 的提交 `e894c9e99094c0c1dce629b2c47472ea5505ec01`，对照入口由 Go 测试装配。两个实验各自使用隔离的 Compose 项目，同一实验的两组实现共用容器并交替运行。每次执行会新建时间戳目录，退出时停止容器并保留证据和数据卷。

<a name="正式运行"></a>

## ▶️ 正式运行

- 点赞 30 轮。 [报告](../../experiments/gofeed-resume-like-http-comparison.md) · [正式证据目录](like/full-20261209T082854Z-181953/)
- Feed 12 轮。 [报告](../../experiments/gofeed-resume-feed-read-comparison.md) · [正式证据目录](feed/full-20261209T084736Z-186292/)

## 🔍 审查与复用

| 已有材料 | 本轮用法 |
| --- | --- |
| 点赞 K0/K1/K2、原 SQL 与 CASE、综合吞吐矩阵 | 复用 K2 和生产事务，保留历史对照原数据，补同主线的同步 HTTP 样本 |
| Kafka HTTP 容量、实际写入、Lag、分区饱和和状态对账 | 复用 JWT 生成、真实 TCP HTTP、Kafka 位点读取、SQL 调用计数和最终关系 Oracle |
| V2 Pure Pull / Hybrid 服务层关注规模对照 | 补 100 作者、50 / 100 VU 的完整 HTTP 读证据，保留既有单并发历史 |
| 小作者直接推拉诊断、分区及 Fanout 集成验证 | 继续使用既有写放大证据，从数据量和路径选择解释读收益 |
| Feed 候选覆盖、回源保护、删除、Singleflight、Semaphore | 复用独立 SQL 排序 Oracle，与 V2 的同毫秒分页、裁剪和缺失行为分别验证 |

来源见 [点赞调度与 SQL](../../experiments/gofeed-v2-like-throughput.md)、[点赞 HTTP 容量](../../experiments/gofeed-v2-like-http-capacity.md)、[V2 读写实验](../../experiments/gofeed-v2.md)、[Fanout 集成](../../experiments/gofeed-v2-fanout-integration.md) 和 [Feed 读取验收](../../experiments/reports/GoFeed_Feed读取改造与验收.md)。

<a name="复现和独立核算"></a>

## 🧮 复现和独立核算

从仓库根目录运行，需要 Go 1.24.5、Python 3 和支持 `!override` 的 Docker Compose。两个实验都绑定回环端口 `13307`（MySQL）和 `16379`（Redis），点赞另用 `29092`（Kafka），请串行执行。环境记录使用 `HEAD` 和本地的 `origin/main` 远端跟踪引用。 [实验 Compose 覆盖配置](../like-throughput/compose.lab.yml)

```bash
bash docs/perf-evidence/resume-experiments/like/run.sh smoke
bash docs/perf-evidence/resume-experiments/like/run.sh full
bash docs/perf-evidence/resume-experiments/feed/run.sh smoke
bash docs/perf-evidence/resume-experiments/feed/run.sh full

# RUN_DIR 使用 runner 输出的对应目录
PYTHONDONTWRITEBYTECODE=1 python3 docs/perf-evidence/resume-experiments/like/collect.py "$RUN_DIR/run.log" --out "$RUN_DIR"
python3 docs/perf-evidence/resume-experiments/verify.py like "$RUN_DIR"

PYTHONDONTWRITEBYTECODE=1 python3 docs/perf-evidence/resume-experiments/feed/collect.py "$RUN_DIR/run.log" --out "$RUN_DIR"
python3 docs/perf-evidence/resume-experiments/verify.py feed "$RUN_DIR"
```

- `runner.log` 记录依赖启动和停止。Go 原始日志、失败原因、对账和探针输出见 `run.log`。
- `*.requests.csv.gz` 是 Go 负载生成器的请求级原始输出。本轮沿用上一阶段的 Go HTTP 压测入口，原始数据格式为 CSV，无 k6 运行产物。点赞文件中空 dispatch 和 status 表示计划到达但窗口内未发出。
- `environment.txt` 记录源码 SHA、Go 和 Docker 版本、硬件、镜像、资源上限和持久化设置。两臂同享主机资源，本机其他既有空闲服务列在环境记录。
- `rounds.csv` 保留每轮数据。`summary.csv` 汇总每个配置和实现的三轮中位数、最小值和最大值。`comparison.csv` 按 `(实验中位数 − 基线中位数) / 基线中位数 × 100` 计算百分比，基线为零时留空。`verify.py` 直接解压请求样本重新算 P50、P95、P99 并检查有效轮次、正确性和错误数。
- 点赞另附 `lag-samples.csv`。Feed 另附 `oracle-pages.json`，给出实际快照的预期页顺序、游标和 has_more。
- `smoke-*` 和未完成的 `full-*` 目录保留诊断证据。用户交接前的失败日志单独保留在 `like/like-full-first-attempt.log`。
