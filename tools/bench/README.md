# 🧪 V1 点赞性能实验工具

> 历史工具使用记录。当前仓库保留此说明，执行下方命令需要原实验工具副本。 [材料与来源](../../docs/experiments/README.md#历史源码与脚本)

这些脚本用于 RabbitMQ 时代的点赞、Worker 和缓存实验。运行器依赖 `command_outbox`、点赞 Revision 和 RabbitMQ 队列，使用本机实验 Compose 文件 `docker-compose.perf.yml` 与独立项目 `gofeed-perf`。V2 Kafka 点赞的容量和调度实验有随仓库分发的独立运行器。 [V2 吞吐实验](../../docs/experiments/gofeed-v2-like-throughput.md) · [V2 HTTP 容量](../../docs/experiments/gofeed-v2-like-http-capacity.md)

历史复测需要原实验脚本、对应的 V1 源码、`.run/perf-build/` 中的构建产物和配置、`.run/perf-source/` 中的实验源码，以及基线数据和测试账号。运行器恢复数据库和 Redis 前会核对容器身份并暂停 API 与 Worker。按报告准备完整环境后，在仓库根目录运行。 [V1 变体准备与复测](../../docs/experiments/reports/GoFeed_点赞性能与方案对照.md)

```bash
docker compose -p gofeed-perf -f docker-compose.perf.yml up -d --build
python3 tools/bench/run_perf.py --scene uniform --rate 50 --duration 60s --repeat 3
```

负载可选 `uniform`（均匀）、`hot`（80% 请求访问 ID 1～100 的视频）、`single`（只访问视频 1）、`mixed`（点赞与取消点赞）和 `readwrite`（50% 为最新 Feed 读取）。到达速率统计全部 HTTP 操作。随机种子和每轮迭代的伪随机选择固定，每次运行生成独立标识。当前运行器默认预热 15 秒，各历史实验的预热与计量条件以报告为准。

每次运行在 `data/perf/` 保存环境描述和各轮数据，包括数据集哈希、临时测试令牌、k6 汇总和日志、服务样本和最终对账。失败时保留已生成的材料并终止该轮。`tokens.json` 只用于本地实验。归档数据与证据的对应关系见[性能实验证据索引](../../docs/perf-evidence/README.md)。
