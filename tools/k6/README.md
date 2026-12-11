# 🧪 V1 最新 Feed 的 k6 基线脚本

> 历史工具使用记录。当前仓库保留此说明，执行下方命令需要原实验工具副本。 [材料与来源](../../docs/experiments/README.md#历史源码与脚本)

2026-11-16 使用 `tools/k6/feed_latest.js` 和 k6 2.4.0 完成了 10～160 VU 六轮测试。复现需要原实验脚本和当时的基线 API（本机 `28080`），请求体固定为 `{"limit":10,"latest_time":0}`。V2 的首屏请求应省略游标，翻页时同时发送 `latest_time` 和 `id_before`。 [V1 基线报告](../../docs/experiments/baseline/GoFeed原项目性能基线报告.md) · [当前 API 契约](../../README.md#api-导览) · [V2 HTTP 对照](../../docs/perf-evidence/resume-experiments/README.md)

## 📦 安装（由使用者执行）

按 [Grafana 官方 Ubuntu 安装说明](https://grafana.com/docs/k6/latest/set-up/install-k6/)：

```bash
curl -fsSL https://dl.k6.io/key.gpg | sudo gpg --dearmor -o /usr/share/keyrings/k6-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
sudo apt-get update
sudo apt-get install k6
k6 version
```

## ⌨️ 原始四档命令示例

从 GoFeed 项目根目录执行。每轮固定 VU，运行 30 秒；最后允许最多 10 秒等待在途迭代结束，不再启动新迭代。

```bash
run_dir="data/baseline/k6/$(date -u +%Y%m%dT%H%M%SZ)-$$"
mkdir -p "$run_dir"

VUS=5 DURATION=30s SUMMARY_PATH="$run_dir/vus-5.json" k6 run tools/k6/feed_latest.js
VUS=10 DURATION=30s SUMMARY_PATH="$run_dir/vus-10.json" k6 run tools/k6/feed_latest.js
VUS=20 DURATION=30s SUMMARY_PATH="$run_dir/vus-20.json" k6 run tools/k6/feed_latest.js
VUS=40 DURATION=30s SUMMARY_PATH="$run_dir/vus-40.json" k6 run tools/k6/feed_latest.js
```

四条命令按顺序运行，不并行；每次完整实验使用新的结果目录。不把四轮混成一条曲线或合并分位数。结果目录由已有 `data/` 忽略规则覆盖；实际六轮结果保存于 `data/baseline/k6/20261116T093101Z/`。本节原始四档示例与实际 10/20/40/80/120/160 六档不同，以报告为准。

## 🔍 模型、请求及校验

固定 VU **Closed Model**，明确使用 `constant-vus` executor。每个 VU 完成请求及校验后立即开始下一次迭代，没有 sleep、固定 RPS 或到达率设置。并发用户数固定，实际 RPS 由接口耗时和客户端开销共同决定；不把结果解释成固定请求到达率下的系统表现。[官方说明](https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/constant-vus/)

每次迭代只发送一次匿名请求：

```text
POST http://127.0.0.1:28080/feed/listLatest
Content-Type: application/json
{"limit":10,"latest_time":0}
```

无 JWT、登录、预热、Redis 操作、MQ 操作或数据库写入脚本。未来执行接口时仍可能触发业务自身的缓存回填；准备阶段没有发送请求；后续实际运行结果见报告。

检查 HTTP 200、JSON 可解析、video_list 是数组且长度 ≤10、has_more 是布尔值。允许空数组，符合本次“数量不超过 10”的要求；不额外强制非空、校验 ID 或遍历全部视频字段。关闭重定向，非 200 全部计入 HTTP 错误。

请求超时为 10 秒，是避免请求无限等待的保护设置，超时计入错误；不是 P95/P99 达标阈值。脚本没有 thresholds，check 失败用于统计，不会单独使 k6 以阈值失败退出，检查结果时不能只看进程退出码。

## 📈 参数与结果

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| VUS | 5 | 固定并发 VU，正整数 |
| DURATION | 30s | 场景时长，例如 30s、1m |
| SUMMARY_PATH | data/baseline/k6/feed-latest-vus-数量-时间戳.json | 每轮汇总文件；父目录必须事先存在 |

`handleSummary` 向终端打印核心结果，同时写入包含参数和原始 k6 汇总指标的 JSON：[官方文档](https://grafana.com/docs/k6/latest/results-output/end-of-test/custom-summary/)。若复用相同 SUMMARY_PATH，k6 会覆盖旧结果，推荐始终使用上面的新目录。

指标口径：

- RPS：`http_reqs` 的 `rate`，单位请求/秒；同时记录请求总数。
- P95/P99：`http_req_duration`，单位毫秒；包含成功与失败请求。它衡量 HTTP 请求耗时，不包含本地 JSON 解析和 check，连接/阻塞指标仍保存在原始汇总中。
- HTTP 错误率：`http_req_failed`，网络错误、超时和非 200 响应均计入。
- 请求错误率：`feed_request_errors`，每次请求采样一次，任意 HTTP/JSON/结构检查失败即算该请求失败。
- `checks` 保留每个断言的统计；检查失败率是断言口径，不能代替请求错误率。

JSON 的 `metadata` 记录 VU、duration、请求参数、Closed Model、超时和导出时间；`results` 保存上述核心统计，`k6` 保存完整 handleSummary 数据。未设置未经实测的性能目标或阈值。

## ✅ 验证范围及实际执行

已通过 Node 语法检查，以及 7 个模拟响应案例和汇总指标的本地逻辑检查（全部使用假 HTTP 对象，没有网络请求）。后续已通过 k6 2.4.0 实际执行六轮，原始数据和 RPS/P95/P99 实测见报告。可用 `python3 tools/k6/run_round.py --vus 10 --out data/baseline/k6/新目录` 运行一轮并采集资源；用 `python3 tools/k6/summarize_rounds.py 结果目录` 离线汇总。
