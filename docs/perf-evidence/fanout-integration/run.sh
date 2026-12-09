#!/usr/bin/env bash
set -euo pipefail

repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$repo"
output="$repo/.run/fanout-integration"
mkdir -p "$output"
export KAFKA_HOST_PORT=29092 MYSQL_DATABASE=gofeed_fanout_lab
lab=(docker compose -p gofeed-fanout-lab -f docker-compose.yml -f docs/perf-evidence/fanout-integration/compose.lab.yml)
"${lab[@]}" up -d --wait mysql redis kafka-topics rabbitmq
mysql_secret=$("${lab[@]}" exec -T mysql printenv MYSQL_ROOT_PASSWORD)
redis_secret=$("${lab[@]}" exec -T redis printenv REDIS_PASSWORD)
export GOFEED_V2_MYSQL_DSN="root:${mysql_secret}@tcp(127.0.0.1:13307)/gofeed_fanout_lab?parseTime=true"
export GOFEED_V2_REDIS_ADDR=127.0.0.1:16379 GOFEED_V2_REDIS_PASSWORD="$redis_secret"
export GOFEED_FANOUT_INTEGRATION_KAFKA=127.0.0.1:29092
export GOFEED_FANOUT_INTEGRATION_AMQP=amqp://fanoutlab:fanoutlab-local@127.0.0.1:15673/gofeed-fanout-lab
export GOMAXPROCS=8
cd backend
go test ./internal/worker -run '^TestFanoutBatchBrokerIntegration$' -count=1 -v | tee "$output/burst.log"
cd "$repo"
{
  printf '%s\n' 'broker,round,batch,worker_pool_max,backlog_events,drain_ms,peak_fanout_tasks,max_pipeline_commands,peak_redis_pipelines,pipeline_p95_ms,pipelines,sql_wait_count,sql_wait_ms,sql_peak_inuse,heap_start_bytes,heap_peak_bytes,gc_count,gc_pause_ms'
  sed -n 's/^.*: BURST,//p' "$output/burst.log"
} > docs/perf-evidence/fanout-integration/burst-rounds.csv
