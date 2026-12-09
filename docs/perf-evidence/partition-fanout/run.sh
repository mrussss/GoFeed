#!/usr/bin/env bash
set -euo pipefail

repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$repo"
output="$repo/.run/partition-fanout"
mkdir -p "$output"
export KAFKA_HOST_PORT=29092 MYSQL_DATABASE=gofeed_partition_lab
lab=(docker compose -p gofeed-partition-lab -f docker-compose.yml -f docs/perf-evidence/partition-fanout/compose.lab.yml)
"${lab[@]}" up -d --wait mysql redis kafka

mysql_secret=$("${lab[@]}" exec -T mysql printenv MYSQL_ROOT_PASSWORD)
redis_secret=$("${lab[@]}" exec -T redis printenv REDIS_PASSWORD)
export GOFEED_V2_MYSQL_DSN="root:${mysql_secret}@tcp(127.0.0.1:13307)/gofeed_partition_lab?parseTime=true"
export GOFEED_V2_REDIS_ADDR=127.0.0.1:16379 GOFEED_V2_REDIS_PASSWORD="$redis_secret"
export GOFEED_PARTITION_LAB_KAFKA=127.0.0.1:29092 GOMAXPROCS=8

cd backend
for round in 1 2 3; do
  GOFEED_PARTITION_ROUND="$round" go test ./internal/middleware/kafka \
    -run '^TestLikePartitionMatrix$' -count=1 -v -timeout=18m | tee "$output/partition-$round.log"
done
GOFEED_FANOUT_BATCH_LAB=1 go test ./internal/worker \
  -run '^TestV2FanoutBatchMatrix$' -count=1 -v | tee "$output/fanout.log"
python3 "$repo/docs/perf-evidence/partition-fanout/collect.py" "$output"
