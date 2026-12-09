#!/usr/bin/env bash
set -euo pipefail

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$repo"
export KAFKA_HOST_PORT=29092 MYSQL_DATABASE=gofeed_like_lab GOMAXPROCS=8
out="$repo/.run/like-throughput"
mkdir -p "$out"
lab=(docker compose -p gofeed-like-lab -f docker-compose.yml -f docs/perf-evidence/like-throughput/compose.lab.yml)
"${lab[@]}" up -d --wait mysql redis kafka

mysql_secret=$("${lab[@]}" exec -T mysql printenv MYSQL_ROOT_PASSWORD)
redis_secret=$("${lab[@]}" exec -T redis printenv REDIS_PASSWORD)
export GOFEED_LIKE_LAB_DSN="root:${mysql_secret}@tcp(127.0.0.1:13307)/gofeed_like_lab?parseTime=true"
export GOFEED_V2_REDIS_ADDR=127.0.0.1:16379 GOFEED_V2_REDIS_PASSWORD="$redis_secret"
export GOFEED_LIKE_LAB_KAFKA=127.0.0.1:29092

cd backend
case "${1:-}" in
  sql)
    go test ./internal/video -run '^TestLike(SQLThroughput|LabSQLClassifiesTransactionStages)$' -count=1 -v -timeout=12m | tee "$out/sql.log"
    ;;
  kafka)
    go test ./internal/video -run '^TestLike(KafkaSchedulingThroughput|K2IndependentProgressAndReplay)$' -count=1 -v -timeout=12m | tee "$out/kafka.log"
    ;;
  combined)
    go test ./internal/video -run '^TestLike(SQLSoak|BatchCountCorrectness|BatchCountSQLThroughput)$' -count=1 -v -timeout=12m | tee "$out/sql-variant.log"
    export GOFEED_LIKE_LAB_KAFKA_WINNER="${2:-K2}"
    go test ./internal/video -run '^TestLikeKafkaSQLFactorial$' -count=1 -v -timeout=12m | tee "$out/factorial.log"
    ;;
  *)
    printf 'usage: %s sql|kafka|combined [K1|K2]\n' "$0" >&2
    exit 2
    ;;
esac
