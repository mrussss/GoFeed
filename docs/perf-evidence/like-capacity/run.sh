#!/usr/bin/env bash
set -euo pipefail

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$repo"
out="$repo/.run/like-capacity"
mkdir -p "$out"
export KAFKA_HOST_PORT=29092 MYSQL_DATABASE=gofeed_like_lab GOMAXPROCS=8
lab=(docker compose -p gofeed-capacity-lab -f docker-compose.yml -f docs/perf-evidence/like-throughput/compose.lab.yml)
"${lab[@]}" up -d --wait mysql redis kafka-topics

mysql_secret=$("${lab[@]}" exec -T mysql printenv MYSQL_ROOT_PASSWORD)
redis_secret=$("${lab[@]}" exec -T redis printenv REDIS_PASSWORD)
export GOFEED_LIKE_LAB_DSN="root:${mysql_secret}@tcp(127.0.0.1:13307)/gofeed_like_lab?parseTime=true"
export GOFEED_V2_REDIS_ADDR=127.0.0.1:16379 GOFEED_V2_REDIS_PASSWORD="$redis_secret"
export GOFEED_LIKE_CAPACITY_KAFKA=127.0.0.1:29092

case "${1:-}" in
  screen)
    export GOFEED_LIKE_CAPACITY_CASES="mixed:3200:8,mixed:4200:8,mixed:5200:8,hot:1400:8,hot:1800:8,hot:2200:8,hot:2600:8"
    ;;
  sustained)
    export GOFEED_LIKE_CAPACITY_CASES="mixed:4400:24,mixed:4800:28,mixed:5400:28,hot:1600:24,hot:1800:28,hot:2200:28"
    ;;
  refine)
    export GOFEED_LIKE_CAPACITY_CASES="${2:?give workload:rate:seconds cases separated by commas}"
    ;;
  confirm)
    export GOFEED_LIKE_CAPACITY_CASES="mixed:4200:45"
    ;;
  *)
    printf 'usage: %s screen|sustained|refine|confirm [cases]\n' "$0" >&2
    exit 2
    ;;
esac

cd backend
go test ./internal/video -run '^TestLikeOptimizedHTTPCeiling$' -count=1 -v -timeout=12m | tee "$out/$1.log"
