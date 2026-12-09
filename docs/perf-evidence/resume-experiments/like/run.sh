#!/usr/bin/env bash
set -euo pipefail

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$repo"
experiment=like
mode=${1:-full}
source "$repo/docs/perf-evidence/resume-experiments/environment.sh"
out="$repo/docs/perf-evidence/resume-experiments/like"
collector="$out/collect.py"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
out="$out/$mode-$run_id"
mkdir -p "$out"
exec > >(tee "$out/runner.log") 2>&1
printf 'Evidence directory %s\n' "$out"
export GOFEED_RESUME_RAW="$out"
export KAFKA_HOST_PORT=29092 MYSQL_DATABASE=gofeed_like_lab GOMAXPROCS=8
lab=(docker compose -p "gofeed-resume-like-${run_id,,}" -f "$repo/docker-compose.yml" -f "$repo/docs/perf-evidence/like-throughput/compose.lab.yml")
trap '"${lab[@]}" stop' EXIT
"${lab[@]}" up -d --wait mysql redis kafka-topics

mysql_secret=$("${lab[@]}" exec -T mysql printenv MYSQL_ROOT_PASSWORD)
redis_secret=$("${lab[@]}" exec -T redis printenv REDIS_PASSWORD)
export GOFEED_LIKE_LAB_DSN="root:${mysql_secret}@tcp(127.0.0.1:13307)/gofeed_like_lab?parseTime=true"
export GOFEED_V2_REDIS_ADDR=127.0.0.1:16379 GOFEED_V2_REDIS_PASSWORD="$redis_secret"
export GOFEED_LIKE_CAPACITY_KAFKA=127.0.0.1:29092
export GOFEED_RESUME_LIKE=1 JWT_SECRET=resume-like-http-only

case "$mode" in
  smoke)
    export GOFEED_RESUME_LIKE_SMOKE=1 GOFEED_RESUME_LIKE_SECONDS=3 GOFEED_RESUME_LIKE_ROUNDS=1
    ;;
  full)
    export GOFEED_RESUME_LIKE_SMOKE=0 GOFEED_RESUME_LIKE_SECONDS=30 GOFEED_RESUME_LIKE_ROUNDS=3
    ;;
  *)
    printf 'usage: %s [smoke|full]\n' "$0" >&2
    exit 2
    ;;
esac

record_environment > "$out/environment.txt"
cd backend
set +e
go test ./internal/video -run '^TestLikeHTTPComparison$' -count=1 -v \
  -timeout=120m 2>&1 | tee "$out/run.log"
test_status=${PIPESTATUS[0]}
set -e
printf '%d\n' "$test_status" > "$out/test-exit-code.txt"
if [[ "$test_status" -eq 0 ]] || rg -q '(LIKE|FEED)_RESULT,' "$out/run.log"; then
  PYTHONDONTWRITEBYTECODE=1 python3 "$collector" "$out/run.log" --out "$out"
fi
exit "$test_status"
