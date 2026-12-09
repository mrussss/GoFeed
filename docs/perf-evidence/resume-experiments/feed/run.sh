#!/usr/bin/env bash
set -euo pipefail

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$repo"
experiment=feed
mode=${1:-full}
source "$repo/docs/perf-evidence/resume-experiments/environment.sh"
out="$repo/docs/perf-evidence/resume-experiments/feed"
collector="$out/collect.py"
run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
out="$out/$mode-$run_id"
mkdir -p "$out"
exec > >(tee "$out/runner.log") 2>&1
printf 'Evidence directory %s\n' "$out"
export GOFEED_RESUME_RAW="$out"
export MYSQL_DATABASE=gofeed_read_test GOMAXPROCS=8
lab=(docker compose -p "gofeed-resume-feed-${run_id,,}" -f "$repo/docker-compose.yml" -f "$repo/docs/perf-evidence/like-throughput/compose.lab.yml")
trap '"${lab[@]}" stop' EXIT
"${lab[@]}" up -d --wait mysql redis

mysql_secret=$("${lab[@]}" exec -T mysql printenv MYSQL_ROOT_PASSWORD)
redis_secret=$("${lab[@]}" exec -T redis printenv REDIS_PASSWORD)
export FEED_READ_TEST_DSN="root:${mysql_secret}@tcp(127.0.0.1:13307)/gofeed_read_test?parseTime=true"
export GOFEED_V2_REDIS_ADDR=127.0.0.1:16379 GOFEED_V2_REDIS_PASSWORD="$redis_secret"
export GOFEED_RESUME_FEED=1

case "$mode" in
  smoke)
    export GOFEED_RESUME_FEED_ROUNDS=1 GOFEED_RESUME_FEED_SECONDS=3
    ;;
  full)
    export GOFEED_RESUME_FEED_ROUNDS=3 GOFEED_RESUME_FEED_SECONDS=30
    ;;
  *)
    printf 'usage: %s [smoke|full]\n' "$0" >&2
    exit 2
    ;;
esac

record_environment > "$out/environment.txt"
cd backend
set +e
go test ./internal/feed -run '^TestFeedReadComparison$' -count=1 -v \
  -timeout=60m 2>&1 | tee "$out/run.log"
test_status=${PIPESTATUS[0]}
set -e
printf '%d\n' "$test_status" > "$out/test-exit-code.txt"
if [[ "$test_status" -eq 0 ]] || rg -q '(LIKE|FEED)_RESULT,' "$out/run.log"; then
  PYTHONDONTWRITEBYTECODE=1 python3 "$collector" "$out/run.log" --out "$out"
fi
exit "$test_status"
