#!/usr/bin/env bash
# 停止 API 和 Worker 后运行。将连接选项传给 redis-cli，密码通过 REDISCLI_AUTH 提供。
set -euo pipefail

mode=${1:-}
case "$mode" in
  --check|--apply) shift ;;
  *) echo "用法: $0 --check|--apply [redis-cli 连接选项]" >&2; exit 2 ;;
esac

redis=(redis-cli --raw "$@")
if [[ $("${redis[@]}" PING) != PONG ]]; then
  echo "无法连接 Redis，请检查连接选项和认证" >&2
  exit 1
fi
plan=$(mktemp)
trap 'rm -f -- "$plan"' EXIT

# 先完成扫描，再逐个移动，避免在修改键空间的同时迭代游标。
"${redis[@]}" --scan --pattern 'v1:*' > "$plan"
declare -A seen=()
sources=()
destinations=()
while IFS= read -r source; do
  case "$source" in
    v1:feed:global_timeline:v2) dest=v1:feed:index:global ;;
    v1:feed:v2:author_timeline_repair) dest=v1:feed:index:author_repair ;;
    v1:feed:v2:pull_required_authors) dest=v1:feed:index:pull_required_authors ;;
    v1:feed:v2:deleted_videos) dest=v1:feed:index:deleted_videos ;;
    *)
      if [[ "$source" =~ ^v1:feed:v2:(author_timeline|inbox|following|active):([0-9]+)$ ]]; then
        kind=${BASH_REMATCH[1]}
        [[ "$kind" != author_timeline ]] || kind=author
        dest="v1:feed:index:$kind:${BASH_REMATCH[2]}"
      elif [[ "$source" =~ ^v1:hot:video:(merge:)?1m:v2:([0-9]{12})$ ]]; then
        kind=minute
        [[ -z "${BASH_REMATCH[1]}" ]] || kind=minute_snapshot
        dest="v1:hot:video:$kind:${BASH_REMATCH[2]}"
      else
        continue
      fi
      ;;
  esac
  [[ -z "${seen[$source]+seen}" ]] || continue
  seen[$source]=1
  sources+=("$source")
  destinations+=("$dest")
done < "$plan"

# 整批预检冲突。写入时再检查一次，保留目标数据和源键 TTL。
for dest in "${destinations[@]}"; do
  exists=$("${redis[@]}" EXISTS "$dest")
  if [[ "$exists" != 0 ]]; then
    echo "无法继续，目标键已存在或检查失败 $dest ($exists)" >&2
    exit 1
  fi
done

echo "待迁移键数 ${#sources[@]}"
[[ "$mode" == --apply ]] || exit 0
for i in "${!sources[@]}"; do
  result=$("${redis[@]}" EVAL '
    if redis.call("EXISTS", KEYS[1]) == 0 then return 0 end
    if redis.call("RENAMENX", KEYS[1], KEYS[2]) == 1 then return 1 end
    return -1
  ' 2 "${sources[i]}" "${destinations[i]}")
  case "$result" in
    0|1) ;;
    *) echo "迁移停在 ${sources[i]} ($result)" >&2; exit 1 ;;
  esac
done
echo "迁移完成"
