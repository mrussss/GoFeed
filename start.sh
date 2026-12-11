#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
cd "$ROOT_DIR"

BACKEND_DIR="${BACKEND_DIR:-$ROOT_DIR/backend}"
FRONTEND_DIR="${FRONTEND_DIR:-$ROOT_DIR/frontend}"
RUN_DIR="${RUN_DIR:-$BACKEND_DIR/.run}"

START_REDIS="${START_REDIS:-1}"
START_KAFKA="${START_KAFKA:-1}"
START_BACKEND="${START_BACKEND:-1}"
START_WORKER="${START_WORKER:-1}"
START_FRONTEND="${START_FRONTEND:-1}"

# 用 Compose 启动 Kafka、Redis 和 MySQL。
# START_KAFKA 控制是否启动 Compose 依赖，默认开启。
# COMPOSE_FILE 默认为仓库根目录的 docker-compose.yml。
# STOP_DOCKER=1 时退出脚本会关闭 Compose 服务。
COMPOSE_FILE="${COMPOSE_FILE:-$ROOT_DIR/docker-compose.yml}"
STOP_DOCKER="${STOP_DOCKER:-0}"

# 前端
# 默认缺少 node_modules 时安装依赖，可用 FRONTEND_INSTALL 覆盖。
# FRONTEND_SCRIPT 默认为 dev，可改为 preview 或 build。
FRONTEND_INSTALL="${FRONTEND_INSTALL:-auto}"
FRONTEND_SCRIPT="${FRONTEND_SCRIPT:-dev}"

# 启动 Compose 依赖时默认使用本机连接配置，MySQL 映射到 3307。可用 CONFIG_PATH 覆盖。
if [ -z "${CONFIG_PATH:-}" ] && [ "$START_KAFKA" = "1" ]; then
  CONFIG_PATH="configs/config.compose-local.yaml"
fi
export CONFIG_PATH
if [ "$START_KAFKA" = "1" ]; then
  # Compose 和本机 Go 进程使用同一个 dotenv 文件。
  export GOFEED_ENV_FILE="$ROOT_DIR/.env"
fi

# 不启动 Compose 时，有 redis-cli 就先检查已有 Redis 是否可连接。
REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_CONF="${REDIS_CONF:-}"

require_dir() {
  if [ ! -d "$2" ]; then
    echo "[start.sh] $1 dir not found: $2"
    exit 1
  fi
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "[start.sh] command not found: $1"
    exit 1
  fi
}

BACKEND_PID=""
WORKER_PID=""
FRONTEND_PID=""
REDIS_PID=""
COMPOSE_STARTED=0
cleanup() {
  set +e
  if [ -n "${FRONTEND_PID:-}" ]; then
    echo "[start.sh] Stopping frontend (pid=$FRONTEND_PID)"
    if [ "${FRONTEND_PROCESS_GROUP:-0}" = "1" ]; then
      kill -- "-$FRONTEND_PID" >/dev/null 2>&1 || true
    elif command -v taskkill >/dev/null 2>&1; then
      taskkill //PID "$FRONTEND_PID" //T //F >/dev/null 2>&1 || true
    else
      kill "$FRONTEND_PID" >/dev/null 2>&1 || true
    fi
  fi
  if [ -n "${WORKER_PID:-}" ]; then
    echo "[start.sh] Stopping worker (pid=$WORKER_PID)"
    kill "$WORKER_PID" >/dev/null 2>&1 || true
  fi
  if [ -n "${BACKEND_PID:-}" ]; then
    echo "[start.sh] Stopping backend (pid=$BACKEND_PID)"
    kill "$BACKEND_PID" >/dev/null 2>&1 || true
  fi
  if [ -n "$REDIS_PID" ]; then
    kill "$REDIS_PID" >/dev/null 2>&1 || true
  fi
  if [ "$STOP_DOCKER" = "1" ] && [ "$COMPOSE_STARTED" = "1" ]; then
    echo "[start.sh] Stopping docker compose services"
    "${COMPOSE_CMD[@]}" --project-directory "$ROOT_DIR" -f "$COMPOSE_FILE" stop mysql redis kafka >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [ "$START_BACKEND" = "1" ] || [ "$START_WORKER" = "1" ]; then
  require_dir backend "$BACKEND_DIR"
  mkdir -p "$RUN_DIR"
  require_cmd go
  RUN_DIR="$(cd "$RUN_DIR" && pwd)"
  GO_EXE="$(go env GOEXE)"
fi

if [ "$START_FRONTEND" = "1" ]; then
  require_dir frontend "$FRONTEND_DIR"
  mkdir -p "$RUN_DIR"
  require_cmd npm
fi

detect_compose() {
  if command -v docker >/dev/null 2>&1; then
    if docker compose version >/dev/null 2>&1; then
      COMPOSE_CMD=(docker compose)
      return 0
    fi
  fi
  if command -v docker-compose >/dev/null 2>&1; then
    COMPOSE_CMD=(docker-compose)
    return 0
  fi
  return 1
}

start_dependencies() {
  if ! detect_compose; then
    echo "[start.sh] Docker Compose is required to start MySQL, Redis and Kafka"
    return 1
  fi
  "${COMPOSE_CMD[@]}" --project-directory "$ROOT_DIR" -f "$COMPOSE_FILE" up -d --wait mysql redis kafka
  COMPOSE_STARTED=1
  # Topic 初始化是一次性任务，直接检查退出码。
  "${COMPOSE_CMD[@]}" --project-directory "$ROOT_DIR" -f "$COMPOSE_FILE" run --rm --no-deps kafka-topics
}

start_redis() {
  if ! command -v redis-server >/dev/null 2>&1; then
    echo "[start.sh] redis-server not found; skip starting Redis"
    return 0
  fi

  if command -v redis-cli >/dev/null 2>&1; then
    if [ "$(REDISCLI_AUTH="${REDIS_PASSWORD:-123456}" redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ping 2>/dev/null)" = "PONG" ]; then
      echo "[start.sh] Redis already running at $REDIS_HOST:$REDIS_PORT"
      return 0
    fi
  fi

  echo "[start.sh] Starting Redis at $REDIS_HOST:$REDIS_PORT"
  if [ -n "$REDIS_CONF" ]; then
    redis-server "$REDIS_CONF" --daemonize no >"$RUN_DIR/redis.log" 2>&1 &
  else
    redis-server --bind "$REDIS_HOST" --port "$REDIS_PORT" --requirepass "${REDIS_PASSWORD:-123456}" >"$RUN_DIR/redis.log" 2>&1 &
  fi
  REDIS_PID=$!
  echo "$REDIS_PID" >"$RUN_DIR/redis.pid"
}

start_backend_bg() {
  local binary="$RUN_DIR/gofeed-api$GO_EXE"
  (cd "$BACKEND_DIR" && go build -o "$binary" ./cmd)
  echo "[start.sh] Starting backend (background)"
  # 直接启动 Go 可执行文件，退出时可以向真正的 API 进程发送信号。
  (cd "$BACKEND_DIR" && exec "$binary") &
  BACKEND_PID=$!
  echo "$BACKEND_PID" >"$RUN_DIR/backend.pid"
  echo "[start.sh] Backend PID: $BACKEND_PID"
}

start_worker_bg() {
  local binary="$RUN_DIR/gofeed-worker$GO_EXE"
  (cd "$BACKEND_DIR" && go build -o "$binary" ./cmd/worker)
  echo "[start.sh] Starting worker (background)"
  (cd "$BACKEND_DIR" && exec "$binary") &
  WORKER_PID=$!
  echo "$WORKER_PID" >"$RUN_DIR/worker.pid"
  echo "[start.sh] Worker PID: $WORKER_PID"
}

start_frontend_bg() {
  if [ "$FRONTEND_INSTALL" = "1" ] || { [ "$FRONTEND_INSTALL" = "auto" ] && [ ! -d "$FRONTEND_DIR/node_modules" ]; }; then
    echo "[start.sh] Installing frontend deps"
    (cd "$FRONTEND_DIR" && npm ci)
  fi

  echo "[start.sh] Starting frontend (background, npm run $FRONTEND_SCRIPT)"
  # Unix 上为 npm 和 Vite 分配独立进程组，退出时一起清理。
  case "${OSTYPE:-}" in
    msys*|cygwin*) ;;
    *) set -m; FRONTEND_PROCESS_GROUP=1 ;;
  esac
  (cd "$FRONTEND_DIR" && exec npm run "$FRONTEND_SCRIPT") &
  FRONTEND_PID=$!
  if [ "${FRONTEND_PROCESS_GROUP:-0}" = "1" ]; then
    set +m
  fi
  echo "$FRONTEND_PID" >"$RUN_DIR/frontend.pid"
  echo "[start.sh] Frontend PID: $FRONTEND_PID"
}

if [ "$START_KAFKA" = "1" ] && { [ "$START_BACKEND" = "1" ] || [ "$START_WORKER" = "1" ]; }; then
  start_dependencies
fi

if [ "$START_KAFKA" != "1" ] && [ "$START_REDIS" = "1" ] && { [ "$START_BACKEND" = "1" ] || [ "$START_WORKER" = "1" ]; }; then
  start_redis
fi

if [ "$START_BACKEND" = "1" ]; then
  start_backend_bg
fi

if [ "$START_WORKER" = "1" ]; then
  start_worker_bg
fi

if [ "$START_FRONTEND" = "1" ]; then
  start_frontend_bg
fi

if [ "$START_BACKEND" = "1" ] || [ "$START_WORKER" = "1" ] || [ "$START_FRONTEND" = "1" ]; then
  echo "[start.sh] Press Ctrl+C to stop."
  wait
else
  echo "[start.sh] Nothing to start. Set START_BACKEND=1 and/or START_WORKER=1 and/or START_FRONTEND=1."
fi
