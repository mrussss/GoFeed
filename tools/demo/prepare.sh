#!/usr/bin/env bash
# 在已启动的本地 Compose 开发实例中执行，使用同一份导入映射续跑。
set -euo pipefail
cd "$(dirname "$0")/../.."
python3 tools/demo/prepare.py
bash tools/demo/accounts.sh
python3 tools/demo/seed.py 5
python3 tools/demo/seed.py
docker compose up -d --no-deps --build --wait frontend
python3 tools/demo/verify.py
