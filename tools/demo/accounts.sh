#!/usr/bin/env bash
set -euo pipefail
umask 077
mkdir -p .run
if [[ ! -e .run/demo-password ]]; then
  python3 -c 'import secrets; print(secrets.token_urlsafe(20))' > .run/demo-password
fi
export GOFEED_DEMO_PASSWORD="$(cat .run/demo-password)"
(cd backend && CGO_ENABLED=0 go build -o ../.run/bootstrap ./cmd/demo)
docker compose cp .run/bootstrap backend:/tmp/bootstrap
python3 tools/demo/profiles.py | docker compose exec -T -e GOFEED_DEMO_PASSWORD backend /tmp/bootstrap
