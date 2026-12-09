#!/usr/bin/env bash

# Called by the experiment runners after the isolated lab is healthy.
record_environment() {
  date -u +'%Y-%m-%dT%H:%M:%SZ'
  git rev-parse HEAD refs/remotes/origin/main
  git status --short --branch
  (cd backend && go version && go env GOOS GOARCH)
  printf 'GOMAXPROCS=%s\n' "$GOMAXPROCS"
  uname -srvm
  lscpu | awk '/^CPU\(s\):|^Model name:/'
  free -h
  docker version --format '{{.Server.Version}}'
  docker compose version
  docker info --format 'Docker CPUs={{.NCPU}} memory_bytes={{.MemTotal}} driver={{.Driver}}'
  docker ps --format '{{.Names}} {{.Image}}'
  local id
  while read -r id; do
    docker inspect --format '{{.Name}} image={{.Config.Image}} digest={{.Image}} cpus={{.HostConfig.NanoCpus}} cpuset={{.HostConfig.CpusetCpus}} memory={{.HostConfig.Memory}}' "$id"
  done < <("${lab[@]}" ps -q)
  "${lab[@]}" exec -T mysql sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -e "SELECT VERSION(), @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin, @@max_connections, @@innodb_lock_wait_timeout, @@innodb_buffer_pool_size"'
  "${lab[@]}" exec -T redis sh -ec 'export REDISCLI_AUTH="$REDIS_PASSWORD"; redis-server --version; redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy'
  if [[ "$experiment" == like ]]; then
    "${lab[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe
  fi
  sha256sum backend/internal/{video/like_http_comparison_test.go,feed/read_comparison_test.go} docker-compose.yml docs/perf-evidence/like-throughput/compose.lab.yml
}
