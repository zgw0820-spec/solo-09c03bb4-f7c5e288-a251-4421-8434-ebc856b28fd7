#!/usr/bin/env bash
# 本地试跑：用编译出的 redis-server 起三主集群（端口 7001-7003），
# 数据目录彼此独立，对应 docker-compose 中的三个 redis 服务。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
REDIS_SRC="$ROOT/redis-7.4.2/src"
RUN_DIR="$ROOT/cluster-run"

mkdir -p "$RUN_DIR"
for i in 1 2 3; do
  PORT=$((7000 + i))
  DIR="$RUN_DIR/node$i"
  mkdir -p "$DIR"
  cat > "$DIR/redis.conf" <<EOF
port $PORT
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 5000
appendonly yes
save 60 1
dir $DIR
dbfilename dump.rdb
logfile $DIR/redis.log
daemonize yes
pidfile $DIR/redis.pid
bind 127.0.0.1
EOF
  "$REDIS_SRC/redis-server" "$DIR/redis.conf"
  echo "node$i started on $PORT"
done

# 等待可连
for i in 1 2 3; do
  PORT=$((7000 + i))
  for _ in $(seq 1 30); do
    if "$REDIS_SRC/redis-cli" -p "$PORT" ping >/dev/null 2>&1; then break; fi
    sleep 0.3
  done
done
echo "all nodes up"
