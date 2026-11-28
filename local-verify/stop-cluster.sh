#!/usr/bin/env bash
# 停止本地试跑集群并清空数据（恢复到未初始化状态）
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
REDIS_CLI="$ROOT/redis-7.4.2/src/redis-cli"
for i in 1 2 3; do
  PORT=$((7000 + i))
  "$REDIS_CLI" -p "$PORT" shutdown nosave 2>/dev/null || true
done
sleep 1
rm -rf "$ROOT/cluster-run"
echo "cluster stopped, data removed"
