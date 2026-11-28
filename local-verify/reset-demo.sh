#!/usr/bin/env bash
# 把本地集群可靠重置为“半迁槽”初始状态。
# 关键安全约束：只有在确认槽 4096 已稳定归源端 a 之后才允许 flushall，
# 避免槽仍在 b 时误清演示键。
set -euo pipefail
ROOT="/workspace/local-verify"
RC="$ROOT/redis-7.4.2/src/redis-cli"
APP="/workspace/redis-migrate-ops"
JOB="/tmp/migration-job-test.json"
A_ID=$("$RC" -p 7001 cluster myid)

slot_owner_id() {
  # CLUSTER SLOTS 逐行输出：每段为 起点 终点 host port nodeid，取包含 4096 的段的 node id
  "$RC" -p 7001 cluster slots | /workspace/.venv/bin/python -c "
import sys
lines=[l.strip() for l in sys.stdin if l.strip()]
i=0
while i < len(lines):
    lo, hi = int(lines[i]), int(lines[i+1])
    host, port, node_id = lines[i+2], lines[i+3], lines[i+4]
    if lo <= 4096 <= hi:
        print(node_id); break
    i += 5
"
}

# 1) 清迁移标记，再把槽 4096 属主显式恢复为 a（a 的稳定范围本就含该槽）
for p in 7001 7002 7003; do
  "$RC" -p "$p" cluster setslot 4096 stable >/dev/null 2>&1 || true
  "$RC" -p "$p" cluster setslot 4096 node "$A_ID" >/dev/null 2>&1 || true
done
sleep 1

# 2) 等待并校验槽 4096 已稳定归属 a，且无任何迁移标记
for _ in $(seq 1 20); do
  [ "$(slot_owner_id)" = "$A_ID" ] && break
  sleep 0.5
done
owner="$(slot_owner_id)"
if [ "$owner" != "$A_ID" ]; then
  echo "ERROR: 槽 4096 属主不是 a（实际=$owner），终止以免误清数据" >&2
  exit 2
fi
marker=$("$RC" -p 7001 cluster nodes | grep -E '4096(->|-<)' || true)
if [ -n "$marker" ]; then
  echo "ERROR: 仍存在迁移标记: $marker" >&2; exit 2
fi

# 3) 安全清数据并删任务文件
for p in 7001 7002 7003; do "$RC" -p "$p" flushall >/dev/null; done
rm -f "$JOB"

# 4) 重新 bootstrap，预置 6 键、预迁 3 个并打双向标记
cd "$APP"
REDIS_NODES="a=127.0.0.1:7001,b=127.0.0.1:7002,c=127.0.0.1:7003" \
DEMO_SLOT=4096 DEMO_TARGET=b JOB_STATE_FILE="$JOB" \
/workspace/.venv/bin/python -m app.bootstrap

# 5) 结果校验：必须 a=3 / b=3 且双向标记齐全
ca=$("$RC" -p 7001 cluster countkeysinslot 4096)
cb=$("$RC" -p 7002 cluster countkeysinslot 4096)
ma=$("$RC" -p 7001 cluster nodes | grep -c '4096->' || true)
mb=$("$RC" -p 7002 cluster nodes | grep -c '4096-<' || true)
echo "--- reset result: a=$ca b=$cb markers(a=$ma b=$mb) ---"
[ "$ca" = "3" ] && [ "$cb" = "3" ] && [ "$ma" = "1" ] && [ "$mb" = "1" ] \
  || { echo "ERROR: 重置结果不符合预期" >&2; exit 3; }
