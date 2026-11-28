#!/bin/sh
# 1) 等待三个 Redis 节点可连
# 2) 建集群（已存在则跳过）
# 3) 预置“已搬过部分键的槽”（幂等，已预置则跳过）
# 4) 启动 FastAPI
set -e

echo "[entrypoint] waiting for redis nodes: ${REDIS_NODES}"
python -m app.bootstrap

echo "[entrypoint] starting FastAPI on :8000"
exec uvicorn app.main:app --host 0.0.0.0 --port 8000
