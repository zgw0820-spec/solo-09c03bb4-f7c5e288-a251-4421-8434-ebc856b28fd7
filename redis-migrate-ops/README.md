# Redis Cluster 槽续迁操作页

一个用 FastAPI 实现的 Redis Cluster 槽迁移运维页面：用 Docker Compose 启动
**三主集群 + 操作服务**，预置一个「已经搬过部分键、停在半途」的槽，
值班员可在网页上发起续迁、查看三个主节点各自认定的槽归属，并处理同名键冲突。

## 功能与设计要点

| 需求 | 实现方式 |
| --- | --- |
| 三主集群 + 服务都用 Compose 启动 | `docker-compose.yml`：三个 `redis:7.4-alpine` 主节点（无副本）+ 一个 FastAPI 服务，数据走命名卷 |
| 预置搬了一半的槽 | `app/bootstrap.py` 幂等建集群、写入 6 个同槽键（含 TTL/永久键）、用 `MIGRATE` 预迁 3 个，再置 `MIGRATING/IMPORTING` 标记（写入 nodes.conf，重启不丢） |
| 业务单键读写照常走集群 | 页面「业务读写」用 `redis.cluster.RedisCluster`，自动处理 MOVED/ASK 重定向；迁移进行中也可对**正在迁移的槽**的键读写 |
| 搬键保留剩余 TTL | 用 Redis 原生 `MIGRATE`（内部 DUMP+RESTORE，携带 PTTL）；迁后校验 TTL 未丢失 |
| 两端同名键即停、报冲突、双留存 | 迁移前用带 `ASKING` 的探测检查目标端；同名则立即停迁，记录两端值摘要 + DUMP 十六进制原文，谁都不覆盖，等待人工裁决 |
| 中断后从节点实况续迁 | 每轮重新读取 `CLUSTER NODES` / `COUNTKEYSINSLOT` / 键是否存在，以节点实况为唯一事实来源；任务文件丢失也能仅凭 MIGRATING/IMPORTING 标记推导方向 |
| 已到目标端的键不重写 | 源端 `GETKEYSINSLOT` 只列尚未迁走的键；已在目标端的键天然不会再被处理 |
| 源端搬空才交槽 | `COUNTKEYSINSLOT==0` 才对三个节点发 `CLUSTER SETSLOT <slot> NODE <target>` |
| 三个主节点都认可才显示完成 | 交槽后轮询三个节点各自的 `CLUSTER NODES` 视图，三方都认定新属主且无迁移标记才置 `completed` |

### 关于 ASKING 的关键细节

槽处于 IMPORTING 状态时，对目标节点的普通键命令会收到 ASK 重定向，
必须在同一条连接上先发 `ASKING`。而 `ASKING` 是**连接级一次性标志**，
连接池复用会导致标志残留或丢失。因此 `app/resp.py` 用标准库实现了一个
零依赖的 RESP2 一次性连接：每次探测都开全新 socket、先 ASKING 再发命令、
用完即关；对「键不在本节点」返回的 ASK/MOVED 重定向，语义化解释为「不存在」。

## 目录结构

```
redis-migrate-ops/
├── docker-compose.yml      # 三主 redis + FastAPI 服务编排
├── Dockerfile              # ops 镜像（含 redis-cli 便于排障）
├── requirements.txt
├── entrypoint.sh           # 等待节点 -> 建集群/预置 -> 启动 uvicorn
└── app/
    ├── config.py           # 环境变量配置
    ├── cluster.py          # 集群拓扑解析、槽归属视图、迁移原语
    ├── resp.py             # 自包含 RESP2 + ASKING 一次性连接
    ├── bootstrap.py        # 幂等建集群 + 预置半迁槽
    ├── engine.py           # 迁移状态机（续迁/暂停/冲突/三方确认）
    ├── routes.py           # FastAPI 路由
    ├── main.py
    └── templates/index.html# 操作页
```

## 快速开始（Docker）

```bash
cd redis-migrate-ops
docker compose up --build
# 打开 http://localhost:8000
```

页面每 3 秒自动刷新。操作流程：

1. 查看「三主节点认定的槽归属」与各节点槽内键数，初始为 a 视角 `migrating`、
   b 视角 `importing`、c 视角仍 `stable` 归 a，键分布 a=3 / b=3。
2. 点「发起续迁 / 继续」，引擎搬完源端剩余键后交槽，三主节点一致认定归 b 即完成。
3. 「暂停（中断）」可在任意键之间停下；直接重启容器也能从实况续迁。
4. 若预置/人为制造了同名键，页面会停在 `conflict` 并展示两端值，
   选择「保留目标端值」或「保留源端值」裁决后再续迁。

## 主要环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `REDIS_NODES` | 本地 7001-7003 | 格式 `名称=主机:端口,...`，须 3 个 |
| `DEMO_SLOT` | `4096` | 预置的半迁槽 |
| `DEMO_TARGET` | `b` | 迁入目标节点名 |
| `MIGRATE_STEP_DELAY` | `0.4` | 每搬一个键后的停顿秒数，便于观察/中断 |
| `JOB_STATE_FILE` | `/tmp/migration-job.json` | 任务状态持久化文件（Compose 中挂卷） |

## HTTP API

- `GET  /api/status` 任务状态 + 三节点槽归属视图 + 各节点槽内键数
- `POST /api/migration/start` 发起/继续迁移
- `POST /api/migration/pause` 暂停（保留节点侧迁移标记与键位置）
- `GET  /api/conflicts` 冲突列表（含两端值快照）
- `POST /api/conflicts/{i}/resolve` `{"action":"keep_target"|"keep_source"}`
- `POST /api/business/io` 业务单键读写（走集群协议，自动重定向）
- `GET  /api/keys` 槽内键在三节点的物理分布与剩余 TTL
- `GET  /api/health` 三节点连通性

## 本地无 Docker 试跑

本仓库在无 Docker 的环境用源码编译的 redis-server 做过等价验证，
辅助脚本放在同级 `local-verify/`（不属于镜像构建上下文）：
`start-cluster.sh` 起三主、`reset-demo.sh` 重置半迁态、`stop-cluster.sh` 清理。
