"""FastAPI 路由：发起续迁/暂停/冲突裁决/查看三节点槽归属/业务读写演示。"""
from __future__ import annotations

import time

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from . import cluster as C
from .config import settings
from .engine import CONFLICT, engine

router = APIRouter(prefix="/api")


class ConflictResolveIn(BaseModel):
    action: str = Field(..., pattern="^(keep_target|keep_source)$")


class BusinessIOIn(BaseModel):
    key: str
    value: str | None = None  # 给 value 就是写，不给就是读


@router.get("/status")
def status() -> dict:
    """任务状态 + 三个主节点各自认定的槽归属。"""
    slot = engine.get_state()["slot"]
    ids = C.my_ids()
    id_to_name = {nid: name for name, nid in ids.items()}
    per_node: dict[str, dict] = {}
    for node in settings.nodes:
        view = C.get_nodes_view(node)
        owner_id, state, peer_id = view.owner_of(slot)
        per_node[node.name] = {
            "node_id": ids[node.name],
            "viewed_owner": id_to_name.get(owner_id, owner_id),
            "viewed_owner_id": owner_id,
            "slot_state": state,
            "peer": id_to_name.get(peer_id, peer_id) if peer_id else None,
            "link_state": view.nodes[ids[node.name]].link_state,
        }

    st = engine.get_state()
    src_name, tgt_name = st.get("source_name"), st.get("target_name")
    key_counts = {}
    for name in (src_name, tgt_name, *(n.name for n in settings.nodes)):
        if name and name not in key_counts:
            key_counts[name] = C.count_keys_in_slot(settings.by_name[name], slot)

    return {
        "slot": slot,
        "job": st,
        "per_node_views": per_node,
        "key_counts_in_slot": key_counts,
        "nodes": [
            {"name": n.name, "host": n.host, "port": n.port} for n in settings.nodes
        ],
    }


@router.post("/migration/start")
def start_migration() -> dict:
    try:
        return engine.start_or_resume()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/migration/pause")
def pause_migration() -> dict:
    return engine.pause()


@router.get("/conflicts")
def list_conflicts() -> dict:
    st = engine.get_state()
    return {"conflicts": st["conflicts"], "status": st["status"]}


@router.post("/conflicts/{index}/resolve")
def resolve_conflict(index: int, body: ConflictResolveIn) -> dict:
    try:
        return engine.resolve_conflict(index, body.action)
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/business/io")
def business_io(body: BusinessIOIn) -> dict:
    """业务单键读写：经 Redis Cluster 协议（MOVED/ASK 自动重定向）访问集群。

    迁移进行中也照常可用——这是验证“业务读写不受槽迁移影响”的入口。
    """
    from redis.cluster import RedisCluster

    seed = settings.nodes[0]
    rc = RedisCluster(
        host=seed.host, port=seed.port, decode_responses=True,
        socket_timeout=5, socket_connect_timeout=5,
    )
    try:
        slot = C.crc16_slot(body.key)
        if body.value is not None:
            rc.set(body.key, body.value)
            return {"op": "SET", "key": body.key, "slot": slot, "ok": True}
        val = rc.get(body.key)
        return {"op": "GET", "key": body.key, "slot": slot, "value": val}
    finally:
        rc.close()


@router.get("/keys")
def slot_keys() -> dict:
    """槽内键在三个节点上的物理分布（直连实况）。"""
    slot = engine.get_state()["slot"]
    out: dict[str, list] = {}
    for node in settings.nodes:
        cnt = C.count_keys_in_slot(node, slot)
        keys = C.keys_in_slot(node, slot, max(cnt, 1)) if cnt else []
        detail = []
        for k in keys:
            # ASKING 保护：IMPORTING 节点上普通 PTTL 会回 ASK 重定向
            pttl = C.asking_execute(node, "PTTL", k)
            detail.append({"key": k, "pttl_ms": pttl})
        out[node.name] = detail
    return {"slot": slot, "distribution": out}


@router.get("/health")
def health() -> dict:
    t0 = time.time()
    pings = {}
    for node in settings.nodes:
        try:
            C.client(node).ping()
            pings[node.name] = "up"
        except Exception as exc:  # noqa: BLE001
            pings[node.name] = f"down: {exc}"
    return {"ok": all(v == "up" for v in pings.values()),
            "pings": pings, "latency_ms": int((time.time() - t0) * 1000)}
