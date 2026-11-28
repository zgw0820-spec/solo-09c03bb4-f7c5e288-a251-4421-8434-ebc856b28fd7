"""一次性引导：建三主集群，并预置一个“已搬过部分键、正在迁移中”的槽。

全部步骤幂等：
- 集群已存在（槽已分配）则跳过建集群；
- 目标槽已处于 MIGRATING/IMPORTING 则跳过预置；
- 容器重启、卷保留时不会重复造数据。
"""
from __future__ import annotations

import sys
import time

from . import cluster as C
from .config import settings


def _cluster_ready() -> bool:
    info = C.cluster_info(settings.nodes[0])
    return info.get("cluster_slots_assigned") == "16384" and info.get(
        "cluster_state"
    ) == "ok"


def ensure_cluster() -> None:
    if _cluster_ready():
        print("[bootstrap] 集群已存在，跳过创建")
        return

    print("[bootstrap] 创建三主集群 ...")
    ids = C.my_ids()
    first = settings.nodes[0]
    r0 = C.client(first)
    # 1) Gossip 会面
    for node in settings.nodes[1:]:
        r0.execute_command("CLUSTER", "MEET", node.host, node.port)

    # 2) 等分 16384 个槽：5461 / 5461 / 5462
    bounds = [(0, 5460), (5461, 10922), (10923, 16383)]
    for node, (lo, hi) in zip(settings.nodes, bounds):
        C.client(node).execute_command(
            "CLUSTER", "ADDSLOTS", *(str(s) for s in range(lo, hi + 1))
        )

    # 3) 等待 gossip 收敛、集群 ok
    deadline = time.time() + 30
    while time.time() < deadline:
        if all(
            C.cluster_info(n).get("cluster_state") == "ok" for n in settings.nodes
        ):
            print("[bootstrap] 集群状态 ok，节点映射：", ids)
            return
        time.sleep(0.3)
    raise RuntimeError("集群创建后 30s 内未收敛到 ok")


def _find_hashtag_for_slot(slot: int) -> str:
    """找一个字符串 tag，使 CLUSTER KEYSLOT '{tag}' == slot。"""
    for i in range(1_000_000):
        tag = str(i)
        if C.crc16_slot("{" + tag + "}") == slot:
            return tag
    raise RuntimeError(f"找不到槽 {slot} 的 hash tag")


def seed_half_migrated_slot() -> None:
    slot = settings.demo_slot
    target = settings.by_name[settings.demo_target]

    view = C.get_nodes_view(settings.nodes[0])
    owner_id, state, _peer = view.owner_of(slot)
    if state in ("migrating", "importing"):
        print(f"[bootstrap] 槽 {slot} 已处于迁移中（{state}），跳过预置")
        return
    if state != "stable" or owner_id is None:
        raise RuntimeError(f"槽 {slot} 状态异常: {state}")

    ids = C.my_ids()
    id_to_name = {nid: name for name, nid in ids.items()}
    source = settings.by_name[id_to_name[owner_id]]
    if source.name == target.name:
        raise RuntimeError(f"槽 {slot} 的属主就是目标节点 {target.name}，无法演示迁移")

    tag = _find_hashtag_for_slot(slot)
    prefix = settings.key_prefix
    # 6 个同槽键：部分带 TTL、一个永久键，便于验证 TTL 保留
    specs = [
        (f"{prefix}{{{tag}}}:k1", "alpha", 1000),
        (f"{prefix}{{{tag}}}:k2", "bravo", 2000),
        (f"{prefix}{{{tag}}}:k3", "charlie", 3600),
        (f"{prefix}{{{tag}}}:k4", "delta", 500),
        (f"{prefix}{{{tag}}}:k5", "echo", -1),     # 永久键
        (f"{prefix}{{{tag}}}:k6", "foxtrot", 7200),
    ]
    src_r = C.client(source)

    # 1) 全部键先写到源端（槽的当前属主，键命令合法）。
    #    幂等检查只查源端：稳定状态下非属主会正确地回 MOVED，不能对其发键命令。
    print(f"[bootstrap] 在 {source.name} 写入 {len(specs)} 个槽 {slot} 的键 ...")

    def _stable_write(key: str, val: str, ttl: int) -> None:
        # ADDSLOTS 后存在 gossip 收敛窗口，节点可能短暂回 MOVED-to-self，重试即可
        for attempt in range(20):
            try:
                if ttl and ttl > 0:
                    src_r.set(key, val, ex=ttl)
                else:
                    src_r.set(key, val)
                return
            except C.redis_lib.exceptions.ResponseError as exc:
                if "MOVED" not in str(exc) or attempt == 19:
                    raise
                time.sleep(0.3)

    for key, val, ttl in specs:
        if src_r.exists(key):
            continue  # 幂等：源端已有则不动
        _stable_write(key, val, ttl)

    # 2) 先打 MIGRATING/IMPORTING 标记（nodes.conf 持久化，重启后仍是半途）
    C.set_slot(source, slot, "MIGRATING", ids[target.name])
    C.set_slot(target, slot, "IMPORTING", ids[source.name])

    # 3) 用正式的 MIGRATE 预迁前 3 个键（内部 DUMP+RESTORE，携带剩余 TTL）。
    #    目标端已有同名键则跳过——MIGRATE 默认遇同名键报错，这里转为安全跳过。
    pre_moved = [k for k, _v, _t in specs[:3]]
    print(f"[bootstrap] 预迁移 {len(pre_moved)} 个键到 {target.name} ...")
    for key in pre_moved:
        if not C.client(source).exists(key):
            # 上次运行已迁走（源端没有），目标端应由 ASKING 探测确认
            if C.key_exists(target, key):
                continue
            raise RuntimeError(f"预置异常：{key} 两端都不存在")
        if C.key_exists(target, key):
            C.client(source).delete(key)  # 目标端已有，清理源端残留
            continue
        C.migrate_key(source, target, key)

    left = C.count_keys_in_slot(source, slot)
    print(
        f"[bootstrap] 预置完成：槽 {slot} {source.name} -> {target.name}，"
        f"已迁 {len(pre_moved)} 个，源端剩余 {left} 个"
    )

    # 一个落在其他槽的普通业务键，供演示迁移期间业务读写不受影响
    biz_key = f"{prefix}biz:hello"
    if C.crc16_slot(biz_key) == slot:
        biz_key = f"{prefix}biz:hello2"
    biz_owner_id, _s, _p = view.owner_of(C.crc16_slot(biz_key))
    biz_node = settings.by_name[id_to_name[biz_owner_id]]
    C.client(biz_node).set(biz_key, "world", nx=True)
    print(f"[bootstrap] 业务演示键 {biz_key} 位于节点 {biz_node.name}")


def main() -> None:
    C.ping_all()
    ensure_cluster()
    seed_half_migrated_slot()
    print("[bootstrap] 全部就绪")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"[bootstrap] 失败: {exc}", file=sys.stderr)
        sys.exit(1)
