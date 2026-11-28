"""Redis Cluster 底层操作：连接、CLUSTER NODES 解析、槽归属视图、迁移原语。

所有命令都直连具体节点发送（不经过集群重定向客户端），
这样才能精确控制 MIGRATING/IMPORTING 状态和 MIGRATE 流程。
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

import redis as redis_lib
from redis.cluster import key_slot as _key_slot

from .config import NodeAddr, settings

# 集群节点行里的迁移标记，例如 [4096->-abc123] / [4096-<-def456]
_MIGRATING_RE = re.compile(r"^\[(\d+)->-([0-9a-fA-F]+)\]$")
_IMPORTING_RE = re.compile(r"^\[(\d+)-<-([0-9a-fA-F]+)\]$")


def crc16_slot(key: str | bytes) -> int:
    """计算 key 所属的集群槽（0..16383）。"""
    if isinstance(key, str):
        key = key.encode()
    # 与 Redis 集群规则一致：hash tag 只取 {} 内的部分
    if b"{" in key and b"}" in key:
        left = key.index(b"{") + 1
        right = key.index(b"}", left)
        if right > left:
            key = key[left:right]
    return _key_slot(key)


@dataclass
class ParsedNode:
    node_id: str
    host: str
    port: int
    flags: str
    master_id: str
    link_state: str
    stable_ranges: list[tuple[int, int]] = field(default_factory=list)
    migrating: dict[int, str] = field(default_factory=dict)   # slot -> peer id
    importing: dict[int, str] = field(default_factory=dict)   # slot -> peer id


@dataclass
class ParsedClusterNodes:
    nodes: dict[str, ParsedNode]

    def owner_of(self, slot: int) -> tuple[str | None, str, str | None]:
        """返回 (owner_node_id, state, peer_node_id)。

        state: stable / migrating / importing / no_owner
        - migrating：owner 是源节点（仍持稳定槽位），peer 是目标；
        - importing：owner 是导入节点，peer 是源；
        迁移标记优先于稳定范围判断。
        """
        peer: str | None = None
        state = "stable"
        owner: str | None = None
        imp_owner: str | None = None
        imp_peer: str | None = None
        for node in self.nodes.values():
            if slot in node.migrating:
                owner, peer, state = node.node_id, node.migrating[slot], "migrating"
            elif slot in node.importing:
                imp_owner, imp_peer = node.node_id, node.importing[slot]
        if owner is None and imp_owner is not None:
            owner, peer, state = imp_owner, imp_peer, "importing"
        if owner is None:
            for node in self.nodes.values():
                if any(lo <= slot <= hi for lo, hi in node.stable_ranges):
                    owner = node.node_id
                    break
        if owner is None and state == "stable":
            state = "no_owner"
        return owner, state, peer


def parse_cluster_nodes(raw: str) -> ParsedClusterNodes:
    nodes: dict[str, ParsedNode] = {}
    for line in raw.splitlines():
        parts = line.split()
        if len(parts) < 8:
            continue
        node_id, addr, flags, master_id = parts[0], parts[1], parts[2], parts[3]
        link_state = parts[7]
        addr_main = addr.split("@", 1)[0]
        host, _, port = addr_main.rpartition(":")
        parsed = ParsedNode(
            node_id=node_id,
            host=host,
            port=int(port),
            flags=flags,
            master_id=master_id if master_id != "-" else "",
            link_state=link_state,
        )
        for token in parts[8:]:
            if m := _MIGRATING_RE.match(token):
                parsed.migrating[int(m.group(1))] = m.group(2)
            elif m := _IMPORTING_RE.match(token):
                parsed.importing[int(m.group(1))] = m.group(2)
            elif "-" in token:
                lo, hi = token.split("-", 1)
                parsed.stable_ranges.append((int(lo), int(hi)))
            elif token.isdigit():
                s = int(token)
                parsed.stable_ranges.append((s, s))
        nodes[node_id] = parsed
    return ParsedClusterNodes(nodes=nodes)


def client(node: NodeAddr) -> redis_lib.Redis:
    """每次返回新的短连接客户端。

    不能复用长连接：redis-py 普通客户端会缓存连接建立时的集群槽位图，
    集群在其生命周期内完成建槽/交槽后，旧连接仍按过期位图回 MOVED-to-self。
    decode_responses=True：键名/拓扑文本按字符串处理；二进制原文走 binary_client。
    """
    return redis_lib.Redis(
        host=node.host,
        port=node.port,
        decode_responses=True,
        socket_timeout=10,
        socket_connect_timeout=5,
    )


def binary_client(node: NodeAddr) -> redis_lib.Redis:
    """用于读取键值二进制原文（冲突快照），不做解码。"""
    return redis_lib.Redis(
        host=node.host, port=node.port, decode_responses=False,
        socket_timeout=10, socket_connect_timeout=5,
    )


def ping_all(timeout: float = 60.0) -> None:
    """等待三个节点全部可连。"""
    import time
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        ok = True
        for node in settings.nodes:
            try:
                client(node).ping()
            except Exception as exc:  # noqa: BLE001
                ok = False
                last_err = exc
        if ok:
            return
        time.sleep(0.5)
    raise RuntimeError(f"Redis 节点在 {timeout}s 内未全部就绪: {last_err}")


def my_ids() -> dict[str, str]:
    """逻辑节点名 -> CLUSTER MYID，最可靠的身份映射，不依赖通告地址。"""
    out: dict[str, str] = {}
    for node in settings.nodes:
        out[node.name] = client(node).execute_command("CLUSTER", "MYID")
    return out


def cluster_info(node: NodeAddr) -> dict[str, str]:
    raw = client(node).execute_command("CLUSTER", "INFO")
    return dict(
        line.split(":", 1) for line in raw.splitlines() if ":" in line
    )


def get_nodes_view(node: NodeAddr) -> ParsedClusterNodes:
    raw = client(node).execute_command("CLUSTER", "NODES")
    return parse_cluster_nodes(raw)


# ---------- 迁移原语 ----------

def set_slot(node: NodeAddr, slot: int, state: str, peer_id: str = "") -> None:
    args = ["CLUSTER", "SETSLOT", slot, state]
    if state in ("MIGRATING", "IMPORTING"):
        args.append(peer_id)
    client(node).execute_command(*args)


def count_keys_in_slot(node: NodeAddr, slot: int) -> int:
    return client(node).execute_command("CLUSTER", "COUNTKEYSINSLOT", slot)


def keys_in_slot(node: NodeAddr, slot: int, count: int) -> list[str]:
    return client(node).execute_command(
        "CLUSTER", "GETKEYSINSLOT", slot, count
    )


def migrate_key(src: NodeAddr, dst: NodeAddr, key: str, timeout_ms: int = 5000) -> None:
    """MIGRATE 单键。Redis 内部 DUMP+RESTORE，自动携带剩余 TTL。"""
    client(src).migrate(
        host=dst.host, port=dst.port, keys=key,
        destination_db=0, timeout=timeout_ms,
    )


# 对 IMPORTING 节点的键命令必须同连接先 ASKING；用自包含 RESP 助手保证确定性
from . import resp as _resp  # noqa: E402


def key_exists(node: NodeAddr, key: str) -> bool:
    """键是否物理存在于该节点（跨迁移状态安全）。

    - 带 ASKING 探测：IMPORTING 节点对已导入的键返回真实计数；
    - 若节点回 ASK/MOVED，说明该键不在此节点（仍在源端或槽不归属），按不存在处理；
    - 源节点是稳定属主，EXISTS 直接生效。
    """
    try:
        return bool(_resp.asking_commands(node, [("EXISTS", key)])[0])
    except (_resp.AskRedirect, _resp.MovedRedirect):
        return False


def asking_execute(node: NodeAddr, *args: str):
    """在 ASKING 保护下执行单条键命令，返回该命令的结果。"""
    return _resp.asking_commands(node, [tuple(args)])[0]


def key_summary(node: NodeAddr, key: str) -> dict:
    """键的物理实况：类型、TTL、值摘要（string 给全文，其他给类型+元素数）。

    每条命令都在一条带 ASKING 的全新连接上执行；若节点回 ASK/MOVED，
    说明键不在该节点，返回 present=False。
    """
    if not key_exists(node, key):
        return {"present": False}
    try:
        ktype, pttl = _resp.asking_commands(node, [("TYPE", key), ("PTTL", key)])
    except (_resp.AskRedirect, _resp.MovedRedirect):
        return {"present": False}
    info: dict = {"present": True, "type": ktype, "pttl_ms": pttl}
    try:
        if ktype == "string":
            info["value"] = _resp.asking_commands(node, [("GET", key)])[0]
        elif ktype == "list":
            length, sample = _resp.asking_commands(
                node, [("LLEN", key), ("LRANGE", key, 0, 9)]
            )
            info["length"], info["sample"] = length, sample
        elif ktype == "hash":
            length, sample = _resp.asking_commands(
                node, [("HLEN", key), ("HGETALL", key)]
            )
            info["length"], info["sample"] = length, sample
        elif ktype == "set":
            card, members = _resp.asking_commands(
                node, [("SCARD", key), ("SMEMBERS", key)]
            )
            info["length"] = card
            info["sample"] = list(members)[:10]
        elif ktype == "zset":
            length, sample = _resp.asking_commands(
                node, [("ZCARD", key), ("ZRANGE", key, 0, 9, "WITHSCORES")]
            )
            info["length"], info["sample"] = length, sample
        else:
            info["value"] = "<binary/unsupported type>"
    except (_resp.AskRedirect, _resp.MovedRedirect):
        pass
    return info


def binary_dump(node: NodeAddr, key: str) -> bytes | None:
    """带 ASKING 的 DUMP，保留值的二进制原文；键不在本节点则 None。"""
    try:
        return _resp.asking_commands(node, [("DUMP", key)], binary=True)[0]
    except (_resp.AskRedirect, _resp.MovedRedirect):
        return None
