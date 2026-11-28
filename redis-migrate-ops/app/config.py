"""运行参数，全部来自环境变量，带本地试跑默认值。"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class NodeAddr:
    name: str
    host: str
    port: int

    @property
    def label(self) -> str:
        return f"{self.name}({self.host}:{self.port})"


def _parse_nodes(raw: str) -> list[NodeAddr]:
    nodes: list[NodeAddr] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, _, host_port = item.partition("=")
        host, _, port = host_port.partition(":")
        nodes.append(NodeAddr(name=name.strip(), host=host.strip(), port=int(port)))
    if len(nodes) != 3:
        raise RuntimeError(f"REDIS_NODES 必须配置 3 个节点，当前: {raw!r}")
    return nodes


class Settings:
    def __init__(self) -> None:
        self.nodes = _parse_nodes(
            os.environ.get(
                "REDIS_NODES",
                "a=127.0.0.1:7001,b=127.0.0.1:7002,c=127.0.0.1:7003",
            )
        )
        self.demo_slot = int(os.environ.get("DEMO_SLOT", "4096"))
        self.demo_target = os.environ.get("DEMO_TARGET", "b")
        self.step_delay = float(os.environ.get("MIGRATE_STEP_DELAY", "0.4"))
        self.key_batch = int(os.environ.get("KEY_BATCH", "50"))
        self.job_state_file = os.environ.get(
            "JOB_STATE_FILE", "/tmp/migration-job.json"
        )
        self.key_prefix = os.environ.get("DEMO_KEY_PREFIX", "demo:")

    @property
    def by_name(self) -> dict[str, NodeAddr]:
        return {n.name: n for n in self.nodes}


settings = Settings()
