"""槽续迁引擎。

设计要点：
- 以节点实际状态为唯一事实来源：每轮重新读取 CLUSTER NODES /
  COUNTKEYSINSLOT / 键是否存在，应用中断重启后从实况续迁；
- 已到目标端的键只在目标端存在，GETKEYSINSLOT 源端不会再列出，天然不重写；
- MIGRATE 内部走 DUMP+RESTORE，自动携带剩余 TTL；
- 目标端已有同名键 -> 立即停迁，记录冲突并留存两端值（含 DUMP 十六进制），
  不覆盖任何一端，等待人工裁决；
- 源端 COUNTKEYSINSLOT==0 才 SETSLOT NODE；
- 交槽后分别从三个主节点读取视图，三方都认定新属主且无迁移标记才算完成。
"""
from __future__ import annotations

import binascii
import json
import os
import threading
import time
from datetime import datetime, timezone

from . import cluster as C
from .config import settings

# 状态机
IDLE = "idle"
RUNNING = "running"
PAUSED = "paused"
CONFLICT = "conflict"
COMPLETED = "completed"
FAILED = "failed"

_MAX_EVENTS = 100


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _value_snapshot(node: C.NodeAddr, key: str) -> dict:
    """两端各存一份：可读摘要 + DUMP 原文（hex），冲突后两份值都留得住。"""
    snap = C.key_summary(node, key)
    try:
        dump = C.binary_dump(node, key)
        snap["dump_hex"] = binascii.hexlify(dump).decode() if dump else None
    except Exception as exc:  # noqa: BLE001
        snap["dump_hex"] = f"<dump failed: {exc}>"
    return snap


class MigrationEngine:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._worker: threading.Thread | None = None
        self._pause = threading.Event()
        self.state: dict = self._load()

    # ---------- 持久化 ----------
    def _load(self) -> dict:
        path = settings.job_state_file
        if os.path.exists(path):
            try:
                with open(path, encoding="utf-8") as fh:
                    return json.load(fh)
            except Exception as exc:  # noqa: BLE001
                print(f"[engine] 任务文件读取失败，将重建: {exc}")
        return {
            "slot": settings.demo_slot,
            "source_name": None,
            "target_name": None,
            "status": IDLE,
            "migrated_keys": [],
            "conflicts": [],
            "events": [],
            "error": None,
            "created_at": _now(),
            "updated_at": _now(),
        }

    def _save(self) -> None:
        self.state["updated_at"] = _now()
        path = settings.job_state_file
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self.state, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, path)

    def _event(self, msg: str) -> None:
        line = f"[{_now()}] {msg}"
        evts = self.state.setdefault("events", [])
        evts.append(line)
        if len(evts) > _MAX_EVENTS:
            del evts[: len(evts) - _MAX_EVENTS]
        print("[engine]", msg)

    # ---------- 实况推导 ----------
    def _derive_direction(self) -> tuple[C.NodeAddr, C.NodeAddr, str]:
        """从节点实际状态推导 (源, 目标, 实时状态)。

        优先看 MIGRATING/IMPORTING 标记；标记丢失时回退任务记录；
        槽已稳定归属目标则视为已完成。
        """
        slot = self.state["slot"]
        ids = C.my_ids()
        id_to_name = {nid: name for name, nid in ids.items()}
        view = C.get_nodes_view(settings.nodes[0])
        owner_id, state, peer_id = view.owner_of(slot)

        if state == "migrating":
            src = settings.by_name[id_to_name[owner_id]]
            tgt = settings.by_name[id_to_name[peer_id]]
            return src, tgt, RUNNING
        if state == "importing":
            tgt = settings.by_name[id_to_name[owner_id]]
            src = settings.by_name[id_to_name[peer_id]]
            return src, tgt, RUNNING
        if state == "stable" and owner_id == ids.get(self.state.get("target_name")):
            return (
                settings.by_name[self.state["source_name"]],
                settings.by_name[self.state["target_name"]],
                COMPLETED,
            )
        # 无标记：可能是应用崩溃后重启，按任务记录重新打标记
        sn, tn = self.state.get("source_name"), self.state.get("target_name")
        if sn and tn and state == "stable" and owner_id == ids[sn]:
            self._event("迁移标记缺失，按任务记录与实况重新置 MIGRATING/IMPORTING")
            C.set_slot(settings.by_name[sn], slot, "MIGRATING", ids[tn])
            C.set_slot(settings.by_name[tn], slot, "IMPORTING", ids[sn])
            return settings.by_name[sn], settings.by_name[tn], RUNNING
        raise RuntimeError(
            f"无法从实况推导迁移方向：slot={slot} state={state} owner={owner_id}"
        )

    # ---------- 对外控制 ----------
    def start_or_resume(self) -> dict:
        with self._lock:
            if self._worker and self._worker.is_alive():
                return self.state
            slot = self.state["slot"]
            # 已完成就别再折腾集群
            ids = C.my_ids()
            _oid, st, _peer = C.get_nodes_view(settings.nodes[0]).owner_of(slot)
            if st == "stable" and _oid == ids.get(self.state.get("target_name")):
                self.state["status"] = COMPLETED
                self._save()
                return self.state

            self._pause.clear()
            self.state["status"] = RUNNING
            self.state["error"] = None
            self._save()
            self._worker = threading.Thread(
                target=self._run_safely, name="slot-migrator", daemon=True
            )
            self._worker.start()
            return self.state

    def pause(self) -> dict:
        with self._lock:
            if self.state["status"] == RUNNING:
                self._pause.set()
                self.state["status"] = PAUSED
                self._event("收到暂停请求，将在当前键搬完后停下")
                self._save()
            return self.state

    def resolve_conflict(self, index: int, action: str) -> dict:
        """人工裁决冲突：keep_target=保留目标端；keep_source=保留源端。"""
        with self._lock:
            if action not in ("keep_target", "keep_source"):
                raise ValueError("action 必须是 keep_target 或 keep_source")
            conflicts = self.state["conflicts"]
            if not 0 <= index < len(conflicts):
                raise KeyError("冲突序号不存在")
            conf = conflicts[index]
            if conf["status"] != "open":
                raise RuntimeError("该冲突已裁决")
            if self._worker and self._worker.is_alive():
                raise RuntimeError("迁移线程仍在运行，请先暂停")

            src = settings.by_name[self.state["source_name"]]
            tgt = settings.by_name[self.state["target_name"]]
            key = conf["key"]
            if not C.key_exists(src, key) and C.key_exists(tgt, key):
                conf["resolution"] = action
                conf["status"] = "resolved"
                conf["resolved_at"] = _now()
                self._event(f"冲突键 {key} 源端已不存在，按 {action} 关闭冲突")
                self._save()
                return self.state

            if action == "keep_target":
                # 目标端值胜出：仅删源端，目标端原值不动
                C.client(src).delete(key)
                self._event(f"冲突裁决 keep_target：{key} 保留目标端值，删除源端副本")
            else:
                # 源端值胜出：删目标端（IMPORTING 节点需先 ASKING）再正常 MIGRATE（带剩余 TTL）
                C.asking_execute(tgt, "DEL", key)
                C.migrate_key(src, tgt, key)
                self._event(f"冲突裁决 keep_source：{key} 保留源端值并迁移到目标端")
            conf["resolution"] = action
            conf["status"] = "resolved"
            conf["resolved_at"] = _now()
            self._save()
            return self.state

    def get_state(self) -> dict:
        with self._lock:
            return dict(self.state)

    # ---------- 工作线程 ----------
    def _run_safely(self) -> None:
        try:
            self._run()
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self.state["status"] = FAILED
                self.state["error"] = str(exc)
                self._event(f"迁移失败: {exc}")
                self._save()

    def _run(self) -> None:
        slot = self.state["slot"]
        with self._lock:
            src, tgt, live = self._derive_direction()
            self.state["source_name"] = src.name
            self.state["target_name"] = tgt.name
            if live == COMPLETED:
                self.state["status"] = COMPLETED
                self._save()
                return
            self._save()
        self._event(f"开始/继续迁移：槽 {slot} {src.name} -> {tgt.name}")

        while True:
            if self._pause.is_set():
                with self._lock:
                    self.state["status"] = PAUSED
                    self._event("已暂停，槽的 MIGRATING/IMPORTING 标记与键位置原样保留")
                    self._save()
                return

            # 每轮重新读实况，保证从节点真实状态推进
            self._ensure_markers(src, tgt)
            remaining = C.count_keys_in_slot(src, slot)
            if remaining == 0:
                self._event(f"源端 {src.name} 槽 {slot} 已无键，准备交槽")
                break

            keys = C.keys_in_slot(src, slot, settings.key_batch)
            for key in keys:
                if self._pause.is_set():
                    with self._lock:
                        self.state["status"] = PAUSED
                        self._save()
                    self._event("已暂停")
                    return

                # 同名键冲突：停！两端值都留存，不覆盖
                if C.key_exists(tgt, key):
                    with self._lock:
                        # 同键已有未裁决冲突则复用，避免重试时重复记录
                        existing = next(
                            (
                                cf
                                for cf in self.state["conflicts"]
                                if cf["key"] == key and cf["status"] == "open"
                            ),
                            None,
                        )
                        if existing is None:
                            self.state["conflicts"].append({
                                "index": len(self.state["conflicts"]),
                                "key": key,
                                "slot": slot,
                                "source_node": src.name,
                                "target_node": tgt.name,
                                "source": _value_snapshot(src, key),
                                "target": _value_snapshot(tgt, key),
                                "status": "open",
                                "found_at": _now(),
                            })
                            self._event(f"发现同名冲突键 {key}，已停迁，两端值均已留存")
                        else:
                            self._event(f"冲突键 {key} 仍未裁决，继续保持停迁")
                        self.state["status"] = CONFLICT
                        self._save()
                    return

                pttl_before = C.client(src).pttl(key)
                C.migrate_key(src, tgt, key)  # DUMP+RESTORE，携带剩余 TTL
                self._verify_arrived(src, tgt, key, pttl_before)
                with self._lock:
                    if key not in self.state["migrated_keys"]:
                        self.state["migrated_keys"].append(key)
                    self._event(
                        f"已迁移 {key}（迁移前 PTTL={pttl_before}ms）"
                    )
                    self._save()
                if settings.step_delay:
                    time.sleep(settings.step_delay)

        self._finalize(src, tgt)

    def _ensure_markers(self, src: C.NodeAddr, tgt: C.NodeAddr) -> None:
        """中断恢复后若标记缺失则补齐（键的位置才是真实进度）。"""
        slot = self.state["slot"]
        ids = C.my_ids()
        view = C.get_nodes_view(settings.nodes[0])
        _oid, state, _peer = view.owner_of(slot)
        if state == "stable":
            C.set_slot(src, slot, "MIGRATING", ids[tgt.name])
            C.set_slot(tgt, slot, "IMPORTING", ids[src.name])
            self._event("检测到迁移标记丢失，已按实况重新打标")

    def _verify_arrived(
        self, src: C.NodeAddr, tgt: C.NodeAddr, key: str, pttl_before: int
    ) -> None:
        if C.key_exists(src, key):
            raise RuntimeError(f"{key} 迁移后仍在源端")
        if not C.key_exists(tgt, key):
            raise RuntimeError(f"{key} 迁移后目标端不存在")
        pttl_after = C.asking_execute(tgt, "PTTL", key)
        if pttl_before and pttl_before > 0:
            if pttl_after < 0:
                raise RuntimeError(f"{key} 的 TTL 在迁移后丢失")
            # 允许迁移耗时带来少量 TTL 自然衰减
            if pttl_after > pttl_before + 1000:
                raise RuntimeError(f"{key} 迁移后 TTL 异常增大")

    def _finalize(self, src: C.NodeAddr, tgt: C.NodeAddr) -> None:
        slot = self.state["slot"]
        # 再次确认源端确实搬空
        if C.count_keys_in_slot(src, slot) != 0:
            raise RuntimeError("交槽前复核发现源端仍有键")
        ids = C.my_ids()
        target_id = ids[tgt.name]

        self._event("源端已空，向三个主节点发送 SETSLOT NODE 交槽")
        for node in settings.nodes:
            C.client(node).execute_command(
                "CLUSTER", "SETSLOT", slot, "NODE", target_id
            )

        # 三个主节点都认可新归属才算完成（等待 gossip 收敛）
        deadline = time.time() + 15
        last_views: dict = {}
        while time.time() < deadline:
            ok = True
            last_views = {}
            for node in settings.nodes:
                view = C.get_nodes_view(node)
                owner_id, state, _peer = view.owner_of(slot)
                last_views[node.name] = {
                    "owner": owner_id,
                    "state": state,
                }
                if owner_id != target_id or state != "stable":
                    ok = False
            if ok:
                with self._lock:
                    self.state["status"] = COMPLETED
                    self._event(
                        f"完成：三个主节点均认定槽 {slot} 稳定归属 {tgt.name}"
                    )
                    self._save()
                return
            time.sleep(0.3)
        raise RuntimeError(f"交槽后三方视图未达成一致: {last_views}")


engine = MigrationEngine()
