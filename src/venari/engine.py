"""索引引擎：分片路由、内存缓冲、段落盘、合并、检索编排、副本复制。

写入路径
--------
1. 进程内 ``db.write()`` 串行化（单写者），先做版本比较（乐观并发），
   再改内存缓冲 + 落复制日志（WAL），最后更新文档版本表。
2. 复制日志是真正的持久化边界：进程崩溃后按 ``seq`` 重放未落段的条目。
3. 后台线程把内存缓冲刷成不可变段；检索只能看到已刷新的段（near-real-time）。

检索路径
--------
1. 选分片（主/副本），对每分片做一次锁内快照（段列表 + 墓碑集合）。
2. 全局统计阶段：把所有选中段的 df 与文档数汇总，算全局 IDF。
3. 每分片独立求值 → 各取前 from+size 条 → 全局归并 → 高亮 / 聚合 / explain。
"""

from __future__ import annotations

from contextlib import ExitStack

import functools
import hashlib
import heapq
import math
import os
import re
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .audit import AuditLog
from .config import Settings
from .db import Database
from .errors import ApiError, BadRequest, Conflict, NotFound, QueryTimeout
from .metrics import Metrics
from .models import Mapping
from .query import (
    EvalContext,
    SearchRequest,
    accumulate_aggs,
    collect_terms,
    evaluate,
    explain_doc,
    gather_df,
    highlight_terms,
    make_agg_state,
)
from .segment import Segment, SegmentCache, build_segment, merge_segments
from .text import highlight_fragments

INDEX_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{1,39}$")


# --------------------------------------------------------------------- 配置
@dataclass(frozen=True)
class IndexSettings:
    shards: int = 3
    replicas: int = 1
    refresh_interval_ms: int = 1000

    @classmethod
    def parse(cls, raw: Any) -> "IndexSettings":
        if raw is None:
            raw = {}
        if not isinstance(raw, dict):
            raise BadRequest("settings 必须是对象")
        allowed = {"shards", "replicas", "refresh_interval_ms"}
        unknown = set(raw) - allowed
        if unknown:
            raise BadRequest("settings 含未知参数", details={"unknown": sorted(unknown)})
        shards = raw.get("shards", 3)
        replicas = raw.get("replicas", 1)
        interval = raw.get("refresh_interval_ms", 1000)
        if not isinstance(shards, int) or not 1 <= shards <= 8:
            raise BadRequest("shards 需在 1-8")
        if not isinstance(replicas, int) or not 0 <= replicas <= 2:
            raise BadRequest("replicas 需在 0-2")
        if not isinstance(interval, int) or not 100 <= interval <= 60000:
            raise BadRequest("refresh_interval_ms 需在 100-60000")
        return cls(shards=shards, replicas=replicas, refresh_interval_ms=interval)

    def to_dict(self) -> dict[str, int]:
        return {"shards": self.shards, "replicas": self.replicas,
                "refresh_interval_ms": self.refresh_interval_ms}


@dataclass
class Candidate:
    __slots__ = ("doc_id", "score", "seg", "num", "shard", "values", "version")

    def __init__(self, doc_id: str, score: float, seg: Segment, num: int,
                 shard: str, version: int, values: dict[str, Any]) -> None:
        self.doc_id = doc_id
        self.score = score
        self.seg = seg
        self.num = num
        self.shard = shard
        self.version = version
        self.values = values


def _validate_doc_id(doc_id: Any) -> None:
    if not isinstance(doc_id, str) or not doc_id or len(doc_id) > 256:
        raise BadRequest("doc_id 必须是 1-256 字符的字符串")


def _validate_version(version: Any) -> None:
    if version is not None and (not isinstance(version, int) or version <= 0):
        raise BadRequest("version 必须是正整数")


def _shard_index(doc_id: str, shards: int) -> int:
    digest = hashlib.blake2b(doc_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % shards


# --------------------------------------------------------------------- 分片
class Shard:
    def __init__(self, runtime: "Runtime", index_name: str, key: str, *,
                 is_replica: bool, primary_key: str) -> None:
        self.runtime = runtime
        self.db = runtime.db
        self.settings = runtime.settings
        self.cache = runtime.cache
        self.index_name = index_name
        self.key = key
        self.is_replica = is_replica
        self.primary_key = primary_key
        self.lock = threading.RLock()
        self.memtable: dict[str, dict[str, Any]] = {}
        self.segments: list[Segment] = []
        self.tombstones: dict[str, set[int]] = {}
        self.last_seq = 0
        self.checkpoint_seq = 0
        self.applied_seq = 0
        self.paused = False
        self.last_write_ts = 0.0
        self.segment_dir = self.settings.segment_root / index_name / key

    # ------------------------------------------------------------- 加载
    def load(self) -> None:
        for row in self.db.rows(
                "SELECT seg_id, doc_count, level FROM segments WHERE index_name=? AND shard=?"
                " ORDER BY created_at", (self.index_name, self.key)):
            path = self.segment_path(row["seg_id"])
            if not path.exists():
                self.runtime.metrics.inc("venari_segment_missing_total",
                                         labels={"index": self.index_name})
                continue
            self.segments.append(self.cache.get(path))
        state = self.db.row("SELECT last_seq, checkpoint_seq, applied_seq, paused FROM shards"
                            " WHERE index_name=? AND shard=?", (self.index_name, self.key))
        if state is not None:
            self.last_seq = state["last_seq"]
            self.checkpoint_seq = state["checkpoint_seq"]
            self.applied_seq = state["applied_seq"]
            self.paused = bool(state["paused"])
        if self.segments:
            placeholders = ",".join("?" for _ in self.segments)
            ids = [seg.seg_id for seg in self.segments]
            for row in self.db.rows(
                    f"SELECT seg_id, doc_num FROM tombstones WHERE seg_id IN ({placeholders})",
                    tuple(ids)):
                self.tombstones.setdefault(row["seg_id"], set()).add(row["doc_num"])
        self.replay()

    def replay(self) -> int:
        """按复制日志把尚未落段（或副本尚未应用）的条目回放到内存缓冲。

        重放不是简单的"覆盖内存字典"：同一 doc_id 的旧版本可能已经落在段里，
        必须同时打墓碑，否则重启后旧版本会和新版本一起被检索到。
        """
        start = max(self.applied_seq, self.checkpoint_seq)
        rows = self.db.rows(
            "SELECT seq, op, doc_id, version, payload FROM replog"
            " WHERE index_name=? AND shard=? AND seq>? ORDER BY seq",
            (self.index_name, self.key, start))
        applied = 0
        if not rows:
            return 0
        with self.lock, self.db.write() as conn:
            for row in rows:
                if row["op"] == "index":
                    self.apply_index(conn, row["doc_id"], row["version"], _loads(row["payload"]))
                else:
                    self.apply_delete(conn, row["doc_id"])
                self.applied_seq = row["seq"]
                self.last_seq = max(self.last_seq, row["seq"])
                applied += 1
        if applied:
            self.last_write_ts = time.time()
        return applied

    def segment_path(self, seg_id: str) -> Path:
        return self.segment_dir / f"{seg_id}.seg.gz"

    # ------------------------------------------------------------- 写入
    def apply_index(self, conn, doc_id: str, version: int, fields: dict[str, Any]) -> None:
        self.memtable[doc_id] = {"v": version, "f": fields}
        self.last_write_ts = time.time()
        for seg in self.segments:
            num = seg.doc_num(doc_id)
            if num is not None:
                self._add_tombstone(conn, seg.seg_id, num)

    def apply_delete(self, conn, doc_id: str) -> bool:
        removed = self.memtable.pop(doc_id, None) is not None
        self.last_write_ts = time.time()
        for seg in self.segments:
            num = seg.doc_num(doc_id)
            if num is not None:
                self._add_tombstone(conn, seg.seg_id, num)
                removed = True
        return removed

    def _add_tombstone(self, conn, seg_id: str, num: int) -> None:
        self.tombstones.setdefault(seg_id, set()).add(num)
        conn.execute("INSERT OR IGNORE INTO tombstones(seg_id, doc_num) VALUES (?,?)",
                     (seg_id, num))

    # ------------------------------------------------------------- 落段
    def flush(self, force: bool = False) -> Segment | None:
        with self.lock:
            if not self.memtable:
                return None
            if not force and len(self.memtable) < self.settings.memtable_docs:
                age = time.time() - self.last_write_ts
                if age < self.runtime.refresh_seconds:
                    return None
            checkpoint = self.applied_seq
            docs = [
                {"id": doc_id, "v": entry["v"], "f": entry["f"]}
                for doc_id, entry in self.memtable.items()
            ]
            seg_id = uuid.uuid4().hex[:16]
            mapping = self.runtime.mapping_of(self.index_name)
            segment = build_segment(
                seg_id=seg_id, index_name=self.index_name, shard=self.key,
                level=0, docs=docs, mapping=mapping)
            path = self.segment_path(seg_id)
            size = segment.save(path)
            with self.db.write() as conn:
                conn.execute(
                    "INSERT INTO segments(seg_id, index_name, shard, doc_count, size_bytes,"
                    " level, created_at) VALUES (?,?,?,?,?,?,?)",
                    (seg_id, self.index_name, self.key, segment.doc_count, size,
                     segment.level, time.time()))
                conn.execute(
                    "UPDATE shards SET checkpoint_seq=?, applied_seq=?, last_seq=?"
                    " WHERE index_name=? AND shard=?",
                    (checkpoint, self.applied_seq, self.last_seq, self.index_name, self.key))
                self.runtime.audit.record(
                    conn, actor="system", action="segment.flush",
                    target=f"{self.index_name}/{self.key}",
                    detail={"seg_id": seg_id, "docs": segment.doc_count, "bytes": size})
            self.segments.append(segment)
            self.memtable = {}
            self.checkpoint_seq = checkpoint
            self.runtime.metrics.inc("venari_segments_created_total")
            self.runtime.metrics.inc("venari_docs_flushed_total", segment.doc_count)
            return segment

    # ------------------------------------------------------------- 统计
    def live_docs(self) -> int:
        return sum(seg.doc_count - len(self.tombstones.get(seg.seg_id, ())) for seg in self.segments)

    def snapshot(self) -> tuple[list[Segment], dict[str, frozenset[int]]]:
        with self.lock:
            segs = list(self.segments)
            tombs = {seg_id: frozenset(nums) for seg_id, nums in self.tombstones.items()}
        return segs, tombs

    def state(self) -> dict[str, Any]:
        with self.lock:
            return {
                "shard": self.key,
                "replica": self.is_replica,
                "segments": len(self.segments),
                "docs": self.live_docs(),
                "memtable_docs": len(self.memtable),
                "tombstones": sum(len(v) for v in self.tombstones.values()),
                "last_seq": self.last_seq,
                "checkpoint_seq": self.checkpoint_seq,
                "applied_seq": self.applied_seq,
                "paused": self.paused,
            }


def _loads(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    import json
    return json.loads(raw)


def _dumps(payload: Any) -> str:
    import json
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


# --------------------------------------------------------------------- 引擎
class IndexEngine:
    def __init__(self, runtime: "Runtime", name: str, mapping: Mapping,
                 settings: IndexSettings, created_at: float) -> None:
        self.runtime = runtime
        self.db = runtime.db
        self.name = name
        self.mapping = mapping
        self.settings = settings
        self.created_at = created_at
        self.lock = threading.RLock()
        self.shards: dict[str, Shard] = {}
        self.primary_keys = [f"shard-{i}" for i in range(settings.shards)]
        for key in self.primary_keys:
            self.shards[key] = Shard(runtime, name, key, is_replica=False, primary_key=key)
        for i in range(settings.shards):
            for j in range(settings.replicas):
                key = f"shard-{i}.r{j + 1}"
                self.shards[key] = Shard(runtime, name, key, is_replica=True,
                                         primary_key=f"shard-{i}")
        self._last_refresh = 0.0

    # ------------------------------------------------------------- 生命周期
    @classmethod
    def create(cls, runtime: "Runtime", name: str, mapping: Mapping,
               settings: IndexSettings) -> "IndexEngine":
        if not INDEX_NAME_RE.match(name or ""):
            raise BadRequest("索引名需匹配 ^[a-z][a-z0-9_-]{1,39}$")
        created = time.time()
        with runtime.db.write() as conn:
            conn.execute(
                "INSERT INTO indices(name, mapping, settings, state, created_at)"
                " VALUES (?,?,?,?,?)",
                (name, _dumps(mapping.to_dict()), _dumps(settings.to_dict()), "active", created))
            for key in [f"shard-{i}" for i in range(settings.shards)]:
                conn.execute("INSERT INTO shards(index_name, shard) VALUES (?,?)", (name, key))
            for i in range(settings.shards):
                for j in range(settings.replicas):
                    conn.execute("INSERT INTO shards(index_name, shard) VALUES (?,?)",
                                 (name, f"shard-{i}.r{j + 1}"))
            runtime.audit.record(conn, actor=runtime.actor_placeholder(),
                                 action="index.create", target=name,
                                 detail={"settings": settings.to_dict()})
        engine = cls(runtime, name, mapping, settings, created)
        return engine

    def load(self) -> None:
        for shard in self.shards.values():
            shard.load()

    def drop(self) -> None:
        with self.lock:
            for shard in self.shards.values():
                shard.lock.acquire()
            try:
                with self.db.write() as conn:
                    ids = [seg.seg_id for shard in self.shards.values() for seg in shard.segments]
                    if ids:
                        placeholders = ",".join("?" for _ in ids)
                        conn.execute(f"DELETE FROM tombstones WHERE seg_id IN ({placeholders})",
                                     tuple(ids))
                    conn.execute("DELETE FROM segments WHERE index_name=?", (self.name,))
                    conn.execute("DELETE FROM docs WHERE index_name=?", (self.name,))
                    conn.execute("DELETE FROM replog WHERE index_name=?", (self.name,))
                    conn.execute("DELETE FROM shards WHERE index_name=?", (self.name,))
                    conn.execute("DELETE FROM snapshots WHERE index_name=?", (self.name,))
                    conn.execute("UPDATE indices SET state='deleted' WHERE name=?", (self.name,))
                    self.runtime.audit.record(conn, actor=self.runtime.actor_placeholder(),
                                              action="index.delete", target=self.name, detail={})
                for shard in self.shards.values():
                    for seg in shard.segments:
                        path = shard.segment_path(seg.seg_id)
                        self.runtime.cache.drop(path)
                        self.runtime.schedule_delete(path)
                    shard.segments = []
                    shard.memtable.clear()
                self._remove_empty_dirs()
            finally:
                for shard in self.shards.values():
                    shard.lock.release()

    def _remove_empty_dirs(self) -> None:
        root = self.runtime.settings.segment_root / self.name
        if not root.exists():
            return
        for child in list(root.iterdir()):
            if child.is_dir() and not any(child.iterdir()):
                try:
                    child.rmdir()
                except OSError:
                    pass
        try:
            root.rmdir()
        except OSError:
            pass

    # ------------------------------------------------------------- 写入
    def _primary_for(self, doc_id: str) -> Shard:
        return self.shards[self.primary_keys[_shard_index(doc_id, len(self.primary_keys))]]

    def _next_seq(self, conn, shard: Shard) -> int:
        row = conn.execute("SELECT last_seq FROM shards WHERE index_name=? AND shard=?",
                           (self.name, shard.key)).fetchone()
        seq = (row["last_seq"] if row else 0) + 1
        conn.execute("UPDATE shards SET last_seq=? WHERE index_name=? AND shard=?",
                     (seq, self.name, shard.key))
        return seq

    def _append_replog(self, conn, shard: Shard, op: str, doc_id: str,
                       version: int, payload: dict[str, Any] | None) -> int:
        seq = self._next_seq(conn, shard)
        conn.execute(
            "INSERT INTO replog(index_name, shard, seq, op, doc_id, version, payload, ts)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (self.name, shard.key, seq, op, doc_id, version,
             _dumps(payload) if payload is not None else None, time.time()))
        shard.last_seq = max(shard.last_seq, seq)
        shard.applied_seq = max(shard.applied_seq, seq)
        return seq

    def index_document(self, doc_id: Any, fields: Any, *, version: int | None = None,
                       refresh: bool = False) -> dict[str, Any]:
        _validate_doc_id(doc_id)
        _validate_version(version)
        normalized = self.mapping.normalize_doc(fields)
        shard = self._primary_for(doc_id)
        with self.lock, shard.lock, self.db.write() as conn:
            out = self._index_in_txn(conn, shard, doc_id, normalized, version)
        self.runtime.metrics.inc("venari_docs_indexed_total")
        if refresh:
            shard.flush(force=True)
        return out

    def _index_in_txn(self, conn, shard: Shard, doc_id: str,
                      normalized: dict[str, Any], version: int | None) -> dict[str, Any]:
        row = conn.execute("SELECT version, deleted FROM docs WHERE index_name=? AND doc_id=?",
                           (self.name, doc_id)).fetchone()
        current = row["version"] if row else 0
        deleted = bool(row["deleted"]) if row else False
        if version is not None and version <= current:
            raise Conflict("版本冲突：目标版本不大于当前版本", code="version_conflict",
                           details={"current_version": current, "doc_id": doc_id})
        new_version = version if version is not None else current + 1
        shard.apply_index(conn, doc_id, new_version, normalized)
        seq = self._append_replog(conn, shard, "index", doc_id, new_version, normalized)
        conn.execute(
            "INSERT INTO docs(index_name, doc_id, version, deleted, updated_at)"
            " VALUES (?,?,?,0,?) ON CONFLICT(index_name, doc_id)"
            " DO UPDATE SET version=excluded.version, deleted=0, updated_at=excluded.updated_at",
            (self.name, doc_id, new_version, time.time()))
        return {"_id": doc_id, "result": "updated" if current else "created",
                "version": new_version, "seq": seq, "deleted_before": deleted}

    def delete_document(self, doc_id: Any, *, version: int | None = None,
                        refresh: bool = False, missing_ok: bool = False) -> dict[str, Any]:
        _validate_doc_id(doc_id)
        _validate_version(version)
        shard = self._primary_for(doc_id)
        with self.lock, shard.lock, self.db.write() as conn:
            out = self._delete_in_txn(conn, shard, doc_id, version, missing_ok)
        if out["result"] == "deleted":
            self.runtime.metrics.inc("venari_docs_deleted_total")
            if refresh:
                shard.flush(force=True)
        return out

    def _delete_in_txn(self, conn, shard: Shard, doc_id: str, version: int | None,
                       missing_ok: bool) -> dict[str, Any]:
        row = conn.execute("SELECT version, deleted FROM docs WHERE index_name=? AND doc_id=?",
                           (self.name, doc_id)).fetchone()
        if row is None or row["deleted"]:
            if missing_ok:
                return {"_id": doc_id, "result": "not_found",
                        "version": row["version"] if row else 0}
            raise NotFound("文档不存在", details={"doc_id": doc_id})
        current = row["version"]
        if version is not None and version <= current:
            raise Conflict("版本冲突：目标版本不大于当前版本", code="version_conflict",
                           details={"current_version": current, "doc_id": doc_id})
        new_version = version if version is not None else current + 1
        shard.apply_delete(conn, doc_id)
        seq = self._append_replog(conn, shard, "delete", doc_id, new_version, None)
        conn.execute("UPDATE docs SET version=?, deleted=1, updated_at=?"
                     " WHERE index_name=? AND doc_id=?",
                     (new_version, time.time(), self.name, doc_id))
        return {"_id": doc_id, "result": "deleted", "version": new_version, "seq": seq}

    def _lock_shards(self, shards: list[Shard]):
        """按分片名排序后依次加锁，避免多分片批写与刷盘形成锁环。"""
        stack = ExitStack()
        for shard in sorted(shards, key=lambda item: item.key):
            stack.enter_context(shard.lock)
        return stack

    def bulk(self, items: Any, *, refresh: bool = False) -> dict[str, Any]:
        """批量写入：一个事务 + 每条一个 SAVEPOINT。

        逐条走完整写入路径时，每条都要提交一次事务，2 万文档要十几秒；
        合并成单事务后同样的负载约 3 秒，而单条失败仍能通过保存点精确回滚。
        """
        if not isinstance(items, list) or not items:
            raise BadRequest("items 必须是非空数组")
        if len(items) > 1000:
            raise BadRequest("单次 bulk 条目数超过上限 1000")
        started = time.perf_counter()
        results: list[Any] = [None] * len(items)
        ops: list[dict[str, Any] | None] = [None] * len(items)
        touched: dict[str, Shard] = {}

        for idx, item in enumerate(items):
            if not isinstance(item, dict):
                results[idx] = {"status": 400, "error": {"code": "bad_request",
                                                         "message": "条目必须是对象"}}
                continue
            try:
                if "delete" in item:
                    conf = item["delete"]
                    if not isinstance(conf, dict) or "id" not in conf:
                        raise BadRequest("delete 条目需要 {id, version?}")
                    _validate_doc_id(conf["id"])
                    _validate_version(conf.get("version"))
                    shard = self._primary_for(conf["id"])
                    touched[shard.key] = shard
                    ops[idx] = {"op": "delete", "id": conf["id"], "version": conf.get("version")}
                else:
                    doc_id = item.get("id")
                    _validate_doc_id(doc_id)
                    _validate_version(item.get("version"))
                    fields = item.get("fields") or item.get("doc") or {}
                    normalized = self.mapping.normalize_doc(fields)
                    shard = self._primary_for(doc_id)
                    touched[shard.key] = shard
                    ops[idx] = {"op": "index", "id": doc_id, "fields": normalized,
                                "version": item.get("version")}
            except ApiError as exc:
                results[idx] = {"id": item.get("id"), "status": exc.status_code,
                                "error": exc.to_dict()["error"]}

        indexed = 0
        deleted = 0
        if touched:
            with self.lock, self._lock_shards(list(touched.values())), self.db.write() as conn:
                for idx, op in enumerate(ops):
                    if op is None:
                        continue
                    shard = self._primary_for(op["id"])
                    try:
                        conn.execute("SAVEPOINT bulk_item")
                        if op["op"] == "delete":
                            out = self._delete_in_txn(conn, shard, op["id"], op["version"], True)
                            if out["result"] == "deleted":
                                deleted += 1
                        else:
                            out = self._index_in_txn(conn, shard, op["id"], op["fields"],
                                                     op["version"])
                            indexed += 1
                        conn.execute("RELEASE bulk_item")
                        results[idx] = {"id": op["id"], **out, "status": 200}
                    except ApiError as exc:
                        conn.execute("ROLLBACK TO bulk_item")
                        conn.execute("RELEASE bulk_item")
                        results[idx] = {"id": op["id"], "status": exc.status_code,
                                        "error": exc.to_dict()["error"]}

        if indexed:
            self.runtime.metrics.inc("venari_docs_indexed_total", indexed)
        if deleted:
            self.runtime.metrics.inc("venari_docs_deleted_total", deleted)
        if refresh:
            self.refresh()
        took = (time.perf_counter() - started) * 1000
        self.runtime.metrics.observe_ms("venari_bulk_duration", took)
        failed = sum(1 for item in results if item is None or item["status"] >= 400)
        return {"took_ms": round(took, 2), "items": results, "errors": failed,
                "items_total": len(results)}

    def refresh(self) -> dict[str, Any]:
        flushed = 0
        for shard in self.shards.values():
            if shard.flush(force=True) is not None:
                flushed += 1
        self._last_refresh = time.time()
        return {"flushed_segments": flushed}

    # ------------------------------------------------------------- 副本
    def sync_replicas(self) -> int:
        applied_total = 0
        for key, replica in self.shards.items():
            if not replica.is_replica:
                continue
            with replica.lock:
                if replica.paused:
                    continue
            rows = self.db.rows(
                "SELECT seq, op, doc_id, version, payload FROM replog"
                " WHERE index_name=? AND shard=? AND seq>? ORDER BY seq LIMIT 400",
                (self.name, replica.primary_key, replica.applied_seq))
            if replica.paused or not rows:
                continue
            with replica.lock, self.db.write() as conn:
                for row in rows:
                    if row["op"] == "index":
                        replica.apply_index(conn, row["doc_id"], row["version"],
                                            _loads(row["payload"]))
                    else:
                        replica.apply_delete(conn, row["doc_id"])
                    replica.applied_seq = row["seq"]
                    replica.last_seq = max(replica.last_seq, row["seq"])
                conn.execute("UPDATE shards SET applied_seq=?, last_seq=?"
                             " WHERE index_name=? AND shard=?",
                             (replica.applied_seq, replica.last_seq, self.name, replica.key))
            replica.flush(force=True)
            applied_total += len(rows)
            self.runtime.metrics.inc("venari_replica_entries_total", len(rows))
        return applied_total

    def replica_lag(self, shard: Shard) -> int:
        primary = self.shards[shard.primary_key]
        return max(0, primary.last_seq - shard.applied_seq)

    def set_replica_paused(self, paused: bool, shard_key: str | None = None) -> list[str]:
        changed: list[str] = []
        for key, shard in self.shards.items():
            if not shard.is_replica:
                continue
            if shard_key is not None and key != shard_key:
                continue
            shard.paused = paused
            with self.db.write() as conn:
                conn.execute("UPDATE shards SET paused=? WHERE index_name=? AND shard=?",
                             (1 if paused else 0, self.name, key))
                self.runtime.audit.record(
                    conn, actor=self.runtime.actor_placeholder(),
                    action="replica.pause" if paused else "replica.resume",
                    target=f"{self.name}/{key}", detail={})
            changed.append(key)
        if shard_key is not None and not changed:
            raise NotFound("副本不存在", details={"shard": shard_key})
        return changed

    # ------------------------------------------------------------- 合并
    def merge(self, max_segments: int | None = None, force: bool = False) -> dict[str, Any]:
        started = time.perf_counter()
        merged = 0
        removed = 0
        for shard in self.shards.values():
            while True:
                did = self._merge_once(shard, max_segments, force)
                if did is None:
                    break
                merged += 1
                removed += did
        took = (time.perf_counter() - started) * 1000
        return {"merged_segments": merged, "removed_segments": removed,
                "took_ms": round(took, 2)}

    def _merge_once(self, shard: Shard, max_segments: int | None, force: bool) -> int | None:
        limit = max_segments or self.runtime.settings.merge_max_segments
        with shard.lock:
            if force:
                if len(shard.segments) <= 1:
                    return None
                chosen = list(shard.segments)
            else:
                tiers: dict[int, list[Segment]] = {}
                for seg in shard.segments:
                    tiers.setdefault(seg.level, []).append(seg)
                chosen = []
                for level in sorted(tiers):
                    group = tiers[level]
                    if len(group) >= self.runtime.settings.merge_min_segments:
                        chosen = group[:limit]
                        break
                if not chosen:
                    return None
            tombs = {seg.seg_id: shard.tombstones.get(seg.seg_id, set()) for seg in chosen}
            new_level = max(seg.level for seg in chosen) + 1
            seg_id = uuid.uuid4().hex[:16]
            merged_seg = merge_segments(chosen, tombs, seg_id=seg_id,
                                        index_name=self.name, shard=shard.key,
                                        level=new_level)
            path = shard.segment_path(seg_id)
            size = merged_seg.save(path)
            old_ids = [seg.seg_id for seg in chosen]
            with self.db.write() as conn:
                placeholders = ",".join("?" for _ in old_ids)
                conn.execute(f"DELETE FROM tombstones WHERE seg_id IN ({placeholders})",
                             tuple(old_ids))
                conn.execute(f"DELETE FROM segments WHERE seg_id IN ({placeholders})",
                             tuple(old_ids))
                conn.execute(
                    "INSERT INTO segments(seg_id, index_name, shard, doc_count, size_bytes,"
                    " level, created_at) VALUES (?,?,?,?,?,?,?)",
                    (seg_id, self.name, shard.key, merged_seg.doc_count, size,
                     merged_seg.level, time.time()))
                self.runtime.audit.record(
                    conn, actor=self.runtime.actor_placeholder(), action="segment.merge",
                    target=f"{self.name}/{shard.key}",
                    detail={"inputs": old_ids, "output": seg_id,
                            "docs": merged_seg.doc_count, "level": merged_seg.level})
            shard.segments = [seg for seg in shard.segments if seg.seg_id not in set(old_ids)]
            shard.segments.append(merged_seg)
            for old in old_ids:
                shard.tombstones.pop(old, None)
            for seg in chosen:
                old_path = shard.segment_path(seg.seg_id)
                self.runtime.cache.drop(old_path)
                self.runtime.schedule_delete(old_path)
            self.runtime.metrics.inc("venari_segment_merges_total")
            return len(chosen)

    # ------------------------------------------------------------- 检索
    def _select_shards(self, preference: str) -> tuple[list[Shard], list[str]]:
        selected: list[Shard] = []
        degraded: list[str] = []
        for key in self.primary_keys:
            primary = self.shards[key]
            if preference != "replica" or not self.settings.replicas:
                selected.append(primary)
                continue
            candidates = [self.shards[f"{key}.r{j + 1}"] for j in range(self.settings.replicas)]
            chosen = None
            for replica in candidates:
                # 暂停复制只影响追赶，不代表摘除读流量；读侧只按延迟阈值决策
                if self.replica_lag(replica) <= self.runtime.settings.max_replica_lag:
                    chosen = replica
                    break
            if chosen is None:
                degraded.append(key)
                selected.append(primary)
            else:
                selected.append(chosen)
        return selected, degraded

    def search(self, request: SearchRequest) -> dict[str, Any]:
        started = time.perf_counter()
        deadline = started + request.timeout_ms / 1000.0
        shards, degraded = self._select_shards(request.preference)
        snapshots = [(shard, *shard.snapshot()) for shard in shards]
        n_docs = 0
        all_segments: list[Segment] = []
        for _, segs, tombs in snapshots:
            for seg in segs:
                live = seg.doc_count - len(tombs.get(seg.seg_id, ()))
                if live > 0:
                    n_docs += live
                all_segments.append(seg)
        terms = collect_terms(request.query, self.mapping)
        df = gather_df(terms, all_segments)
        ctx = EvalContext(n_docs=n_docs, df=df, deadline=deadline)

        candidates: list[Candidate] = []
        total = 0
        agg_states = [make_agg_state(spec) for spec in request.aggs]
        timed_out = False
        failed: list[dict[str, str]] = []
        for shard, segs, tombs in snapshots:
            try:
                shard_total, shard_candidates, shard_aggs = self._search_shard(
                    shard, segs, tombs, request, ctx)
            except QueryTimeout:
                timed_out = True
                failed.append({"shard": shard.key, "reason": "timeout"})
                continue
            except Exception as exc:  # 单分片故障不拖垮整次查询
                failed.append({"shard": shard.key, "reason": str(exc)})
                continue
            total += shard_total
            candidates.extend(shard_candidates)
            for state, partial in zip(agg_states, shard_aggs):
                state.merge(partial)

        window = request.from_ + request.size
        fast = (len(request.sort) == 1 and request.sort[0].field_name == "_score"
                and request.sort[0].descending)
        if candidates and window:
            if fast:
                top = heapq.nsmallest(window, candidates,
                                      key=lambda item: (-item.score, item.doc_id))
            else:
                cmp = _comparator(request.sort)
                top = heapq.nsmallest(window, candidates, key=functools.cmp_to_key(cmp))
        else:
            top = []
        page = top[request.from_: request.from_ + request.size]

        highlight_map = highlight_terms(request.query, self.mapping) if request.highlight else {}
        hits = []
        for cand in page:
            doc = cand.seg.docs[cand.num]
            hit: dict[str, Any] = {
                "_id": doc["id"],
                "_score": round(cand.score, 6),
                "_version": doc.get("v", 1),
                "_shard": cand.shard,
                "fields": doc.get("f") or {},
            }
            if request.highlight:
                fragments: dict[str, list[str]] = {}
                for fname in request.highlight.fields:
                    text = (doc.get("f") or {}).get(fname)
                    if not text:
                        continue
                    terms_set, prefixes = highlight_map.get(fname, (set(), []))
                    found = highlight_fragments(
                        text, terms_set, prefixes,
                        analyzer=self.mapping.analyzer_for(fname),
                        fragment_size=request.highlight.fragment_size,
                        max_fragments=request.highlight.max_fragments,
                        pre_tag=request.highlight.pre_tag,
                        post_tag=request.highlight.post_tag)
                    if found:
                        fragments[fname] = found
                if fragments:
                    hit["highlight"] = fragments
            if request.explain:
                hit["_explanation"] = explain_doc(request.query, cand.seg, cand.num, ctx,
                                                  self.mapping)
            hits.append(hit)

        took = (time.perf_counter() - started) * 1000
        self.runtime.metrics.observe_ms("venari_search_duration", took)
        self.runtime.metrics.inc("venari_search_total")
        if timed_out:
            self.runtime.metrics.inc("venari_search_timeout_total")
        return {
            "took_ms": round(took, 2),
            "timed_out": timed_out,
            "total": total,
            "hits": hits,
            "aggs": {state.spec.name: state.result() for state in agg_states},
            "_shards": {
                "total": len(shards),
                "successful": len(shards) - len(failed),
                "failed": failed,
                "degraded": degraded,
                "n_docs": n_docs,
            },
        }

    def _search_shard(self, shard: Shard, segs: list[Segment],
                      tombs: dict[str, frozenset[int]], request: SearchRequest,
                      ctx: EvalContext) -> tuple[int, list[Candidate], list[Any]]:
        total = 0
        candidates: list[Candidate] = []
        agg_states = [make_agg_state(spec) for spec in request.aggs]
        sort_fields = [spec.field_name for spec in request.sort if spec.field_name != "_score"]
        window = request.from_ + request.size
        # 默认按 _score 倒序是最常见路径：用元组做堆，避免为每个命中构造对象
        fast = (len(request.sort) == 1 and request.sort[0].field_name == "_score"
                and request.sort[0].descending)
        entries: list[tuple[float, str, int, int]] = []
        for seg_index, seg in enumerate(segs):
            dead = tombs.get(seg.seg_id)
            scores = evaluate(request.query, seg, ctx)
            if dead:
                scores = {num: score for num, score in scores.items() if num not in dead}
            if not scores:
                continue
            ctx.check()
            total += len(scores)
            if agg_states:
                accumulate_aggs(agg_states, seg, scores.keys())
            docs = seg.docs
            if fast:
                for num, score in scores.items():
                    entries.append((-score, docs[num]["id"], seg_index, num))
                continue
            for num, score in scores.items():
                values = {}
                for fname in sort_fields:
                    values[fname] = seg.doc_value(fname, num)
                doc = docs[num]
                candidates.append(Candidate(doc["id"], score, seg, num, shard.key,
                                            int(doc.get("v", 1)), values))
        if fast:
            top = heapq.nsmallest(window, entries) if window else []
            candidates = [
                Candidate(doc_id=item[1], score=-item[0], seg=segs[item[2]], num=item[3],
                          shard=shard.key,
                          version=int(segs[item[2]].docs[item[3]].get("v", 1)), values={})
                for item in top
            ]
            return total, candidates, agg_states
        cmp = _comparator(request.sort)
        if len(candidates) > window:
            candidates = heapq.nsmallest(window, candidates, key=functools.cmp_to_key(cmp))
        else:
            candidates.sort(key=functools.cmp_to_key(cmp))
        return total, candidates, agg_states

    def explain(self, doc_id: str, request: SearchRequest) -> dict[str, Any]:
        shard, seg, num = self._locate(doc_id)
        tokens = collect_terms(request.query, self.mapping)
        ctx = EvalContext(n_docs=shard.live_docs(), df=gather_df(tokens, [seg]), deadline=None)
        payload = explain_doc(request.query, seg, num, ctx, self.mapping)
        payload.update({"_id": doc_id, "_shard": shard.key})
        return payload

    def _locate(self, doc_id: str) -> tuple[Shard, Segment, int]:
        shard = self._primary_for(doc_id)
        segs, tombs = shard.snapshot()
        for seg in segs:
            num = seg.doc_num(doc_id)
            if num is not None and num not in tombs.get(seg.seg_id, ()):
                return shard, seg, num
        raise NotFound("文档不存在或尚未刷新", details={"doc_id": doc_id})

    def get_document(self, doc_id: str) -> dict[str, Any]:
        shard, seg, num = self._locate(doc_id)
        doc = seg.docs[num]
        return {"_id": doc["id"], "_version": doc.get("v", 1), "_shard": shard.key,
                "fields": doc.get("f") or {}}

    # ------------------------------------------------------------- 维护
    def maintenance(self) -> None:
        now = time.time()
        for shard in self.shards.values():
            with shard.lock:
                pending = len(shard.memtable)
            if not shard.is_replica and pending:
                if pending >= self.runtime.settings.memtable_docs or (
                        shard.last_write_ts and now - shard.last_write_ts
                        >= self.settings.refresh_interval_ms / 1000.0):
                    shard.flush(force=True)
        if self.settings.replicas:
            self.sync_replicas()
        self.runtime.reap_deletes()
        if self.runtime.settings.auto_merge:
            try:
                self.merge()
            except Exception as exc:  # 合并失败不影响可用性
                self.runtime.metrics.inc("venari_merge_failures_total")
                self.runtime.last_error = f"merge:{self.name}:{exc}"

    # ------------------------------------------------------------- 统计
    def stats(self) -> dict[str, Any]:
        shard_states = []
        for key in self.primary_keys:
            shard = self.shards[key]
            state = shard.state()
            state["replicas"] = []
            for j in range(self.settings.replicas):
                replica = self.shards[f"{key}.r{j + 1}"]
                rstate = replica.state()
                rstate["lag"] = self.replica_lag(replica)
                state["replicas"].append(rstate)
            shard_states.append(state)
        total_docs = sum(s["docs"] for s in shard_states)
        return {
            "index": self.name,
            "mapping": self.mapping.to_dict(),
            "settings": self.settings.to_dict(),
            "created_at": self.created_at,
            "docs": total_docs,
            "segments": sum(s["segments"] for s in shard_states),
            "memtable_docs": sum(s["memtable_docs"] for s in shard_states),
            "tombstones": sum(s["tombstones"] for s in shard_states),
            "shards": shard_states,
            "cache": self.runtime.cache.stats(),
        }


# --------------------------------------------------------------------- 运行时
class Runtime:
    """进程内运行时：数据库、配置、段缓存、指标、审计与索引注册表。"""

    def __init__(self, settings: Settings, db: Database | None = None) -> None:
        self.settings = settings
        self.settings.data_dir.mkdir(parents=True, exist_ok=True)
        self.settings.segment_root.mkdir(parents=True, exist_ok=True)
        self.settings.snapshot_root.mkdir(parents=True, exist_ok=True)
        self.db = db or Database(settings.db_path)
        self.cache = SegmentCache()
        self.metrics = Metrics()
        self.audit = AuditLog(self.db)
        self.engines: dict[str, IndexEngine] = {}
        self.lock = threading.RLock()
        self._worker: threading.Thread | None = None
        self._stop = threading.Event()
        self.refresh_seconds = settings.refresh_interval_ms / 1000.0
        self.last_error: str | None = None
        self._local = threading.local()
        self._pending_delete: list[Path] = []
        self._pending_lock = threading.Lock()

    # ------------------------------------------------------------- 文件回收
    def schedule_delete(self, path: Path) -> None:
        """段文件不在合并路径上同步删除，而是排进回收队列。

        合并/恢复一次可能产生几十个待删文件：同步 unlink 会让磁盘元数据与
        页缓存出现尖刺，也容易被外部清理守卫拦下。改成每轮维护批量回收。
        """
        with self._pending_lock:
            self._pending_delete.append(path)

    def reap_deletes(self, limit: int = 24) -> int:
        with self._pending_lock:
            batch = self._pending_delete[:limit]
            del self._pending_delete[:limit]
        removed = 0
        for path in batch:
            try:
                if path.exists():
                    os.unlink(path)
                    removed += 1
            except OSError:
                pass
        return removed

    def pending_deletes(self) -> int:
        with self._pending_lock:
            return len(self._pending_delete)

    def set_actor(self, actor: str) -> None:
        self._local.actor = actor or "system"

    def actor_placeholder(self) -> str:
        return getattr(self._local, "actor", "system")

    def mapping_of(self, name: str) -> Mapping:
        engine = self.engines.get(name)
        if engine is None:
            raise NotFound("索引不存在", details={"index": name})
        return engine.mapping

    # ------------------------------------------------------------- 生命周期
    def bootstrap(self) -> None:
        for row in self.db.rows("SELECT name, mapping, settings, created_at FROM indices"
                                " WHERE state='active' ORDER BY created_at"):
            mapping = Mapping.parse(_loads(row["mapping"]))
            index_settings = IndexSettings.parse(_loads(row["settings"]))
            engine = IndexEngine(self, row["name"], mapping, index_settings, row["created_at"])
            self.engines[row["name"]] = engine
            engine.load()

    def create_index(self, name: str, mapping_raw: Any, settings_raw: Any) -> IndexEngine:
        mapping = Mapping.parse(mapping_raw)
        index_settings = IndexSettings.parse(settings_raw)
        with self.lock:
            if name in self.engines:
                raise Conflict("索引已存在", details={"index": name})
            engine = IndexEngine.create(self, name, mapping, index_settings)
            self.engines[name] = engine
        engine.load()
        return engine

    def get(self, name: str) -> IndexEngine:
        engine = self.engines.get(name)
        if engine is None:
            raise NotFound("索引不存在", details={"index": name})
        return engine

    def drop_index(self, name: str) -> None:
        with self.lock:
            engine = self.get(name)
            engine.drop()
            self.engines.pop(name, None)

    def list_indices(self) -> list[dict[str, Any]]:
        out = []
        for name in sorted(self.engines):
            engine = self.engines[name]
            out.append({
                "index": name,
                "docs": sum(engine.shards[k].live_docs() for k in engine.primary_keys),
                "settings": engine.settings.to_dict(),
                "created_at": engine.created_at,
            })
        return out

    # ------------------------------------------------------------- 后台线程
    def start_worker(self) -> None:
        if self._worker is not None:
            return
        interval = max(self.settings.refresh_interval_ms, 100) / 1000.0

        def loop() -> None:
            while not self._stop.wait(interval):
                for engine in list(self.engines.values()):
                    try:
                        engine.maintenance()
                    except Exception as exc:  # 后台线程不允许静默退出
                        self.last_error = f"maintenance:{engine.name}:{exc}"
                        self.metrics.inc("venari_maintenance_errors_total")

        self._worker = threading.Thread(target=loop, name="venari-worker", daemon=True)
        self._worker.start()

    def stop_worker(self) -> None:
        self._stop.set()
        if self._worker is not None:
            self._worker.join(timeout=3)
            self._worker = None

    def close(self) -> None:
        self.stop_worker()
        self.db.close()


# --------------------------------------------------------------------- 排序
def _comparator(sort_specs):
    def value(cand: Candidate, spec) -> Any:
        if spec.field_name == "_score":
            return cand.score
        return cand.values.get(spec.field_name)

    def cmp(a: Candidate, b: Candidate) -> int:
        for spec in sort_specs:
            va = value(a, spec)
            vb = value(b, spec)
            if va is None and vb is None:
                continue
            if va is None:
                return 1
            if vb is None:
                return -1
            if va == vb:
                continue
            try:
                smaller = va < vb
            except TypeError:
                smaller = str(va) < str(vb)
            return -1 if (smaller != spec.descending) else 1
        if a.doc_id == b.doc_id:
            return 0
        return -1 if a.doc_id < b.doc_id else 1

    return cmp


def doc_count_hint(engine: IndexEngine) -> int:
    return sum(engine.shards[k].live_docs() for k in engine.primary_keys)


def tier_of(docs: int) -> int:
    return int(math.log2(docs + 1)) if docs > 0 else 0
