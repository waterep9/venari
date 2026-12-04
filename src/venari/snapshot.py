"""快照：把主分片段文件 + 墓碑 + 位点打包成可校验的物理备份，并支持原地恢复。

取舍
----
* **只快照主分片**。副本是可重建的派生数据：把它一起打进快照，等于把"副本可能落后"
  这个瞬时状态固化成备份的一部分，恢复后主副会永久漂移（这是本项目早期版本踩到的坑）。
  恢复时用主分片段重建每个副本，保证主副一致，也让快照体积减半。
* 文件级冷拷贝（不做硬链接，跨文件系统/容器卷更稳）+ 每块 sha256，manifest 再整体 sha256。
  恢复前全量校验，任何一块损坏都拒绝恢复，避免"恢复出半份数据"这种最难排查的故障。
* 恢复会回滚该分片在快照之后的复制日志并重置位点：位点回退后再插入会撞唯一键，
  而且残留日志会把已回滚的写入又重放回来。
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from pathlib import Path
from typing import Any

from .errors import BadRequest, NotFound
from .segment import Segment


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _copy(src: Path, dst: Path) -> str:
    dst.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    with open(src, "rb") as reader, open(dst, "wb") as writer:
        for chunk in iter(lambda: reader.read(1 << 20), b""):
            digest.update(chunk)
            writer.write(chunk)
    return digest.hexdigest()


def _clear_shard_files(shard, runtime) -> list[str]:
    old_ids = [seg.seg_id for seg in shard.segments]
    for seg in shard.segments:
        path = shard.segment_path(seg.seg_id)
        runtime.cache.drop(path)
        runtime.schedule_delete(path)
    shard.segments = []
    shard.tombstones = {}
    shard.memtable = {}
    return old_ids


def create_snapshot(engine, *, actor: str = "api") -> dict[str, Any]:
    settings = engine.runtime.settings
    snap_id = time.strftime("%Y%m%dT%H%M%S", time.gmtime()) + "-" + uuid.uuid4().hex[:6]
    root = settings.snapshot_root / engine.name / snap_id
    root.mkdir(parents=True, exist_ok=True)

    shards_meta: list[dict[str, Any]] = []
    with engine.lock:
        for key in engine.primary_keys:
            shard = engine.shards[key]
            shard.flush(force=True)
            with shard.lock:
                segs_meta = []
                for seg in shard.segments:
                    src = shard.segment_path(seg.seg_id)
                    if not src.exists():
                        continue
                    dst = root / key / src.name
                    checksum = _copy(src, dst)
                    segs_meta.append({
                        "seg_id": seg.seg_id,
                        "file": f"{key}/{src.name}",
                        "sha256": checksum,
                        "doc_count": seg.doc_count,
                        "level": seg.level,
                    })
                live_seg_ids = {seg.seg_id for seg in shard.segments}
                shards_meta.append({
                    "shard": key,
                    "segments": segs_meta,
                    "tombstones": {sid: sorted(nums)
                                   for sid, nums in shard.tombstones.items()
                                   if nums and sid in live_seg_ids},
                    "checkpoint_seq": shard.checkpoint_seq,
                    "last_seq": shard.last_seq,
                    "live_docs": shard.live_docs(),
                })

    total_docs = sum(item["live_docs"] for item in shards_meta)
    manifest = {
        "format": 2,
        "snap_id": snap_id,
        "index": engine.name,
        "created_at": time.time(),
        "shards": shards_meta,
        "docs": total_docs,
        "primary_only": True,
    }
    raw = json.dumps(manifest, ensure_ascii=False, sort_keys=True,
                     separators=(",", ":")).encode("utf-8")
    (root / "manifest.json").write_bytes(raw)
    checksum = hashlib.sha256(raw).hexdigest()

    with engine.db.write() as conn:
        conn.execute(
            "INSERT INTO snapshots(snap_id, index_name, shard, created_at, path, doc_count,"
            " checksum) VALUES (?,?,?,?,?,?,?)",
            (snap_id, engine.name, "*", time.time(), str(root), total_docs, checksum))
        engine.runtime.audit.record(
            conn, actor=actor, action="snapshot.create", target=f"{engine.name}/{snap_id}",
            detail={"docs": total_docs, "shards": len(shards_meta), "checksum": checksum[:16]})
    engine.runtime.metrics.inc("venari_snapshots_created_total")
    return {"snap_id": snap_id, "docs": total_docs, "checksum": checksum,
            "path": str(root), "shards": len(shards_meta)}


def list_snapshots(engine) -> list[dict[str, Any]]:
    rows = engine.db.rows(
        "SELECT snap_id, created_at, path, doc_count, checksum FROM snapshots"
        " WHERE index_name=? ORDER BY created_at DESC", (engine.name,))
    return [dict(row) for row in rows]


def verify_snapshot(engine, snap_id: str) -> dict[str, Any]:
    row = engine.db.row("SELECT * FROM snapshots WHERE snap_id=? AND index_name=?",
                        (snap_id, engine.name))
    if row is None:
        raise NotFound("快照不存在", details={"snap_id": snap_id})
    root = Path(row["path"])
    manifest_path = root / "manifest.json"
    if not manifest_path.exists():
        raise BadRequest("快照 manifest 丢失", code="snapshot_corrupt")
    raw = manifest_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != row["checksum"]:
        raise BadRequest("快照 manifest 校验失败", code="snapshot_corrupt")
    manifest = json.loads(raw.decode("utf-8"))
    damaged: list[str] = []
    for shard in manifest["shards"]:
        for seg in shard["segments"]:
            path = root / seg["file"]
            if not path.exists() or _sha256(path) != seg["sha256"]:
                damaged.append(seg["file"])
    if damaged:
        raise BadRequest("快照数据块校验失败", code="snapshot_corrupt",
                         details={"damaged": damaged[:10], "count": len(damaged)})
    return {"ok": True, "snap_id": snap_id, "shards": len(manifest["shards"]),
            "segments": sum(len(s["segments"]) for s in manifest["shards"]),
            "docs": manifest.get("docs", 0)}


def restore_snapshot(engine, snap_id: str, *, actor: str = "api") -> dict[str, Any]:
    verify_snapshot(engine, snap_id)
    row = engine.db.row("SELECT * FROM snapshots WHERE snap_id=? AND index_name=?",
                        (snap_id, engine.name))
    root = Path(row["path"])
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    runtime = engine.runtime
    restored = 0
    rebuilt = 0

    with engine.lock:
        for shard_meta in manifest["shards"]:
            key = shard_meta["shard"]
            shard = engine.shards.get(key)
            if shard is None or shard.is_replica:
                continue
            with shard.lock:
                with engine.db.write() as conn:
                    old_ids = _clear_shard_files(shard, runtime)
                    if old_ids:
                        placeholders = ",".join("?" for _ in old_ids)
                        conn.execute(f"DELETE FROM tombstones WHERE seg_id IN ({placeholders})",
                                     tuple(old_ids))
                        conn.execute(f"DELETE FROM segments WHERE seg_id IN ({placeholders})",
                                     tuple(old_ids))
                    # 清理指向已不存在段的孤儿墓碑
                    conn.execute("DELETE FROM tombstones WHERE seg_id NOT IN"
                                 " (SELECT seg_id FROM segments)")

                    for seg_meta in shard_meta["segments"]:
                        src = root / seg_meta["file"]
                        dst = shard.segment_path(seg_meta["seg_id"])
                        _copy(src, dst)
                        conn.execute(
                            "INSERT OR REPLACE INTO segments(seg_id, index_name, shard, doc_count,"
                            " size_bytes, level, created_at) VALUES (?,?,?,?,?,?,?)",
                            (seg_meta["seg_id"], engine.name, key, seg_meta["doc_count"],
                             dst.stat().st_size, seg_meta["level"], time.time()))
                        runtime.cache.drop(dst)
                        shard.segments.append(runtime.cache.get(dst))
                    for seg_id, nums in shard_meta.get("tombstones", {}).items():
                        for num in nums:
                            conn.execute("INSERT OR IGNORE INTO tombstones(seg_id, doc_num)"
                                         " VALUES (?,?)", (seg_id, num))
                        shard.tombstones[seg_id] = set(nums)

                    # 回滚快照之后的复制日志，避免位点回退后撞唯一键
                    conn.execute("DELETE FROM replog WHERE index_name=? AND shard=? AND seq>?",
                                 (engine.name, key, shard_meta.get("last_seq", 0)))
                    shard.memtable = {}
                    shard.checkpoint_seq = shard_meta.get("checkpoint_seq", 0)
                    shard.last_seq = shard_meta.get("last_seq", 0)
                    shard.applied_seq = shard.last_seq
                    conn.execute(
                        "INSERT INTO shards(index_name, shard, last_seq, checkpoint_seq,"
                        " applied_seq, paused) VALUES (?,?,?,?,?,0)"
                        " ON CONFLICT(index_name, shard) DO UPDATE SET"
                        " last_seq=excluded.last_seq, checkpoint_seq=excluded.checkpoint_seq,"
                        " applied_seq=excluded.applied_seq",
                        (engine.name, key, shard.last_seq, shard.checkpoint_seq,
                         shard.applied_seq))
                rebuilt += _rebuild_replicas(engine, shard)
                restored += 1

        # 段被回滚后，文档版本表必须跟着重建，否则版本号与内容对不上
        with engine.db.write() as conn:
            conn.execute("DELETE FROM docs WHERE index_name=?", (engine.name,))
            latest: dict[str, int] = {}
            for shard in engine.shards.values():
                for seg in shard.segments:
                    dead = shard.tombstones.get(seg.seg_id, set())
                    for num, doc in enumerate(seg.docs):
                        if num in dead:
                            continue
                        version = int(doc.get("v", 1))
                        if version >= latest.get(doc["id"], 0):
                            latest[doc["id"]] = version
            for doc_id, version in latest.items():
                conn.execute(
                    "INSERT INTO docs(index_name, doc_id, version, deleted, updated_at)"
                    " VALUES (?,?,?,0,?)", (engine.name, doc_id, version, time.time()))
            runtime.audit.record(conn, actor=actor, action="snapshot.restore",
                                 target=f"{engine.name}/{snap_id}",
                                 detail={"shards": restored, "replicas": rebuilt,
                                         "docs": len(latest)})
    runtime.metrics.inc("venari_snapshots_restored_total")
    return {"snap_id": snap_id, "restored_shards": restored, "replicas_rebuilt": rebuilt}


def _rebuild_replicas(engine, primary) -> int:
    """用主分片刚恢复的段重建其所有副本，保证主副一致（副本不进快照）。"""
    runtime = engine.runtime
    replicas = [shard for shard in engine.shards.values()
                if shard.is_replica and shard.primary_key == primary.key]
    rebuilt = 0
    for replica in replicas:
        with replica.lock, engine.db.write() as conn:
            old_ids = _clear_shard_files(replica, runtime)
            if old_ids:
                placeholders = ",".join("?" for _ in old_ids)
                conn.execute(f"DELETE FROM tombstones WHERE seg_id IN ({placeholders})",
                             tuple(old_ids))
                conn.execute(f"DELETE FROM segments WHERE seg_id IN ({placeholders})",
                             tuple(old_ids))
            for seg in primary.segments:
                new_id = uuid.uuid4().hex[:16]
                clone = Segment(
                    seg_id=new_id, index_name=engine.name, shard=replica.key,
                    level=seg.level, docs=seg.docs, postings=seg.postings,
                    docvalues=seg.docvalues, field_len=seg.field_len, fields=seg.fields)
                path = replica.segment_path(new_id)
                size = clone.save(path)
                conn.execute(
                    "INSERT INTO segments(seg_id, index_name, shard, doc_count, size_bytes,"
                    " level, created_at) VALUES (?,?,?,?,?,?,?)",
                    (new_id, engine.name, replica.key, clone.doc_count, size,
                     clone.level, time.time()))
                replica.segments.append(clone)
                nums = primary.tombstones.get(seg.seg_id, set())
                if nums:
                    replica.tombstones[new_id] = set(nums)
                    for num in nums:
                        conn.execute("INSERT OR IGNORE INTO tombstones(seg_id, doc_num)"
                                     " VALUES (?,?)", (new_id, num))
            replica.memtable = {}
            replica.checkpoint_seq = primary.checkpoint_seq
            replica.last_seq = primary.last_seq
            replica.applied_seq = primary.last_seq
            conn.execute(
                "INSERT INTO shards(index_name, shard, last_seq, checkpoint_seq, applied_seq,"
                " paused) VALUES (?,?,?,?,?,0) ON CONFLICT(index_name, shard) DO UPDATE SET"
                " last_seq=excluded.last_seq, checkpoint_seq=excluded.checkpoint_seq,"
                " applied_seq=excluded.applied_seq",
                (engine.name, replica.key, replica.last_seq, replica.checkpoint_seq,
                 replica.applied_seq))
        rebuilt += 1
    return rebuilt
