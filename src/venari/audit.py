"""审计日志：只追加 + 哈希链，便于事后验证是否被删改。"""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any

GENESIS = "0" * 64


def _canonical(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


class AuditLog:
    def __init__(self, db) -> None:
        self.db = db

    def record(self, conn, *, actor: str, action: str, target: str,
               detail: dict[str, Any] | None = None) -> str:
        detail = detail or {}
        last = conn.execute("SELECT hash FROM audit ORDER BY seq DESC LIMIT 1").fetchone()
        prev_hash = last["hash"] if last is not None else GENESIS
        ts = time.time()
        body = {"ts": ts, "actor": actor, "action": action, "target": target, "detail": detail}
        digest = hashlib.sha256((prev_hash + _canonical(body)).encode("utf-8")).hexdigest()
        conn.execute(
            "INSERT INTO audit(ts, actor, action, target, detail, prev_hash, hash)"
            " VALUES (?,?,?,?,?,?,?)",
            (ts, actor, action, target, _canonical(detail), prev_hash, digest),
        )
        return digest

    def list(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        rows = self.db.rows(
            "SELECT seq, ts, actor, action, target, detail, prev_hash, hash FROM audit"
            " ORDER BY seq DESC LIMIT ? OFFSET ?", (limit, offset))
        out = []
        for row in rows:
            out.append({
                "seq": row["seq"], "ts": row["ts"], "actor": row["actor"],
                "action": row["action"], "target": row["target"],
                "detail": json.loads(row["detail"]), "prev_hash": row["prev_hash"],
                "hash": row["hash"],
            })
        return out

    def verify(self) -> dict[str, Any]:
        rows = self.db.rows(
            "SELECT seq, ts, actor, action, target, detail, prev_hash, hash FROM audit ORDER BY seq")
        prev = GENESIS
        for row in rows:
            body = {"ts": row["ts"], "actor": row["actor"], "action": row["action"],
                    "target": row["target"], "detail": json.loads(row["detail"])}
            expected = hashlib.sha256((prev + _canonical(body)).encode("utf-8")).hexdigest()
            if row["prev_hash"] != prev:
                return {"ok": False, "broken_at": row["seq"], "reason": "prev_hash_mismatch"}
            if expected != row["hash"]:
                return {"ok": False, "broken_at": row["seq"], "reason": "hash_mismatch"}
            prev = row["hash"]
        return {"ok": True, "entries": len(rows), "head": prev}
