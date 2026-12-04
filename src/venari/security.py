"""API Key、作用域与令牌桶限流。

密钥只在创建时返回一次，库里存 sha256 摘要：即便元数据库泄露也无法直接重放。
"""

from __future__ import annotations

import hashlib
import secrets
import threading
import time

from .errors import Forbidden, TooManyRequests, Unauthorized

ALL_SCOPES = ("search:read", "docs:write", "index:admin", "stats:read")
SCOPE_DESCRIPTIONS = {
    "search:read": "执行检索、获取文档、读取索引定义",
    "docs:write": "写入 / 删除文档、触发 refresh",
    "index:admin": "创建/删除索引、合并段、快照、副本控制",
    "stats:read": "读取统计与指标",
}


def digest_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


class Principal:
    __slots__ = ("key_id", "label", "scopes")

    def __init__(self, key_id: str, label: str, scopes: tuple[str, ...]) -> None:
        self.key_id = key_id
        self.label = label
        self.scopes = scopes

    def allows(self, scope: str) -> bool:
        return scope in self.scopes

    def require(self, scope: str) -> None:
        if not self.allows(scope):
            raise Forbidden(f"缺少作用域: {scope}", details={"scopes": list(self.scopes)})

    def to_dict(self) -> dict[str, object]:
        return {"key_id": self.key_id, "label": self.label, "scopes": list(self.scopes)}


class TokenBucket:
    """按 key 维度的令牌桶；进程内实现，多实例部署需换成 Redis 原子脚本。"""

    def __init__(self, rate: float, burst: float) -> None:
        self.rate = max(rate, 0.001)
        self.burst = max(burst, 1.0)
        self._lock = threading.Lock()
        self._state: dict[str, tuple[float, float]] = {}

    def allow(self, key: str, cost: float = 1.0) -> bool:
        now = time.monotonic()
        with self._lock:
            tokens, last = self._state.get(key, (self.burst, now))
            tokens = min(self.burst, tokens + (now - last) * self.rate)
            if tokens < cost:
                self._state[key] = (tokens, now)
                return False
            self._state[key] = (tokens - cost, now)
            return True

    def retry_after(self, key: str) -> float:
        with self._lock:
            tokens, _ = self._state.get(key, (self.burst, time.monotonic()))
        return max(0.0, (1.0 - tokens) / self.rate)


class AuthService:
    def __init__(self, db, *, rate: float, burst: float) -> None:
        self.db = db
        self.bucket = TokenBucket(rate, burst)

    # ---------------------------------------------------------------- 写入
    def create_key(self, label: str, scopes: list[str] | None = None) -> tuple[dict, str]:
        scopes = list(scopes or ALL_SCOPES)
        unknown = [s for s in scopes if s not in ALL_SCOPES]
        if unknown:
            raise Forbidden("未知作用域", details={"unknown": unknown, "allowed": list(ALL_SCOPES)})
        if not label or len(label) > 64:
            raise Forbidden("label 长度需在 1-64")
        key_id = secrets.token_hex(6)
        secret = f"vn_{key_id}_{secrets.token_urlsafe(24)}"
        with self.db.write() as conn:
            conn.execute(
                "INSERT INTO apikeys(key_id, digest, label, scopes, created_at, revoked)"
                " VALUES (?,?,?,?,?,0)",
                (key_id, digest_key(secret), label, ",".join(scopes), time.time()),
            )
        return {"key_id": key_id, "label": label, "scopes": scopes}, secret

    def revoke_key(self, key_id: str) -> bool:
        with self.db.write() as conn:
            cursor = conn.execute("UPDATE apikeys SET revoked=1 WHERE key_id=?", (key_id,))
            return cursor.rowcount > 0

    def list_keys(self) -> list[dict]:
        rows = self.db.rows("SELECT key_id, label, scopes, created_at, revoked FROM apikeys"
                            " ORDER BY created_at")
        return [
            {
                "key_id": row["key_id"],
                "label": row["label"],
                "scopes": row["scopes"].split(",") if row["scopes"] else [],
                "created_at": row["created_at"],
                "revoked": bool(row["revoked"]),
            }
            for row in rows
        ]

    def ensure_bootstrap(self, key: str | None) -> str | None:
        """没有可用密钥时生成一个 admin key 并落盘，方便本地/容器首次启动。"""
        if not key:
            existing = self.db.scalar("SELECT COUNT(*) FROM apikeys WHERE revoked=0")
            if existing:
                return None
            key = "vn_admin_" + secrets.token_urlsafe(24)
        key_id = "admin"
        with self.db.write() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO apikeys(key_id, digest, label, scopes, created_at, revoked)"
                " VALUES (?,?,?,?,?,0)",
                (key_id, digest_key(key), "bootstrap-admin", ",".join(ALL_SCOPES), time.time()),
            )
        return key

    # ---------------------------------------------------------------- 校验
    def authenticate(self, authorization: str | None) -> Principal:
        if not authorization:
            raise Unauthorized("缺少 Authorization 头")
        parts = authorization.split()
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise Unauthorized("Authorization 必须是 Bearer <token>")
        digest = digest_key(parts[1])
        row = self.db.row("SELECT key_id, label, scopes, revoked FROM apikeys WHERE digest=?",
                          (digest,))
        if row is None:
            raise Unauthorized("令牌无效")
        if row["revoked"]:
            raise Unauthorized("令牌已吊销")
        if not self.bucket.allow(parts[1]):
            raise TooManyRequests("请求超出速率限制",
                                  details={"retry_after_s": round(self.bucket.retry_after(parts[1]), 3)})
        scopes = tuple(s for s in (row["scopes"] or "").split(",") if s)
        return Principal(row["key_id"], row["label"], scopes)
