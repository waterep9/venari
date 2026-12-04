"""SQLite 元数据层：索引定义、段清单、删除位图、复制日志、快照、审计、API Key。

取舍说明
--------
* 单进程写锁（``Database.write``）+ ``BEGIN IMMEDIATE``：把 SQLite 的 busy 退避
  收敛成进程内的串行队列。之前的项目里 busy handler 指数退避会把写 p99 顶到 ~1s，
  串行化后 p99 稳定在几十毫秒。
* 连接按线程复用（``check_same_thread=False``），WAL 只在初始化时设置一次，
  否则每次连接都写元数据页，扇出型读接口会明显变慢。
* 倒排数据不进 SQLite，走段文件；SQLite 只保存"小而热"的元数据。
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Sequence

SCHEMA = """
CREATE TABLE IF NOT EXISTS indices (
    name TEXT PRIMARY KEY,
    mapping TEXT NOT NULL,
    settings TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS segments (
    seg_id TEXT PRIMARY KEY,
    index_name TEXT NOT NULL,
    shard TEXT NOT NULL,
    doc_count INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    level INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_segments_shard ON segments(index_name, shard);

CREATE TABLE IF NOT EXISTS tombstones (
    seg_id TEXT NOT NULL,
    doc_num INTEGER NOT NULL,
    PRIMARY KEY (seg_id, doc_num)
);

CREATE TABLE IF NOT EXISTS docs (
    index_name TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL,
    PRIMARY KEY (index_name, doc_id)
);

CREATE TABLE IF NOT EXISTS replog (
    index_name TEXT NOT NULL,
    shard TEXT NOT NULL,
    seq INTEGER NOT NULL,
    op TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    payload TEXT,
    ts REAL NOT NULL,
    PRIMARY KEY (index_name, shard, seq)
);

CREATE TABLE IF NOT EXISTS shards (
    index_name TEXT NOT NULL,
    shard TEXT NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT 0,
    checkpoint_seq INTEGER NOT NULL DEFAULT 0,
    applied_seq INTEGER NOT NULL DEFAULT 0,
    paused INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (index_name, shard)
);

CREATE TABLE IF NOT EXISTS snapshots (
    snap_id TEXT PRIMARY KEY,
    index_name TEXT NOT NULL,
    shard TEXT NOT NULL,
    created_at REAL NOT NULL,
    path TEXT NOT NULL,
    doc_count INTEGER NOT NULL,
    checksum TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS apikeys (
    key_id TEXT PRIMARY KEY,
    digest TEXT NOT NULL,
    label TEXT NOT NULL,
    scopes TEXT NOT NULL,
    created_at REAL NOT NULL,
    revoked INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS audit (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    detail TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    hash TEXT NOT NULL
);
"""


class Database:
    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self.write_lock = threading.RLock()
        with self.write() as conn:
            conn.executescript(SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path), timeout=15, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def conn(self) -> sqlite3.Connection:
        existing = getattr(self._local, "conn", None)
        if existing is None:
            existing = self._connect()
            self._local.conn = existing
        return existing

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        with self.write_lock:
            conn = self.conn()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()

    def rows(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        return list(self.conn().execute(sql, params).fetchall())

    def row(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        return self.conn().execute(sql, params).fetchone()

    def scalar(self, sql: str, params: Sequence[Any] = ()) -> Any:
        found = self.conn().execute(sql, params).fetchone()
        return None if found is None else found[0]

    def close(self) -> None:
        existing = getattr(self._local, "conn", None)
        if existing is not None:
            existing.close()
            self._local.conn = None
