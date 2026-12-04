"""运行时配置：全部通过环境变量覆盖，便于容器部署。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    """进程级配置。单进程内引擎共享 data_dir。"""

    data_dir: Path = field(default_factory=lambda: Path(os.environ.get("VENARI_DATA", "data")))
    db_name: str = "venari.db"

    # 写入侧
    memtable_docs: int = 2000          # 单个分片内存缓冲达到多少文档触发落段
    refresh_interval_ms: int = 1000    # 后台刷新/合并/复制周期
    merge_min_segments: int = 3        # 同层段数达到该值触发合并
    merge_max_segments: int = 12       # 单次合并最多段数
    auto_merge: bool = True

    # 检索侧
    default_timeout_ms: int = 500
    max_timeout_ms: int = 5000
    max_result_window: int = 10000
    max_page_size: int = 200
    max_bool_clauses: int = 64

    # 安全 / 限流
    rate_per_sec: float = 400.0
    rate_burst: float = 800.0
    bootstrap_key: str = ""            # 非空时用它初始化 admin key（容器/演示用）

    # 复制
    replica_interval_ms: int = 200
    replog_retain: int = 20000
    max_replica_lag: int = 10000       # 超过则副本读请求直接降级为 409，避免读到过旧数据

    @property
    def db_path(self) -> Path:
        return self.data_dir / self.db_name

    @property
    def segment_root(self) -> Path:
        return self.data_dir / "segments"

    @property
    def snapshot_root(self) -> Path:
        return self.data_dir / "snapshots"

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            data_dir=Path(os.environ.get("VENARI_DATA", "data")),
            db_name=os.environ.get("VENARI_DB_NAME", "venari.db"),
            memtable_docs=_env_int("VENARI_MEMTABLE_DOCS", 2000),
            refresh_interval_ms=_env_int("VENARI_REFRESH_INTERVAL_MS", 1000),
            merge_min_segments=_env_int("VENARI_MERGE_MIN_SEGMENTS", 3),
            merge_max_segments=_env_int("VENARI_MERGE_MAX_SEGMENTS", 12),
            auto_merge=_env_bool("VENARI_AUTO_MERGE", True),
            default_timeout_ms=_env_int("VENARI_DEFAULT_TIMEOUT_MS", 500),
            max_timeout_ms=_env_int("VENARI_MAX_TIMEOUT_MS", 5000),
            max_result_window=_env_int("VENARI_MAX_RESULT_WINDOW", 10000),
            max_page_size=_env_int("VENARI_MAX_PAGE_SIZE", 200),
            max_bool_clauses=_env_int("VENARI_MAX_BOOL_CLAUSES", 64),
            rate_per_sec=_env_float("VENARI_RATE_PER_SEC", 400.0),
            rate_burst=_env_float("VENARI_RATE_BURST", 800.0),
            bootstrap_key=os.environ.get("VENARI_BOOTSTRAP_KEY", ""),
            replica_interval_ms=_env_int("VENARI_REPLICA_INTERVAL_MS", 200),
            replog_retain=_env_int("VENARI_REPLOG_RETAIN", 20000),
            max_replica_lag=_env_int("VENARI_MAX_REPLICA_LAG", 10000),
        )
