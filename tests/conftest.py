from __future__ import annotations

import pathlib

import pytest
from fastapi.testclient import TestClient

from venari.api import create_app
from venari.config import Settings
from venari.engine import Runtime

ADMIN_KEY = "vn_test_admin_key"

MAPPING = {
    "fields": {
        "title": {"type": "text", "analyzer": "standard", "boost": 2.0},
        "body": {"type": "text", "analyzer": "standard"},
        "category": {"type": "keyword"},
        "author": {"type": "keyword"},
        "views": {"type": "int"},
        "rating": {"type": "float"},
        "published_at": {"type": "date"},
        "active": {"type": "bool"},
    },
    "default_fields": ["title", "body"],
}

CORPUS = [
    ("p1", {
        "title": "倒排索引的段式存储",
        "body": "段一旦写成就不可变，删除只能打墓碑，合并时才能真正回收空间。",
        "category": "storage", "author": "lin", "views": 300, "rating": 4.5,
        "published_at": "2026-01-05", "active": True,
    }),
    ("p2", {
        "title": "BM25 打分与全局统计量",
        "body": "分片之间必须共享文档频率，否则跨分片排序会失真。",
        "category": "relevance", "author": "zhou", "views": 120, "rating": 4.1,
        "published_at": "2026-02-11", "active": True,
    }),
    ("p3", {
        "title": "中文二元切分方案",
        "body": "二元切分不依赖词典，单字查询需要前缀查询兜底。",
        "category": "analysis", "author": "lin", "views": 220, "rating": 4.8,
        "published_at": "2026-03-20", "active": True,
    }),
    ("p4", {
        "title": "分片与副本的写入路径",
        "body": "主分片承接写入，副本按复制日志追赶，落后时读请求降级到主分片。",
        "category": "distributed", "author": "cheng", "views": 410, "rating": 4.9,
        "published_at": "2026-04-02", "active": True,
    }),
    ("p5", {
        "title": "查询超时与部分结果",
        "body": "扇出查询需要时间预算，超时后返回部分命中并标记状态。",
        "category": "stability", "author": "cheng", "views": 90, "rating": 3.9,
        "published_at": "2026-05-18", "active": False,
    }),
    ("p6", {
        "title": "快照恢复要先校验",
        "body": "段文件记录校验和，恢复前全量校验，任何一块损坏都拒绝恢复。",
        "category": "reliability", "author": "cheng", "views": 150, "rating": 4.4,
        "published_at": "2026-06-25", "active": True,
    }),
    ("p7", {
        "title": "段合并策略与写放大",
        "body": "分层合并把大小相近的段归并，写放大是对数级的。",
        "category": "storage", "author": "lin", "views": 260, "rating": 4.2,
        "published_at": "2026-07-30", "active": True,
    }),
    ("p8", {
        "title": "聚合与分面统计",
        "body": "每个分片先本地累计桶计数，协调节点再合并取前 N。",
        "category": "query", "author": "su", "views": 130, "rating": 4.0,
        "published_at": "2026-08-14", "active": True,
    }),
    ("p9", {
        "title": "检索服务的限流设计",
        "body": "按密钥做令牌桶，按索引限制分页窗口，避免深分页拖长尾延迟。",
        "category": "stability", "author": "su", "views": 70, "rating": 3.6,
        "published_at": "2026-09-09", "active": True,
    }),
]


@pytest.fixture()
def settings(tmp_path: pathlib.Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        memtable_docs=50,
        refresh_interval_ms=100_000,
        auto_merge=False,
        bootstrap_key=ADMIN_KEY,
        rate_per_sec=100_000,
        rate_burst=100_000,
    )


@pytest.fixture()
def runtime(settings: Settings):
    rt = Runtime(settings)
    rt.bootstrap()
    yield rt
    rt.close()


@pytest.fixture()
def engine(runtime: Runtime, settings: Settings):
    eng = runtime.create_index("docs", MAPPING, {"shards": 2, "replicas": 1})
    for doc_id, fields in CORPUS:
        eng.index_document(doc_id, fields)
    eng.refresh()
    return eng


@pytest.fixture()
def client(settings: Settings):
    app = create_app(settings)
    with TestClient(app) as http:
        token = (settings.data_dir / "admin.token").read_text(encoding="utf-8").strip()
        http.headers.update({"Authorization": f"Bearer {token}"})
        http.token = token  # type: ignore[attr-defined]
        yield http
