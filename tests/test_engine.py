from __future__ import annotations

import pytest

from venari.engine import Runtime, _shard_index
from venari.errors import BadRequest, Conflict, NotFound
from venari.query import parse_search_request

from .conftest import CORPUS, MAPPING


def search(engine, settings, body):
    return engine.search(parse_search_request(body, engine.mapping, settings=settings))


# ------------------------------------------------------------------ 索引
def test_创建索引并列出(runtime):
    runtime.create_index("demo", MAPPING, {"shards": 2, "replicas": 0})
    listed = runtime.list_indices()
    assert [item["index"] for item in listed] == ["demo"]


def test_索引名非法被拒绝(runtime):
    with pytest.raises(BadRequest):
        runtime.create_index("Demo Index", MAPPING, {})
    with pytest.raises(BadRequest):
        runtime.create_index("_x", MAPPING, {})


def test_重复创建冲突(runtime):
    runtime.create_index("demo", MAPPING, {})
    with pytest.raises(Conflict):
        runtime.create_index("demo", MAPPING, {})


def test_删除索引后不可访问(runtime):
    runtime.create_index("demo", MAPPING, {})
    runtime.drop_index("demo")
    with pytest.raises(NotFound):
        runtime.get("demo")


def test_分片数必须有界(runtime):
    with pytest.raises(BadRequest):
        runtime.create_index("demo", MAPPING, {"shards": 99})
    with pytest.raises(BadRequest):
        runtime.create_index("demo", MAPPING, {"replicas": 9})


# ------------------------------------------------------------------ 写入
def test_写入后未刷新不可检索(engine, settings):
    engine.index_document("p-new", {"title": "尚未刷新的文档", "category": "x"})
    result = search(engine, settings, {"query": {"term": {"category": "x"}}})
    assert result["total"] == 0
    engine.refresh()
    result = search(engine, settings, {"query": {"term": {"category": "x"}}})
    assert result["total"] == 1


def test_版本自增与外部版本(runtime, settings):
    eng = runtime.create_index("demo", MAPPING, {"shards": 1, "replicas": 0})
    first = eng.index_document("d1", {"title": "第一版"})
    assert first["version"] == 1 and first["result"] == "created"
    second = eng.index_document("d1", {"title": "第二版"}, version=5)
    assert second["version"] == 5 and second["result"] == "updated"
    with pytest.raises(Conflict) as exc:
        eng.index_document("d1", {"title": "旧版"}, version=5)
    assert exc.value.details["current_version"] == 5


def test_乐观并发拒绝更小版本(engine):
    with pytest.raises(Conflict):
        engine.index_document("p1", {"title": "覆盖"}, version=1)


def test_删除文档后不可检索(engine, settings):
    engine.delete_document("p1")
    engine.refresh()
    result = search(engine, settings, {"query": {"term": {"category": "storage"}}})
    assert {hit["_id"] for hit in result["hits"]} == {"p7"}
    with pytest.raises(NotFound):
        engine.get_document("p1")


def test_删除不存在文档(engine):
    with pytest.raises(NotFound):
        engine.delete_document("nope")


def test_bulk部分失败不中断(engine):
    result = engine.bulk([
        {"id": "p1", "fields": {"title": "版本冲突", "category": "x"}, "version": 1},
        {"id": "new-1", "fields": {"title": "正常文档", "category": "x"}},
        {"id": "new-2", "fields": {"unknown": "bad", "category": "x"}},
        {"delete": {"id": "p2"}},
    ], refresh=True)
    assert result["items_total"] == 4
    assert result["errors"] == 2
    assert result["items"][0]["status"] == 409
    assert result["items"][1]["status"] == 200
    assert result["items"][2]["status"] == 400
    assert result["items"][3]["status"] == 200


def test_bulk条目数上限(engine):
    with pytest.raises(BadRequest):
        engine.bulk([{"id": f"d{i}", "fields": {"title": "x"}} for i in range(1001)])


def test_非法docid被拒绝(engine):
    with pytest.raises(BadRequest):
        engine.index_document("", {"title": "x"})
    with pytest.raises(BadRequest):
        engine.index_document("x" * 300, {"title": "x"})


def test_分片路由稳定且覆盖(settings):
    mapping = {0: [], 1: [], 2: []}
    for i in range(300):
        mapping[_shard_index(f"doc-{i}", 3)].append(i)
    assert all(len(v) > 50 for v in mapping.values())
    assert _shard_index("doc-7", 3) == _shard_index("doc-7", 3)


def test_文档落在正确分片(engine, settings):
    from venari.engine import _shard_index
    doc_id = "p4"
    expected = f"shard-{_shard_index(doc_id, 2)}"
    hit = search(engine, settings, {"query": {"term": {"category": "distributed"}}})
    assert hit["hits"][0]["_shard"] == expected


# ------------------------------------------------------------------ 可靠性
def test_重启后重放未落段写入(settings, runtime):
    eng = runtime.create_index("demo", MAPPING, {"shards": 2, "replicas": 0})
    eng.index_document("x1", {"title": "重启前的写入", "category": "x"})
    eng.index_document("x2", {"title": "重启前的删除", "category": "y"})
    eng.refresh()
    eng.delete_document("x2")           # 只在内存 + 复制日志里
    runtime.close()

    restarted = Runtime(settings)
    restarted.bootstrap()
    engine = restarted.get("demo")
    assert engine.stats()["docs"] == 1
    engine.refresh()
    result = search(engine, settings, {"query": {"match_all": {}}, "size": 10})
    assert [hit["_id"] for hit in result["hits"]] == ["x1"]
    restarted.close()


def test_合并保留最新内容(engine, settings, runtime):
    engine.index_document("p2", {"title": "BM25 打分 第二版", "category": "relevance",
                                 "views": 121}, version=9)
    engine.delete_document("p3")
    engine.refresh()
    engine.merge(force=True)
    result = search(engine, settings, {"query": {"match": {"title": "打分"}}})
    assert result["total"] == 1
    assert result["hits"][0]["_version"] == 9
    result = search(engine, settings, {"query": {"term": {"category": "analysis"}}})
    assert result["total"] == 0
    assert engine.stats()["docs"] == len(CORPUS) - 1


def test_合并后段数下降(runtime, settings):
    eng = runtime.create_index("demo", MAPPING, {"shards": 1, "replicas": 0})
    for i in range(6):
        eng.index_document(f"d{i}", {"title": f"第{i}篇 索引", "category": "c"})
        eng.refresh()
    before = len(eng.shards["shard-0"].segments)
    assert before == 6
    eng.merge(force=True)
    assert len(eng.shards["shard-0"].segments) == 1
    after = search(eng, settings, {"query": {"match": {"title": "索引"}}, "size": 20})
    assert after["total"] == 6


def test_统计字段(engine):
    stats = engine.stats()
    assert stats["docs"] == len(CORPUS)
    assert stats["index"] == "docs"
    assert len(stats["shards"]) == 2
    assert stats["shards"][0]["replicas"][0]["lag"] >= 0
    assert "cache" in stats


def test_未刷新文档不可按id读取(engine):
    engine.index_document("fresh", {"title": "内存中", "category": "x"})
    with pytest.raises(NotFound):
        engine.get_document("fresh")
    engine.refresh()
    assert engine.get_document("fresh")["fields"]["title"] == "内存中"


def test_刷新幂等(engine):
    assert engine.refresh()["flushed_segments"] == 0
