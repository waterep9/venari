from __future__ import annotations

import pytest

from venari.query import parse_search_request

from .conftest import MAPPING


def search(engine, settings, body):
    return engine.search(parse_search_request(body, engine.mapping, settings=settings))


def test_未同步副本存在延迟(engine):
    replica = engine.shards["shard-0.r1"]
    assert engine.replica_lag(replica) > 0
    assert replica.state()["docs"] == 0


def test_副本同步后数据一致(engine, settings):
    engine.sync_replicas()
    engine.refresh()
    primary = search(engine, settings, {"query": {"match_all": {}}, "size": 20})
    replica = search(engine, settings, {"query": {"match_all": {}}, "size": 20,
                                       "preference": "replica"})
    assert replica["total"] == primary["total"]
    assert {h["_id"] for h in replica["hits"]} == {h["_id"] for h in primary["hits"]}
    assert all(engine.replica_lag(engine.shards[f"shard-{i}.r1"]) == 0 for i in range(2))


def test_暂停副本读到陈旧数据(engine, settings):
    engine.sync_replicas()
    engine.refresh()
    before = search(engine, settings, {"query": {"match_all": {}}, "size": 20,
                                       "preference": "replica"})["total"]
    engine.set_replica_paused(True)
    engine.index_document("stale-1", {"title": "副本没跟上", "category": "lag"})
    engine.refresh()
    engine.sync_replicas()          # 暂停时不应推进
    stale = search(engine, settings, {"query": {"match_all": {}}, "size": 20,
                                      "preference": "replica"})
    fresh = search(engine, settings, {"query": {"match_all": {}}, "size": 20})
    assert stale["total"] == before
    assert fresh["total"] == before + 1
    assert any(engine.replica_lag(engine.shards[f"shard-{i}.r1"]) > 0 for i in range(2))


def test_恢复副本后自动追平(engine, settings):
    engine.sync_replicas()
    engine.set_replica_paused(True)
    for i in range(3):
        engine.index_document(f"catch-{i}", {"title": f"追赶文档{i}", "category": "lag"})
    engine.refresh()
    engine.set_replica_paused(False)
    assert engine.sync_replicas() >= 3
    replica = search(engine, settings, {"query": {"term": {"category": "lag"}},
                                        "size": 20, "preference": "replica"})
    assert replica["total"] == 3
    assert engine.replica_lag(engine.shards["shard-0.r1"]) == 0


def test_副本落后超阈值时降级到主分片(engine, settings, runtime):
    engine.sync_replicas()
    engine.set_replica_paused(True)
    engine.index_document("lag-1", {"title": "让副本落后", "category": "lag"})
    engine.refresh()
    runtime.settings = _replace(runtime.settings, max_replica_lag=0)
    engine.runtime = runtime
    result = search(engine, settings, {"query": {"match_all": {}}, "size": 20,
                                       "preference": "replica"})
    assert result["_shards"]["degraded"]
    assert result["total"] == 10            # 9 篇语料 + 1 篇新文档，走主分片


def test_副本同步不产生重复文档(engine, settings):
    engine.index_document("dup", {"title": "第一次写入", "category": "dup"})
    engine.refresh()
    engine.sync_replicas()
    engine.index_document("dup", {"title": "第二次写入", "category": "dup"}, version=7)
    engine.refresh()
    engine.sync_replicas()
    replica = search(engine, settings, {"query": {"term": {"category": "dup"}},
                                        "size": 20, "preference": "replica"})
    assert replica["total"] == 1
    assert replica["hits"][0]["_version"] == 7


def test_副本数量为零时不建副本(runtime):
    engine = runtime.create_index("no-replica", MAPPING, {"shards": 2, "replicas": 0})
    assert all(not shard.is_replica for shard in engine.shards.values())
    assert len(engine.shards) == 2


def test_暂停不存在的副本(engine):
    with pytest.raises(Exception):
        engine.set_replica_paused(True, "shard-9.r9")


def _replace(settings, **kwargs):
    import dataclasses
    return dataclasses.replace(settings, **kwargs)
