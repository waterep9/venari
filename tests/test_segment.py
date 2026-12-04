from __future__ import annotations

import pytest

from venari.models import Mapping
from venari.query import EvalContext, Match, evaluate
from venari.segment import Segment, SegmentCache, build_segment, merge_segments

MAPPING = Mapping.parse({
    "fields": {
        "title": {"type": "text", "boost": 2.0},
        "category": {"type": "keyword"},
        "views": {"type": "int"},
        "published_at": {"type": "date"},
    }
})


def _docs():
    return [
        {"id": "a", "v": 1, "f": {"title": "分布式索引", "category": "storage", "views": 10}},
        {"id": "b", "v": 1, "f": {"title": "索引合并", "category": "storage"}},
        {"id": "c", "v": 1, "f": {"title": "副本复制", "category": "replicated", "views": 3,
                                  "published_at": "2026-01-01T00:00:00"}},
    ]


def _build(seg_id="s1"):
    return build_segment(seg_id=seg_id, index_name="i", shard="shard-0", level=0,
                         docs=_docs(), mapping=MAPPING)


def test_构建段包含倒排与docvalues():
    seg = _build()
    assert seg.doc_count == 3
    assert seg.term_df("title", "索引") == 2
    assert seg.docvalues["views"] == [10, None, 3]
    assert seg.docvalues["published_at"] == [None, None, "2026-01-01T00:00:00"]
    assert seg.field_len["title"][0] == len(["分布", "布式", "式索", "索引"])


def test_平均字段长度():
    seg = _build()
    assert seg.avg_field_len("title") == pytest.approx(sum(seg.field_len["title"]) / 3)
    assert seg.avg_field_len("不存在") == 1.0


def test_iter_terms前缀匹配():
    seg = _build()
    assert set(seg.iter_terms("title", "索引")) == {"索引"}
    assert set(seg.iter_terms("title", "")) == {"分布", "布式", "式索", "索引", "引合", "合并",
                                                "副本", "本复", "复制"}


def test_doc_num查找():
    seg = _build()
    assert seg.doc_num("b") == 1
    assert seg.doc_num("missing") is None


def test_段序列化往返(tmp_path):
    seg = _build()
    path = tmp_path / "s1.seg.gz"
    size = seg.save(path)
    assert size > 0
    loaded = Segment.load(path)
    assert loaded.doc_count == seg.doc_count
    assert loaded.postings == seg.postings
    assert loaded.docvalues == seg.docvalues
    assert loaded.field_len == seg.field_len


def test_段缓存命中(tmp_path):
    seg = _build()
    path = tmp_path / "s1.seg.gz"
    seg.save(path)
    cache = SegmentCache(limit=2)
    first = cache.get(path)
    second = cache.get(path)
    assert first is second
    assert cache.hits == 1 and cache.misses == 1


def test_段缓存驱逐(tmp_path):
    cache = SegmentCache(limit=1)
    for idx in range(2):
        seg = _build(f"s{idx}")
        path = tmp_path / f"s{idx}.seg.gz"
        seg.save(path)
        cache.get(path)
    assert cache.stats()["segments"] == 1


def test_合并丢弃墓碑并保留最新版本():
    seg1 = build_segment(seg_id="s1", index_name="i", shard="shard-0", level=0, docs=[
        {"id": "a", "v": 1, "f": {"title": "分布式索引", "category": "storage", "views": 10}},
        {"id": "b", "v": 1, "f": {"title": "索引合并", "category": "storage", "views": 20}},
    ], mapping=MAPPING)
    seg2 = build_segment(seg_id="s2", index_name="i", shard="shard-0", level=0, docs=[
        {"id": "a", "v": 2, "f": {"title": "分布式索引 第二版", "category": "storage", "views": 11}},
        {"id": "c", "v": 1, "f": {"title": "副本复制", "category": "replicated", "views": 3}},
    ], mapping=MAPPING)
    merged = merge_segments([seg1, seg2], {"s1": {1}}, seg_id="m1", index_name="i",
                            shard="shard-0", level=1)
    ids = [doc["id"] for doc in merged.docs]
    assert ids == ["a", "c"]                       # b 被墓碑，a 只保留最新版本
    assert merged.docs[0]["v"] == 2
    assert merged.docvalues["views"] == [11, 3]
    assert merged.term_df("title", "索引") == 1
    assert merged.level == 1


def test_合并后检索结果与文档对齐():
    seg1 = build_segment(seg_id="s1", index_name="i", shard="shard-0", level=0, docs=[
        {"id": "a", "v": 1, "f": {"title": "索引设计", "category": "storage", "views": 1}},
    ], mapping=MAPPING)
    seg2 = build_segment(seg_id="s2", index_name="i", shard="shard-0", level=0, docs=[
        {"id": "b", "v": 1, "f": {"title": "索引合并", "category": "storage", "views": 2}},
    ], mapping=MAPPING)
    merged = merge_segments([seg1, seg2], {}, seg_id="m", index_name="i",
                            shard="shard-0", level=1)
    ctx = EvalContext(n_docs=merged.doc_count, df={("title", "索引"): 2}, deadline=None)
    hits = evaluate(Match(field_name="title", text="索引"), merged, ctx)
    assert sorted(merged.docs[num]["id"] for num in hits) == ["a", "b"]
    for num in hits:
        assert merged.docvalues["views"][num] in (1, 2)
        assert merged.docvalues["views"][num] == merged.docs[num]["f"]["views"]


def test_合并空段列表不允许():
    with pytest.raises(IndexError):
        merge_segments([], {}, seg_id="m", index_name="i", shard="shard-0", level=1)
