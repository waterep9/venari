from __future__ import annotations

from venari.errors import QueryTimeout
from venari.query import EvalContext, parse_search_request

from .conftest import CORPUS


def search(engine, settings, body):
    return engine.search(parse_search_request(body, engine.mapping, settings=settings))


def fresh(runtime, name="rank", mapping=None):
    return runtime.create_index(name, mapping or {
        "fields": {
            "title": {"type": "text", "boost": 3.0},
            "body": {"type": "text"},
            "cat": {"type": "keyword"},
            "n": {"type": "int"},
        }
    }, {"shards": 1, "replicas": 0})


# ------------------------------------------------------------------ 相关性
def test_match命中中文二元词(engine, settings):
    result = search(engine, settings, {"query": {"match": {"title": "索引"}}})
    assert result["total"] == 1
    assert result["hits"][0]["_id"] == "p1"


def test_字段权重影响排序(runtime, settings):
    eng = fresh(runtime)
    eng.index_document("t", {"title": "索引系统", "body": "无关内容", "cat": "x"})
    eng.index_document("b", {"title": "无关内容", "body": "索引系统", "cat": "x"})
    eng.refresh()
    result = search(eng, settings, {"query": {"bool": {"should": [
        {"match": {"title": "索引"}}, {"match": {"body": "索引"}}]}}})
    assert [hit["_id"] for hit in result["hits"]] == ["t", "b"]


def test_全局idf让稀有词得分更高(runtime, settings):
    eng = fresh(runtime)
    for i in range(1):
        eng.index_document(f"rare{i}", {"title": "稀疏词 甲", "cat": "x"})
    for i in range(4):
        eng.index_document(f"common{i}", {"title": "常见词 乙", "cat": "x"})
    eng.refresh()
    result = search(eng, settings, {"query": {"bool": {"should": [
        {"match": {"title": "稀疏词"}}, {"match": {"title": "常见词"}}]}}})
    assert result["hits"][0]["_id"].startswith("rare")
    rare = next(h for h in result["hits"] if h["_id"].startswith("rare"))
    common = next(h for h in result["hits"] if h["_id"].startswith("common"))
    assert rare["_score"] > common["_score"]


def test_and操作符要求全部命中(engine, settings):
    both = search(engine, settings, {"query": {"match": {
        "body": {"query": "分片 副本", "operator": "and"}}}})
    assert {hit["_id"] for hit in both["hits"]} == {"p4"}
    either = search(engine, settings, {"query": {"match": {
        "body": {"query": "分片 副本", "operator": "or"}}}})
    assert len(either["hits"]) > 1


def test_短语查询(engine, settings):
    result = search(engine, settings, {"query": {"match_phrase": {"title": "索引的段式"}}})
    assert result["hits"][0]["_id"] == "p1"
    miss = search(engine, settings, {"query": {"match_phrase": {"title": "段式索引"}}})
    assert miss["total"] == 0


# ------------------------------------------------------------------ 过滤与布尔
def test_filter不影响得分(engine, settings):
    body = {"query": {"bool": {"must": [{"match": {"body": "分片"}}],
                               "filter": [{"range": {"views": {"gte": 0}}}]}}}
    filtered = search(engine, settings, body)
    plain = search(engine, settings, {"query": {"match": {"body": "分片"}}})
    assert filtered["total"] == plain["total"]
    assert [h["_score"] for h in filtered["hits"]] == [h["_score"] for h in plain["hits"]]


def test_must_not排除(engine, settings):
    result = search(engine, settings, {"query": {"bool": {
        "must": [{"term": {"category": "stability"}}],
        "must_not": [{"term": {"category": "stability"}}]}}})
    assert result["total"] == 0


def test_minimum_should_match(engine, settings):
    body = {"query": {"bool": {"should": [
        {"term": {"category": "storage"}}, {"term": {"category": "query"}}],
        "minimum_should_match": 1}}}
    assert search(engine, settings, body)["total"] == 3
    body["query"]["bool"]["minimum_should_match"] = 2
    assert search(engine, settings, body)["total"] == 0


def test_term区分大小写不敏感(engine, settings):
    upper = search(engine, settings, {"query": {"term": {"category": "STORAGE"}}})
    lower = search(engine, settings, {"query": {"term": {"category": "storage"}}})
    assert upper["total"] == lower["total"] == 2


def test_前缀查询(engine, settings):
    result = search(engine, settings, {"query": {"prefix": {"category": "stor"}}})
    assert {hit["_id"] for hit in result["hits"]} == {"p1", "p7"}


def test_数值与日期范围(engine, settings):
    ints = search(engine, settings, {"query": {"range": {"views": {"gte": 200}}}})
    assert {hit["_id"] for hit in ints["hits"]} == {"p1", "p3", "p4", "p7"}
    dates = search(engine, settings, {"query": {"range": {
        "published_at": {"gte": "2026-06-01", "lt": "2026-09-01"}}}})
    assert {hit["_id"] for hit in dates["hits"]} == {"p6", "p7", "p8"}


def test_exists过滤缺失字段(runtime, settings):
    eng = fresh(runtime)
    eng.index_document("a", {"title": "有值", "cat": "x", "n": 1})
    eng.index_document("b", {"title": "无值", "cat": "x"})
    eng.refresh()
    result = search(eng, settings, {"query": {"exists": {"field": "n"}}})
    assert [hit["_id"] for hit in result["hits"]] == ["a"]


def test_match_all与分页(engine, settings):
    page = search(engine, settings, {"query": {"match_all": {}}, "from": 2, "size": 3})
    assert page["total"] == len(CORPUS)
    assert [hit["_id"] for hit in page["hits"]] == ["p3", "p4", "p5"]
    assert page["_shards"]["successful"] == 2


# ------------------------------------------------------------------ 排序
def test_按字段排序缺失值靠后(runtime, settings):
    eng = fresh(runtime)
    eng.index_document("a", {"title": "甲", "cat": "x", "n": 5})
    eng.index_document("b", {"title": "乙", "cat": "x"})
    eng.index_document("c", {"title": "丙", "cat": "x", "n": 9})
    eng.refresh()
    desc = search(eng, settings, {"query": {"match_all": {}}, "sort": [{"n": "desc"}]})
    assert [hit["_id"] for hit in desc["hits"]] == ["c", "a", "b"]
    asc = search(eng, settings, {"query": {"match_all": {}}, "sort": [{"n": "asc"}]})
    assert [hit["_id"] for hit in asc["hits"]] == ["a", "c", "b"]


def test_排序字段在分片间归并(engine, settings):
    result = search(engine, settings, {"query": {"match_all": {}},
                                       "sort": [{"views": "desc"}], "size": 20})
    views = [hit["fields"].get("views", 0) for hit in result["hits"]]
    assert views == sorted(views, reverse=True)


# ------------------------------------------------------------------ 聚合
def test_terms聚合并跨分片合并(engine, settings):
    result = search(engine, settings, {"query": {"match_all": {}},
                                       "aggs": {"cat": {"terms": {"field": "category", "size": 10}}}})
    buckets = {b["key"]: b["count"] for b in result["aggs"]["cat"]["buckets"]}
    assert buckets["storage"] == 2
    assert buckets["stability"] == 2
    assert sum(buckets.values()) == len(CORPUS)


def test_聚合只统计命中集合(engine, settings):
    result = search(engine, settings, {
        "query": {"range": {"views": {"gte": 200}}},
        "aggs": {"cat": {"terms": {"field": "category"}}, "v": {"stats": {"field": "views"}}}})
    buckets = {b["key"]: b["count"] for b in result["aggs"]["cat"]["buckets"]}
    assert buckets == {"storage": 2, "analysis": 1, "distributed": 1}
    stats = result["aggs"]["v"]
    assert stats["count"] == 4
    assert stats["min"] == 220 and stats["max"] == 410


def test_聚合排序与截断(engine, settings):
    result = search(engine, settings, {"query": {"match_all": {}},
                                       "aggs": {"cat": {"terms": {"field": "category", "size": 2}}}})
    agg = result["aggs"]["cat"]
    assert len(agg["buckets"]) == 2
    assert agg["other"] == len({doc[1]["category"] for doc in CORPUS}) - 2
    keys = [b["key"] for b in agg["buckets"]]
    assert keys == sorted(keys, key=lambda k: (-{b["key"]: b["count"] for b in agg["buckets"]}[k], k))


# ------------------------------------------------------------------ 高亮与解释
def test_高亮返回片段(engine, settings):
    result = search(engine, settings, {"query": {"match": {"title": "索引"}},
                                       "highlight": {"fields": ["title", "body"]}})
    highlight = result["hits"][0]["highlight"]
    assert "<em>索引</em>" in highlight["title"][0]
    assert "body" not in highlight


def test_自定义高亮标签(engine, settings):
    result = search(engine, settings, {"query": {"match": {"title": "索引"}},
                                       "highlight": {"fields": ["title"], "pre_tag": "[",
                                                     "post_tag": "]"}})
    assert "[索引]" in result["hits"][0]["highlight"]["title"][0]


def test_explain给出逐词打分(engine, settings):
    result = search(engine, settings, {"query": {"match": {"title": "索引"}}, "explain": True})
    explanation = result["hits"][0]["_explanation"]
    assert explanation["score"] > 0
    terms = [item["term"] for item in explanation["details"]]
    assert "索引" in terms
    assert all("idf" in item for item in explanation["details"])


def test_explain端点(engine, settings):
    request = parse_search_request({"query": {"match": {"title": "索引"}}}, engine.mapping,
                                   settings=settings)
    payload = engine.explain("p1", request)
    assert payload["_id"] == "p1"
    assert payload["details"]


# ------------------------------------------------------------------ 超时与降级
def test_查询超时返回部分结果(engine, settings, monkeypatch):
    def boom(self):
        raise QueryTimeout("超时")

    monkeypatch.setattr(EvalContext, "check", boom)
    result = search(engine, settings, {"query": {"bool": {"must": [
        {"match": {"body": "分片"}}]}}, "timeout_ms": 50})
    assert result["timed_out"] is True
    assert result["total"] == 0
    assert len(result["_shards"]["failed"]) == 2
    assert result["_shards"]["successful"] == 0


def test_查询耗尽预算后不再扫描(engine, settings):
    body = {"query": {"match_all": {}}, "size": 1, "timeout_ms": 1}
    result = search(engine, settings, body)
    assert result["took_ms"] >= 0
    assert result["total"] == len(CORPUS)
