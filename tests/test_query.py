from __future__ import annotations

import pytest

from venari.config import Settings
from venari.errors import BadRequest
from venari.models import Mapping
from venari.query import (
    Bool,
    EvalContext,
    Match,
    MatchPhrase,
    Term,
    count_clauses,
    evaluate,
    gather_df,
    idf,
    parse_search_request,
)
from venari.segment import build_segment

MAPPING = Mapping.parse({
    "fields": {
        "title": {"type": "text", "boost": 2.0},
        "body": {"type": "text"},
        "category": {"type": "keyword"},
        "views": {"type": "int"},
        "rating": {"type": "float"},
        "published_at": {"type": "date"},
    }
})
SETTINGS = Settings()


def parse(raw):
    return parse_search_request(raw, MAPPING, settings=SETTINGS)


# ------------------------------------------------------------------ 解析
def test_默认查询是match_all():
    request = parse({})
    assert type(request.query).__name__ == "MatchAll"
    assert request.size == 10 and request.from_ == 0


def test_解析match与操作符():
    request = parse({"query": {"match": {"title": {"query": "分布式 索引", "operator": "and"}}}})
    assert isinstance(request.query, Match)
    assert request.query.operator == "and"
    assert request.query.text == "分布式 索引"


def test_解析match_phrase_slop():
    request = parse({"query": {"match_phrase": {"body": {"query": "段式 存储", "slop": 2}}}})
    assert isinstance(request.query, MatchPhrase)
    assert request.query.slop == 2


def test_拒绝双关键字节点():
    with pytest.raises(BadRequest):
        parse({"query": {"match": {"title": "a"}, "term": {"category": "b"}}})


def test_拒绝未知查询关键字():
    with pytest.raises(BadRequest):
        parse({"query": {"wildcard": {"title": "a*"}}})


def test_拒绝未知字段():
    with pytest.raises(BadRequest):
        parse({"query": {"match": {"nope": "a"}}})


def test_match只能用于text字段():
    with pytest.raises(BadRequest):
        parse({"query": {"match": {"category": "storage"}}})


def test_term可用于keyword():
    request = parse({"query": {"term": {"category": "Storage"}}})
    assert isinstance(request.query, Term)


def test_terms数量上限():
    with pytest.raises(BadRequest):
        parse({"query": {"terms": {"category": [f"c{i}" for i in range(200)]}}})


def test_bool子句嵌套与计数():
    request = parse({"query": {"bool": {
        "must": [{"match": {"title": "索引"}}],
        "should": [{"term": {"category": "storage"}}, {"term": {"category": "query"}}],
        "must_not": [{"term": {"category": "stability"}}],
        "filter": [{"range": {"views": {"gte": 10}}}],
        "minimum_should_match": 1,
    }}})
    assert isinstance(request.query, Bool)
    assert count_clauses(request.query) == 5


def test_minimum_should_match百分比():
    request = parse({"query": {"bool": {
        "should": [{"term": {"category": "a"}}, {"term": {"category": "b"}},
                   {"term": {"category": "c"}}, {"term": {"category": "d"}}],
        "minimum_should_match": "50%",
    }}})
    assert request.query.minimum_should_match == 2


def test_minimum_should_match超出范围():
    with pytest.raises(BadRequest):
        parse({"query": {"bool": {"should": [{"term": {"category": "a"}}],
                                  "minimum_should_match": 3}}})


def test_空bool被拒绝():
    with pytest.raises(BadRequest):
        parse({"query": {"bool": {}}})


def test_子句总数上限():
    should = [{"term": {"category": f"c{i}"}} for i in range(300)]
    with pytest.raises(BadRequest):
        parse({"query": {"bool": {"should": should}}})


def test_嵌套过深被拒绝():
    node = {"term": {"category": "a"}}
    for _ in range(12):
        node = {"bool": {"must": [node]}}
    with pytest.raises(BadRequest):
        parse({"query": node})


# ------------------------------------------------------------------ 请求参数
def test_size与from边界():
    with pytest.raises(BadRequest):
        parse({"size": -1})
    with pytest.raises(BadRequest):
        parse({"size": 10_000})
    with pytest.raises(BadRequest):
        parse({"from": 9999, "size": 10})


def test_timeout被截断到上限():
    request = parse({"timeout_ms": 999_999})
    assert request.timeout_ms == SETTINGS.max_timeout_ms


def test_timeout非法():
    with pytest.raises(BadRequest):
        parse({"timeout_ms": 0})


def test_排序字段必须是docvalues():
    request = parse({"sort": [{"views": "desc"}, {"rating": "asc"}]})
    assert [s.field_name for s in request.sort] == ["views", "rating", "_score"]
    with pytest.raises(BadRequest):
        parse({"sort": [{"title": "asc"}]})


def test_排序方向校验():
    with pytest.raises(BadRequest):
        parse({"sort": [{"views": "up"}]})


def test_聚合字段校验():
    with pytest.raises(BadRequest):
        parse({"aggs": {"a": {"terms": {"field": "title"}}}})
    with pytest.raises(BadRequest):
        parse({"aggs": {"a": {"terms": {"field": "views"}}}})
    with pytest.raises(BadRequest):
        parse({"aggs": {"a": {"cardinality": {"field": "category"}}}})
    request = parse({"aggs": {"a": {"terms": {"field": "category", "size": 5}},
                              "b": {"stats": {"field": "views"}}}})
    assert [spec.kind for spec in request.aggs] == ["terms", "stats"]


def test_高亮字段必须是text():
    with pytest.raises(BadRequest):
        parse({"highlight": {"fields": ["category"]}})
    request = parse({"highlight": {"fields": ["title"], "fragment_size": 60}})
    assert request.highlight.fragment_size == 60


def test_高亮标签过长被拒绝():
    with pytest.raises(BadRequest):
        parse({"highlight": {"fields": ["title"], "pre_tag": "<" + "x" * 40 + ">"}})


def test_preference校验():
    assert parse({"preference": "replica"}).preference == "replica"
    with pytest.raises(BadRequest):
        parse({"preference": "random"})


def test_未知顶层参数被拒绝():
    with pytest.raises(BadRequest):
        parse({"query": {"match_all": {}}, "collapse": {}})


# ------------------------------------------------------------------ 求值
def _segment():
    docs = [
        {"id": "1", "v": 1, "f": {"title": "分布式索引设计", "body": "段式存储与合并",
                                  "category": "storage", "views": 10,
                                  "published_at": "2026-01-01T00:00:00"}},
        {"id": "2", "v": 1, "f": {"title": "索引合并策略", "body": "分层合并控制写放大",
                                  "category": "storage", "views": 5,
                                  "published_at": "2026-02-01T00:00:00"}},
        {"id": "3", "v": 1, "f": {"title": "副本复制", "body": "副本按日志追赶",
                                  "category": "replicated", "views": 1}},
    ]
    return build_segment(seg_id="s1", index_name="i", shard="shard-0", level=0,
                         docs=docs, mapping=MAPPING)


def test_bm25倾向于标题命中():
    seg = _segment()
    ctx = EvalContext(n_docs=seg.doc_count, df=gather_df({("title", "索引")}, [seg]), deadline=None)
    scores = evaluate(Match(field_name="title", text="索引"), seg, ctx)
    assert set(scores) == {0, 1}
    assert scores[0] > 0 and scores[1] > 0


def test_词项缺失时and返回空():
    seg = _segment()
    ctx = EvalContext(n_docs=3, df={}, deadline=None)
    assert evaluate(Match(field_name="title", text="索引 不存在的词", operator="and"), seg, ctx) == {}


def test_短语查询按位置相邻命中():
    seg = _segment()
    ctx = EvalContext(n_docs=3, df=gather_df({("title", "索引")}, [seg]), deadline=None)
    phrase = evaluate(MatchPhrase(field_name="title", text="索引合并"), seg, ctx)
    assert set(phrase) == {1}


def test_短语查询slop控制间隔():
    seg = _segment()
    ctx = EvalContext(n_docs=3, df={}, deadline=None)
    strict = evaluate(MatchPhrase(field_name="body", text="存储 合并", slop=0), seg, ctx)
    assert strict == {}
    loose = evaluate(MatchPhrase(field_name="body", text="存储 合并", slop=2), seg, ctx)
    assert set(loose) == {0}


def test_range在docvalues上过滤():
    seg = _segment()
    ctx = EvalContext(n_docs=3, df={}, deadline=None)
    from venari.query import Range
    hits = evaluate(Range(field_name="views", gte=5), seg, ctx)
    assert set(hits) == {0, 1}
    dates = evaluate(Range(field_name="published_at", gte="2026-01-15"), seg, ctx)
    assert set(dates) == {1}


def test_exists对缺失字段():
    from venari.query import Exists
    seg = _segment()
    ctx = EvalContext(n_docs=3, df={}, deadline=None)
    assert set(evaluate(Exists(field_name="published_at"), seg, ctx)) == {0, 1}


def test_term在keyword上精确匹配():
    seg = _segment()
    ctx = EvalContext(n_docs=3, df={}, deadline=None)
    assert set(evaluate(Term(field_name="category", value="STORAGE"), seg, ctx)) == {0, 1}


def test_idf随df下降():
    assert idf(100, 1) > idf(100, 50)


def test_ctx超时抛错():
    from venari.errors import QueryTimeout
    ctx = EvalContext(n_docs=10, df={}, deadline=0.0)
    with pytest.raises(QueryTimeout):
        for _ in range(16):
            ctx.check()
