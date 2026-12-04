from __future__ import annotations

import pytest

from venari.errors import BadRequest
from venari.models import Mapping
from venari.text import analyze, highlight_fragments, normalize, terms_of

MAPPING_RAW = {
    "fields": {
        "title": {"type": "text", "boost": 2.0},
        "tag": {"type": "keyword"},
        "n": {"type": "int"},
        "score": {"type": "float"},
        "ok": {"type": "bool"},
        "at": {"type": "date"},
    }
}


# ------------------------------------------------------------------ 分析器
def test_cjk_bigram与位置连续():
    tokens = analyze("分布式索引")
    assert [t.term for t in tokens] == ["分布", "布式", "式索", "索引"]
    assert [t.position for t in tokens] == [0, 1, 2, 3]
    assert tokens[0].start == 0 and tokens[0].end == 2


def test_单字中文保留为单字token():
    assert terms_of("索") == ["索"]
    assert terms_of("分布 索") == ["分布", "索"]


def test_ascii分词小写化与停用词过滤():
    tokens = analyze("The Quick fox jumps into 3 stores")
    terms = [t.term for t in tokens]
    assert "the" not in terms
    assert "quick" in terms and "fox" in terms and "3" in terms
    # 停用词占用位置，保证短语相邻性不错位
    positions = {t.term: t.position for t in tokens}
    assert positions["fox"] - positions["quick"] == 1


def test_全角归一化():
    assert terms_of("ＡＢＣ") == terms_of("abc")
    assert normalize("ＡＢＣ") == "ABC"


def test_keyword分析器整串小写():
    tokens = analyze("  Hello World  ", "keyword")
    assert len(tokens) == 1
    assert tokens[0].term == "hello world"


def test_whitespace分析器():
    assert [t.term for t in analyze("A b\tC", "whitespace")] == ["a", "b", "c"]


def test_超长词截断():
    tokens = analyze("x" * 200)
    assert len(tokens[0].term) <= 48


# ------------------------------------------------------------------ 高亮
def test_高亮按偏移切片():
    text = "倒排索引的段式存储，段一旦写成就不可变。"
    fragments = highlight_fragments(text, {"索引"}, analyzer="standard")
    assert fragments
    assert "<em>索引</em>" in fragments[0]


def test_高亮支持前缀():
    text = "分布式系统里的分布式事务很难。"
    fragments = highlight_fragments(text, set(), ["分布"], analyzer="standard")
    assert fragments and "<em>分布</em>" in fragments[0]


def test_高亮未命中返回空():
    assert highlight_fragments("无关内容", {"索引"}) == []


def test_高亮不重叠():
    text = "索引索引索引"
    fragments = highlight_fragments(text, {"索引"})
    assert fragments[0].count("<em>") == fragments[0].count("</em>")


# ------------------------------------------------------------------ mapping
def test_mapping解析与默认字段():
    mapping = Mapping.parse(MAPPING_RAW)
    assert mapping.default_fields == ["title"]
    assert mapping.field("tag").analyzer == "keyword"
    assert mapping.boost_for("title") == 2.0


def test_mapping拒绝未知字段类型():
    with pytest.raises(BadRequest) as exc:
        Mapping.parse({"fields": {"a": {"type": "geo"}}})
    assert "type" in str(exc.value)


def test_mapping拒绝非法分析器():
    with pytest.raises(BadRequest):
        Mapping.parse({"fields": {"a": {"type": "text", "analyzer": "ik"}}})


def test_mapping拒绝非法默认字段():
    with pytest.raises(BadRequest):
        Mapping.parse({"fields": {"a": {"type": "text"}}, "default_fields": ["tag"]})


def test_mapping拒绝非法boost():
    with pytest.raises(BadRequest):
        Mapping.parse({"fields": {"a": {"type": "text", "boost": 0}}})


def test_文档校验拒绝未定义字段():
    mapping = Mapping.parse(MAPPING_RAW)
    with pytest.raises(BadRequest) as exc:
        mapping.normalize_doc({"title": "x", "unknown": 1})
    assert exc.value.details["unknown"] == ["unknown"]


def test_文档校验类型强转():
    mapping = Mapping.parse(MAPPING_RAW)
    doc = mapping.normalize_doc({
        "title": 123, "tag": "Storage", "n": "42", "score": 3,
        "ok": "true", "at": "2026-01-02T03:04:05Z",
    })
    assert doc["title"] == "123"
    assert doc["n"] == 42
    assert doc["score"] == 3.0
    assert doc["ok"] is True
    assert doc["at"] == "2026-01-02T03:04:05"


def test_文档校验日期多种格式():
    mapping = Mapping.parse(MAPPING_RAW)
    assert mapping.normalize_doc({"at": "2026-01-02"})["at"] == "2026-01-02T00:00:00"
    assert mapping.normalize_doc({"at": 1767225600})["at"].startswith("2026-01-01")
    with pytest.raises(BadRequest):
        mapping.normalize_doc({"at": "not-a-date"})


def test_文档校验整数不接受小数():
    mapping = Mapping.parse(MAPPING_RAW)
    with pytest.raises(BadRequest):
        mapping.normalize_doc({"n": 1.5})


def test_文档校验忽略None():
    mapping = Mapping.parse(MAPPING_RAW)
    assert mapping.normalize_doc({"title": None, "n": None}) == {}
