"""查询 DSL：解析、编译、逐段求值与聚合。

DSL 形状（与常见检索引擎保持相似，便于迁移）::

    {
      "query": {"bool": {"must": [{"match": {"title": "分布式 索引"}}],
                          "filter": [{"range": {"price": {"gte": 10}}}],
                          "should": [{"term": {"category": "search"}}],
                          "must_not": [{"term": {"status": "deleted"}}]}},
      "sort": [{"_score": "desc"}], "from": 0, "size": 10,
      "highlight": {"fields": ["title", "body"]},
      "aggs": {"by_cat": {"terms": {"field": "category", "size": 10}}}
    }

求值策略
--------
* 两阶段打分：先在选定分片的所有段上汇总 df / N，再用**全局**统计量算 IDF。
  否则同一词在不同段里 IDF 不同，跨段合并 top-k 会失真。
* 叶子节点返回 ``{doc_num: score}``，布尔组合做字典交并；实现直白，
  代价是中间结果整体物化。万级文档下这是可接受的，也便于 explain 与聚合复用。
* prefix 词项在段内展开，IDF 用段内 df 近似（已在文档中标注为已知偏差）。
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Any, Iterable

from .errors import BadRequest, QueryTimeout
from .models import Mapping, coerce_value
from .segment import Segment
from .text import analyze

K1 = 1.2
B = 0.75
PHRASE_BOOST = 1.5
MAX_DEPTH = 8
MAX_TOTAL_CLAUSES = 256
PREFIX_TERM_LIMIT = 512


# ------------------------------------------------------------------ 节点
@dataclass
class Node:
    boost: float = 1.0


@dataclass
class MatchAll(Node):
    pass


@dataclass
class Match(Node):
    field_name: str = ""
    text: str = ""
    operator: str = "or"


@dataclass
class MatchPhrase(Node):
    field_name: str = ""
    text: str = ""
    slop: int = 0


@dataclass
class Term(Node):
    field_name: str = ""
    value: str = ""


@dataclass
class Terms(Node):
    field_name: str = ""
    values: list[str] = field(default_factory=list)


@dataclass
class Prefix(Node):
    field_name: str = ""
    value: str = ""


@dataclass
class Range(Node):
    field_name: str = ""
    gte: Any = None
    gt: Any = None
    lte: Any = None
    lt: Any = None


@dataclass
class Exists(Node):
    field_name: str = ""


@dataclass
class Bool(Node):
    must: list[Node] = field(default_factory=list)
    should: list[Node] = field(default_factory=list)
    must_not: list[Node] = field(default_factory=list)
    filter: list[Node] = field(default_factory=list)
    minimum_should_match: int = 0


# ------------------------------------------------------------------ 解析
def _single(raw: dict[str, Any], allowed: Iterable[str]) -> tuple[str, Any]:
    keys = [k for k in raw if k in allowed]
    if len(keys) != 1:
        raise BadRequest("查询节点必须且只能包含一个关键字",
                         details={"got": sorted(raw), "allowed": sorted(allowed)})
    return keys[0], raw[keys[0]]


def _boost(raw: dict[str, Any], node: Node) -> Node:
    if "boost" in raw:
        try:
            value = float(raw["boost"])
        except (TypeError, ValueError):
            raise BadRequest("boost 必须是数字")
        if value <= 0 or value > 100:
            raise BadRequest("boost 需在 (0, 100] 区间")
        node.boost = value
    return node


def parse_node(raw: Any, mapping: Mapping, depth: int = 0) -> Node:
    if depth > MAX_DEPTH:
        raise BadRequest("查询嵌套过深", details={"max_depth": MAX_DEPTH})
    if raw is None:
        return MatchAll()
    if not isinstance(raw, dict) or not raw:
        raise BadRequest("query 必须是对象")

    kind, body = _single(raw, (
        "match_all", "match", "match_phrase", "term", "terms", "prefix",
        "range", "exists", "bool",
    ))

    if kind == "match_all":
        return _boost(body if isinstance(body, dict) else {}, MatchAll())

    if kind in ("match", "match_phrase"):
        if not isinstance(body, dict) or len(body) != 1:
            raise BadRequest(f"{kind} 需要形如 {{字段: 值}}")
        (fname, value), = body.items()
        spec = mapping.field(fname)
        if spec.type != "text":
            raise BadRequest(f"{kind} 只能用于 text 字段: {fname}")
        operator = "or"
        slop = 0
        if isinstance(value, dict):
            unknown = set(value) - {"query", "operator", "slop"}
            if unknown:
                raise BadRequest(f"{kind} 含未知参数", details={"unknown": sorted(unknown)})
            text_value = value.get("query")
            operator = value.get("operator", "or")
            slop = value.get("slop", 0)
            if not isinstance(slop, int) or not 0 <= slop <= 10:
                raise BadRequest("slop 需在 0-10")
        else:
            text_value = value
        if isinstance(text_value, (int, float)):
            text_value = str(text_value)
        if not isinstance(text_value, str):
            raise BadRequest(f"{kind} 的查询文本必须是字符串")
        if not text_value.strip():
            raise BadRequest(f"{kind} 的查询文本不能为空")
        if operator not in ("or", "and"):
            raise BadRequest("operator 只支持 or/and")
        if kind == "match":
            return Match(field_name=fname, text=text_value, operator=operator)
        return MatchPhrase(field_name=fname, text=text_value, slop=slop)

    if kind == "term" or kind == "prefix":
        if not isinstance(body, dict) or len(body) != 1:
            raise BadRequest(f"{kind} 需要形如 {{字段: 值}}")
        (fname, value), = body.items()
        spec = mapping.field(fname)
        if spec.type not in ("text", "keyword"):
            raise BadRequest(f"{kind} 只能用于 text/keyword 字段: {fname}")
        text = str(value).strip()
        if not text:
            raise BadRequest(f"{kind} 的值不能为空")
        if kind == "term":
            return Term(field_name=fname, value=text)
        return Prefix(field_name=fname, value=text)

    if kind == "terms":
        if not isinstance(body, dict) or len(body) != 1:
            raise BadRequest("terms 需要形如 {字段: [值, ...]}")
        (fname, values), = body.items()
        spec = mapping.field(fname)
        if spec.type not in ("text", "keyword"):
            raise BadRequest(f"terms 只能用于 text/keyword 字段: {fname}")
        if not isinstance(values, list) or not values:
            raise BadRequest("terms 的值必须是非空数组")
        if len(values) > 128:
            raise BadRequest("terms 值数量超过上限 128")
        return Terms(field_name=fname, values=[str(v) for v in values])

    if kind == "range":
        if not isinstance(body, dict) or len(body) != 1:
            raise BadRequest("range 需要形如 {字段: {gte: ...}}")
        (fname, bounds), = body.items()
        mapping.field(fname)
        if not isinstance(bounds, dict):
            raise BadRequest("range 的边界必须是对象")
        unknown = set(bounds) - {"gte", "gt", "lte", "lt"}
        if unknown:
            raise BadRequest("range 只支持 gte/gt/lte/lt", details={"unknown": sorted(unknown)})
        if not bounds:
            raise BadRequest("range 至少需要一个边界")
        spec = mapping.field(fname)
        coerced = {}
        for key in ("gte", "gt", "lte", "lt"):
            if key not in bounds:
                continue
            value = bounds[key]
            if spec.type == "keyword":
                coerced[key] = str(value)
            else:
                coerced[key] = coerce_value(fname, spec.type, value)
        return Range(field_name=fname, **coerced)

    if kind == "exists":
        if not isinstance(body, dict) or "field" not in body:
            raise BadRequest("exists 需要 {field: 字段名}")
        fname = body["field"]
        mapping.field(fname)
        return Exists(field_name=fname)

    # bool
    if not isinstance(body, dict):
        raise BadRequest("bool 需要对象")
    allowed = {"must", "should", "must_not", "filter", "minimum_should_match", "boost"}
    unknown = set(body) - allowed
    if unknown:
        raise BadRequest("bool 含未知参数", details={"unknown": sorted(unknown)})

    def clauses(key: str) -> list[Node]:
        value = body.get(key)
        if value is None:
            return []
        if isinstance(value, dict):
            value = [value]
        if not isinstance(value, list):
            raise BadRequest(f"bool.{key} 必须是数组")
        return [parse_node(item, mapping, depth + 1) for item in value]

    must = clauses("must")
    should = clauses("should")
    must_not = clauses("must_not")
    filters = clauses("filter")
    if not (must or should or must_not or filters):
        raise BadRequest("bool 至少需要一个子句")
    msm_raw = body.get("minimum_should_match", 0)
    msm = _parse_msm(msm_raw, len(should))
    node = Bool(must=must, should=should, must_not=must_not, filter=filters,
                minimum_should_match=msm)
    return _boost(body, node)


def _parse_msm(raw: Any, should_count: int) -> int:
    if raw is None:
        return 0
    if isinstance(raw, bool):
        raise BadRequest("minimum_should_match 需要整数或百分比")
    if isinstance(raw, int):
        if raw < 0 or raw > should_count:
            raise BadRequest("minimum_should_match 超出子句数量")
        return raw
    if isinstance(raw, str):
        text = raw.strip()
        try:
            if text.endswith("%"):
                pct = float(text[:-1])
                if pct < 0 or pct > 100:
                    raise BadRequest("minimum_should_match 百分比需在 0-100")
                return int(math.floor(should_count * pct / 100.0))
            return _parse_msm(int(text), should_count)
        except ValueError:
            raise BadRequest("minimum_should_match 格式非法")
    raise BadRequest("minimum_should_match 需要整数或百分比")


def count_clauses(node: Node) -> int:
    if isinstance(node, Bool):
        return sum(count_clauses(c)
                   for c in node.must + node.should + node.must_not + node.filter)
    return 1


# ------------------------------------------------------------------ 请求
@dataclass
class HighlightSpec:
    fields: list[str]
    pre_tag: str = "<em>"
    post_tag: str = "</em>"
    fragment_size: int = 120
    max_fragments: int = 2


@dataclass
class AggSpec:
    name: str
    kind: str            # terms | stats
    field_name: str
    size: int = 10
    order: str = "count"


@dataclass
class SortSpec:
    field_name: str      # "_score" 或字段名
    descending: bool = True


@dataclass
class SearchRequest:
    query: Node
    from_: int = 0
    size: int = 10
    sort: list[SortSpec] = field(default_factory=lambda: [SortSpec("_score", True)])
    aggs: list[AggSpec] = field(default_factory=list)
    highlight: HighlightSpec | None = None
    timeout_ms: int = 500
    explain: bool = False
    preference: str = "primary"


def parse_search_request(raw: Any, mapping: Mapping, *, settings: Any) -> SearchRequest:
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise BadRequest("请求体必须是对象")
    allowed = {"query", "from", "size", "sort", "aggs", "highlight", "timeout_ms",
               "explain", "preference"}
    unknown = set(raw) - allowed
    if unknown:
        raise BadRequest("请求含未知参数", details={"unknown": sorted(unknown)})

    query = parse_node(raw.get("query"), mapping)
    total_clauses = count_clauses(query)
    if total_clauses > MAX_TOTAL_CLAUSES:
        raise BadRequest("查询子句总数超过上限", details={"limit": MAX_TOTAL_CLAUSES})

    from_ = raw.get("from", 0)
    size = raw.get("size", 10)
    if not isinstance(from_, int) or from_ < 0:
        raise BadRequest("from 必须是非负整数")
    if not isinstance(size, int) or size < 0:
        raise BadRequest("size 必须是非负整数")
    if size > settings.max_page_size:
        raise BadRequest("size 超过上限", details={"limit": settings.max_page_size})
    if from_ + size > settings.max_result_window:
        raise BadRequest("分页窗口超过上限", details={"limit": settings.max_result_window})

    timeout_ms = raw.get("timeout_ms", settings.default_timeout_ms)
    if not isinstance(timeout_ms, int) or timeout_ms <= 0:
        raise BadRequest("timeout_ms 必须是正整数")
    if timeout_ms > settings.max_timeout_ms:
        timeout_ms = settings.max_timeout_ms

    sort_specs: list[SortSpec] = []
    raw_sort = raw.get("sort")
    if raw_sort is None:
        sort_specs = [SortSpec("_score", True)]
    else:
        items = raw_sort if isinstance(raw_sort, list) else [raw_sort]
        if len(items) > 4:
            raise BadRequest("排序字段最多 4 个")
        for item in items:
            if isinstance(item, str):
                fname, direction = item, "asc" if item != "_score" else "desc"
            elif isinstance(item, dict) and len(item) == 1:
                (fname, direction), = item.items()
            else:
                raise BadRequest("sort 元素必须是字符串或单键对象")
            if direction not in ("asc", "desc"):
                raise BadRequest("排序方向只能是 asc/desc")
            if fname != "_score":
                spec = mapping.field(fname)
                if not spec.has_docvalues:
                    raise BadRequest(f"字段不可排序（无 docvalues）: {fname}")
            sort_specs.append(SortSpec(fname, direction == "desc"))
        if not sort_specs:
            raise BadRequest("sort 不能为空")
    if not any(s.field_name == "_score" for s in sort_specs):
        sort_specs.append(SortSpec("_score", True))

    aggs: list[AggSpec] = []
    raw_aggs = raw.get("aggs")
    if raw_aggs is not None:
        if not isinstance(raw_aggs, dict) or not raw_aggs:
            raise BadRequest("aggs 必须是非空对象")
        if len(raw_aggs) > 16:
            raise BadRequest("聚合数量超过上限 16")
        for name, body in raw_aggs.items():
            if not isinstance(body, dict) or len(body) != 1:
                raise BadRequest(f"聚合 {name} 需要单键对象")
            kind, conf = next(iter(body.items()))
            if kind not in ("terms", "stats"):
                raise BadRequest(f"聚合类型不支持: {kind}", details={"allowed": ["terms", "stats"]})
            if not isinstance(conf, dict) or "field" not in conf:
                raise BadRequest(f"聚合 {name} 缺少 field")
            fname = conf["field"]
            spec = mapping.field(fname)
            if not spec.has_docvalues:
                raise BadRequest(f"聚合字段必须是 keyword/数值/日期: {fname}")
            if kind == "terms" and spec.type not in ("keyword",):
                raise BadRequest(f"terms 聚合只支持 keyword 字段: {fname}")
            size = conf.get("size", 10)
            if not isinstance(size, int) or size < 1 or size > 100:
                raise BadRequest("terms 聚合 size 需在 1-100")
            order = conf.get("order", "count")
            if order not in ("count", "key"):
                raise BadRequest("terms 聚合 order 只支持 count/key")
            aggs.append(AggSpec(name=name, kind=kind, field_name=fname, size=size, order=order))

    highlight = None
    raw_hl = raw.get("highlight")
    if raw_hl is not None:
        if not isinstance(raw_hl, dict):
            raise BadRequest("highlight 必须是对象")
        fields = raw_hl.get("fields")
        if not isinstance(fields, list) or not fields:
            raise BadRequest("highlight.fields 必须是非空数组")
        for fname in fields:
            spec = mapping.field(fname)
            if spec.type != "text":
                raise BadRequest(f"高亮只支持 text 字段: {fname}")
        pre = raw_hl.get("pre_tag", "<em>")
        post = raw_hl.get("post_tag", "</em>")
        if not isinstance(pre, str) or not isinstance(post, str):
            raise BadRequest("高亮标签必须是字符串")
        if len(pre) > 32 or len(post) > 32:
            raise BadRequest("高亮标签过长")
        fragment_size = raw_hl.get("fragment_size", 120)
        max_fragments = raw_hl.get("max_fragments", 2)
        if not isinstance(fragment_size, int) or not 20 <= fragment_size <= 1000:
            raise BadRequest("fragment_size 需在 20-1000")
        if not isinstance(max_fragments, int) or not 1 <= max_fragments <= 5:
            raise BadRequest("max_fragments 需在 1-5")
        highlight = HighlightSpec(fields=list(fields), pre_tag=pre, post_tag=post,
                                  fragment_size=fragment_size, max_fragments=max_fragments)

    preference = raw.get("preference", "primary")
    if preference not in ("primary", "replica"):
        raise BadRequest("preference 只支持 primary/replica")

    return SearchRequest(query=query, from_=from_, size=size, sort=sort_specs, aggs=aggs,
                         highlight=highlight, timeout_ms=timeout_ms,
                         explain=bool(raw.get("explain", False)), preference=preference)


# ------------------------------------------------------------------ 上下文
class EvalContext:
    def __init__(self, *, n_docs: int, df: dict[tuple[str, str], int],
                 deadline: float | None) -> None:
        self.n_docs = max(n_docs, 1)
        self.df = df
        self.deadline = deadline
        self._ticks = 0

    def check(self) -> None:
        self._ticks += 1
        if self._ticks % 8 == 0 and self.deadline is not None:
            if time.monotonic() > self.deadline:
                raise QueryTimeout("查询超出时间预算")


def idf(n_docs: int, df: int) -> float:
    df = max(df, 0)
    return math.log(1.0 + (n_docs - df + 0.5) / (df + 0.5))


# ------------------------------------------------------------------ 统计
def collect_terms(node: Node, mapping: Mapping) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    if isinstance(node, Match):
        for tok in analyze(node.text, mapping.analyzer_for(node.field_name)):
            out.add((node.field_name, tok.term))
    elif isinstance(node, MatchPhrase):
        for tok in analyze(node.text, mapping.analyzer_for(node.field_name)):
            out.add((node.field_name, tok.term))
    elif isinstance(node, Term):
        out.add((node.field_name, node.value.strip().lower()))
    elif isinstance(node, Terms):
        for value in node.values:
            out.add((node.field_name, value.strip().lower()))
    elif isinstance(node, Bool):
        for child in node.must + node.should + node.must_not + node.filter:
            out |= collect_terms(child, mapping)
    return out


def gather_df(terms: set[tuple[str, str]], segments: list[Segment]) -> dict[tuple[str, str], int]:
    out: dict[tuple[str, str], int] = {}
    for key in terms:
        fname, term = key
        total = 0
        for seg in segments:
            total += seg.term_df(fname, term)
        out[key] = total
    return out


# ------------------------------------------------------------------ 求值
def _constant(docs: Iterable[int], score: float) -> dict[int, float]:
    return {num: score for num in docs}


def _postings_for(seg: Segment, fname: str, term: str):
    table = seg.postings.get(fname)
    if not table:
        return None
    return table.get(term)


def _score_postings(seg: Segment, fname: str, term: str, ctx: EvalContext,
                    boost: float) -> dict[int, float]:
    """对单个词项的所有 posting 打分。

    热路径：BM25 公式内联，把与文档无关的因子（idf、boost、K1 常数、B/avgdl）
    提到循环外，省掉逐文档的函数调用与除法。
    """
    postings = _postings_for(seg, fname, term)
    if not postings:
        return {}
    df = ctx.df.get((fname, term), len(postings))
    weight = boost * idf(ctx.n_docs, df) * (K1 + 1.0)
    avgdl = seg.avg_field_len(fname) or 1.0
    b_over_avg = B / avgdl
    k1_rest = K1 * (1.0 - B)
    lengths = seg.field_len.get(fname) or []
    count = len(lengths)
    out: dict[int, float] = {}
    for entry in postings:
        num = entry[0]
        tf = entry[1]
        dl = lengths[num] if num < count else 0
        out[num] = weight * tf / (tf + k1_rest + K1 * b_over_avg * dl)
    return out


def evaluate(node: Node, seg: Segment, ctx: EvalContext) -> dict[int, float]:
    if isinstance(node, MatchAll):
        return _constant(range(seg.doc_count), node.boost if node.boost != 1.0 else 0.0)

    if isinstance(node, Match):
        terms: list[str] = []
        seen: set[str] = set()
        for tok in analyze(node.text, seg.fields.get(node.field_name, {}).get("analyzer", "standard")):
            if tok.term not in seen:
                seen.add(tok.term)
                terms.append(tok.term)
        if not terms:
            return {}
        boost = node.boost * seg.field_boost(node.field_name)
        if node.operator == "and":
            merged: dict[int, float] | None = None
            for term in terms:
                partial = _score_postings(seg, node.field_name, term, ctx, boost)
                if not partial:
                    return {}
                if merged is None:
                    merged = partial
                else:
                    merged = {num: merged[num] + partial[num]
                              for num in merged.keys() & partial.keys()}
            return merged or {}
        out: dict[int, float] = {}
        for term in terms:
            for num, score in _score_postings(seg, node.field_name, term, ctx, boost).items():
                out[num] = out.get(num, 0.0) + score
        return out

    if isinstance(node, MatchPhrase):
        analyzer = seg.fields.get(node.field_name, {}).get("analyzer", "standard")
        terms: list[str] = []
        for tok in analyze(node.text, analyzer):
            if not terms or terms[-1] != tok.term:
                terms.append(tok.term)
        if not terms:
            return {}
        phrase_boost = node.boost * PHRASE_BOOST * seg.field_boost(node.field_name)
        if len(terms) == 1:
            return _score_postings(seg, node.field_name, terms[0], ctx, phrase_boost)
        tables = []
        for term in terms:
            postings = _postings_for(seg, node.field_name, term)
            if not postings:
                return {}
            tables.append({entry[0]: entry[2] for entry in postings})
        candidates = set(tables[0])
        for table in tables[1:]:
            candidates &= set(table)
        if not candidates:
            return {}
        out: dict[int, float] = {}
        for num in candidates:
            cursor = tables[0][num][0]
            ok = True
            for table in tables[1:]:
                positions = table[num]
                nxt = None
                for pos in positions:
                    if pos > cursor and pos - cursor - 1 <= node.slop:
                        nxt = pos
                        break
                if nxt is None:
                    ok = False
                    break
                cursor = nxt
            if ok:
                out[num] = 0.0
        if not out:
            return {}
        for term in terms:
            for num, score in _score_postings(seg, node.field_name, term, ctx,
                                              phrase_boost).items():
                if num in out:
                    out[num] += score
        return out

    if isinstance(node, Term):
        fname = node.field_name
        if seg.fields.get(fname, {}).get("type") == "keyword":
            values = seg.docvalues.get(fname) or []
            wanted = node.value.strip().lower()
            return {num: node.boost for num, value in enumerate(values)
                    if value is not None and str(value).strip().lower() == wanted}
        postings = _postings_for(seg, fname, node.value.strip().lower())
        if not postings:
            return {}
        return _constant((entry[0] for entry in postings), node.boost)

    if isinstance(node, Terms):
        fname = node.field_name
        wanted = {value.strip().lower() for value in node.values}
        if seg.fields.get(fname, {}).get("type") == "keyword":
            values = seg.docvalues.get(fname) or []
            return {num: node.boost for num, value in enumerate(values)
                    if value is not None and str(value).strip().lower() in wanted}
        out: dict[int, float] = {}
        for term in wanted:
            postings = _postings_for(seg, fname, term)
            if postings:
                for entry in postings:
                    out[entry[0]] = node.boost
        return out

    if isinstance(node, Prefix):
        fname = node.field_name
        value = node.value.strip().lower()
        out: dict[int, float] = {}
        prefix_boost = node.boost * seg.field_boost(fname)
        for term in seg.iter_terms(fname, value, PREFIX_TERM_LIMIT):
            for num, score in _score_postings(seg, fname, term, ctx, prefix_boost).items():
                existing = out.get(num)
                if existing is None or score > existing:
                    out[num] = score
        return out

    if isinstance(node, Range):
        values = seg.docvalues.get(node.field_name) or []
        gte, gt, lte, lt = node.gte, node.gt, node.lte, node.lt
        out: dict[int, float] = {}
        for num, value in enumerate(values):
            if value is None:
                continue
            if gte is not None and not value >= gte:
                continue
            if gt is not None and not value > gt:
                continue
            if lte is not None and not value <= lte:
                continue
            if lt is not None and not value < lt:
                continue
            out[num] = node.boost
        return out

    if isinstance(node, Exists):
        fname = node.field_name
        if fname in seg.docvalues:
            values = seg.docvalues[fname] or []
            return _constant((num for num, value in enumerate(values) if value is not None),
                             node.boost)
        lengths = seg.field_len.get(fname) or []
        return _constant((num for num, length in enumerate(lengths) if length > 0), node.boost)

    if isinstance(node, Bool):
        return _eval_bool(node, seg, ctx)

    raise BadRequest(f"未支持的查询节点: {type(node).__name__}")


def _eval_bool(node: Bool, seg: Segment, ctx: EvalContext) -> dict[int, float]:
    ctx.check()
    base: dict[int, float] | None = None
    required = bool(node.must or node.filter)
    if required:
        for clause in node.must:
            partial = evaluate(clause, seg, ctx)
            if base is None:
                base = dict(partial)
            else:
                base = {num: base[num] + partial[num] for num in base.keys() & partial.keys()}
            if not base:
                return {}
        for clause in node.filter:
            partial = evaluate(clause, seg, ctx)
            if base is None:
                base = dict(partial)
            else:
                base = {num: base[num] for num in base.keys() & partial.keys()}
            if not base:
                return {}
    elif node.should:
        base = {}
        counts: dict[int, int] = {}
        for clause in node.should:
            partial = evaluate(clause, seg, ctx)
            for num, score in partial.items():
                base[num] = base.get(num, 0.0) + score
                counts[num] = counts.get(num, 0) + 1
        msm = node.minimum_should_match or 1
        if msm > 1:
            base = {num: score for num, score in base.items() if counts.get(num, 0) >= msm}
    else:
        base = _constant(range(seg.doc_count), 0.0)

    if required and node.should:
        for clause in node.should:
            partial = evaluate(clause, seg, ctx)
            for num in base.keys() & partial.keys():
                base[num] += partial[num]

    for clause in node.must_not:
        excluded = evaluate(clause, seg, ctx)
        if excluded:
            base = {num: score for num, score in base.items() if num not in excluded}
        if not base:
            return {}

    if node.boost != 1.0:
        base = {num: score * node.boost for num, score in base.items()}
    return base


# ------------------------------------------------------------------ 高亮词
def highlight_terms(node: Node, mapping: Mapping) -> dict[str, tuple[set[str], list[str]]]:
    out: dict[str, tuple[set[str], list[str]]] = {}

    def add_terms(fname: str, terms: Iterable[str]) -> None:
        bucket = out.setdefault(fname, (set(), []))
        bucket[0].update(terms)

    def add_prefix(fname: str, prefix: str) -> None:
        bucket = out.setdefault(fname, (set(), []))
        bucket[1].append(prefix)

    if isinstance(node, Match):
        add_terms(node.field_name, (t.term for t in analyze(
            node.text, mapping.analyzer_for(node.field_name))))
    elif isinstance(node, MatchPhrase):
        add_terms(node.field_name, (t.term for t in analyze(
            node.text, mapping.analyzer_for(node.field_name))))
    elif isinstance(node, Term):
        add_terms(node.field_name, [node.value.strip().lower()])
    elif isinstance(node, Terms):
        add_terms(node.field_name, [v.strip().lower() for v in node.values])
    elif isinstance(node, Prefix):
        add_prefix(node.field_name, node.value.strip().lower())
    elif isinstance(node, Bool):
        for child in node.must + node.should + node.filter:
            for fname, (terms, prefixes) in highlight_terms(child, mapping).items():
                add_terms(fname, terms)
                for prefix in prefixes:
                    add_prefix(fname, prefix)
    return out


# ------------------------------------------------------------------ 聚合
class AggState:
    def merge(self, other: "AggState") -> None:  # pragma: no cover - 抽象
        raise NotImplementedError

    def result(self) -> dict[str, Any]:  # pragma: no cover - 抽象
        raise NotImplementedError


class TermsState(AggState):
    def __init__(self, spec: AggSpec) -> None:
        self.spec = spec
        self.counts: dict[str, int] = {}

    def add(self, value: Any) -> None:
        key = str(value)
        self.counts[key] = self.counts.get(key, 0) + 1

    def merge(self, other: "AggState") -> None:
        assert isinstance(other, TermsState)
        for key, count in other.counts.items():
            self.counts[key] = self.counts.get(key, 0) + count

    def result(self) -> dict[str, Any]:
        if self.spec.order == "key":
            ordered = sorted(self.counts.items(), key=lambda kv: kv[0])
        else:
            ordered = sorted(self.counts.items(), key=lambda kv: (-kv[1], kv[0]))
        buckets = [{"key": key, "count": count} for key, count in ordered[: self.spec.size]]
        return {"buckets": buckets,
                "other": max(0, len(self.counts) - len(buckets))}


class StatsState(AggState):
    def __init__(self, spec: AggSpec) -> None:
        self.spec = spec
        self.count = 0
        self.total = 0.0
        self.min: float | None = None
        self.max: float | None = None

    def add(self, value: Any) -> None:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return
        self.count += 1
        self.total += number
        if self.min is None or number < self.min:
            self.min = number
        if self.max is None or number > self.max:
            self.max = number

    def merge(self, other: "AggState") -> None:
        assert isinstance(other, StatsState)
        self.count += other.count
        self.total += other.total
        if other.min is not None and (self.min is None or other.min < self.min):
            self.min = other.min
        if other.max is not None and (self.max is None or other.max > self.max):
            self.max = other.max

    def result(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "min": self.min,
            "max": self.max,
            "avg": round(self.total / self.count, 6) if self.count else None,
            "sum": round(self.total, 6),
        }


def make_agg_state(spec: AggSpec) -> AggState:
    return TermsState(spec) if spec.kind == "terms" else StatsState(spec)


def accumulate_aggs(states: list[AggState], seg: Segment, docs: Iterable[int]) -> None:
    for state in states:
        values = seg.docvalues.get(state.spec.field_name)  # type: ignore[attr-defined]
        if values is None:
            continue
        for num in docs:
            if num < len(values):
                value = values[num]
                if value is not None:
                    state.add(value)  # type: ignore[attr-defined]


# ------------------------------------------------------------------ 打分解释
def explain_doc(node: Node, seg: Segment, doc_num: int, ctx: EvalContext,
                mapping: Mapping, path: str = "query") -> dict[str, Any]:
    """给出某文档在查询树上的逐叶子打分明细（用于调试相关性）。"""
    details: list[dict[str, Any]] = []

    def walk(n: Node, p: str) -> None:
        if isinstance(n, Bool):
            for idx, child in enumerate(n.must):
                walk(child, f"{p}.must[{idx}]")
            for idx, child in enumerate(n.should):
                walk(child, f"{p}.should[{idx}]")
            for idx, child in enumerate(n.filter):
                walk(child, f"{p}.filter[{idx}]")
            for idx, child in enumerate(n.must_not):
                walk(child, f"{p}.must_not[{idx}]")
            return
        if isinstance(n, (Match, MatchPhrase)):
            analyzer = seg.fields.get(n.field_name, {}).get("analyzer", "standard")
            seen: list[str] = []
            for tok in analyze(n.text, analyzer):
                if tok.term not in seen:
                    seen.append(tok.term)
            for term in seen:
                postings = _postings_for(seg, n.field_name, term) or []
                tf = next((entry[1] for entry in postings if entry[0] == doc_num), 0)
                df = ctx.df.get((n.field_name, term), len(postings))
                score = _score_postings(seg, n.field_name, term, ctx,
                                        n.boost * seg.field_boost(n.field_name)).get(doc_num, 0.0)
                details.append({
                    "clause": p,
                    "type": "match_phrase" if n.__class__ is MatchPhrase else "match",
                    "field": n.field_name,
                    "term": term,
                    "tf": tf,
                    "df": df,
                    "idf": round(idf(ctx.n_docs, df), 6),
                    "score": round(score, 6),
                })
            return
        score = evaluate(n, seg, ctx).get(doc_num, 0.0)
        details.append({
            "clause": p,
            "type": n.__class__.__name__.lower(),
            "field": getattr(n, "field_name", None),
            "score": round(score, 6),
        })

    walk(node, path)
    total = evaluate(node, seg, ctx).get(doc_num, 0.0)
    return {"score": round(total, 6), "details": details}
