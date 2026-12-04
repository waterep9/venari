"""段（segment）：不可变的倒排索引单元。

文件格式
--------
gzip 压缩的 JSON，字段如下::

    {
      "format": 1, "seg_id": "...", "index": "...", "shard": "...", "level": 0,
      "doc_count": 3,
      "fields": {"title": {"type": "text", "analyzer": "standard"}},
      "docs": [{"id": "p1", "v": 2, "f": {"title": "..."}}],
      "postings": {"title": {"分布式": [[0, 2, [0, 1]]]}},   # [doc_num, tf, positions]
      "docvalues": {"price": [1.5, null, 3.0]},
      "field_len": {"title": [4, 0, 7]}
    }

取舍：选可读的 JSON 而不是自定义二进制块格式，换来可离线排查、跨版本兼容、
无 mmap 依赖；压缩后体量约等于原始文本的 1/3。段解析结果常驻进程内 LRU 缓存，
因此查询热路径不重复解压。生产规模下应换成 block-compressed postings + skip list，
这里用"段级不可变 + 解析缓存"在同量级（万级文档）拿到了可接受的延迟。
"""

from __future__ import annotations

import gzip
import json
import os
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any, Iterable

from .models import Mapping
from .text import analyze

FORMAT_VERSION = 1
SEGMENT_SUFFIX = ".seg.gz"
_CACHE_LIMIT = 96


class Segment:
    """已构建或已加载的不可变段。"""

    __slots__ = (
        "seg_id", "index_name", "shard", "level", "doc_count", "docs",
        "postings", "docvalues", "field_len", "fields", "path",
        "_doc_id_to_num", "_avgdl",
    )

    def __init__(self, *, seg_id: str, index_name: str, shard: str, level: int,
                 docs: list[dict[str, Any]], postings: dict[str, dict[str, list]],
                 docvalues: dict[str, list], field_len: dict[str, list[int]],
                 fields: dict[str, dict[str, str]], path: Path | None = None) -> None:
        self.seg_id = seg_id
        self.index_name = index_name
        self.shard = shard
        self.level = level
        self.docs = docs
        self.doc_count = len(docs)
        self.postings = postings
        self.docvalues = docvalues
        self.field_len = field_len
        self.fields = fields
        self.path = path
        self._doc_id_to_num = {doc["id"]: num for num, doc in enumerate(docs)}
        self._avgdl: dict[str, float] = {}

    # ------------------------------------------------------------- 元信息
    def field_boost(self, fname: str) -> float:
        return float(self.fields.get(fname, {}).get("boost", 1.0))

    def doc_num(self, doc_id: str) -> int | None:
        return self._doc_id_to_num.get(doc_id)

    def avg_field_len(self, fname: str) -> float:
        cached = self._avgdl.get(fname)
        if cached is not None:
            return cached
        lengths = self.field_len.get(fname) or []
        avg = (sum(lengths) / len(lengths)) if lengths else 1.0
        if avg <= 0:
            avg = 1.0
        self._avgdl[fname] = avg
        return avg

    def term_df(self, fname: str, term: str) -> int:
        postings = self.postings.get(fname)
        if not postings:
            return 0
        found = postings.get(term)
        return len(found) if found else 0

    def iter_terms(self, fname: str, prefix: str = "", limit: int = 512) -> Iterable[str]:
        postings = self.postings.get(fname) or {}
        count = 0
        for term in postings:
            if term.startswith(prefix):
                yield term
                count += 1
                if count >= limit:
                    return

    def doc_value(self, fname: str, num: int) -> Any:
        values = self.docvalues.get(fname)
        if values is None or num >= len(values):
            return None
        return values[num]

    # ------------------------------------------------------------- 序列化
    def payload(self) -> dict[str, Any]:
        return {
            "format": FORMAT_VERSION,
            "seg_id": self.seg_id,
            "index": self.index_name,
            "shard": self.shard,
            "level": self.level,
            "doc_count": self.doc_count,
            "fields": self.fields,
            "docs": self.docs,
            "postings": self.postings,
            "docvalues": self.docvalues,
            "field_len": self.field_len,
        }

    def save(self, path: Path) -> int:
        path.parent.mkdir(parents=True, exist_ok=True)
        data = json.dumps(self.payload(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        tmp = path.with_suffix(path.suffix + ".tmp")
        with gzip.open(tmp, "wb", compresslevel=6) as handle:
            handle.write(data)
        os.replace(tmp, path)
        self.path = path
        return path.stat().st_size

    @classmethod
    def load(cls, path: Path) -> "Segment":
        with gzip.open(path, "rb") as handle:
            raw = json.loads(handle.read().decode("utf-8"))
        if raw.get("format") != FORMAT_VERSION:
            raise ValueError(f"不支持的段格式: {raw.get('format')}")
        return cls(
            seg_id=raw["seg_id"], index_name=raw["index"], shard=raw["shard"],
            level=raw.get("level", 0), docs=raw["docs"], postings=raw["postings"],
            docvalues=raw["docvalues"], field_len=raw["field_len"],
            fields=raw["fields"], path=path,
        )


# ----------------------------------------------------------------- 构建
def build_segment(*, seg_id: str, index_name: str, shard: str, level: int,
                  docs: list[dict[str, Any]], mapping: Mapping) -> Segment:
    """从内存文档列表构建倒排段。doc_num 即列表下标。"""
    fields_meta = mapping.segment_fields()
    postings: dict[str, dict[str, list]] = {}
    docvalues: dict[str, list] = {}
    field_len: dict[str, list[int]] = {}

    for fname, spec in mapping.fields.items():
        if spec.indexed:
            postings[fname] = {}
        if spec.has_docvalues:
            docvalues[fname] = []
        if spec.type == "text":
            field_len[fname] = []

    for num, doc in enumerate(docs):
        values = doc.get("f") or {}
        for fname, spec in mapping.fields.items():
            value = values.get(fname)
            if spec.type == "text":
                tokens = analyze(value or "", spec.analyzer)
                field_len[fname].append(len(tokens))
                if not tokens:
                    continue
                table = postings[fname]
                local: dict[str, list[int]] = {}
                for tok in tokens:
                    local.setdefault(tok.term, []).append(tok.position)
                for term, positions in local.items():
                    bucket = table.get(term)
                    if bucket is None:
                        table[term] = [[num, len(positions), positions]]
                    else:
                        bucket.append([num, len(positions), positions])
                continue

            # 非 text 字段统一维护 docvalues，且必须与 doc_num 对齐（缺值写 None）
            if spec.has_docvalues:
                docvalues[fname].append(value)

            if spec.type == "keyword" and value is not None:
                term = str(value).strip().lower()
                if term:
                    postings[fname].setdefault(term, []).append([num, 1, [0]])

    return Segment(
        seg_id=seg_id, index_name=index_name, shard=shard, level=level,
        docs=docs, postings=postings, docvalues=docvalues, field_len=field_len,
        fields=fields_meta,
    )


# ----------------------------------------------------------------- 合并
def merge_segments(segments: list[Segment], tombstones: dict[str, set[int]],
                   *, seg_id: str, index_name: str, shard: str, level: int) -> Segment:
    """合并多个段：丢弃墓碑文档，同一 doc_id 只保留版本最高的一份。"""
    chosen: dict[str, tuple[int, int, str, dict[str, Any]]] = {}
    order: list[str] = []
    for seg in segments:
        dead = tombstones.get(seg.seg_id, set())
        for num, doc in enumerate(seg.docs):
            if num in dead:
                continue
            doc_id = doc["id"]
            version = int(doc.get("v", 1))
            existing = chosen.get(doc_id)
            if existing is None:
                chosen[doc_id] = (version, num, seg.seg_id, doc)
                order.append(doc_id)
            elif version >= existing[0]:
                chosen[doc_id] = (version, num, seg.seg_id, doc)

    docs: list[dict[str, Any]] = []
    remap: dict[tuple[str, int], int] = {}
    for doc_id in order:
        _, num, seg_id, doc = chosen[doc_id]
        new_num = len(docs)
        docs.append(doc)
        # 只映射被选中的那一份；同 doc_id 的旧版本直接丢弃
        remap[(seg_id, num)] = new_num

    postings: dict[str, dict[str, list]] = {}
    docvalues: dict[str, list] = {}
    field_len: dict[str, list[int]] = {}
    for seg in segments:
        for fname in seg.postings:
            target = postings.setdefault(fname, {})
            for term, bucket in seg.postings[fname].items():
                for entry in bucket:
                    new_num = remap.get((seg.seg_id, entry[0]))
                    if new_num is None:
                        continue
                    target.setdefault(term, []).append([new_num, entry[1], entry[2]])
        for fname, values in seg.docvalues.items():
            target_values = docvalues.setdefault(fname, [None] * len(docs))
            for old_num, value in enumerate(values):
                new_num = remap.get((seg.seg_id, old_num))
                if new_num is not None:
                    target_values[new_num] = value
        for fname, lengths in seg.field_len.items():
            target_lengths = field_len.setdefault(fname, [0] * len(docs))
            for old_num, length in enumerate(lengths):
                new_num = remap.get((seg.seg_id, old_num))
                if new_num is not None:
                    target_lengths[new_num] = length

    # 排序，保证合并结果与输入顺序无关时可复现
    for table in postings.values():
        for bucket in table.values():
            bucket.sort(key=lambda item: item[0])

    return Segment(
        seg_id=seg_id, index_name=index_name, shard=shard, level=level, docs=docs,
        postings=postings, docvalues=docvalues, field_len=field_len,
        fields=segments[0].fields,
    )


# ----------------------------------------------------------------- 缓存
class SegmentCache:
    def __init__(self, limit: int = _CACHE_LIMIT) -> None:
        self._limit = limit
        self._lock = threading.Lock()
        self._items: "OrderedDict[str, tuple[float, int, Segment]]" = OrderedDict()
        self.hits = 0
        self.misses = 0

    def get(self, path: Path) -> Segment:
        key = str(path)
        stat = path.stat()
        with self._lock:
            found = self._items.get(key)
            if found and found[0] == stat.st_mtime and found[1] == stat.st_size:
                self._items.move_to_end(key)
                self.hits += 1
                return found[2]
        segment = Segment.load(path)
        with self._lock:
            self._items[key] = (stat.st_mtime, stat.st_size, segment)
            self._items.move_to_end(key)
            while len(self._items) > self._limit:
                self._items.popitem(last=False)
            self.misses += 1
        return segment

    def drop(self, path: Path) -> None:
        with self._lock:
            self._items.pop(str(path), None)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"segments": len(self._items), "hits": self.hits, "misses": self.misses}
