"""索引结构（mapping）与文档校验、字段值规整。"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Any

from .errors import BadRequest
from .text import ANALYZERS

FIELD_TYPES = ("text", "keyword", "int", "float", "bool", "date")
MAX_FIELDS = 64
MAX_FIELD_CHARS = 200_000
MAX_DOC_BYTES = 2 * 1024 * 1024


@dataclass(frozen=True)
class FieldSpec:
    name: str
    type: str
    analyzer: str = "standard"
    boost: float = 1.0

    @property
    def indexed(self) -> bool:
        return self.type in ("text", "keyword")

    @property
    def has_docvalues(self) -> bool:
        return self.type != "text"


@dataclass
class Mapping:
    fields: dict[str, FieldSpec] = field(default_factory=dict)
    default_fields: list[str] = field(default_factory=list)
    strict: bool = True

    # ---------------------------------------------------------------- 解析
    @classmethod
    def parse(cls, raw: Any) -> "Mapping":
        if not isinstance(raw, dict):
            raise BadRequest("mapping 必须是对象")
        raw_fields = raw.get("fields")
        if not isinstance(raw_fields, dict) or not raw_fields:
            raise BadRequest("mapping.fields 不能为空")
        if len(raw_fields) > MAX_FIELDS:
            raise BadRequest(f"字段数超过上限 {MAX_FIELDS}")
        parsed: dict[str, FieldSpec] = {}
        for name, spec in raw_fields.items():
            if not isinstance(name, str) or not name:
                raise BadRequest("字段名必须是非空字符串")
            if not isinstance(spec, dict) or "type" not in spec:
                raise BadRequest(f"字段 {name} 缺少 type")
            ftype = spec["type"]
            if ftype not in FIELD_TYPES:
                raise BadRequest(f"字段 {name} 的 type 非法: {ftype}",
                                 details={"allowed": list(FIELD_TYPES)})
            analyzer = spec.get("analyzer", "standard")
            if ftype == "text":
                if analyzer not in ANALYZERS:
                    raise BadRequest(f"字段 {name} 的 analyzer 非法: {analyzer}",
                                     details={"allowed": list(ANALYZERS)})
            elif ftype == "keyword" and analyzer not in ("keyword", "standard"):
                raise BadRequest(f"字段 {name} 的 analyzer 非法: {analyzer}")
            boost = spec.get("boost", 1.0)
            try:
                boost = float(boost)
            except (TypeError, ValueError):
                raise BadRequest(f"字段 {name} 的 boost 必须是数字")
            if boost <= 0 or boost > 100:
                raise BadRequest(f"字段 {name} 的 boost 需在 (0, 100] 区间")
            parsed[name] = FieldSpec(
                name=name,
                type=ftype,
                analyzer="keyword" if ftype == "keyword" else analyzer,
                boost=boost,
            )

        defaults = raw.get("default_fields") or [
            n for n, s in parsed.items() if s.type == "text"
        ]
        if not isinstance(defaults, list) or not all(isinstance(x, str) for x in defaults):
            raise BadRequest("default_fields 必须是字符串数组")
        for name in defaults:
            if name not in parsed:
                raise BadRequest(f"default_fields 引用了未定义字段: {name}")
            if parsed[name].type != "text":
                raise BadRequest(f"default_fields 只允许 text 字段: {name}")
        return cls(fields=parsed, default_fields=list(defaults),
                   strict=bool(raw.get("strict", True)))

    def to_dict(self) -> dict[str, Any]:
        return {
            "fields": {
                name: {
                    "type": spec.type,
                    "analyzer": spec.analyzer,
                    "boost": spec.boost,
                }
                for name, spec in self.fields.items()
            },
            "default_fields": self.default_fields,
            "strict": self.strict,
        }

    # ---------------------------------------------------------------- 查询
    def field(self, name: str) -> FieldSpec:
        spec = self.fields.get(name)
        if spec is None:
            raise BadRequest(f"未知字段: {name}", details={"fields": sorted(self.fields)})
        return spec

    def analyzer_for(self, name: str) -> str:
        return self.field(name).analyzer

    def boost_for(self, name: str) -> float:
        return self.field(name).boost

    def segment_fields(self) -> dict[str, dict[str, Any]]:
        """段内保存的字段元信息：分析器 + 类型 + 查询期权重。"""
        return {
            name: {"type": spec.type, "analyzer": spec.analyzer, "boost": spec.boost}
            for name, spec in self.fields.items()
        }

    # ---------------------------------------------------------------- 文档
    def normalize_doc(self, raw: Any) -> dict[str, Any]:
        if not isinstance(raw, dict):
            raise BadRequest("文档字段必须是对象")
        if len(raw) > MAX_FIELDS:
            raise BadRequest("文档字段数超过上限")
        unknown = [name for name in raw if name not in self.fields]
        if unknown and self.strict:
            raise BadRequest("文档包含未定义字段", details={"unknown": sorted(unknown)})
        out: dict[str, Any] = {}
        total = 0
        for name, value in raw.items():
            spec = self.fields.get(name)
            if spec is None:
                continue
            if value is None:
                continue
            coerced = _coerce(name, spec.type, value)
            if coerced is None:
                continue
            total += len(coerced) if isinstance(coerced, str) else 8
            out[name] = coerced
        if total > MAX_DOC_BYTES:
            raise BadRequest("单文档体积超过上限", details={"limit_bytes": MAX_DOC_BYTES})
        return out


def coerce_value(name: str, ftype: str, value: Any) -> Any:
    """把外部输入的值规整成索引内部表示（供 range 边界等复用）。"""
    return _coerce(name, ftype, value)


def _coerce(name: str, ftype: str, value: Any) -> Any:
    try:
        if ftype in ("text", "keyword"):
            if isinstance(value, bool):
                text = "true" if value else "false"
            elif isinstance(value, (int, float)):
                text = str(value)
            elif isinstance(value, str):
                text = value
            elif isinstance(value, list):
                raise BadRequest(f"字段 {name} 不接受数组")
            else:
                text = str(value)
            if len(text) > MAX_FIELD_CHARS:
                raise BadRequest(f"字段 {name} 超过单字段长度上限")
            return text
        if ftype == "int":
            if isinstance(value, bool):
                return int(value)
            if isinstance(value, float):
                if value != int(value):
                    raise BadRequest(f"字段 {name} 需要整数")
                return int(value)
            return int(value)
        if ftype == "float":
            return float(value)
        if ftype == "bool":
            if isinstance(value, bool):
                return value
            if isinstance(value, str) and value.lower() in ("true", "false"):
                return value.lower() == "true"
            raise BadRequest(f"字段 {name} 需要布尔值")
        if ftype == "date":
            return _coerce_date(name, value)
    except (TypeError, ValueError):
        raise BadRequest(f"字段 {name} 的值无法转换为 {ftype}", details={"value": repr(value)})
    raise BadRequest(f"字段 {name} 的类型 {ftype} 不受支持")


def _coerce_date(name: str, value: Any) -> str:
    if isinstance(value, (int, float)):
        stamp = _dt.datetime.fromtimestamp(float(value), tz=_dt.timezone.utc)
        return stamp.strftime("%Y-%m-%dT%H:%M:%S")
    if not isinstance(value, str):
        raise BadRequest(f"字段 {name} 需要 ISO 日期字符串")
    text = value.strip()
    if not text:
        raise BadRequest(f"字段 {name} 日期为空")
    if text.isdigit() and len(text) == 10:
        return text
    normalized = text.replace("Z", "+00:00")
    try:
        parsed = _dt.datetime.fromisoformat(normalized)
    except ValueError:
        try:
            parsed = _dt.datetime.combine(_dt.date.fromisoformat(text), _dt.time())
        except ValueError:
            raise BadRequest(f"字段 {name} 日期格式非法: {text}")
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(_dt.timezone.utc).replace(tzinfo=None)
    return parsed.strftime("%Y-%m-%dT%H:%M:%S")
