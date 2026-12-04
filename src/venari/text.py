"""文本分析：ASCII 分词 + 中文二元切分（bigram），带偏移量以支持高亮与短语查询。

设计取舍
--------
1. 中文不走词典分词（无外部依赖、可离线部署），采用 bigram：
   "分布式索引" -> 分布 / 布式 / 式索 / 索引。查询走同一分析器，
   因此短语查询的相邻性在 bigram 位置上依然成立。
   代价是单字查询（"索"）无法命中正文，需要靠 prefix 查询兜底。
2. 位置（position）在每个输出 token 上递增；被停用词过滤掉的 ASCII token 也占一个位置，
   这样 "the quick fox" 与 "quick fox" 的短语匹配都成立且不会错位。
3. NFKC 归一化吃掉全角字符，避免 "ＡＢＣ" 与 "abc" 检索不一致。
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Iterable

MAX_TOKEN_LEN = 48

_CJK_RANGES = (
    (0x3400, 0x4DBF),   # CJK 扩展 A
    (0x4E00, 0x9FFF),   # CJK 基本区
    (0xF900, 0xFAFF),   # 兼容表意
    (0x3040, 0x30FF),   # 日文假名（同处理）
)

_WORD_CHARS = set("abcdefghijklmnopqrstuvwxyz0123456789_")

EN_STOPWORDS = frozenset(
    """a an the and or if of to in on at for with without from by as is are was were be been
    being do does did this that these those it its into over under than then so such not no""".split()
)
ZH_STOP_CHARS = frozenset("的了着是在和与及或也就都而并且之其")

ANALYZERS = ("standard", "keyword", "whitespace")


def is_cjk(ch: str) -> bool:
    code = ord(ch)
    for low, high in _CJK_RANGES:
        if low <= code <= high:
            return True
    return False


@dataclass(frozen=True)
class Token:
    term: str
    position: int
    start: int
    end: int


def normalize(text: str) -> str:
    return unicodedata.normalize("NFKC", text)


def _standard_tokens(text: str) -> list[Token]:
    tokens: list[Token] = []
    pos = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if is_cjk(ch):
            j = i
            while j < n and is_cjk(text[j]):
                j += 1
            run = text[i:j]
            if len(run) == 1:
                if run not in ZH_STOP_CHARS:
                    tokens.append(Token(run, pos, i, j))
                pos += 1
            else:
                for k in range(len(run) - 1):
                    bigram = run[k:k + 2]
                    if bigram[0] in ZH_STOP_CHARS and bigram[1] in ZH_STOP_CHARS:
                        pos += 1
                        continue
                    tokens.append(Token(bigram, pos, i + k, i + k + 2))
                    pos += 1
                pos += 1
            i = j
            continue

        low = ch.lower()
        if low in _WORD_CHARS:
            j = i
            parts: list[str] = []
            while j < n:
                c = text[j].lower()
                if c in _WORD_CHARS:
                    parts.append(c)
                    j += 1
                elif c in ".-" and j + 1 < n and text[j + 1].lower() in _WORD_CHARS:
                    parts.append("")
                    j += 1
                else:
                    break
            word = "".join(parts)[:MAX_TOKEN_LEN]
            if word and word not in EN_STOPWORDS:
                tokens.append(Token(word, pos, i, j))
            pos += 1
            i = j
            continue

        i += 1
    return tokens


def _keyword_tokens(text: str) -> list[Token]:
    value = normalize(text).strip().lower()
    if not value:
        return []
    return [Token(value[:MAX_TOKEN_LEN * 4], 0, 0, len(text))]


def _whitespace_tokens(text: str) -> list[Token]:
    tokens: list[Token] = []
    for idx, match in enumerate(re.finditer(r"\S+", normalize(text))):
        tokens.append(Token(match.group(0).lower(), idx, match.start(), match.end()))
    return tokens


def analyze(text: str, analyzer: str = "standard") -> list[Token]:
    if text is None:
        return []
    if analyzer == "keyword":
        return _keyword_tokens(text)
    if analyzer == "whitespace":
        return _whitespace_tokens(text)
    return _standard_tokens(normalize(text))


def terms_of(text: str, analyzer: str = "standard") -> list[str]:
    return [t.term for t in analyze(text, analyzer)]


def term_set(text: str, analyzer: str = "standard") -> set[str]:
    return set(terms_of(text, analyzer))


def highlight_fragments(text: str, wanted: Iterable[str], prefixes: Iterable[str] = (),
                        *, analyzer: str = "standard", fragment_size: int = 120,
                        max_fragments: int = 2, pre_tag: str = "<em>",
                        post_tag: str = "</em>") -> list[str]:
    """按 token 偏移切片并包裹命中词，返回若干片段。

    只处理单字段纯文本；生产实现会按句子边界切段并做多字段合并，这里保持可读实现。
    """
    text = normalize(text)
    wanted_set = {w for w in wanted if w}
    prefix_list = tuple(p for p in prefixes if p)
    tokens = analyze(text, analyzer)
    spans: list[tuple[int, int]] = []
    for tok in tokens:
        hit = tok.term in wanted_set or any(tok.term.startswith(p) for p in prefix_list)
        if hit:
            spans.append((tok.start, tok.end))
    if not spans:
        return []

    spans.sort()
    merged: list[list[int]] = []
    for start, end in spans:
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])

    fragments: list[str] = []
    for start, end in merged[:max_fragments]:
        left = max(0, start - fragment_size // 3)
        right = min(len(text), end + fragment_size)
        piece = text[left:right]
        # 重新计算相对偏移，避免多次 replace 造成偏移漂移
        out: list[str] = []
        cursor = 0
        for s, e in merged:
            if s < left or e > right:
                continue
            out.append(piece[cursor:s - left])
            out.append(pre_tag + piece[s - left:e - left] + post_tag)
            cursor = e - left
        out.append(piece[cursor:])
        fragments.append("".join(out))
    return fragments
