# Copyright (c) 2026 Neuraland AI
# SPDX-License-Identifier: Apache-2.0
"""Long-context domain hooks: structure-zone guards, cohesion profiling, and Fuzzy verification."""

from __future__ import annotations

import json
import math
import re
import zlib
from collections import Counter
from typing import Any

VERSION = "long-context-v1"
VERIFY_FIELDS = (
    "metadata_filer",
    "metadata_period",
    "is_truncated",
    "metadata",
    "report_period",
    "revision",
    "language",
    "document_id",
    "book_id",
    "doi",
    "arxiv_id",
    "volume",
    "edition",
)

# Structure-zone protection patterns.
_FENCE = re.compile(r"^(`{3,}|~{3,})")
_MATH_BEGIN = re.compile(r"\\begin\{(?:equation|align|gather|multline|matrix|pmatrix|bmatrix|array|cases)\*?\}|\\\[")
_MATH_END = re.compile(r"\\end\{(?:equation|align|gather|multline|matrix|pmatrix|bmatrix|array|cases)\*?\}|\\\]")
_MATH_UNICODE = re.compile(
    r"[\u2211\u222b\u221a\u2264\u2265\u00b1\u2260\u2248\u221e\u2202\u2207"
    r"\u2208\u2209\u2282\u2286\u222a\u2229\u2200\u2203\u21d2\u21d4\u2192\u2190]"
)
_LATEX_CMD = re.compile(
    r"\\(?:frac|sum|int|sqrt|alpha|beta|gamma|theta|lambda|sigma|left|right|cdot|times|mathbf|mathrm|text)\b"
)
_CODE_LINE = re.compile(
    r"^\s*(?:def |async def |class |public |private |protected |function |const |let |var |"
    r"SELECT |INSERT |UPDATE |#include\b|import |from \S+ import |package |func |fn )"
)
_CODE_HEADS = frozenset(
    {
        "def",
        "async",
        "class",
        "public",
        "private",
        "protected",
        "function",
        "const",
        "let",
        "var",
        "SELECT",
        "INSERT",
        "UPDATE",
        "import",
        "from",
        "package",
        "func",
        "fn",
    }
)
_CODE_SYNTAX = re.compile(r"[{};()=<>]|\b(?:return|if|else|for|while|try|catch)\b")
_INLINE_MATH = re.compile(r"(?<!\\)\$(?!\s)([^$\n]{1,120}?)(?<!\s)(?<!\\)\$")
_PURE_CURRENCY = re.compile(
    r"^\s*[\d,]+(?:\.\d+)?(?:\s*(?:k|m|b|t|mm|bn|million|billion|thousand|trillion|%))?\s*$",
    re.IGNORECASE,
)
_INLINE_MATH_OP = re.compile(r"[=<>^_\\{}\u2211\u222b\u221a\u2264\u2265\u00b1\u2260]")
_INLINE_MATH_EXPR = re.compile(r"[A-Za-z]\s*[+\-*/]\s*[A-Za-z0-9]")
_MAX_SHORT_MATH_EXPR = 24

# Long-context cohesion & completeness constants.
_CROSS_REF_EN = re.compile(
    r"\b(?:Section|Sec\.|Chapter|Ch\.|Appendix|Table|Figure|Fig\.|Theorem|Lemma|Proposition|"
    r"Equation|Eq\.|Exhibit|Schedule|Item|Note)\s+(?:[A-Z]|\d+(?:\.\d+)*)\b",
    re.ASCII,
)
_CROSS_REF_ZH = re.compile(r"第[一二三四五六七八九十百千\d]+[章节篇节条项表图]")
_EXPLICIT_END = re.compile(
    r"(?i)(?:the\s+end|end\s+of\s+(?:book|document|report|file|project gutenberg)|"
    r"index|references|bibliography|acknowledg(?:e)?ments)\s*[.\]]*$"
    r"|(?:全书完|全文完|本[篇章回节]完|完结|参考文献|致谢|后记|版权声明)\s*[。\.\]]*$"
)
_TERMINAL_PUNCT = frozenset(".!?\u3002\uff01\uff1f\"'\u201d\u2019)]}\u00bb\u2026:;\u2014-`")
_TRAILING_EOS_WRAPPER = re.compile(r"(?:\s*(?:</s>|<\|endoftext\|>|<\|im_end\|>))+$")
_JOIN_MARKER = re.compile(r"</s>\s*<s>")
_EN_WORD = re.compile(r"[A-Za-z][A-Za-z0-9'-]{3,}")
_CJK_RUN = re.compile(r"[\u4e00-\u9fff]{2,}")
_ZH_STOP_BIGRAMS = frozenset(
    {
        "我们",
        "你们",
        "他们",
        "她们",
        "它们",
        "自己",
        "大家",
        "一个",
        "一些",
        "一种",
        "一定",
        "一般",
        "一直",
        "已经",
        "可以",
        "可能",
        "应该",
        "需要",
        "必须",
        "没有",
        "不是",
        "就是",
        "也是",
        "都是",
        "只是",
        "而是",
        "但是",
        "然而",
        "虽然",
        "不过",
        "因为",
        "所以",
        "因此",
        "如果",
        "并且",
        "而且",
        "或者",
        "还是",
        "以及",
        "对于",
        "关于",
        "通过",
        "进行",
        "具有",
        "成为",
        "作为",
        "这个",
        "那个",
        "这些",
        "那些",
        "这样",
        "那样",
        "什么",
        "怎么",
        "其中",
        "此外",
        "同时",
        "之间",
        "之后",
        "之前",
        "以上",
        "以下",
        "方面",
        "情况",
        "问题",
        "时候",
        "地方",
        "过程",
        "结果",
        "方式",
        "内容",
        "主要",
        "重要",
        "不同",
        "仍然",
        "依然",
    }
)
_MIN_DUP_PARA_CHARS = 80
_MIN_PARA_BLOCKS = 4
_EN_STOP = frozenset(
    {
        "the",
        "and",
        "that",
        "have",
        "for",
        "not",
        "with",
        "you",
        "this",
        "but",
        "his",
        "from",
        "they",
        "say",
        "her",
        "she",
        "will",
        "one",
        "all",
        "would",
        "there",
        "their",
        "what",
        "out",
        "about",
        "who",
        "get",
        "which",
        "when",
        "make",
        "can",
        "like",
        "time",
        "just",
        "him",
        "know",
        "take",
        "into",
        "year",
        "your",
        "good",
        "some",
        "could",
        "them",
        "see",
        "other",
        "than",
        "then",
        "now",
        "look",
        "only",
        "come",
        "its",
        "over",
        "think",
        "also",
        "back",
        "after",
        "use",
        "two",
        "how",
        "our",
        "work",
        "first",
        "well",
        "way",
        "even",
        "new",
        "want",
        "because",
        "any",
        "these",
        "give",
        "day",
        "most",
        "was",
        "were",
        "been",
        "being",
        "are",
        "has",
        "had",
        "does",
        "did",
        "may",
        "might",
        "must",
        "shall",
        "should",
        "such",
        "said",
        "upon",
        "very",
        "much",
        "more",
        "where",
        "here",
        "those",
        "each",
        "both",
        "under",
        "between",
        "through",
        "before",
        "during",
        "without",
        "within",
    }
)
_MAX_ZLIB_SAMPLE_BYTES = 65_536
_ZLIB_LEVEL = 1
_MAX_PROFILE_CHUNKS = 16
_MAX_CLEAN_GUARD_SAMPLE_CHARS = 65_536
_CLEAN_GUARD_WINDOWS = 16
_CLEAN_GUARD_WINDOW_CHARS = 4_000
_TAIL_INSPECT_CHARS = 256
_MIN_RECURRING_DOC_FREQ = 2
_MAX_RECURRING_DOC_FRAC = 0.80
_LONG_SPAN_THRESHOLD = 0.50
_DEGENERATE_ZLIB_THRESHOLD = 0.12
_STITCHED_SPAN_THRESHOLD = 0.25
_ZERO_CLIFF_SPAN_THRESHOLD = 0.35
_ZERO_CLIFF_COUNT = 2
_ZERO_CLIFF_SIM = 0.01
_HOLISTIC_SPAN_THRESHOLD = 0.30
_COHESION_SIM_THRESHOLD = 0.08
_CLIFF_ABS_THRESHOLD = 0.06
_CLIFF_REL_FACTOR = 0.30

# Directional Fuzzy verification constants.
_GENERIC_IDENTITY_KEYS = (
    "report_period",
    "revision",
    "language",
    "document_id",
    "book_id",
    "doi",
    "arxiv_id",
    "volume",
    "edition",
)
_ISO_LANG_MAP = {
    "eng": "en",
    "zho": "zh",
    "chi": "zh",
    "cmn": "zh",
    "fra": "fr",
    "fre": "fr",
    "deu": "de",
    "ger": "de",
    "spa": "es",
    "ita": "it",
    "por": "pt",
    "rus": "ru",
    "jpn": "ja",
    "kor": "ko",
    "ara": "ar",
    "hin": "hi",
    "lat": "la",
    "nld": "nl",
    "dut": "nl",
    "pol": "pl",
    "tur": "tr",
    "vie": "vi",
    "tha": "th",
    "swe": "sv",
    "nor": "no",
    "dan": "da",
    "fin": "fi",
    "ces": "cs",
    "cze": "cs",
    "ell": "el",
    "gre": "el",
    "heb": "he",
    "cym": "cy",
    "wel": "cy",
}
_ARXIV_URL = re.compile(r"arxiv\.org/(?:abs|pdf)/(\d{4}\.\d{4,5}|[a-z-]+/\d{7})", re.IGNORECASE | re.ASCII)
_MINHASH_PREFIX_CAP = 500_000
_LENGTH_ASYMMETRY_RATIO = 2.5
_CONCAT_LENGTH_RATIO = 1.5
_DIRECT_TRIGRAM_CHAR_LIMIT = 1_600_000
_DIRECT_TRIGRAM_MAX_WORDS = 300_000
_WINDOW_CHARS = 120_000
_WINDOW_STEP = 80_000
_WINDOW_MAX_WORDS = 24_000
_MIN_SEG_CHARS = 4_000
_MAX_SEG_CHARS = 32_000
_MIN_TAIL_COVERAGE = 0.50
_MIN_MID_COVERAGE = 0.45
_MIN_TRIGRAM_WORDS = 3
_MIN_CROSS_CIK_CHARS = 1_000
_MIN_CROSS_CIK_LEN_RATIO = 0.985
_MAX_SURFACE_WORD_DIFFS = 4
_SURFACE_DIFF_RATE = 0.001
_MIN_TYPO_LEN = 5
_COVER_SCAN_CHARS = 2_500
_MAX_JOINT_TITLE_WORDS = 12
_MIN_JOINT_EINS = 2
_MAX_REFILE_EXTRA_WORDS = 100
_HEADER_WORDS = 12
_MAX_CIK_DIGITS = 10

_MONTHS = r"(?:JANUARY|FEBRUARY|MARCH|APRIL|MAY|JUNE|JULY|AUGUST|SEPTEMBER|OCTOBER|NOVEMBER|DECEMBER)"
_SERIES = re.compile(r"\b(?:SERIES|TRUST)\s+(?:[A-Z]{2,8}\s+)?((?:19|20)\d\d)[- ]+([A-Z0-9]{1,8})\b")
_PERIOD = re.compile(
    r"\b(?:QUARTER(?:LY PERIOD)?|FISCAL YEAR|(?:THREE|SIX|NINE|TWELVE)\s+MONTHS?|TRANSITION\s+PERIOD)\s+ENDED\s+"
    r"(" + _MONTHS + r"\s+[0-9]{1,2},?\s+[0-9]{4})\b"
)
_FULL_DATE = re.compile(r"\b(" + _MONTHS + r"\s+[0-9]{1,2},?\s+[0-9]{4})\b")
_SENSITIVE = re.compile(
    r"\b(?:JAN(?:UARY)?|FEB(?:RUARY)?|MAR(?:CH)?|APR(?:IL)?|MAY|JUN(?:E)?|JUL(?:Y)?|AUG(?:UST)?|"
    r"SEP(?:T(?:EMBER)?)?|OCT(?:OBER)?|NOV(?:EMBER)?|DEC(?:EMBER)?|MILLION|BILLION|THOUSAND|"
    r"USD|EUR|GBP|DOLLARS?|CUSIP|ISIN|SERIES|CLASS|TRANCHE|TICKER|SECURITY|SHARES?|EXHIBIT|SCHEDULE)\b",
    re.IGNORECASE,
)
_EIN = re.compile(r"(?<!\d)\d{2}-\d{7}(?!\d)")
_SIGNATURE = re.compile(
    r"\bSIGNATURES? Pursuant to the requirements of the Securities Exchange Act of 1934, "
    r"the registrant has duly caused this report to be signed on its behalf by the undersigned "
    r"thereunto duly authorized\. (?P<issuer>[A-Za-z][A-Za-z &.,'-]{2,119}?) "
    r"\(?Registrant\)? DATE: [A-Za-z]+ \d{1,2}, \d{4} /s/",
    re.IGNORECASE | re.ASCII,
)
_HARD_INV = re.compile(
    r"[$€£%]\s*\d[\d,.]*|\d[\d,.]*\s*%|\b\d+(?:[.,:/-]\d+)*\b|"
    r"\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|"
    r"sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?|million|billion|thousand|"
    r"usd|eur|gbp|dollars?|cusip|isin|series|class|tranche|ticker|security|shares?|exhibit|schedule)\b",
    re.ASCII,
)
_LOWER_WORDS = re.compile(r"[a-z]+", re.ASCII)
_UPPER_ACRONYMS = re.compile(r"\b[A-Z]{2,}\b", re.ASCII)
_TRIGRAM_WORDS = re.compile(r"[a-z0-9]+|[\u4e00-\u9fff]{2}")
_FUNCTION_WORDS = frozenset(
    {
        "a",
        "an",
        "the",
        "be",
        "is",
        "are",
        "was",
        "were",
        "been",
        "being",
        "am",
        "have",
        "has",
        "had",
        "do",
        "does",
        "did",
        "will",
        "would",
        "shall",
        "should",
        "may",
        "might",
        "must",
        "can",
        "could",
        "of",
        "to",
        "in",
        "for",
        "on",
        "with",
        "at",
        "by",
        "from",
        "as",
        "into",
        "about",
        "like",
        "through",
        "after",
        "over",
        "between",
        "out",
        "against",
        "during",
        "without",
        "before",
        "under",
        "around",
        "among",
        "and",
        "or",
        "nor",
        "but",
        "so",
        "yet",
        "if",
        "than",
        "that",
        "which",
        "who",
        "whom",
        "whose",
        "this",
        "these",
        "those",
        "its",
        "their",
        "our",
        "your",
        "his",
        "her",
    }
)


def _has_paired_inline_math(line: str) -> bool:
    for match in _INLINE_MATH.finditer(line):
        inner = match.group(1).strip()
        if not inner or _PURE_CURRENCY.match(inner):
            continue
        # Require mathematical structure inside $...$ so prose spanning two currency amounts is not locked.
        if _INLINE_MATH_OP.search(inner) or (len(inner) <= _MAX_SHORT_MATH_EXPR and _INLINE_MATH_EXPR.search(inner)):
            return True
    return False


def _is_guarded_line(line: str, stripped: str, *, prev_math: bool, in_math: bool, has_inline: bool) -> bool:
    is_table = ("|" in line) or ("\t" in line)
    is_indented = line.startswith("    ")
    is_math = (
        prev_math
        or in_math
        or has_inline
        or (not line.isascii() and bool(_MATH_UNICODE.search(line)))
        or ("\\" in line and bool(_LATEX_CMD.search(line)))
    )
    head = stripped.split(None, 1)[0]
    is_code = ((head in _CODE_HEADS or head.startswith("#include")) and bool(_CODE_LINE.search(line))) or (
        is_indented and bool(_CODE_SYNTAX.search(stripped))
    )
    return is_table or is_indented or is_math or is_code


def _update_math_state(line: str, stripped: str, *, in_math: bool) -> tuple[bool, bool]:
    has_inline = False
    if "$" in line:
        if "$$" in stripped and stripped.count("$$") % 2:
            in_math = not in_math
        has_inline = _has_paired_inline_math(line)
    if "\\" in line:
        if _MATH_BEGIN.search(line):
            in_math = True
        if _MATH_END.search(line):
            in_math = False
    return in_math, has_inline


def guard_zones(text: str) -> list[tuple[int, int]]:
    """Return half-open character spans for structural zones (code, math, tables) protected from rewrites."""
    zones: list[tuple[int, int]] = []
    fence: str | None = None
    in_math = False
    pos = 0
    for line in text.split("\n"):
        length = len(line)
        start, end = pos, pos + length
        pos = end + 1
        stripped = line.strip() if length else ""
        if not stripped:
            continue
        if fence or stripped[0] in ("`", "~"):
            fence_match = _FENCE.match(stripped)
            if fence or fence_match:
                if not fence and fence_match:
                    fence = fence_match.group(1)
                elif fence and stripped.startswith(fence) and not stripped.strip(fence[0]):
                    fence = None
                zones.append((start, end))
                continue

        prev_math = in_math
        in_math, has_inline = _update_math_state(line, stripped, in_math=in_math)
        if _is_guarded_line(line, stripped, prev_math=prev_math, in_math=in_math, has_inline=has_inline):
            zones.append((start, end))
    return zones


def apply_guarded_edits(
    text: str,
    edits: list[tuple[int, int, str]],
    *,
    zones: list[tuple[int, int]] | None = None,
) -> tuple[str, list[tuple[int, int, str]]]:
    """Apply non-overlapping character span replacements strictly outside structural guard zones."""
    protected = guard_zones(text) if zones is None else zones
    applied: list[tuple[int, int, str]] = []
    zone_idx = 0
    cursor = 0
    for start, end, replacement in sorted(edits):
        if start < cursor or start > end:
            continue
        while zone_idx < len(protected) and protected[zone_idx][1] <= start:
            zone_idx += 1
        if zone_idx < len(protected) and protected[zone_idx][0] < end:
            continue
        applied.append((start, end, replacement))
        cursor = end

    if not applied:
        return text, []
    parts: list[str] = []
    pos = 0
    for start, end, replacement in applied:
        parts.extend((text[pos:start], replacement))
        pos = end
    parts.append(text[pos:])
    return "".join(parts), applied


def _chunk_terms(chunk: str) -> Counter[str]:
    counts: Counter[str] = Counter(_EN_WORD.findall(chunk.lower()))
    for stop in _EN_STOP:
        counts.pop(stop, None)
    if not chunk.isascii():
        for run in _CJK_RUN.findall(chunk):
            for i in range(len(run) - 1):
                counts[run[i : i + 2]] += 1
        for stop in _ZH_STOP_BIGRAMS:
            counts.pop(stop, None)
    return counts


def _dup_paragraph_stats(text: str) -> tuple[float, int]:
    """Compute bounded, structure-safe intra-document repeated-paragraph diagnostics."""
    blocks = [b for b in text.split("\n\n") if len(b) >= _MIN_DUP_PARA_CHARS]
    if len(blocks) < _MIN_PARA_BLOCKS:
        blocks = [b for b in text.split("\n") if len(b) >= _MIN_DUP_PARA_CHARS]
    counts: Counter[str] = Counter()
    total_chars = 0
    for block in blocks:
        if "|" in block or "\t" in block or block.startswith("    "):
            continue
        norm = " ".join(block.split()).casefold()
        if len(norm) < _MIN_DUP_PARA_CHARS:
            continue
        counts[norm] += 1
        total_chars += len(norm)
    if not total_chars:
        return 0.0, 0
    dup_chars = sum(len(key) * (cnt - 1) for key, cnt in counts.items() if cnt >= _MIN_RECURRING_DOC_FREQ)
    dup_count = sum(cnt - 1 for cnt in counts.values() if cnt >= _MIN_RECURRING_DOC_FREQ)
    return round(dup_chars / total_chars, 4), dup_count


def _count_cross_refs(text: str) -> int:
    hits = len(_CROSS_REF_EN.findall(text))
    if not text.isascii():
        hits += len(_CROSS_REF_ZH.findall(text))
    return hits


def _adjacent_cosines(term_vecs: list[Counter[str]], idf: dict[str, float]) -> list[float]:
    idf_sq = {t: w * w for t, w in idf.items()}
    norms = [math.sqrt(sum(v * v * idf_sq.get(t, 1.0) for t, v in vec.items())) for vec in term_vecs]
    sims: list[float] = []
    for i in range(len(term_vecs) - 1):
        left, right = term_vecs[i], term_vecs[i + 1]
        norm_a, norm_b = norms[i], norms[i + 1]
        if not norm_a or not norm_b:
            sims.append(0.0)
            continue
        smaller, larger = (left, right) if len(left) <= len(right) else (right, left)
        dot = sum(v * larger[t] * idf_sq.get(t, 1.0) for t, v in smaller.items() if t in larger)
        sims.append(dot / (norm_a * norm_b) if dot else 0.0)
    return sims


def _sample_chunks(raw: str, chunk_chars: int, max_chunks: int = _MAX_PROFILE_CHUNKS) -> list[str]:
    total_chunks = len(raw) // chunk_chars
    if total_chunks <= max_chunks:
        return [raw[i * chunk_chars : (i + 1) * chunk_chars] for i in range(total_chunks)]
    step = (len(raw) - chunk_chars) / float(max_chunks - 1)
    return [raw[round(i * step) : round(i * step) + chunk_chars] for i in range(max_chunks)]


def _classify_structure(metrics: dict[str, float | int]) -> str:
    if metrics["z_ratio"] < _DEGENERATE_ZLIB_THRESHOLD:
        return "degenerate_repetitive"
    span_frac = metrics["span_frac"]
    sim_mean = metrics["sim_mean"]
    if (
        metrics["join_markers"] > 0
        or (span_frac < _STITCHED_SPAN_THRESHOLD and (metrics["cliffs"] >= 1 or sim_mean < _COHESION_SIM_THRESHOLD))
        or (metrics["zero_cliffs"] >= _ZERO_CLIFF_COUNT and span_frac < _ZERO_CLIFF_SPAN_THRESHOLD)
    ):
        return "aggregated_or_stitched"
    if span_frac >= _HOLISTIC_SPAN_THRESHOLD and sim_mean >= _COHESION_SIM_THRESHOLD:
        return "holistic_long"
    return "moderate_cohesion"


def long_context_profile(
    text: str,
    metadata: dict[str, Any] | None = None,
    chunk_chars: int = 4000,
    *,
    sampled_chunks: list[str] | None = None,
) -> dict[str, Any]:
    """Compute bounded CPU completeness, compression, and long-range structural cohesion diagnostics."""
    meta = metadata if isinstance(metadata, dict) else {}
    raw = text or ""
    stripped = raw.rstrip()
    length = len(raw)

    explicit_trunc = meta.get("is_truncated")
    if explicit_trunc is not None and not isinstance(explicit_trunc, bool):
        explicit_trunc = None
    tail_window = stripped[-_TAIL_INSPECT_CHARS:] if stripped else ""
    tail_body = _TRAILING_EOS_WRAPPER.sub("", tail_window).rstrip()
    tail = tail_body[-120:] if tail_body else ""
    last_ch = tail_body[-1] if tail_body else ""
    tail_closed = (last_ch in _TERMINAL_PUNCT) or bool(_EXPLICIT_END.search(tail))
    join_markers = len(_JOIN_MARKER.findall(raw)) if "</s>" in raw else 0

    sample_bytes = raw[:_MAX_ZLIB_SAMPLE_BYTES].encode("utf-8")
    z_ratio = len(zlib.compress(sample_bytes, level=_ZLIB_LEVEL)) / max(len(sample_bytes), 1) if sample_bytes else 1.0

    if length < chunk_chars * 2:
        cross_ref_per_10k = round(_count_cross_refs(raw) * 10000.0 / max(length, 1), 3)
        dup_para_frac, dup_para_count = _dup_paragraph_stats(raw)
        return {
            "chars": length,
            "chunks": max(1, (length + chunk_chars - 1) // chunk_chars),
            "explicit_truncated": explicit_trunc,
            "tail_closed": tail_closed,
            "join_markers": join_markers,
            "zlib_ratio": round(z_ratio, 4),
            "cross_ref_per_10k": cross_ref_per_10k,
            "dup_para_char_frac": dup_para_frac,
            "dup_para_count": dup_para_count,
            "entity_long_span_frac": None,
            "adj_sim_mean": None,
            "adj_sim_min": None,
            "topic_cliffs": 0,
            "structure_class": "short_doc",
        }

    chunks = sampled_chunks if sampled_chunks is not None else _sample_chunks(raw, chunk_chars)
    sampled_len = sum(len(chunk) for chunk in chunks)
    cross_ref_hits = sum(_count_cross_refs(chunk) for chunk in chunks)
    cross_ref_per_10k = round(cross_ref_hits * 10000.0 / max(sampled_len, 1), 3)
    dup_para_frac, dup_para_count = _dup_paragraph_stats("\n\n".join(chunks))
    chunk_count = len(chunks)
    term_vecs = [_chunk_terms(chunk) for chunk in chunks]
    doc_freq: Counter[str] = Counter()
    first_pos: dict[str, int] = {}
    last_pos: dict[str, int] = {}
    for idx, vec in enumerate(term_vecs):
        for term in vec:
            doc_freq[term] += 1
            if term not in first_pos:
                first_pos[term] = idx
            last_pos[term] = idx

    idf = {t: math.log((chunk_count + 1.0) / (c + 1.0)) + 1.0 for t, c in doc_freq.items()}
    max_df = max(_MIN_RECURRING_DOC_FREQ, int(_MAX_RECURRING_DOC_FRAC * chunk_count))
    recurring = [t for t, c in doc_freq.items() if _MIN_RECURRING_DOC_FREQ <= c <= max_df]
    long_span = [
        t for t in recurring if (last_pos[t] - first_pos[t]) / max(chunk_count - 1, 1) >= _LONG_SPAN_THRESHOLD
    ]
    span_frac = len(long_span) / max(len(recurring), 1)

    sims = _adjacent_cosines(term_vecs, idf)
    sim_mean = sum(sims) / max(len(sims), 1)
    sim_min = min(sims) if sims else 0.0
    cliff_thresh = min(_CLIFF_ABS_THRESHOLD, sim_mean * _CLIFF_REL_FACTOR)
    cliffs = sum(1 for s in sims if s <= cliff_thresh) if sim_mean >= _COHESION_SIM_THRESHOLD else 0
    zero_cliffs = sum(1 for s in sims if s <= _ZERO_CLIFF_SIM)
    structure_class = _classify_structure(
        {
            "z_ratio": z_ratio,
            "join_markers": join_markers,
            "span_frac": span_frac,
            "sim_mean": sim_mean,
            "cliffs": cliffs,
            "zero_cliffs": zero_cliffs,
        }
    )

    return {
        "chars": length,
        "chunks": chunk_count,
        "explicit_truncated": explicit_trunc,
        "tail_closed": tail_closed,
        "join_markers": join_markers,
        "zlib_ratio": round(z_ratio, 4),
        "cross_ref_per_10k": cross_ref_per_10k,
        "dup_para_char_frac": dup_para_frac,
        "dup_para_count": dup_para_count,
        "entity_long_span_frac": round(span_frac, 4),
        "adj_sim_mean": round(sim_mean, 4),
        "adj_sim_min": round(sim_min, 4),
        "topic_cliffs": cliffs,
        "structure_class": structure_class,
    }


def clean(text: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Emit bounded-CPU non-destructive cohesion and structure-guard diagnostics while preserving text."""
    sampled = len(text) > _MAX_CLEAN_GUARD_SAMPLE_CHARS
    chunks = _sample_chunks(text, _CLEAN_GUARD_WINDOW_CHARS, _CLEAN_GUARD_WINDOWS) if sampled else None
    guard_sample = "\n".join(chunks) if chunks is not None else text
    zones = guard_zones(guard_sample)
    guarded_chars = sum(end - start for start, end in zones)
    profile = long_context_profile(text, payload, sampled_chunks=chunks)
    evidence = {
        "profile": profile,
        "structure_guard": {
            "sampled": sampled,
            "sampled_chars": len(guard_sample),
            "guarded_zone_count": len(zones),
            "guarded_chars": guarded_chars,
            "guarded_char_frac": round(guarded_chars / max(len(guard_sample), 1), 4),
        },
    }
    return {"text": text, "keep": True, "reason": "long_context_diagnostics", "evidence": evidence}


def issuer_cik(raw: object) -> str | None:
    """Parse SEC company-data.cik as a zero-padded 10-digit identifier, ignoring addresses and accessions."""
    try:
        data = json.loads(raw) if isinstance(raw, str) else raw
        value = data["company-data"]["cik"] if isinstance(data, dict) else None
    except (ValueError, KeyError, TypeError):
        return None
    if type(value) is int:
        value = str(value)
    if not isinstance(value, str) or not re.fullmatch(rf"[0-9]{{1,{_MAX_CIK_DIGITS}}}", value) or not int(value):
        return None
    return value.zfill(_MAX_CIK_DIGITS)


def _norm_period(raw: object) -> str | None:
    if raw is None:
        return None
    return str(raw).strip() or None


def _norm_date(value: str) -> str:
    return re.sub(r"[,\s]+", " ", value.upper()).strip()


def _word_trigrams(text: str, max_words: int = 4000) -> set[tuple[str, str, str]]:
    words = _TRIGRAM_WORDS.findall(text.casefold())[:max_words]
    if len(words) < _MIN_TRIGRAM_WORDS:
        return set()
    return {(words[i], words[i + 1], words[i + 2]) for i in range(len(words) - 2)}


def _check_long_overlap(mt: str, rt: str) -> tuple[str, str, dict[str, Any]] | None:
    ml, rl = len(mt), len(rt)
    seg_size = min(_MAX_SEG_CHARS, max(_MIN_SEG_CHARS, ml // 6))
    m_mid = _word_trigrams(mt[max(0, ml // 2 - seg_size // 2) : ml // 2 + seg_size // 2])
    m_tail = _word_trigrams(mt[max(0, ml - seg_size) :])
    if not m_tail:
        return None

    # Fast-path: check corresponding local mid/tail windows of representative first.
    # Because local trigrams are a strict subset of full-document trigrams, passing here guarantees full coverage.
    local_tris = _word_trigrams(rt[max(0, rl - seg_size * 3) :], max_words=_WINDOW_MAX_WORDS)
    if m_mid:
        local_tris.update(
            _word_trigrams(rt[max(0, rl // 2 - seg_size * 2) : rl // 2 + seg_size * 2], max_words=_WINDOW_MAX_WORDS)
        )
    if len(m_tail & local_tris) / max(len(m_tail), 1) >= _MIN_TAIL_COVERAGE and (
        not m_mid or len(m_mid & local_tris) / len(m_mid) >= _MIN_MID_COVERAGE
    ):
        return None

    # Overlapping windows guarantee zero coverage gaps on representatives >1.6M chars.
    if rl <= _DIRECT_TRIGRAM_CHAR_LIMIT:
        r_tris = _word_trigrams(rt, max_words=_DIRECT_TRIGRAM_MAX_WORDS)
    else:
        r_tris = set()
        for pos in range(0, rl, _WINDOW_STEP):
            r_tris.update(_word_trigrams(rt[pos : pos + _WINDOW_CHARS], max_words=_WINDOW_MAX_WORDS))
            if pos + _WINDOW_CHARS >= rl:
                break

    tail_cov = len(m_tail & r_tris) / max(len(m_tail), 1)
    mid_cov = len(m_mid & r_tris) / len(m_mid) if m_mid else 1.0
    if tail_cov < _MIN_TAIL_COVERAGE or mid_cov < _MIN_MID_COVERAGE:
        return (
            "decline",
            "prefix_only_long_overlap",
            {"member_len": ml, "rep_len": rl, "mid_cov": round(mid_cov, 3), "tail_cov": round(tail_cov, 3)},
        )
    return None


def _long_doc_guard(member: dict[str, Any], representative: dict[str, Any]) -> tuple[str, str, dict[str, Any]] | None:
    """Guard against MinHash 500K prefix truncation, truncation asymmetry, and stitched representatives."""
    mt, rt = member.get("text") or "", representative.get("text") or ""
    ml, rl = len(mt), len(rt)
    if not ml or not rl:
        return None

    if representative.get("is_truncated") is True and member.get("is_truncated") is not True:
        return "decline", "truncated_rep_vs_intact_member", {"member_len": ml, "rep_len": rl}

    if ml > rl * _LENGTH_ASYMMETRY_RATIO:
        return "decline", "short_rep_vs_long_member", {"member_len": ml, "rep_len": rl}

    if (
        "</s>" in rt
        and _JOIN_MARKER.search(rt)
        and not ("</s>" in mt and _JOIN_MARKER.search(mt))
        and rl > ml * _CONCAT_LENGTH_RATIO
    ):
        return "review", "concat_rep_vs_standalone_member", {"member_len": ml, "rep_len": rl}

    if max(ml, rl) > _MINHASH_PREFIX_CAP or (rl / max(ml, 1)) > _LENGTH_ASYMMETRY_RATIO:
        return _check_long_overlap(mt, rt)
    return None


def _canonical_header(text: str) -> str:
    parts = text.split(" ", _HEADER_WORDS)
    head = [
        "10Q" if word.upper() in {"10Q", "10-Q"} and not _SENSITIVE.search(text[:120]) else word
        for word in parts[:_HEADER_WORDS]
    ]
    return " ".join(head + parts[_HEADER_WORDS:])


def _joint_prefix(text: str) -> tuple[list[str], str] | None:
    anchor = re.search(
        r"\b(?:TABLE OF CONTENTS|UNITED STATES SECURITIES|SECURITIES AND EXCHANGE COMMISSION)\b",
        text[:200],
        re.IGNORECASE,
    )
    if not anchor:
        return None
    title = text[: anchor.start()]
    if len(title.split()) > _MAX_JOINT_TITLE_WORDS or re.search(
        r"\b(?:SERIES|CLASS|CUSIP|ISIN|TRANCHE|SECURITY|TICKER|USD|EUR|DOLLARS?|MILLION|SHARES?)\b",
        title,
        re.IGNORECASE,
    ):
        return None
    words = [word for word in title.split() if word.upper() not in {"10-Q", "10Q", "FORM"}]
    return (
        [word for word in words if not word.isascii() or not word.isalpha() or _SENSITIVE.search(word)],
        text[anchor.start() :],
    )


def _signature_key(row: dict[str, Any], text: str) -> tuple[str, str, str] | None:
    match = _SIGNATURE.search(text, max(0, len(text) - 1600))
    if not match or text.lower().count("thereunto duly authorized.") != 1:
        return None
    name = match["issuer"]
    raw = row.get("metadata_filer")
    try:
        metadata = json.loads(raw) if isinstance(raw, str) else raw
        declared = metadata["company-data"]["conformed-name"] if isinstance(metadata, dict) else None
    except (ValueError, TypeError, KeyError):
        return None
    if not isinstance(declared, str) or _SENSITIVE.search(name):
        return None
    if re.findall(r"[A-Z]+", name.upper()) != declared.upper().split():
        return None
    cover = text[: min(6000, match.start())]
    entries = re.findall(r"(?<!\S)" + re.escape(name) + r" (\d{2}-\d{7})\b", cover)
    if len(entries) != 1:
        return None
    return text[: match.start("issuer")], text[match.end("issuer") :], entries[0]


def _invariant_skeleton(text: str) -> list[str]:
    return _HARD_INV.findall(text.casefold())


def _signatories(text: str) -> list[str]:
    tail = text[max(0, len(text) - 4000) :]
    return [
        re.sub(r"\s+", " ", m.group(1)).strip().casefold()
        for m in re.finditer(r"/s/\s*([A-Za-z][A-Za-z .'-]{1,60})", tail)
    ]


def _within_edit_budget(wa: list[str], wb: list[str], budget: int) -> bool:
    ia = ib = mismatches = 0
    while ia < len(wa) and ib < len(wb):
        if wa[ia] == wb[ib]:
            ia += 1
            ib += 1
        elif ia + 1 < len(wa) and wa[ia + 1] == wb[ib]:
            ia += 1
            mismatches += 1
        elif ib + 1 < len(wb) and wa[ia] == wb[ib + 1]:
            ib += 1
            mismatches += 1
        else:
            ia += 1
            ib += 1
            mismatches += 1
        if mismatches > budget:
            return False
    mismatches += (len(wa) - ia) + (len(wb) - ib)
    return mismatches <= budget


def _is_single_typo(left: str, right: str, text_a: str, text_b: str) -> bool:
    if re.search(r"\b[A-Z]" + re.escape(left[1:]) + r"\b", text_a) or re.search(
        r"\b[A-Z]" + re.escape(right[1:]) + r"\b", text_b
    ):
        return False
    if min(len(left), len(right)) < _MIN_TYPO_LEN or abs(len(left) - len(right)) > 1:
        return False
    short, long_ = (right, left) if len(left) > len(right) else (left, right)
    pos = next((i for i, (x, y) in enumerate(zip(short, long_, strict=False)) if x != y), len(short))
    if len(short) == len(long_):
        return short[pos + 1 :] == long_[pos + 1 :] or (
            short[pos : pos + 2] == long_[pos : pos + 2][::-1] and short[pos + 2 :] == long_[pos + 2 :]
        )
    return short[pos:] == long_[pos + 1 :]


def _classify_word_diffs(left: str, right: str, wa: list[str], wb: list[str]) -> str | None:
    ca, cb = Counter(wa), Counter(wb)
    only_a, only_b = ca - cb, cb - ca
    diff_total = sum(only_a.values()) + sum(only_b.values())
    max_diffs = min(_MAX_SURFACE_WORD_DIFFS, max(1, int(_SURFACE_DIFF_RATE * min(len(wa), len(wb)))))
    if diff_total == 0 or diff_total > max_diffs:
        return None

    acronyms_a = Counter(_UPPER_ACRONYMS.findall(left))
    acronyms_b = Counter(_UPPER_ACRONYMS.findall(right))
    acr_diff = (acronyms_a - acronyms_b) + (acronyms_b - acronyms_a)
    diff_a, diff_b = list(only_a.elements()), list(only_b.elements())
    if (
        any(w.casefold() not in _FUNCTION_WORDS for w in acr_diff)
        or any(_SENSITIVE.search(w) for w in diff_a + diff_b)
        or not _within_edit_budget(wa, wb, _MAX_SURFACE_WORD_DIFFS)
    ):
        return None

    rem_a = [w for w in diff_a if w not in _FUNCTION_WORDS]
    rem_b = [w for w in diff_b if w not in _FUNCTION_WORDS]
    if not rem_a and not rem_b:
        return "invariant_minor_function_word"
    if len(rem_a) == len(rem_b) == 1 and _is_single_typo(rem_a[0], rem_b[0], left, right):
        return "invariant_minor_typo"
    return None


def _invariant_surface_triage(left: str, right: str) -> str | None:
    """Route cross-CIK copies with 100% matching hard invariants and tiny surface diffs to review."""
    if (
        min(len(left), len(right)) < _MIN_CROSS_CIK_CHARS
        or min(len(left), len(right)) / max(len(left), len(right)) < _MIN_CROSS_CIK_LEN_RATIO
        or _signatories(left) != _signatories(right)
    ):
        return None
    left_cf, right_cf = left.casefold(), right.casefold()
    if _HARD_INV.findall(left_cf) != _HARD_INV.findall(right_cf):
        return None

    wa = _LOWER_WORDS.findall(left_cf)
    wb = _LOWER_WORDS.findall(right_cf)
    if not wa or not wb:
        return None
    if wa == wb:
        return "invariant_punct_or_layout"
    return _classify_word_diffs(left, right, wa, wb)


def _has_refile_notice(ac: str, bc: str) -> bool:
    short, long_ = ac.split(), bc.split()
    if len(short) > len(long_):
        short, long_ = long_, short
    extra = len(long_) - len(short)
    if not (0 < extra <= _MAX_REFILE_EXTRA_WORDS):
        return False
    for idx in range(_HEADER_WORDS):
        note = " ".join(long_[idx : idx + extra])
        lowered = note.lower()
        if (
            "does not amend or otherwise modify" in lowered
            and "refiled" in lowered
            and "inadvertently filed" in lowered
            and not re.search(r"[$€£%]|\b(?:CUSIP|ISIN|SERIES|MILLION|BILLION|USD)\b", note, re.IGNORECASE)
            and short[:idx] == long_[:idx]
            and _canonical_header(" ".join(short[idx:])) == _canonical_header(" ".join(long_[idx + extra :]))
        ):
            return True
    return False


def _has_joint_cover(ac: str, bc: str) -> bool:
    if min(len(ac), len(bc)) < _MIN_CROSS_CIK_CHARS:
        return False
    eins = set(_EIN.findall(ac[:3500]))
    if len(eins) < _MIN_JOINT_EINS or eins != set(_EIN.findall(bc[:3500])):
        return False
    prefix_a, prefix_b = _joint_prefix(ac), _joint_prefix(bc)
    return bool(prefix_a and prefix_b and prefix_a == prefix_b)


def _has_joint_signatory(left: dict[str, Any], right: dict[str, Any], a: str, b: str) -> bool:
    if (
        "thereunto duly authorized." not in a[max(0, len(a) - 1600) :].lower()
        or "thereunto duly authorized." not in b[max(0, len(b) - 1600) :].lower()
    ):
        return False
    first, second = _signature_key(left, a), _signature_key(right, b)
    return bool(first and second and first[:2] == second[:2] and first[2] != second[2])


def _cross_cik_copy(left: dict[str, Any], right: dict[str, Any]) -> str | None:
    period = _norm_period(left.get("metadata_period"))
    if not period or period != _norm_period(right.get("metadata_period")) or left["text"] == right["text"]:
        return None
    a, b = (" ".join((row.get("text") or "").split()) for row in (left, right))
    if not a or not b:
        return None

    signal: str | None = None
    if a == b:
        signal = "spacing"
    elif _has_joint_signatory(left, right, a, b):
        signal = "joint_signatory"
    else:
        ac, bc = _canonical_header(a), _canonical_header(b)
        if ac.lower() == bc.lower():
            signal = "heading_or_case"
        elif _has_joint_cover(ac, bc):
            signal = "joint_cover"
        elif triage := _invariant_surface_triage(ac, bc):
            signal = triage
        elif _has_refile_notice(ac, bc):
            signal = "refile_notice"
    return signal


def _norm_lang(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip().lower()
    if not cleaned:
        return None
    primary = re.split(r"[-_]", cleaned, maxsplit=1)[0]
    return _ISO_LANG_MAP.get(primary, primary)


def _norm_identity_value(key: str, value: object) -> object:
    if value is None:
        return None
    if key == "language":
        return _norm_lang(value)
    if isinstance(value, str):
        return value.strip() or None
    if isinstance(value, (int, float, bool)):
        return value
    return None


def _meta_dict(row: dict[str, Any]) -> dict[str, Any]:
    raw = row.get("metadata")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.startswith("{"):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _nested_identity(meta: dict[str, Any], key: str) -> object:
    if key in meta:
        return _norm_identity_value(key, meta.get(key))
    if key == "arxiv_id" and isinstance(meta.get("url"), str):
        match = _ARXIV_URL.search(meta["url"])
        if match:
            return match.group(1).lower()
    return None


def _check_generic_identity(
    member: dict[str, Any],
    representative: dict[str, Any],
) -> tuple[str, str, dict[str, Any]] | None:
    for key in _GENERIC_IDENTITY_KEYS:
        mv = _norm_identity_value(key, member.get(key))
        rv = _norm_identity_value(key, representative.get(key))
        if mv is None and rv is None:
            continue
        if mv is None or rv is None:
            return "review", "missing_" + key, {key: [mv, rv]}
        if mv != rv:
            return "decline", "distinct_" + key, {key: [mv, rv]}

    m_meta, r_meta = _meta_dict(member), _meta_dict(representative)
    if m_meta and r_meta:
        for key in _GENERIC_IDENTITY_KEYS:
            mv = _nested_identity(m_meta, key)
            rv = _nested_identity(r_meta, key)
            if mv is not None and rv is not None and mv != rv:
                return "decline", "distinct_" + key, {key: [mv, rv], "source": "metadata"}
    return None


def _verify_same_cik_sec(
    member: dict[str, Any],
    representative: dict[str, Any],
    evidence: dict[str, Any],
) -> tuple[str, str, dict[str, Any]]:
    p_member = _norm_period(member.get("metadata_period"))
    p_rep = _norm_period(representative.get("metadata_period"))
    if p_member is not None or p_rep is not None:
        if p_member is None or p_rep is None:
            evidence["metadata_period"] = [p_member, p_rep]
            return "review", "missing_sec_period", evidence
        if p_member != p_rep:
            evidence["metadata_period"] = [p_member, p_rep]
            return "decline", "distinct_sec_period", evidence

    covers = [
        " ".join((row.get("text") or "")[:_COVER_SCAN_CHARS].upper().split()) for row in (member, representative)
    ]
    for name, pattern in (("series", _SERIES), ("period", _PERIOD)):
        values = [sorted(set(pattern.findall(text))) for text in covers]
        if not any(values):
            continue
        evidence[name] = values
        if any(len(v) != 1 for v in values):
            return "review", "ambiguous_sec_" + name, evidence
        if values[0] != values[1]:
            return "decline", "distinct_sec_" + name, evidence

    # Route same-CIK pairs whose cover-page dates disagree to review rather than auto-dropping.
    cover_dates = [sorted({_norm_date(d) for d in _FULL_DATE.findall(c)}) for c in covers]
    if any(cover_dates) and cover_dates[0] != cover_dates[1]:
        evidence["cover_dates"] = cover_dates
        return "review", "distinct_sec_cover_dates", evidence

    return "propose_drop", "direct_containment", evidence


def _verify_sec_pair(
    member: dict[str, Any],
    representative: dict[str, Any],
    fields: list[object],
) -> tuple[str, str, dict[str, Any]]:
    ciks = [issuer_cik(raw) for raw in fields]
    evidence: dict[str, Any] = {"ciks": ciks}
    if None in ciks:
        return "review", "missing_sec_cik", evidence

    if ciks[0] != ciks[1]:
        if signal := _cross_cik_copy(member, representative):
            evidence["signal"] = signal
            return "review", "potential_cross_cik_copy", evidence
        return "decline", "distinct_sec_cik", evidence

    return _verify_same_cik_sec(member, representative, evidence)


def verify(
    member: dict[str, Any],
    representative: dict[str, Any],
    coverage: float,
) -> tuple[str, str, dict[str, Any]]:
    """Verify a directional Fuzzy candidate pair for long-context documents and structured filings."""
    del coverage

    if identity_res := _check_generic_identity(member, representative):
        return identity_res
    if guard_res := _long_doc_guard(member, representative):
        return guard_res

    fields = [row.get("metadata_filer") for row in (member, representative)]
    if fields == [None, None]:
        return "propose_drop", "direct_containment", {}
    return _verify_sec_pair(member, representative, fields)
