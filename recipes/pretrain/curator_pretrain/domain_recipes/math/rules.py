# SPDX-License-Identifier: Apache-2.0
"""Math normalization, conservative UI cleanup, and directional fuzzy verification.

Only normalize and clean can change training text. The verifier compares a
member against a proposed representative, preserving distinct mathematical
content even when the shared containment score is high.
"""

# The short numeric cutoffs in individual regex guards are local to their
# patterns. Shared thresholds are named below.
# ruff: noqa: PLR2004
from __future__ import annotations

import html
import re
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from fractions import Fraction
from itertools import pairwise

_Decision = tuple[str, str, Mapping[str, object]]
_SignVariants = set[tuple[tuple[int, bool], ...]]
_MAX_VERIFY_CHARS = 500_000
_MIN_CONTAINMENT = 0.75
_MAX_ORDER_GROUP = 16

VERSION = "math-v4-nc4-quality14-fast1"
_TOKEN = re.compile(r"[A-Za-z]+|\d+|[^\s]")
_NOISE = re.compile(
    r"\b(?:up vote|down vote|posts\s*:|kudos|followers\s*:|views\s*:)\s*[\d,]+"
    r"|\b(?:last edited by|leave a reply|recent comments|subscribe to|posted by|copyright|published by|login or register|all rights reserved)\b[^\n]{0,140}"
    r"|https?://\S+",
    re.IGNORECASE,
)
_TASK = re.compile(
    r"\b(?:exercise|quiz|your task|calculate|determine|prove|solve|find|evaluate|how many|show that|what is|given that|which of|explain how|learners will)\b|求解|证明|计算|已知|练习",
    re.IGNORECASE,
)
_PROOF = re.compile(
    r"\b(?:proof|lemma|implies|hence|therefore|since|because|solution|substitut\w*|series|divisor\w*|complexity|homogene\w*|theorem|deriv\w*|analyticity|integer|consecutive|assume|thus|suppose|induction|contradiction|ratio|iteration|iterate|speed|slope)\b|推导|所以|代入|解法",
    re.IGNORECASE,
)
_CODE = re.compile(
    r"\b(?:matlab|python|javascript|function|return|lambda|indentation|def|implementation|class|numpy|algorithm|iterate|loop)\b|#\s*include|代码|函数",
    re.IGNORECASE,
)
_LINKS = re.compile(
    r"\b(?:recent comments|leave a reply|up vote|trackback|permalink|read more|latest comments|bloggers|follow us|e mail updates|posted in|references|subscribe|author contributions)\b",
    re.IGNORECASE,
)
_OP = re.compile(r"[=<>≤≥∑∫^\u00d7÷]|\\\s*(?:frac|sum|int|sqrt)\b")
_EXPR = re.compile(r"(?<!\w)(?:[a-zA-Z]|\d+)\s*(?:[+\-*/^=<>≤≥]\s*(?:\d+|[a-zA-Z])\s*){2,}(?!\w)")
_FUNC = re.compile(r"\b[a-zA-Z_]\w{2,}\s*\(")

_BOILER = re.compile(
    r"recent comments|latest comments|posted by|mail updates|related articles|read more|"
    r"leave a reply|archive for|trackback|on .{0,32} …|… .{0,28} on |"
    r"order copies|thread index|message id|edited by|this wiki|from wikibooks|"
    r"copyright|published by|e - mails?|press release|ad are you|join date|reviewed by|"
    r"older edit|latest revision|order online|upcoming events|membership|references :",
    re.IGNORECASE,
)
_STRONG = re.compile(
    r"\b(?:theorem|prime\w*|variance\w*|experiment|induction|polynomial|factorization|probability|square|integer|inequality|proof|axiom|corollary|matrix|equation|geometry|lemma)\b",
    re.IGNORECASE,
)

_RELATED_TAIL = re.compile(r"(?im)(?:^\s*Answer this Question\s+Related Questions\b|^\s*Related Questions\s*$)")
_BOOK_TAIL = re.compile(r"(?im)^References\.\s+Index\.\s+(?:See More\s+)?(?=[^\n]{0,100}\b(?:PhD|Professor)\b)")
_SEARCH_HEADER = re.compile(r"(?im)\A[^\n]*\nNumber of results:\s*[\d,]+\s*\n")
_QUOTED_RUN = re.compile(r"(?m)(?:^Quote:\s*\n)(?P<body>(?:^[ \t]+\S[^\n]*\n|^\s*\n)+)")


def _comparison_text(text: str) -> str:
    # Short search hits can contain complete questions. Keep the entire listing.
    if _SEARCH_HEADER.search(text):
        return text
    for marker in (_RELATED_TAIL, _BOOK_TAIL):
        match = marker.search(text)
        if match:
            text = text[: match.start()]

    # Remove a forum quote only if the same wording occurs earlier in the source.
    def prior_quote(match: re.Match[str]) -> str:
        quote = " ".join(match["body"].split())
        earlier = " ".join(text[: match.start()].split())
        return "\n" if quote and quote in earlier else match[0]

    return _QUOTED_RUN.sub(prior_quote, text)


def _tokens(text: str) -> list[str]:
    text = html.unescape(text).replace("\u2212", "-")
    text = re.sub(r"\\(?:\[|\]|\(|\))|\$|\\(?:left|right)\b", " ", text)
    return _TOKEN.findall(_NOISE.sub(" ", text))


def _new_parts(a: list[str], b: list[str]) -> Iterator[tuple[int, int]]:
    # Match anywhere in the representative so reordered answers do not count.
    known = set(zip(b, b[1:], b[2:], b[3:], b[4:], strict=False))
    start = None
    for i in range(len(a) - 4):
        if tuple(a[i : i + 5]) not in known:
            if start is None:
                start = i
        elif start is not None:
            yield start, i
            start = None
    if start is not None:
        yield start, len(a) - 4


# Compare only complete, explicitly delimited revision bodies. A mismatch
# always keeps the original decision, including equation and field guards.
_REV = re.compile(r"(?im)^(?:(?:latest|current) )?revision as of \d{1,2}:\d{2}, \d{1,2} [a-z]+ \d{4}[ \t]*\r?$")
_ANGLE = str.maketrans("〈〉", "⟨⟩")


def _plain(text: str) -> str:
    return " ".join(text.translate(_ANGLE).split())


def _article(text: str) -> tuple[str, str] | None:
    if "difference between revisions" not in text[:350].lower():
        return None
    headers = list(_REV.finditer(text))
    if len(headers) != 1:
        return None
    title = text.strip().splitlines()[0].strip()
    m = re.fullmatch(r'Difference between revisions of "(.+)"', title, re.IGNORECASE)
    body = text[headers[0].end() :].strip()
    if len(body) < 300:
        return None
    return (m[1] if m else title, body)


def _revision_tokens(text: str) -> str:
    # Only normalize presentation commands with equivalent semantics.
    text = re.sub(r"\\(?:mathrm|text)\{\s*cis\s*\}", "cis", text)
    return _plain(text)


def _same_revision(x: str, y: str) -> bool:
    left, right = _article(x), _article(y)
    if not (left or right):
        return False

    def split(text: str, parsed: tuple[str, str] | None) -> tuple[str, str]:
        if parsed:
            return parsed
        title, _, body = text.strip().partition("\n")
        return title.strip(), body

    tx, a = split(x, left)
    ty, b = split(y, right)
    if tx != ty:
        return False
    if _revision_tokens(a) == _revision_tokens(b):
        return True
    b = re.sub(r"(?im)^The problems on this page are copyrighted by [^$\n?=]{1,160}\.\s*\Z", "", b)
    return _revision_tokens(a) == _revision_tokens(b)


# Require the remaining text to be present verbatim (up to whitespace).
def _same_body(x: str, y: str) -> str | None:
    x, y = x.replace("\r\n", "\n"), y.replace("\r\n", "\n")
    if _same_revision(x, y):
        return "revision"
    if _SEARCH_HEADER.search(x) or _SEARCH_HEADER.search(y):
        return None
    if any(c in x or c in y for c in "⟨⟩〈〉") and _plain(x) == _plain(y):
        return "angle_glyphs"

    return _same_page_body(x, y) or _same_publication(x, y) or _same_content_with_footer(x, y)


def _is_contained(body: str, y: str) -> bool:
    value = _plain(body)
    return len(value) >= 300 and value in _plain(y)


def _same_page_body(x: str, y: str) -> str | None:
    # Forum print view with an explicit duplicated title and date.
    lines = [s.strip() for s in x.splitlines() if s.strip()]
    if len(lines) > 2 and lines[0].endswith(" - Printable Version"):
        title = lines[0].removesuffix(" - Printable Version")
        if (
            lines[1].startswith(title + " - ")
            and re.search(r"\d+/\d+/\d+$", lines[1])
            and _is_contained(title + "\n" + "\n".join(lines[2:]), y)
        ):
            return "print_headers"
    # Only skip a recognized journal directory header with a matching result range.
    start = re.search(r"(?im)^You are looking at [\d,]+ - [\d,]+ of [\d,]+ items for", x)
    if (
        start
        and start.start() < 1300
        and "Journals" in x[: start.start()]
        and not re.search(r"[=?$\\]|\d", x[: start.start()])
        and _plain(start[0]) in _plain(y)
        and re.match(r"\s*• Refine by Access:", x[start.end() :])
        and _is_contained(x[start.end() :], y)
    ):
        return "journal_directory"
    return None


def _same_publication(x: str, y: str) -> str | None:
    # Hosted thesis citation field after a fully preserved abstract.
    if "\nAbstract\n" in x and "\nCitation\n" in x:
        body, _, tail = x.partition("\nCitation\n")
        title, _, info = body.partition("\n")
        pre, _, abstract = info.partition("\nAbstract\n")
        if (
            re.fullmatch(r"\s*Type\s+Thesis\s+Date\s+[\d-]+\s*", pre)
            and "doi.org/" in tail
            and len(tail) < 650
            and title.strip() in y
            and tail.strip().endswith("Scopus Count")
            and len(_plain(abstract)) >= 500
            and _plain(abstract) in _plain(y).replace("â€™", "\u2019")
        ):
            return "thesis_citation"
    # Bibliography-only variants: match the abstract and entire discussion
    # and require matching bibliographic identity at both ends.
    if "@ARTICLE{" in x and "@ARTICLE{" in y:
        keys = re.findall(r"(?i)@article\{([^,\s]+),", x)
        m = re.search(r"(?m)^[ \t]*Abstract\.\s*\n", x)
        if m and len(keys) == 2 and len(set(keys)) == 1 and keys[0] in y:
            main, sep, tail = x[m.start() :].partition("Read more by going to the full article:")
            if (
                sep
                and len(main) > len(x) * 0.55
                and len(tail) < 2000
                and "@ARTICLE{" in tail
                and _is_contained(main, y)
                and "@" in x[: m.start()]
                and not re.search(
                    r"(?im)^\s*theorem\b|\b(?:proof|exercise|solution|question|suppose|calculate|find)\b|[?$∫≤≥]",
                    tail + x[: m.start()],
                )
            ):
                return "bibliography"
    return None


def _same_content_with_footer(x: str, y: str) -> str | None:
    # Match only a trailing sign-in prompt, not actual comments.
    cut = re.search(r"(?im)^Comments\s+To leave a comment, please [^\n]{0,60}?sign in[^\n]{0,120}\.\s*\Z", x)
    if cut and _is_contained(x[: cut.start()], y) and "MathWorks" in x[cut.start() :] and "MathWorks" in y:
        return "signin"
    promo = re.compile(r"(?im)^\w+ Calculator is an online calculator to calculate [a-z ]{5,100}\.$")
    m = promo.search(x)
    if m and not promo.search(x, m.end()) and len(x) > 2000:
        keyword = m[0].split()[0]
        before, after = _plain(x[: m.start()]), _plain(x[m.end() :])
        if min(len(before), len(after)) > 100:
            _, found, rest = _plain(y).partition(before)
            if found:
                gap, end, _ = rest.partition(after)
                if (
                    end
                    and keyword.lower() + " calculator" in gap.lower()
                    and re.fullmatch(r"[a-zA-Z .,]{10,160}", gap)
                ):
                    return "calculator_blurb"
    return None


_STORE = re.compile(
    r"\b(?:compatible with|replacement|fits?|pack qty|bumper|brake pads|handlebar|axle bearing)\b", re.IGNORECASE
)


def clean_flags(text: str) -> list[int]:
    """Advisory only: queue for span cleanup, never discard the document."""
    if not re.search(r"(?im)^problem\s+\d+", text):
        return []
    return [
        i
        for i, s in enumerate(text.splitlines(), 1)
        if 20 <= len(s) <= 160
        and _STORE.search(s)
        and (re.search(r"\d", s) or "bumper" in s.lower())
        and not re.search(r"[=$\\?]", s)
        and (
            re.search(r"\b(?:19|20)\d\d\b|[A-Z]{2,}\d|\d+[A-Z]", s)
            or re.search(r"pack qty|bumper|brake pads|handlebar|axle bearing", s, re.IGNORECASE)
        )
    ]


# Extra content checks run before forum metadata/noise is discounted.
_RESULT = re.compile(
    r"\b(?:procedure|analysis|predict|estimat\w*|regression|likelihood|parameters?|confidence|statistic\w*)\b",
    re.IGNORECASE,
)


def _additional(part: str, n: int, fresh: int) -> str | None:
    if n < 12:
        return None
    low = part.lower()
    if (
        re.search(r"\b(?:simplify|expand|evaluate|factorize|solve)\b", low)
        and _OP.search(part)
        and len(re.findall(r"\d+", part)) >= 2
    ):
        return "exercise"
    if n < 35 or fresh < 5:
        return None
    return _substantive_addition(part, low)


def _substantive_addition(part: str, low: str) -> str | None:
    if (
        re.search(r"\b(?:question|how (?:can|do)|what (?:is|are)|explain how)\b", low)
        and "?" in part
        and re.search(r"\b(?:formula|distribution|regression|probability|equation|derivation|matrix|integral)\b", low)
    ):
        return "question"
    if re.search(r"\b(?:prove[sd]?|deduce|unprovable|implies|contradiction)\b", low) and re.search(
        r"[⊥→⇒]|tensor|theorem|lemma|axiom|contradiction|proof", low
    ):
        return "reasoning"
    if (
        re.search(r"\b(?:bug|error|mistake|incorrect|wrong|fix)\b", low)
        and re.search(r"\b(?:algorithm|function|code|implementation)\b", low)
        and re.search(r"\b(?:heap|vertex|increment|index|iteration|array|loop|stack|return)\b", low)
    ):
        return "implementation_correction"
    if (
        re.search(r"\b(?:divide|multiply|dividing|multiplying)\s+(?:\w+\s+)?by\b", low)
        and "%" in part
        and re.search(r"\d+ \. \d+", part)
    ):
        return "calculation"
    if re.search(r"\b(?:not the same as|in contrast to|unlike|differs from)\b", low) and re.search(
        r"\b(?:diameter|radius|measurement|angle|angular|velocity|magnitude|wavelength|units|variance|frequency|density)\b",
        low,
    ):
        return "definition"
    return None


def _missing_data(x: str, y: str) -> str | None:
    if re.search(r"(?i)\b(?:problem|exercise|figure|example)\s+\d+[-.]\d+", x) and re.search(
        r"(?i)\b(?:problem|exercise|figure|example)[ \t]+[.,]", y
    ):
        return "broken_reference"
    if not _RESULT.search(x):
        return None
    # A contiguous numeric table or a cluster of high-precision missing values.
    values = re.findall(r"(?<![\w.])(?:\d+\.\d{3,}|\.\d{3,})\b", x)
    if len(values) >= 3:
        missing = set(values) - set(re.findall(r"(?<![\w.])(?:\d+\.\d{3,}|\.\d{3,})\b", y))
        if len(missing) >= 3:
            return "numeric_table"
    for m in re.finditer(r"(?<!\w)(?:[+-]?\d+(?:\.\d+)?\s+){12,}", x):
        if m[0].count(".") >= 2 and _plain(m[0]) not in _plain(y):
            return "numeric_table"
    return None


def _check_body_coverage(member: Mapping[str, str], parent: Mapping[str, str]) -> _Decision:
    # The pipeline applies the shared gate and field checks before this hook.
    x, y = member["text"], parent["text"]
    result = _compare_token_windows(member, parent)
    if max(len(x), len(y)) > _MAX_VERIFY_CHARS or x in y:
        return result
    if result[0] == "decline":
        matched = _same_body(x, y)
        if matched:
            return "propose_drop", "math_same_" + matched, {}
        return result
    if result[0] != "propose_drop":
        return result
    reason = _missing_data(x, y)
    if reason:
        return "review", "math_" + reason, {}
    return result


def _window_kind(part: str, n: int, fresh: int, ops: bool) -> str | None:
    number = bool(re.search(r"\d", part))
    kind = None
    if (
        n >= 16
        and _TASK.search(part)
        and (
            ops
            or re.search(
                r"how many|your task|quiz yourself|learners will|what is|exercise \d|求解|已知",
                part,
                re.IGNORECASE,
            )
        )
    ):
        kind = "task"
    elif n >= 12 and (
        (
            _CODE.search(part)
            and (ops or re.search(r"\bindentation\b|_ \w+ _|[;{}]|lambda |def \w+ \(", part, re.IGNORECASE))
        )
        or len(_FUNC.findall(part)) >= 3
    ):
        kind = "code"
    elif (
        n >= 12
        and _PROOF.search(part)
        and (
            ops
            or re.search(
                r"power series|complexity|logn|log n|relative speed|[0-9] [+\-*/] [0-9]|proof by|analytici",
                part,
                re.IGNORECASE,
            )
        )
    ):
        kind = "derivation"
    elif n >= 18 and ops and (part.count("=") >= 2 or ("=" in part and fresh >= 4)):
        kind = "formula"
    elif n >= 26 and _STRONG.search(part) and fresh >= 5 and (number or n >= 45):
        kind = "section"
    return kind


def _boilerplate_window(part: str, n: int) -> bool:
    if (part.count("|") >= 4 and "wiki" in part.lower()) or part.count("…") >= 3:
        return True
    if re.search(r"attach files to|before you peek at the solution", part, re.IGNORECASE):
        return True
    return bool(
        (_BOILER.search(part) or (_LINKS.search(part) and not _OP.search(part)))
        and not (
            n >= 50
            and (part.count("=") >= 2 or re.search(r"\b(?:lemma|theorem|proof|corollary)\b", part, re.IGNORECASE))
        )
    )


def _compare_token_windows(member: Mapping[str, str], parent: Mapping[str, str]) -> _Decision:
    x, y = member["text"], parent["text"]
    if x == y or x in y:
        return "propose_drop", "direct_containment", {}
    if max(len(x), len(y)) > _MAX_VERIFY_CHARS:
        return "review", "math_long_document", {}
    x, y = _comparison_text(x), _comparison_text(y)
    a, b = _tokens(x), _tokens(y)
    if a == b:
        return "propose_drop", "direct_containment", {}
    words = {t.lower() for t in b}
    uncertainty = None
    for i, j in _new_parts(a, b):
        n = j - i
        part = " ".join(a[i : j + 4])
        evidence = {"new_windows": n, "offset": i}
        fresh = len({t.lower() for t in a[i : j + 4] if len(t) >= 4 and t.lower() not in words})
        extra = _additional(part, n, fresh)
        if extra:
            return "decline", "math_extra_" + extra, evidence
        if _boilerplate_window(part, n):
            continue
        ops = bool(re.search(r"[=≤≥∑∫^\u00d7÷]|\\\s*(?:frac|sum|int|sqrt)\b", part))
        if re.search(r"\b(?:PM|AM|Joined|Quote)\b", part) and n < 45 and not re.search(r"[=^].*[=^]", part):
            continue
        kind = _window_kind(part, n, fresh, ops)
        if kind:
            return "decline", "math_unique_" + kind, evidence
        if n >= 5 and ops and re.search(r"\d", part) and not _LINKS.search(part):
            uncertainty = evidence
    return _check_equations(x, y, b, uncertainty)


def _check_equations(x: str, y: str, b: list[str], uncertainty: dict[str, int] | None) -> _Decision:
    # A changed compact equation may create only a few new windows.
    # Check against the whole representative, not just its aligned paragraph.
    compact = "".join(b)
    for eq in re.findall(
        r"(?<!\w)[a-zA-Z]\s*\^?\s*\d?\s*[+\-]\s*\d+[a-zA-Z]?(?:\s*[+\-]\s*\d+)?\s*=\s*[-+]?\d+(?![\w.])", x
    ):
        if re.sub(r"\s", "", eq) not in compact:
            return "review", "math_changed_equation", {}
    if uncertainty and {re.sub(r"\s", "", v) for v in _EXPR.findall(x) if re.search(r"[a-zA-Z=]", v)} - {
        re.sub(r"\s", "", v) for v in _EXPR.findall(y)
    }:
        return "review", "math_changed_expression", uncertainty
    return "propose_drop", "direct_containment", {}


# Math preprocessing. These hooks run on the training text before hashing.
# They deliberately do not use _comparison_text (comparison-only truncation).

# Each alternative requires either "form ... where", or comma + comma/and/then.
# Fast literal starting set avoids Unicode word boundary checks at every offset.
_GAP_HINT = re.compile(r"[fF](?i:orm\s*,?\s*where\b)|,\s*(?:,|(?i:and\s+[.,;]|then\b))")
_GAP = re.compile(
    r"\bwhere\s*,\s*(?:(?:,\s*)+|and\s+)[.,;]"
    r"|\b(?:of the form|the following form)\s*(?:,\s*)?where\b"
    r"|\bif\s*,\s*then\b(?!\s*,\s*else\b)",
    re.IGNORECASE,
)
_EMPTY_TEX = re.compile(r"\\\(\s*\\\)|\\\[\s*\\\]|\[math\]\s*\[/math\]", re.IGNORECASE)
_FOOTERS = frozenset(
    {
        "Leave a Reply",
        "Leave a Comment",
        "Leave a Reply Cancel reply",
        "Leave a Comment Cancel reply",
        "Comments are closed.",
        "This site uses Akismet to reduce spam. Learn how your comment data is processed.",
        "You must be logged in to post a comment.",
    }
)
_NAV = ("Answer This Question", "Related Questions")
_CONFIRM = "You've already chosen the best response."


def normalize(text: str, payload: Mapping[str, object]) -> dict[str, object]:
    """Normalize transport characters while preserving mathematical layout."""
    del payload
    # Keep standalone CR, Unicode minus, math delimiters and indentation.
    out = text.lstrip("\ufeff")
    if not out.strip():
        out = text
    bom = len(text) - len(out)
    crlf = out.count("\r\n") if "\r\r\n" not in out else 0
    if crlf:
        out = out.replace("\r\n", "\n")
    return {
        "text": out,
        "keep": True,
        "reason": "math_layout" if out != text else "math_unchanged",
        "evidence": {"leading_bom": bom, "crlf": crlf},
    }


_TAIL_UI = frozenset(line.casefold() for line in _FOOTERS) | {
    "leave comment",
    "your email address will not be published. required fields are marked *.",
    "your email address will not be published. required fields are marked *",
}
_REPLY_TO = re.compile(r"leave a reply to ([^\W\d_]+(?: [^\W\d_]+){0,3}) cancel reply", re.IGNORECASE)


def _is_footer(line: str) -> bool:
    line = line.rstrip(" \t")
    if len(line) > 128:
        return False
    if line.casefold() in _TAIL_UI:
        return True
    match = _REPLY_TO.fullmatch(line)
    return bool(match and 2 <= len(match[1]) <= 64 and not _TASK.search(match[1]) and not _STRONG.search(match[1]))


_COMMENT_COUNT = re.compile(r"^\{?\s*\d+\s+comments?\b", re.IGNORECASE)
_COMMENT_AUTHOR = re.compile(r"^.{1,75}\bsays:\s*$", re.IGNORECASE)
_DISPLAY_SPACE = re.compile(r"^\s*\$\$[^\n$]+\$\$\s*$")


def _has_tilde_fence(raw: list[str]) -> bool:
    # Tildes inside a single-line display equation can denote math spacing.
    return any("~~~" in line and not _DISPLAY_SPACE.fullmatch(line) for line in raw)


def _comment_control(raw: list[str], ids: list[int], end: int) -> bool:
    line = raw[ids[end - 1]]
    key = line.strip(" \t").casefold()
    if key == "cancel reply":
        return (
            end > 1
            and end < len(ids)
            and _COMMENT_COUNT.match(raw[ids[end - 2]].strip()) is not None
            and _is_footer(raw[ids[end]])
        )
    if key == "leave a reply" and line.startswith(" "):
        # Require an identifiable comment author and a matching reply indent.
        recent = [raw[i] for i in ids[max(0, end - 9) : end - 1]]
        pad = line[: len(line) - len(line.lstrip(" "))]
        return (
            bool(recent)
            and recent[-1].startswith(pad)
            and any(_COMMENT_AUTHOR.fullmatch(v.strip()) for v in recent)
            and not any(_CODE.search(v) for v in recent)
        )
    return False


def _ui_lines(text: str, raw: list[str], ids: list[int]) -> tuple[set[int], int]:
    # Only literal UI strings, never arbitrary lines following a heading.
    if (
        "```" in text
        or ("~~~" in text and _has_tilde_fence(raw))
        or "\\begin{verbatim" in text
        or "\\begin{lstlisting" in text
        or ("<" in text and "<pre" in text.lower())
    ):
        return set(), 0
    end = len(ids)
    while end and (_is_footer(raw[ids[end - 1]]) or _comment_control(raw, ids, end)):
        end -= 1
    for seq in ((*_NAV, "More Related Questions"), _NAV):
        if end >= len(seq) and tuple(raw[i].rstrip(" \t") for i in ids[end - len(seq) : end]) == seq:
            end -= len(seq)
            break
    remove = set(ids[end:])
    pairs = []
    if "OpenStudy" in text and _CONFIRM in text:
        pairs = [(i, j) for i, j in pairwise(ids) if raw[i].strip() == "Best Response" and raw[j].strip() == _CONFIRM]
        if len(pairs) >= 3:
            remove.update(i for pair in pairs for i in pair)
    return remove, len(pairs) if len(pairs) >= 3 else 0


_MISSING_SLOT = re.compile(
    r"\b(?:substitute\s+in\s+for\s+and\s+solve|(?:rewrite|rewritten|write)\s+(?:the\s+)?(?:equation|expression)\s+as\s+[.]"
    r"|divide\s+(?:each|every)\s+term\s+by\s+and\s+simplify|(?:is|are|be|support)\s+equal\s+to[ \t]+,(?!\s*(?:or|nor|and|um)\b)"
    r"|(?:the\s+)?solutions?\s+(?:is|are)[ \t]+[.])",
    re.IGNORECASE,
)

# Reject impossible suffixes
# before running the more expensive Unicode expression.
_SLOT_WORDS = ("equal to", "equation as", "expression as", "substitute", "divide", "solution")
_DOT_ENDINGS = tuple(
    chr(i) + "."
    for i in (*range(33), 133, 160, 5760, *range(8192, 8203), 8232, 8233, 8239, 8287, 12288)
    if chr(i).isspace()
)


# A dot-ending slot ends in "as", "is" or "are". A comma slot ends
# in "to". Keep Unicode whitespace and the long s accepted by re.I.
_SLOT_SUFFIX = re.compile(r"to[ \t]+,|(?:is|are|as)\s+\.")
_SLOT_PUNCTUATION = re.compile(r"(?:to|by)[ \t]+[.,;?!]")


def _slot_count(text: str, low: str | None = None) -> int:
    if low is None:
        low = text.lower()
    if not any(w in low for w in _SLOT_WORDS):
        return 0
    # re.I also accepts dotted/dotless i and long s. Do not shortcut those.
    if not (
        " ," in text
        or "\t," in text
        or "substitute" in low
        or "divide" in low
        or "\u0130" in text
        or "\u0131" in text
        or "\u017f" in text
        or ("." in text and any(s in text for s in _DOT_ENDINGS))
    ):
        return 0
    if not (
        ("substitute" in low and "solve" in low)
        or ("divide" in low and "simplify" in low)
        or "\u0130" in text
        or "\u0131" in text
        or "\u017f" in text
        or _SLOT_SUFFIX.search(low)
    ):
        return 0
    return len(_MISSING_SLOT.findall(text))


# Suspicious source syntax is evidence only. Never invent an operand or
# insert a backslash into the training text.
_SLOT_END = re.compile(r"\b(?:is given by[ \t]+[.,;?!]|(?:is|are) equal to[ \t]+[.;?!])(?=\s|$)", re.IGNORECASE)
_EMPTY_FRACTION = re.compile(r"\\[dt]?frac\s*\{\s*\}\s*\{\s*\}")
_BARE_COMMAND = re.compile(
    r"(?<![\\a-zA-Z])(?:frac\{[^{}\n]{1,50}\}\{|sqrt\{[^{}\n]{1,50}\}|"
    r"begin\{(?:align|equation|array|matrix)\}|mathbf\{[^{}\n]{1,30}\})"
)
_REVIEW_MATH_SPAN = re.compile(r"(?<!\\)\$[^$\n]{3,500}\$|\\\([^\n]{3,500}?\\\)|\\\[[^\n]{3,500}?\\\]")


_SPLIT_TEX = re.compile(r"\\(?<!\\\\)[ \t\r\n]{1,128}(?:[dt]?frac|sqrt|mathbf|mathrm|begin)\{")
_ORPHAN_FRAC = re.compile(r"(?<![\\a-zA-Z])(?:[dt]?frac)\{[^{}\n]{1,80}\}\{[^{}\n]{1,80}\}")
_ORPHAN_ROMAN = re.compile(r"(?<![\\a-zA-Z])mathrm\{[a-zA-Z]{1,16}\}")
_RESULT_HOLE = re.compile(
    r"\b(?:we (?:get|obtain)|solve for)[ \t]+[.,](?=\s|$)"
    r"(?!\s*(?:\$|\\[([]|\\(?:begin|frac|dfrac)\b|\[math\]|[a-z0-9]\s*[=<>]))",
    re.IGNORECASE,
)
_OTHER_HOLE = re.compile(
    r"\b(?:for any|let|have|if|where|when|equation with|form|obtain|choose|find|solve for)[ \t]+[.,;](?=\s|$)",
    re.IGNORECASE,
)


def _unescaped_candidate(text: str, token: str) -> bool:
    # Literal counts are only a necessary condition. Let the original
    # patterns check boundaries, argument syntax and nested commands.
    return text.count(token) > text.count("\\" + token)


def _flag_missing_results(text: str, low: str, flags: dict[str, object]) -> None:
    if " ." in text or " ," in text or "\t." in text or "\t," in text:
        possible = (
            "we get" in low
            or "we obtain" in low
            or "solve for" in low
            or "\u0130" in text
            or "\u0131" in text
            or "\u017f" in text
        )
        holes = list(_RESULT_HOLE.finditer(text)) if possible else []
        if (
            (holes and ("gap_watch" in flags or "gap_high" in flags))
            or len(holes) > 1
            or any(
                _OTHER_HOLE.search(text[max(0, h.start() - 180) : h.start()])
                or _OTHER_HOLE.search(text[h.end() : h.end() + 180])
                for h in holes
            )
        ):
            flags["result_slot_watch"] = len(holes)


def _additional_warnings(text: str, flags: dict[str, object], low: str) -> None:
    # Ignore fenced examples without weakening the existing review flags.
    if any(
        token in text for token in ("\x60\x60\x60", "~~~", "\\begin{verbatim", "\\begin{lstlisting", "<pre")
    ) and re.search(r"(?im)^[ \t]*(?:\x60{3,}|~{3,})|\\begin\{(?:verbatim|lstlisting)|<pre\b", text):
        return

    if "\x60" in text:
        text = re.sub(r"\x60[^\x60\n]*\x60", " CODE ", text)
    _flag_missing_results(text, low, flags)
    if "{" not in text:
        return
    if "\\" in text:
        split = sum(1 for _ in _SPLIT_TEX.finditer(text))
        if split:
            flags["split_tex_command_watch"] = split
    _flag_bare_commands(text, flags)


def _flag_bare_commands(text: str, flags: dict[str, object]) -> None:
    # A single plain-text sqrt is not sufficient evidence of a lost escape.
    if "lost_tex_escape_watch" not in flags:
        bare = 0
        if any(_unescaped_candidate(text, t) for t in ("frac{", "dfrac{", "tfrac{")):
            for m in _ORPHAN_FRAC.finditer(text):
                if not text[max(0, m.start() - 129) : m.start()].rstrip(" \t\r\n").endswith("\\"):
                    bare += 1
        if "\\mathrm{" in text and _unescaped_candidate(text, "mathrm{"):
            bare += sum(
                1
                for span in _REVIEW_MATH_SPAN.finditer(text)
                for m in _ORPHAN_ROMAN.finditer(span[0])
                if not span[0][: m.start()].rstrip().endswith("\\")
            )
        if bare:
            flags["bare_tex_command_watch"] = bare


def _flag_formula_slots(text: str, low: str, flags: dict[str, int]) -> None:
    if (
        (("equal to" in low or "given by" in low) and _SLOT_PUNCTUATION.search(low))
        or "\u0130" in text
        or "\u0131" in text
    ):
        n = sum(1 for _ in _SLOT_END.finditer(text))
        if n:
            flags["formula_slot_watch"] = n


def _formula_warnings(text: str, low: str | None = None) -> dict[str, int]:
    flags = {}
    if low is None:
        low = text.lower()
    _flag_formula_slots(text, low, flags)
    if "{" not in text:
        return flags
    if "frac" in text:
        n = sum(1 for _ in _EMPTY_FRACTION.finditer(text))
        if n:
            flags["empty_fraction_watch"] = n
    if any(_unescaped_candidate(text, t) for t in ("frac{", "sqrt{", "mathbf{", "begin{")):
        hits = list(_BARE_COMMAND.finditer(text))
        if hits:
            if len(hits) >= 3 and "\\" not in text:
                flags["lost_tex_escape_watch"] = len(hits)
            else:
                n = sum(1 for span in _REVIEW_MATH_SPAN.finditer(text) for _ in _BARE_COMMAND.finditer(span[0]))
                if n:
                    flags["lost_tex_escape_watch"] = n
    return flags


def _math_review(text: str, lines: list[str]) -> dict[str, object]:
    flags = {}
    if "\ufffd" in text:
        flags["replacement_char"] = text.count("\ufffd")
    low = text.lower()
    if "\\(" in text or "\\[" in text or "[math]" in low:
        empty = len(_EMPTY_TEX.findall(text))
        if empty:
            flags["empty_math_span"] = empty
    may_gap = ("where" in low and ("form" in low or "," in text)) or ("then" in low and "," in text)
    gaps = [m[0].lower() for m in _GAP.finditer(text)] if may_gap and _GAP_HINT.search(text) else []
    if gaps:
        high = len(gaps) >= 2 and any(g.startswith(("if", "where")) for g in gaps)
        flags["gap_high" if high else "gap_watch"] = len(gaps)
    if lines and len(set(lines)) < 0.4 * len(lines):
        mass = sum(
            (n - 1) * len(s)
            for s, n in Counter(lines).items()
            if n > 1 and len(s) >= 45 and sum(c.isalpha() for c in s) >= 12
        )
        ratio = mass / max(1, sum(map(len, lines)))
        flags["repeat_high" if ratio >= 0.50 else "repeat_watch"] = round(ratio, 5)
    hits = _slot_count(text, low)
    if hits:
        flags["missing_formula_watch"] = hits
    flags.update(_formula_warnings(text, low))
    _additional_warnings(text, flags, low)
    ad = clean_flags(text) if "problem" in low else []
    if ad:
        flags["possible_ad_lines"] = ad[:20]
    return flags


def clean(text: str, payload: Mapping[str, object]) -> dict[str, object]:
    """Remove recognized controls and report possible formula damage without discarding the record."""
    del payload
    raw = text.split("\n")
    ids = [i for i, line in enumerate(raw) if line.strip()]
    remove, pairs = _ui_lines(text, raw, ids)
    # Avoid treating a quoted example or an empty remnant as usable cleanup.
    if remove and sum(len(raw[i].strip()) for i in ids if i not in remove) < 80:
        remove, pairs = set(), 0
    out = "\n".join(line for i, line in enumerate(raw) if i not in remove) if remove else text
    flags = _math_review(out, [raw[i].strip() for i in ids if i not in remove])
    evidence = {
        "footer_lines": len(remove) - 2 * pairs,
        "forum_pairs": pairs,
        "removed_count": len(remove),
        "first_lines": [i + 1 for i in sorted(remove)[:24]],
        "review": flags,
    }
    return {
        "text": out,
        "keep": True,
        "evidence": evidence,
        "reason": "math_ui_only" if remove else ("math_review" if flags else "math_unchanged"),
    }


# Only compare complete article bodies. Do not discard arbitrary introductions.
_ARCHIVE = re.compile(r"^(?:Posts (?:about |from |Tagged )|Archive for |on$)", re.IGNORECASE)
_FEEDBACK = re.compile(
    r"(?im)^(?:\s*(?:one|\d+) (?:thoughts?|responses?|comments?)(?: (?:on|to|for)\b|[ \t]*$)|[^\n]{0,35}\d{4} at \d\d?:\d\d)"
)


def _article_copy(short: str, full: str) -> bool:
    if len(short) >= len(full) or not _FEEDBACK.search(full):
        return False
    lines = [s.strip() for s in short.splitlines() if s.strip()]
    if not lines:
        return False
    if _ARCHIVE.match(lines[0]):
        lines = lines[1:]
        if lines and _ARCHIVE.match(lines[0]):
            lines = lines[1:]
    core = " ".join(" ".join(lines).split())
    return len(core) >= max(300, 0.8 * len(" ".join(short.split()))) and core in " ".join(full.split())


_FACE = re.compile(r"(?<!\S):[-]?[()](?!\S)")
_EDIT_STAMP = re.compile(
    r"Last edited by [^;\n]{1,80}; [A-Za-z]{3,9} \d{1,2}(?:st|nd|rd|th)? \d{4} at \d{1,2}:\d{2} [AP]M\."
)


def _forum_math_key(line: str) -> tuple[str, str] | None:
    # Comparison only. Preserve the exact expression and all prose words.
    if line.count("$") < 2 or line.count("$") % 2 or "\\$" in line:
        return None
    prefix, _, tail = line.rpartition("$")
    if any(ch in tail for ch in "\\^=<>~{}[]\x60") or not re.search(r"[A-Za-z]{3,}", tail):
        return None
    tail = re.sub(r"(?<=[!?])\s+:-?\)\s+\)(?=\s+-[A-Za-z]+$)", "", tail)
    return prefix, " ".join(_FACE.sub(" ", tail).split())


def _lost_detail(x: str, y: str) -> str | None:
    # Restrict formula repair to matching article titles and corresponding damaged tokens.
    title = x.strip().partition("\n")[0].strip()
    if title and title == y.strip().partition("\n")[0].strip():
        for token in set(re.findall(r"\\(?:sqrt|frac|binom|times)(?:\d+|\{[^{}\n]{1,32}\})", x)):
            if token not in y and re.search(r"(?<![\\A-Za-z])" + re.escape(token[1:]), y):
                return "damaged_tex"
        for op in re.findall(r"\b(?:sqrt|log|exp|abs)\(([A-Za-z]\w{2,}\()", x):
            if op in y and not re.search(r"\b(?:sqrt|log|exp|abs)\(" + re.escape(op), y):
                return "missing_operator"
    return _missing_feedback(x, y)


def _missing_feedback(x: str, y: str) -> str | None:
    if not _FEEDBACK.search(x):
        return None
    common = " ".join(y.split())
    plain = common.replace("\\", "")
    for para in re.split(r"\n[ \t]*\n", x):
        line = " ".join(para.split())
        if len(line) < 30 or line in common or line in plain or _EDIT_STAMP.fullmatch(line):
            continue
        key = _forum_math_key(line)
        if (
            key
            and key[0] in common
            and any(key == _forum_math_key(" ".join(other.split())) for other in re.split(r"\n[ \t]*\n", y))
        ):
            continue
        if re.search(
            r"(?i)\b(?:correction|correct formula|should be|instead of|typo|mistake|incorrect)\b", line
        ) and re.search(r"[\w)]+\s*(?:[*/^=]|\+)\s*[\w(]|\\(?:frac|sum)|\b[a-z]\d\b", line):
            return "technical_correction"
        if (
            re.search(r"\\(?:sum|int|prod|frac|lim)(?![a-zA-Z])", line)
            and line.count("$") >= 2
            and any("=" in z and "\\" in z and " ".join(z.split()) not in common for z in para.splitlines())
        ):
            return "additional_derivation"
        if (
            "?" in line
            and re.search(r"(?i)\b(?:generaliz\w*|what if|extend\w*)\b", line)
            and re.search(r"(?i)\b(?:solutions?|problem|equation|outcomes?|theorem|case)\b", line)
        ):
            return "additional_question"
    return None


def _prefer_detail(x: str, y: str) -> bool:
    if max(len(x), len(y)) > _MAX_VERIFY_CHARS or x in y:
        return False
    return bool(_lost_detail(x, y) or _article_copy(y, x))


def _check_detail_loss(member: Mapping[str, str], parent: Mapping[str, str]) -> _Decision:
    verdict, reason, evidence = _check_body_coverage(member, parent)
    x, y = member["text"], parent["text"]
    if verdict == "propose_drop" and max(len(x), len(y)) <= _MAX_VERIFY_CHARS and x not in y:
        loss = _lost_detail(x, y)
        if loss:
            return "decline", "math_preserve_" + loss, {}
    return verdict, reason, evidence


# Domain-only verification. No edits to the training text or the shared gate.
_TASK_HEAD = re.compile(
    r"(?i)^(graph|solve|find|identify|convert|evaluate|factor|simplify|expand|differentiate|integrate|calculate|prove|determine|compute|multiply|divide|subtract|rewrite|what is|how (?:many|much))\b|^(?:求|解方程|计算|证明)"
)
_UNIT_HEAD = re.compile(r"(?i)^convert\s+(\S+)\s+(?:to|into|→)\s+(\S+)")
_API_HEAD = re.compile(r"^[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*){2,}$")
_ROUTINE = re.compile(r"(?im)^\s*(?:recursive\s+)?(?:subroutine|function)\s+([a-z][a-z0-9_]*)\s*\(")
_TYPES = re.compile(
    r"(?im)^[ \t]*(double precision|double complex|complex(?:\*\d+)?|real(?:\*\d+)?|integer(?:\*\d+)?)\s+([a-z_]\w*)\b"
)
_CORRECTION = re.compile(r"(?i)\b(?:bug|typo|correction|incorrect|wrong|mistake|should be|instead of)\b")
_REPLY = re.compile(
    r"(?i)\b(?:resulting in|my solution|the answer is|we obtain|this gives|it follows that|I get|I worked out)\b"
)
_MATH_REPLY = re.compile(
    r"\$[^$\n]{1,160}\$|\\(?:sum|frac|int|prod)\b|(?:\(\d+(?:[ ,]+\d+)+\)){2,}|(?:[a-zA-Z0-9)]\s*=\s*[-+(\w])"
)
_FORUM = re.compile(
    r"(?im)^\s*(?:\d+ comments?\s*»|(?:last edited by|re: )|[A-Za-z]{3} \d{1,2}(?:st|nd|rd|th)? \d{4}, \d\d?:\d\d [AP]M)"
)


def _head(t: str) -> str:
    return " ".join(t.strip().partition("\n")[0].split())


def _title_parts(h: str) -> str:
    h = re.split(r"(?i)\s+-\s+math(?:master|\s+solver|\s+online|\s+help)\b", h)[0]
    return h.translate(str.maketrans("\u2212\u00d7÷", "-*/")).strip()


# Compare only. Never rewrite stored text, signatures or scores.
_COURSE_ID = re.compile(r"^([A-Z]{2,6}[- ]?\d{3,4})\b", re.IGNORECASE)
_PAPER = re.compile(r"\([^()\n]{1,100}\bet al\.?,?\s*(?:19|20)\d{2}[a-z]?\)", re.IGNORECASE)
_TRIG_EQ = re.compile(r"Solve for \? (sin|cos|tan|cot|csc|sec)\((theta|x|t)\)(=[+-]?\d+(?:/\d+)?)")
_INTERCEPT_EQ = re.compile(r"Find the X and Y Intercepts (y|f\(x\))(=[0-9x+*/().^ -]+)")


def _source_conflict(x: str, y: str, a: str, b: str) -> bool:
    if a == b:
        return False
    p, q = _COURSE_ID.match(a), _COURSE_ID.match(b)
    if p and q and p[1].upper() != q[1].upper():
        # A short title may abbreviate the same class. Require matching week,
        # same number and a shared course identifier inside the actual body.
        def course(h: str) -> re.Match[str] | None:
            return re.fullmatch(r"([a-z]{2,6})[ -]?(\d{3,4}) week (\d+)(?: assignment)?", h, re.IGNORECASE)

        course_left, r = course(a), course(b)
        if course_left and r and course_left.groups()[1:] == r.groups()[1:]:
            bx, by = (" ".join(t.strip().partition("\n")[2].split()) for t in (x, y))

            def ids(t: str) -> set[str]:
                return set(re.findall(r"\b[A-Z]{2,6}[ -]?" + course_left[2] + r"\b", t[:250]))

            if len(bx) > 300 and len(by) > 300 and ids(bx) & ids(by) and (bx in by or by in bx):
                return False
        return True
    if _PAPER.search(a) and _PAPER.search(b):
        return True
    return _question_context_differs(x, y, a, b)


def _question_context_differs(x: str, y: str, a: str, b: str) -> bool:
    if all("Want Answer 0" in t[:450] for t in (x, y)):
        # Empty instructions and truncated help headings add no operands.
        vague = r"(?:perform (?:the )?indicated (?:operation|calculation)|(?:[a-z]+ )?i (?:do not|don.t) know how to)[.?! ]*"
        for h, t, u in ((a, x, y), (b, y, x)):
            body = " ".join(t.strip().partition("\n")[2].split())
            if re.fullmatch(vague, h, re.IGNORECASE) and len(body) >= 300 and body in " ".join(u.split()):
                return False
        return min(len(a), len(b)) >= 12 and a.casefold() not in y.casefold() and b.casefold() not in x.casefold()
    return False


def _article_key(text: str, title: str) -> str | None:
    h, _, body = text.strip().partition("\n")
    suffix = h.strip()[len(title) :]
    suffix = suffix.removesuffix(title)
    if suffix and not re.fullmatch(r" (?:-|\|) [A-Za-z][A-Za-z .&'-]{1,65}", suffix):
        return None
    body = re.sub(r"\n\s*\d{4}-\d{2}-\d{2}\s*\Z", "", body)
    body = re.sub(r"(?m)^[ \t]*(?:Story continues[ \t]*$|\u2022[ \t]+)", "", body)
    return " ".join(body.split())


def _same_task(x: str, y: str, a: str, b: str) -> bool:
    # Identical tokens across a line wrap, without joining distinct tokens.
    if " ".join(x.split()) == " ".join(y.split()):
        return True
    short, long = sorted((a, b), key=len)
    if len(short) >= 25 and long.startswith(short) and short.endswith("?"):
        left, right = _article_key(x, short), _article_key(y, short)
        if left and len(left) > 500 and left == right:
            return True
    ta, tb = _title_parts(a), _title_parts(b)
    for pattern in (_TRIG_EQ, _INTERCEPT_EQ):
        p, q = pattern.fullmatch(ta), pattern.fullmatch(tb)
        if not p or not q or p.groups()[:-2] != q.groups()[:-2] or p.groups()[-1] != q.groups()[-1]:
            continue
        if p.groups()[-2] == q.groups()[-2]:
            continue

        # Remove only an exact repeated heading at the end. Preserve all other math.
        def solution(text: str, title: str) -> str:
            lines = text.strip().splitlines()[1:]
            if lines and lines[-1].strip() == title:
                lines.pop()
            return " ".join(" ".join(lines).split())

        first, second = solution(x, ta), solution(y, tb)
        if len(first) >= 120 and first == second and not re.search(r"\b(?:theta|x|t|y)\s*[=<>]|\bf\(x\)", first):
            return True
    return False


def _distinct(x: str, y: str) -> str | None:
    a, b = _head(x), _head(y)
    if _source_conflict(x, y, a, b):
        return "source_context"
    aa, bb = _title_parts(a), _title_parts(b)
    u, v = _UNIT_HEAD.match(a), _UNIT_HEAD.match(b)
    if u and v and u.groups() != v.groups():
        return "unit_direction"
    if (
        aa != bb
        and _TASK_HEAD.search(aa)
        and _TASK_HEAD.search(bb)
        and any(re.search(r"\d|[=^<>±∫≤≥√]|\\(?:frac|sum)", h) for h in (aa, bb))
        and not _same_task(x, y, a, b)
    ):
        return "task_arguments"

    if a != b and (
        ("By OpenStax (Page " in a and "By OpenStax (Page " in b)
        or all("Fields Medal" in v[:250] and "Home" in v[:150] for v in (x, y))
    ):
        return "lesson"
    return _distinct_api(x, y, a, b)


def _distinct_api(x: str, y: str, a: str, b: str) -> str | None:
    if a != b and _API_HEAD.fullmatch(a) and _API_HEAD.fullmatch(b) and a.split(".")[0] == b.split(".")[0]:
        return "api"
    u, v = _ROUTINE.search(x[:2048]), _ROUTINE.search(y[:2048])
    if u and v:
        if u[1].lower() != v[1].lower():
            return "routine"
        p = {name.lower(): kind.lower() for kind, name in _TYPES.findall(x[:4096])}
        if any(name.lower() in p and p[name.lower()] != kind.lower() for kind, name in _TYPES.findall(y[:4096])):
            return "numeric_type"
    return None


def _reply_delta(x: str, y: str) -> str | None:
    if not _FORUM.search(x):
        return None
    common = " ".join(y.split())
    for para in re.split(r"\n[ \t]*\n", x):
        line = " ".join(para.split())
        if len(line) < 22 or line in common or not (_CORRECTION.search(line) or _REPLY.search(line)):
            continue
        if line.lower().startswith(("quote:", "last edited by", "pingback by")):
            continue
        if any(v[0] not in common for v in _MATH_REPLY.finditer(line)):
            return "technical_reply"
    return None


def _covered_body(short: str, full: str) -> bool:
    # Exact directional coverage only. Never trim a problem, formula or code heading.
    if len(short) > len(full) + 180:
        return False
    part = " ".join(short.split())
    if len(part) < 300:
        return False
    whole = " ".join(full.split())
    if part in whole:
        return True
    h, _, body = short.strip().partition("\n")
    body = " ".join(body.split())
    if len(body) < max(300, 0.94 * len(part)) or body not in whole:
        return False
    if h.strip() == _head(full) or h.strip() in whole:
        return True
    return not (
        len(h) > 120
        or _TASK_HEAD.search(h)
        or re.search(r"[=^<>$\\∫≤≥√?]|(?:\d\s*[-+*/]\s*\d)", h)
        or _API_HEAD.fullmatch(h)
    )


def _forum_duplicate(x: str, y: str) -> bool:
    if _head(x) != _head(y) or not (_EDIT_STAMP.search(x) or "Last edited by " in x or "Last edited by " in y):
        return False

    def core(t: str) -> str:
        return " ".join(
            " ".join(
                re.sub(r"^([A-Za-z]+) \((?:Angry|Smile|Sad|Happy)\) ", r"\1 ", line.strip())
                for line in t.splitlines()
                if not _EDIT_STAMP.fullmatch(line.strip())
            ).split()
        )

    return core(x) == core(y)


_CURRENT_LINE = re.compile(r"(?m)^Current revision[ \t]*\r?$")


def _current_page(text: str) -> tuple[str, str] | None:
    # Only the explicit diff view with one current revision and a stable page title.
    if "(Difference between revisions)" not in text[:600] or "Current revision" not in text:
        return None
    markers = list(_CURRENT_LINE.finditer(text))
    if len(markers) != 1:
        return None
    header = text[: markers[0].start()]
    title = header.strip().split("\n", 1)[0].strip()
    if not title or "\nFrom OpenWetWare\n" not in header or "← Previous diff" not in header:
        return None
    body = text[markers[0].end() :].strip()
    if len(body) < 300 or "(Difference between revisions)" in body:
        return None
    return (title, body)


def _same_current(x: str, y: str) -> bool:
    a = _current_page(x)
    return a is not None and a == _current_page(y)


def _layout_preference(x: str, y: str) -> bool | None:
    # A strict subset of layout-only variants: same heading and token multiset after
    # removing markup from the page navigation, never authorize a removal here.
    if _head(x) != _head(y) or "$" not in x or "$" not in y:
        return None

    def parts(text: str) -> str | None:
        lines = [s.strip() for s in text.splitlines() if s.strip()]
        if len(lines) < 3 or not lines[1].startswith(("< ", "From Wikibooks,")):
            return None
        return " ".join(lines[2:])

    a, b = parts(x), parts(y)
    if not a or not b or len(a) < 300 or Counter(_TOKEN.findall(a)) != Counter(_TOKEN.findall(b)):
        return None

    def quality(t: str) -> tuple[int, int, int, str]:
        spans = re.findall(r"\$\{\\displaystyle[^$]*", t)
        return (
            sum(bool(s.strip()) and s.count("{") == s.count("}") for s in spans),
            -sum(s.count("{") != s.count("}") for s in spans),
            -len(t),
            t,
        )

    return quality(a) > quality(b)


def prefer_member(x: str, y: str) -> bool:
    if max(len(x), len(y)) <= _MAX_VERIFY_CHARS:
        if _same_current(x, y):
            return (len(x), x) < (len(y), y)
        layout = _layout_preference(x, y)
        if layout is not None:
            return layout
    if max(len(x), len(y)) > _MAX_VERIFY_CHARS or x in y or _distinct(x, y):
        return False
    if _forum_duplicate(x, y):
        return len(x) > len(y)
    if len(x) >= len(y) and len(_head(x)) > 1 and not _article(x) and _covered_body(y, x) and not _covered_body(x, y):
        return True
    return bool(_reply_delta(x, y) or _prefer_detail(x, y))


# Compare explicit, short mathematical statements only. These keys are never
# written back into the corpus and never authorize a drop.
_MATH_LINE = re.compile(
    r"(?im)^[ \t]*(?:(?P<answer>(?:final[ \t]+)?answer|(?:\u6700\u7ec8)?\u7b54\u6848)"
    r"[ \t]*[:\uff1a=]|(?P<task>evaluate|calculate|find|\u8ba1\u7b97|\u6c42)[ \t]*)"
    r"(?P<expr>[^\n]{1,160})$"
)
_NUMBER = r"[+-]?(?:[0-9]{1,32}(?:\.[0-9]{1,32})?|\.[0-9]{1,32})"
_DEGREES = re.compile(
    rf"\\?(sin|cos|tan|cot|sec|csc)\(({_NUMBER})(?:\u00b0|\^(?:\\circ|\{{\\circ\}}))\)", re.IGNORECASE
)
_RELATION = re.compile(rf"([a-zA-Z])(<=|>=|<|>)({_NUMBER})")
_LENGTH = {"mm": 1, "cm": 10, "m": 1000, "km": 1000000}
_VALUE = re.compile(rf"({_NUMBER}(?:/[0-9]{{1,32}})?)([a-zA-Z]{{0,8}})")
_TEX_RATIO = re.compile(r"([+-]?)\\[dt]?frac\{([+-]?[0-9]{1,32})\}\{([0-9]{1,32})\}")


def _statement_key(match: re.Match[str]) -> tuple[str | Fraction, ...] | None:
    expr = match["expr"].strip().rstrip(".?!\u3002\uff1f").strip()
    for left, right in (("$$", "$$"), ("$", "$"), (r"\(", r"\)"), (r"\[", r"\]")):
        if expr.startswith(left) and expr.endswith(right):
            expr = expr[len(left) : -len(right)]
            break
    expr = expr.replace("\u2212", "-").replace("\u2264", "<=").replace("\u2265", ">=")
    expr = re.sub(r"\\(le|ge)q?\b", lambda m: "<=" if m[1] == "le" else ">=", expr)
    if re.search(r"\d\s+\d", expr):  # Never concatenate separate numbers.
        return None
    expr = "".join(expr.split())
    if match["task"]:
        m = _DEGREES.fullmatch(expr)
        return ("angle", m[1].lower(), Fraction(m[2])) if m else None
    m = _RELATION.fullmatch(expr)
    if m:
        return ("inequality", m[1], m[2], Fraction(m[3]))
    m = _TEX_RATIO.fullmatch(expr)
    if m:
        if not int(m[3]):
            return ("invalid_ratio", expr)
        return ("value", "", Fraction(int(m[2]), int(m[3])) * (-1 if m[1] == "-" else 1))
    return _scalar_key(expr)


def _scalar_key(expr: str) -> tuple[str | Fraction, ...] | None:
    m = _VALUE.fullmatch(expr)
    if not m:
        return None
    try:
        value = Fraction(m[1])
    except ZeroDivisionError:
        return ("invalid_ratio", expr)
    except ValueError:
        return None
    unit = m[2]
    if unit in _LENGTH:
        return ("value", "length_mm", value * _LENGTH[unit])
    return ("value", unit, value)


def _statement_conflict(x: str, y: str) -> _Decision | None:
    def keys(text: str) -> dict[str, set[tuple[str | Fraction, ...]]]:
        found = {}
        for line in _MATH_LINE.finditer(text):
            key = _statement_key(line)
            if key:
                found.setdefault(key[0], set()).add(key[1:])
        return found

    left = keys(x)
    if not left:
        return None
    right = keys(y)
    if left.get("invalid_ratio") != right.get("invalid_ratio"):
        return "review", "math_invalid_ratio", {}
    for kind, values in left.items():
        other = right.get(kind)
        if not other or values <= other:
            continue
        if len(values) != 1 or len(other) != 1:
            return "review", "math_multiple_statements", {}
        a, b = next(iter(values)), next(iter(other))
        if kind == "value" and a[0] != b[0]:
            return "review", "math_unit_mismatch", {}
        return "decline", "math_conflicting_" + kind, {}
    return None


def _check_problem_context(member: Mapping[str, str], parent: Mapping[str, str], score: float) -> _Decision:
    x, y = member["text"], parent["text"]
    if score >= _MIN_CONTAINMENT and max(len(x), len(y)) <= _MAX_VERIFY_CHARS and _same_current(x, y):
        return "propose_drop", "math_same_current_revision", {}
    original = _check_detail_loss(member, parent)
    if x == y or max(len(x), len(y)) > _MAX_VERIFY_CHARS:
        return original
    conflict = _distinct(x, y)
    if conflict and original[0] == "propose_drop" and x not in y:
        return "decline", "math_distinct_" + conflict, {}
    if original[0] == "propose_drop" and x not in y and _reply_delta(x, y):
        return "decline", "math_technical_reply", {}
    if original[0] == "propose_drop":
        conflict = _statement_conflict(x, y)
        if conflict:
            return conflict
    return original


# Guard template variables, not generic dates or numbers in the body.
_TRIG_TITLE = re.compile(r"\\?(sin|cos|tan|cot|sec|csc)\s*\(\s*([-+0-9.pi/*\u03c0\u00b0 ]{1,32})\s*\)", re.IGNORECASE)
_CASH = r"\$([0-9][0-9,]*(?:\.\d+)?)"
_PURCHASE = re.compile(
    _CASH + r" in (\d{4}) has the same purchasing power as " + _CASH + r" (today|in \d{4})", re.IGNORECASE
)
_PRICE = re.compile(
    r"Value of (\d{4} .{1,52}?) today Inflation timeline .{1,160}?equivalence of " + _CASH, re.IGNORECASE
)
_PRESENT = re.compile(r"Present Value of " + _CASH + r" in ([0-9]+) Years?\b", re.IGNORECASE)
_EDIT_ARGS = re.compile(
    r'String1 [\u201c"]([^\u201d"]{1,100})[\u201d"] \(rows\) to String2 [\u201c"]([^\u201d"]{1,100})[\u201d"] \(columns\)'
)
_SIGNATURE = re.compile(r"^([a-zA-Z_]\w*\([^()\n]{1,128}\))\s+-- ")
_INTRO = re.compile(r"^(\w+): Introduction to the \w+ Function\b", re.IGNORECASE)
_FUNC_TITLE = re.compile(r"^([A-Z][A-Z0-9_]+) Function$")
_WINDINGS = re.compile(r"Three-Phase Transformer \((\w+) Windings\)", re.IGNORECASE)
_PROBLEM_NO = re.compile(r"^\d+\.\s*\[([^]]{2,150})\]\s*\|")
_MODEL_TITLE = re.compile(r"\([^()]{1,80}\b(?:19|20)\d\d\)$")


def _template_difference(x: str, y: str) -> str | None:
    a, b = _head(x), _head(y)
    if a != b:
        for pattern in (_TRIG_TITLE, _INTRO, _SIGNATURE, _FUNC_TITLE, _PROBLEM_NO):
            u, v = pattern.match(a), pattern.match(b)
            if u and v and u.groups() != v.groups():
                return "different_task"
        if _MODEL_TITLE.search(a) and _MODEL_TITLE.search(b) and "\nTITLE " in x[:400] and "\nTITLE " in y[:400]:
            return "different_model"
        if b.casefold().startswith("question not found") and "?" in a and re.search(r"\n\s*A\.", x[:600]):
            return "missing_question"
        if (
            a.lower().startswith(("what is ", "what's ", "how much ", "if "))
            and b.lower().startswith(("what is ", "what's ", "how much ", "if "))
            and re.search(r"\d", a + b)
            and re.findall(r"\d+(?:[.,]\d+)*", a) != re.findall(r"\d+(?:[.,]\d+)*", b)
        ):
            return "different_question"

        if {a.casefold(), b.casefold()} == {"median", "mode"} or (
            a.lower().startswith(("the x intercept ", "the y intercept "))
            and b.lower().startswith(("the x intercept ", "the y intercept "))
            and a[4].lower() != b[4].lower()
        ):
            return "different_statistic_or_axis"
    return _template_parameters(x, y)


def _template_parameters(x: str, y: str) -> str | None:
    if x[:640] != y[:640]:
        h, k = (" ".join(t[:640].split()) for t in (x, y))
        for pattern, reason in (
            (_PURCHASE, "financial_parameters"),
            (_PRICE, "financial_parameters"),
            (_PRESENT, "financial_parameters"),
            (_EDIT_ARGS, "string_inputs"),
            (_WINDINGS, "model_parameters"),
        ):
            u, v = pattern.search(h), pattern.search(k)
            if u and v and u.groups() != v.groups():
                return reason
    return None


def _line_block(t: str) -> str:
    # Preserve case, indentation, operators and internal whitespace.
    return "\n" + "\n".join(s.rstrip() for s in t.split("\n") if s.strip()) + "\n"


def _covered_lines(short: str, long: str) -> bool:
    return len(short) >= 650 and len(short) < len(long) and short.count("\n") >= 3 and short in long


def _order_by_complete_lines(texts: Sequence[str]) -> list[int]:
    blocks = [_line_block(_without_reply_widget(t)) for t in texts]
    order = list(range(len(texts)))
    # A proper superdocument must be compared first. Never replace an already
    # referenced representative, and never use a chain as evidence of a drop.
    for i in sorted(range(len(texts)), key=lambda i: len(blocks[i])):
        earlier = [j for j in order[: order.index(i)] if _covered_lines(blocks[j], blocks[i])]
        if earlier:
            order.remove(i)
            order.insert(order.index(earlier[0]), i)
    return order


def _check_templates(member: Mapping[str, str], parent: Mapping[str, str], score: float) -> _Decision:
    x, y = member["text"], parent["text"]
    if score < _MIN_CONTAINMENT or max(len(x), len(y)) > _MAX_VERIFY_CHARS or x == y:
        return _check_problem_context(member, parent, score)
    if score == 1.0 and len(x) <= len(y) + 128 and _covered_lines(_line_block(x), _line_block(y)):
        return "propose_drop", "math_complete_lines", {}
    result = _check_problem_context(member, parent, score)
    if result[0] != "propose_drop":
        return result
    if len(y) < len(x) and _covered_lines(_line_block(y), _line_block(x)):
        return "decline", "math_longer_superdocument", {}
    conflict = _template_difference(x, y)
    if conflict:
        return "decline", "math_" + conflict, {}
    return result


_REPLY_WIDGET = re.compile(r"(?:^|\n)[ \t]*Leave a Reply(?: to [^\r\n]{1,96}?)? Cancel reply[ \t\r\n]*\Z")
_GRID = re.compile(r"String2\u2192(.*?)Visually follow", re.DOTALL)
_GRID_BORDER = re.compile(r"[\u2500-\u257f]")


def _without_reply_widget(text: str) -> str:
    if "Cancel reply" not in text[-160:]:
        return text
    trailer = _REPLY_WIDGET.search(text)
    return text[: trailer.start()] if trailer else text


def _grid_key(t: str) -> tuple[tuple[str, ...], str] | None:
    if "String1" not in t[:640] or "Damerau-Levenshtein" not in t[:400]:
        return None
    args = _EDIT_ARGS.search(" ".join(t[:640].split()))
    if not args:
        return None
    match = _GRID.search(t[:32768])
    if not match or "\u2193String1" not in match[1]:
        return None
    # Keep the computed cells and operations, not the drawing of the grid.
    cells = " ".join(_GRID_BORDER.sub(" ", match[1]).split())
    return args.groups(), cells


def verification_bucket(text: str) -> str | None:
    # A bare function call repeated verbatim by the calculator template.
    title = _head(text[:160])
    if not _TRIG_TITLE.fullmatch(title):
        return None
    if not " ".join(text[:240].split()).startswith(title + " " + title + " "):
        return None
    return title


def _check_widgets_and_grids(member: Mapping[str, str], parent: Mapping[str, str], score: float) -> _Decision:
    x, y = member["text"], parent["text"]
    if score >= _MIN_CONTAINMENT and x != y and max(len(x), len(y)) <= _MAX_VERIFY_CHARS:
        if "Cancel reply" in x[-160:] or "Cancel reply" in y[-160:]:
            a, b = _without_reply_widget(x).strip("\r\n"), _without_reply_widget(y).strip("\r\n")
            if len(a) >= 650 and a == b and (a != x.strip("\r\n") or b != y.strip("\r\n")):
                return "propose_drop", "math_reply_widget_only", {}
        left = _grid_key(x)
        if left is not None:
            right = _grid_key(y)
            if right is not None and left[0] == right[0] and left[1] != right[1]:
                return "decline", "math_distinct_edit_matrix", {}
    return _check_templates(member, parent, score)


# Compare aligned scalar cells only. Keep signs in the evidence and never
# rewrite the document or infer the correct value from input order.
_SIGN_CELL = re.compile(
    r"([+-]?)(?=[0-9.\u221a\\])((?:\d+(?:\.\d+)?|\.\d+)?"
    r"(?:(?:\u221a|\\sqrt)\{?\d+\}?)?(?:/\d+)?|\\frac\{[^{}]{1,32}\}\{\d+\})"
)
_TABLE_DELIM = re.compile(r"[|&\t\u2502]")
_TABLE_SIGN = re.compile(r"(?:^|[\s$|&\u2502])[-\u2212][ \t]*[0-9.\u221a\\]")


def _scalar_cells(raw_line: str) -> list[str]:
    if not 3 <= len(raw_line) <= 2048 or not any(c.isdigit() for c in raw_line):
        return []
    line = raw_line.strip().replace("\u2212", "-").removesuffix(r"\\")
    if _TABLE_DELIM.search(line):
        cells = _TABLE_DELIM.split(line.strip("|\u2502"))
    elif "\u00b0" in line or re.search(r"\s{2,}", line):
        cells = line.split()
    else:
        return []
    if not 2 <= len(cells) <= 100:
        return []
    cells = [c.strip().strip("$").strip() for c in cells]
    if not cells[0]:
        return []
    return cells


def _table_sign_rows(text: str) -> dict[tuple[str, ...], _SignVariants]:
    result = {}
    for raw_line in text.splitlines():
        cells = _scalar_cells(raw_line)
        if not cells:
            continue
        # Match the row key, number and order of columns, and the magnitudes
        # of all cells. The key itself can be a negative angle.
        shape = [cells[0]]
        signs = []
        for pos, value in enumerate(cells[1:], 1):
            v = re.sub(r"^([+-])\s+", r"\1", value)
            match = _SIGN_CELL.fullmatch(v)
            if not match or not match[2]:
                shape.append(value)
                continue
            shape.append(match[2])
            if not re.fullmatch(r"(?:0+(?:\.0+)?|\.0+)(?:/[1-9]\d*)?", match[2]):
                signs.append((pos, match[1] == "-"))
        if signs:
            result.setdefault(tuple(shape), set()).add(tuple(signs))
    return result


def _table_sign_conflict(x: str, y: str) -> dict[str, int] | None:
    if not (_TABLE_SIGN.search(x) or _TABLE_SIGN.search(y)):
        return None
    left = _table_sign_rows(x)
    if not left:
        return None
    right = _table_sign_rows(y)
    for shape, variants in left.items():
        other = right.get(shape)
        if not other or variants == other:
            continue
        for pos in range(1, len(shape)):

            def values(group: _SignVariants, column: int = pos) -> set[bool]:
                return {s for row in group for col, s in row if col == column}

            a, b = values(variants), values(other)
            if a and b and a != b:
                return {"column": pos + 1, "columns": len(shape)}
    return None


def _check_table_signs(member: Mapping[str, str], parent: Mapping[str, str], score: float) -> _Decision:
    decision = _check_widgets_and_grids(member, parent, score)
    if decision[0] != "propose_drop" or score < _MIN_CONTAINMENT:
        return decision
    x, y = member["text"], parent["text"]
    if x == y or x in y or max(len(x), len(y)) > _MAX_VERIFY_CHARS:
        return decision
    conflict = _table_sign_conflict(x, y)
    if conflict:
        return "review", "math_table_sign_conflict", conflict
    return decision


# Only affect the choice of first representative. Matching takes place on
# complete lines, including code indentation, repeated lines and all signs.
_PAGE_LABELS = {"blog", "reply to comment"}
_SITE_SUFFIX = re.compile(r" \([a-zA-Z ]{2,36}\) \| [a-zA-Z .-]{2,60}$")


def _ordered_copy(short: tuple[str, ...], full: tuple[str, ...]) -> bool:
    if len(short) < 3 or len(short) > len(full) or len(full) < 3:
        return False
    if short[0].strip().casefold() in _PAGE_LABELS:
        short = short[1:]
    elif len(short[0]) >= 24 and full[0].startswith(short[0]) and _SITE_SUFFIX.fullmatch(full[0][len(short[0]) :]):
        short, full = short[1:], full[1:]
    if len(short) < 3 or sum(map(len, short)) < 650 or len(short) >= len(full):
        return False
    it = iter(full)
    return all(line in it for line in short)


def _order_by_subsequence(texts: Sequence[str]) -> list[int]:
    order = _order_by_complete_lines(texts)
    if not 2 <= len(texts) <= _MAX_ORDER_GROUP:
        return order
    lines = [tuple(s.rstrip() for s in _without_reply_widget(t).split("\n") if s.strip()) for t in texts]
    for i in sorted(order.copy(), key=lambda j: len(lines[j])):
        earlier = [
            j for j in order[: order.index(i)] if len(texts[j]) < len(texts[i]) and _ordered_copy(lines[j], lines[i])
        ]
        if earlier:
            order.remove(i)
            order.insert(order.index(earlier[0]), i)
    return order


_TEX_CORE = re.compile(
    r"\\(?:alpha|beta|gamma|delta|theta|mathbf|mathrm|mathcal|sum|prod|int|frac|cdot|sqrt)(?![a-zA-Z])"
)
_DIVISION = re.compile(r"\b(?:divid(?:e|ed|ing)|division)\b", re.IGNORECASE)
_INVALID = re.compile(r"\b(?:undefined|not defined|invalid|division by zero)\b", re.IGNORECASE)
_MODEL = re.compile(r"\b(wound[- ]rotor|squirrel[- ]cage)\b", re.IGNORECASE)


def _escape_loss(x: str, y: str) -> bool:
    if x.count("\\") < y.count("\\") + 3:
        return False
    counts = Counter(_TEX_CORE.findall(x))
    damaged = [k for k in counts if k not in y and re.search(r"(?<![\\A-Za-z])" + k[1:] + r"(?![A-Za-z])", y)]
    return len(damaged) >= 2 and sum(counts[k] for k in damaged) >= 3


def _missing_derivation(x: str, y: str, delta: list[str], d: str) -> str | None:
    if (
        d.count("=") >= 2
        and d.count("^") >= 2
        and any(
            x.count(env) > y.count(env) and env in d
            for env in (r"\begin{bmatrix}", r"\begin{pmatrix}", r"\begin{matrix}")
        )
    ):
        return "matrix_derivation"
    if d.count("=") >= 6 and d.count("\\frac") >= 3:
        if any(d.count(op) >= 3 and op not in y for op in (r"\sin", r"\cos", r"\cot", r"\tan", r"\sec", r"\csc")):
            return "trig_derivation"
        if sum(line.count("=") >= 2 and r"\frac" in line for line in delta) >= 3 and re.search(
            r"\b(?:linear|quadratic|cubic|quartic|higher order)\b", d, re.IGNORECASE
        ):
            return "additional_calculation"
    if (
        re.search(r"\bsimplify\b", d, re.IGNORECASE)
        and d.count("^") >= 3
        and d.count("$") >= 4
        and sum("^" in line and "$" in line for line in delta) >= 2
    ):
        return "distinct_exercises"

    return None


def _missing_definition(delta: list[str], d: str, y: str) -> str | None:
    if re.search(r"\\(?:sum|prod|int|lim)(?![a-zA-Z])", d):
        for line in delta:
            if "=" in line and len(line) <= 160:
                for op in re.findall(r"\\(?:sum|prod|int|lim)(?![a-zA-Z])", line):
                    if op not in y and "_" in line:
                        return "additional_definition"
    return None


def _math_delta(x: str, y: str) -> str | None:
    if _escape_loss(x, y):
        return "latex_escape_loss"
    if (
        _DIVISION.search(x)
        and _INVALID.search(x)
        and not _INVALID.search(y)
        and any(
            _DIVISION.search(line) and re.search(r"\b(?:0|zero)\b|\b(\d+)\s*[-\u2212]\s*\1\b", line, re.IGNORECASE)
            for line in x.splitlines()
        )
    ):
        return "division_correction"

    if (
        _head(x) != _head(y)
        or ("\\" not in x and "?" not in x and not _MODEL.search(x))
        or not any(k in x for k in ("=", "^", "?", "rotor", "Rotor"))
    ):
        return None
    flat = " ".join(y.split())
    delta = [" ".join(line.split()) for line in x.splitlines() if line.strip()]
    delta = [line for line in delta if line not in flat]
    if not delta:
        return None
    d = "\n".join(delta)
    return _missing_definition(delta, d, y) or _missing_derivation(x, y, delta, d) or _different_application(x, y, d)


def _different_application(x: str, y: str, d: str) -> str | None:
    if _MODEL.search(d):

        def model(text: str) -> int:
            w = sum(s.lower().startswith("wound") for s in _MODEL.findall(text))
            return w - (len(_MODEL.findall(text)) - w)

        if model(x) * model(y) < 0 and abs(model(d)) >= 2:
            return "different_machine_model"
    if (
        "?" in d
        and re.search(r"\b(?:sales|tax|scale|ratio|percent|price|cost|discount)\b", x + " " + y, re.IGNORECASE)
        and re.search(r"\bsolve\b", d, re.IGNORECASE)
        and re.search(r"\d", d)
    ):
        other = " ".join(x.split())
        alt = "\n".join(line for line in y.splitlines() if " ".join(line.split()) not in other)
        if (
            re.search(r"\b(?:solve|find|calculate)\b", alt, re.IGNORECASE)
            and re.search(r"\d", alt)
            and not _same_problem_layout(x, y)
        ):
            return "different_word_problem"

    return None


_BOUND = re.compile(
    r"\\(sum|prod)(?![a-zA-Z])\s*(?:\\(?:no)?limits\s*)?_\s*\{"
    r"\s*([a-zA-Z])\s*=\s*([+-]?\s*\d+)\s*\}"
)
_TRIG_TOPIC = re.compile(
    r"^(?:the\s+)?((?:hyperbolic\s+)?(?:sine|cosine|tangent|cotangent|secant|cosecant))\s*[:(]", re.IGNORECASE
)
_BROKEN_IMAGE = re.compile(r"\$[^$\n]{1,80}<img\s+src\s*=\s*\$[^>\n]{1,120}[=^_]", re.IGNORECASE)
_MATH_NAME = re.compile(r"\\(sqrt|frac|sum|prod|lim|int|sin|cos|tan)(?![a-zA-Z])")
_EXPLANATION = re.compile(
    r"^(?:an? )?(?:illustration|representation|diagram|example) of (?:the )?"
    r".{1,140}\b(?:law|components?|vectors?|angles?|coordinates?|equations?|forces?|velocity)\b",
    re.IGNORECASE,
)


_API_SYMBOL = re.compile(r"[A-Za-z]\w{2,63}#?")
_SPLIT_COMMAND = re.compile(r"(?<!\\)\\[ \t\r\n]+(d?frac|sqrt|binom)(?=\s*\{)")
_DAMAGED_INDEX = re.compile(r"([_^]\{[A-Za-z0-9]{1,12})\)\)")
_LEVEL = re.compile(r"(?:\u03b1|\\alpha)\s*=\s*(0?\.\d+)")
_FACTOR = re.compile(r"\bfactor of\s+(\d+(?:\.\d+)?)\s*[x\u00d7]\b", re.IGNORECASE)
_UNIT_EXAMPLE = re.compile(r"\d+(?:\.\d+)?\s*(?:lbs?|kg|mm|cm|ft|km)\b", re.IGNORECASE)
_ASSUMPTION = re.compile(r"\b([a-z])\s*(>=|<=|\u2264|\u2265)\s*(\d+)\b", re.IGNORECASE)


def _documented_symbol(text: str) -> str | None:
    """Only accept a heading corroborated by a declaration or a call."""
    header = text[:2400]
    lines = [line.strip() for line in header.splitlines() if line.strip()][:2]
    for title in lines:
        if not _API_SYMBOL.fullmatch(title):
            continue
        symbol = title.rstrip("#")
        if re.search(r"(?m)^\s*class\s+(?:\w+\.)*" + re.escape(symbol) + r"\s*\(", header):
            return symbol
        if re.search(r"(?m)^\s*(?:\w+|\[[^\]\n]+\])\s*=\s*" + re.escape(symbol) + r"\s*\(", header):
            return symbol
    return None


def _damaged_command(x: str, y: str) -> str | None:
    if "\\" in y:
        if _SPLIT_COMMAND.search(y) and not _SPLIT_COMMAND.search(x):

            def formula_window(text: str) -> str:
                return re.sub(r"\s+", "", text.replace(r"\textbf", r"\text"))

            intact = formula_window(x)
            for match in _SPLIT_COMMAND.finditer(y):
                cmd = "\\" + match[1]
                if cmd not in x or x.count(cmd) <= y.count(cmd):
                    continue
                tail = formula_window(y[match.end() : match.end() + 48])[:14]
                if len(tail) >= 4 and cmd + tail in intact:
                    return "split_formula_command"
        if (
            "))" in y
            and "\\partial" in y
            and any(token + "}" in x and token + "))" not in x for token in _DAMAGED_INDEX.findall(y))
        ):
            return "damaged_formula_index"

    return None


def _replacement_risk(x: str, y: str) -> str | None:
    # A shared documentation template is not evidence of API equivalence.
    a, b = _documented_symbol(x), _documented_symbol(y)
    if a and b and a != b:
        return "different_documented_symbol"
    reason = _damaged_command(x, y)
    if reason:
        return reason
    if "hypothesis" in x.lower() and ("\\alpha" in x or "\u03b1" in x):
        left, right = _LEVEL.findall(x), _LEVEL.findall(y)
        if len(left) >= 2 and len(right) >= 2:
            a, b = set(map(float, left)), set(map(float, right))
            if len(a) == 1 and a < b and re.search(r"(?i)type\s+I\s+error", y):
                return "inconsistent_significance_level"

    return _changed_assumption(x, y)


def _changed_assumption(x: str, y: str) -> str | None:
    # Require an explicit assumption plus a related technical statement.
    lx, ly = x.lower(), y.lower()
    if "factor of" in lx or "factor of" in ly:

        def measured_factors(text: str) -> set[str]:
            return {
                m[1]
                for m in _FACTOR.finditer(text)
                if _UNIT_EXAMPLE.search(text, max(0, m.start() - 1200), m.end() + 1200)
            }

        if measured_factors(lx) != measured_factors(ly):
            return "different_measured_example"
    if "theorem" in lx or "theorem" in ly:

        def assumptions(text: str) -> set[tuple[str, str, str]]:
            return {
                (var, op, num)
                for line in text.splitlines()
                if "theorem" in line and "condition" in line
                for var, op, num in _ASSUMPTION.findall(line)
            }

        if assumptions(lx) != assumptions(ly) and ("constructive" in lx) != ("constructive" in ly):
            return "different_theorem_conditions"
    if (
        "mistake" in lx
        and "mistake" not in ly
        and re.search(r"\b(?:negative|positive) numbers\b", lx)
        and not re.search(r"\b(?:negative|positive) numbers\b", ly)
        and re.search(r"\b(?:add|multiply|combine|subtract|divide)\b", lx)
    ):
        return "missing_sign_explanation"

    if (
        "upper bound" in lx
        and "norm" in lx
        and "no such relation" in lx
        and "no such relation" not in ly
        and re.search(r"\bupper bound\b.{0,100}\bnorm\b", lx)
    ):
        return "missing_relation_constraint"

    return None


def _missing_technical_detail(x: str, y: str, hx: str, hy: str) -> str | None:
    if "\\" in hx and _MATH_NAME.search(hx):
        for cmd in _MATH_NAME.findall(hx):
            if "\\" + cmd not in hy and re.search(r"(?<![a-zA-Z\\])" + cmd + r"(?![A-Za-z])", hy):
                return "broken_title_command"
    if "\\partial" in x and "\\partial" not in y and x.count("\\partial") >= 3 and "=" in x:
        return "missing_partial_derivation"
    if (
        "\\lim" in x
        and x.count("\\lim") >= y.count("\\lim") + 4
        and re.search(r"\b(?:objectives?|explain|evaluate|determine)\b", x, re.IGNORECASE)
    ):
        return "missing_limit_steps"
    if hx == hy and "." in x:
        for token in set(re.findall(r"\b[A-Z]\w{2,40}\.[a-z]\w{2,35}[A-Z]\w{2,20}\b", x)):
            if token not in y and re.search(re.escape(token[:-1]) + r"\b", y):
                return "truncated_identifier"
    return None


def _broken_expression(x: str, y: str) -> str | None:
    if "\\sum" in x or "\\prod" in x:

        def bounds(text: str) -> set[tuple[str, str, str]]:
            return {(op, var, value.replace(" ", "")) for op, var, value in _BOUND.findall(text)}

        left, right = bounds(x), bounds(y)
        if {(a, i) for a, i, _ in left - right} & {(a, i) for a, i, _ in right - left}:
            return "changed_lower_bound"
    if "<img" in y.lower() and _BROKEN_IMAGE.search(y) and not _BROKEN_IMAGE.search(x):
        return "broken_formula_image"
    if "\\bar" in x and "\u00c2\u00af" in y and "\\bar" not in y:
        return "broken_overbar"
    return None


def _protected_content(x: str, y: str) -> str | None:
    """Veto an otherwise accepted replacement. Never authorize a deletion."""
    if x == y or not x or len(x) > _MAX_VERIFY_CHARS or len(y) > _MAX_VERIFY_CHARS:
        return None
    hx, hy = _head(x), _head(y)
    a, b = _TRIG_TOPIC.match(hx), _TRIG_TOPIC.match(hy)
    if a and b and a[1].casefold() != b[1].casefold():
        return "different_function_topic"
    if hx != hy:
        page = r"\bpage\s+(\d+)\b"
        a, b = re.search(page, hx, re.IGNORECASE), re.search(page, hy, re.IGNORECASE)
        if a and b and a[1] != b[1] and hx[: a.start()].strip() == hy[: b.start()].strip():
            return "distinct_page"
    if x in y:
        return None
    return (
        _replacement_risk(x, y)
        or _broken_expression(x, y)
        or _missing_technical_detail(x, y, hx, hy)
        or _missing_explanation(x, y)
    )


def _missing_explanation(x: str, y: str) -> str | None:
    if len(x) < 450 or "\n" not in x:
        return None
    flat = " ".join(y.split())
    for line in x.splitlines():
        if len(line) >= 95 and _EXPLANATION.search(line.strip()) and " ".join(line.split()) not in flat:
            words = set(re.findall(r"[a-z]{5,}", line.lower()))
            if len(words - set(re.findall(r"[a-z]{5,}", flat.lower()))) >= 2:
                return "distinct_explanation"
    return _additional_passage(x, y)


def _additional_passage(x: str, y: str) -> str | None:
    if len(x) > len(y) and _ordered_body(y, x):
        lines = {v.strip() for v in y.splitlines()}
        extra = "\n".join(s.strip() for s in x.splitlines() if s.strip() not in lines)
        if re.search(r"(?im)^abstract\s*[:.]?\s*$", extra) and len(extra) >= 180:
            return "additional_abstract"
        if re.search(r"(?i)\b(?:in (?:the|this) case|whenever|provided that)\b[^\n]{0,65}[=<>]", extra):
            return "additional_condition"
        if re.search(r"(?i)\b(?:try proving|prove that|show that|prerequisites?)\b|\b\w+_\w+/\d+\b", extra):
            return "additional_instruction"
        if (
            len(extra) >= 150
            and not re.search(r"(?im)^.{1,65}Edit$", extra)
            and re.search(
                r"(?i)\b(?:approximation|mathematical|coordinates?|origin|pseudocode|algorithm|derivation|theorem|equation)\b",
                extra,
            )
            and any(len(line.split()) >= 15 for line in extra.splitlines())
        ):
            return "additional_technical_text"
    return None


def verify(member: Mapping[str, str], parent: Mapping[str, str], score: float) -> _Decision:
    """Assess whether the parent can replace the member after the shared containment check."""
    result = _check_table_signs(member, parent, score)
    x, y = member["text"], parent["text"]
    if score >= _MIN_CONTAINMENT and result[0] == "propose_drop":
        reason = _protected_content(x, y)
        if reason:
            return "decline", "math_" + reason, {}
    if score < _MIN_CONTAINMENT or x == y or x in y or max(len(x), len(y)) > _MAX_VERIFY_CHARS:
        return result
    if result[0] == "propose_drop":
        conflict = _math_delta(x, y) or _missing_equations(x, y)
        if conflict:
            return "decline", "math_" + conflict, {}
    # Only a generic heading may be absent. Require a single contiguous
    # block including the very correction the older rule wanted to save.
    if (
        result[:2] == ("decline", "math_preserve_technical_correction")
        and _head(x).casefold() in _PAGE_LABELS
        and "\n" in x
        and _covered_lines(_line_block(x.strip().partition("\n")[2]), _line_block(y))
        and not _table_sign_conflict(x, y)
        and not _statement_conflict(x, y)
        and not _template_difference(x, y)
        and not _protected_content(x, y)
    ):
        return "propose_drop", "math_complete_body_after_page_label", {}
    return result


# Only refine the Math word-problem veto. These tests cannot authorize
# deletion independently of the common gate or the other Math checks.
_COUNTER_LABEL = re.compile(
    r"(?:views?|visits?|posts?|reads?|replies|comments?|votes?|answers?|points?|likes?|hits?|downloads?|viewed|posted|users?|voters?|scores?|counts?|visitors?|readers?|times?):?$",
    re.IGNORECASE,
)
_QUANTITIES = re.compile(r"\d+(?:\.\d+)?|[-+*/^=<>%?\u2212]")


def _counter_change(x: str, y: str) -> bool:
    if len(x.splitlines()) != len(y.splitlines()):
        return False
    changes = []
    for a, b in zip(x.splitlines(), y.splitlines(), strict=True):
        if a == b:
            continue
        u, v = a.split(), b.split()
        if len(u) != len(v):
            return False
        for k, (p, q) in enumerate(zip(u, v, strict=True)):
            if p == q:
                continue
            if (
                not k
                or not re.fullmatch(r"[1-9]\d{2,8}", p)
                or not re.fullmatch(r"[1-9]\d{2,8}", q)
                or not (_COUNTER_LABEL.fullmatch(u[k - 1]) or re.fullmatch(r"[^\d\s:=+*/^]{2,24}:", u[k - 1]))
            ):
                return False
            change = int(q) - int(p)
            if abs(change) > 0.20 * min(int(p), int(q)):
                return False
            changes.append((u[k - 1], change > 0))
    return (
        len(changes) >= 4
        and len({s for _, s in changes}) == 1
        and sum(bool(_COUNTER_LABEL.fullmatch(h)) for h, _ in changes) >= 2
    )


def _same_problem_layout(x: str, y: str) -> bool:
    if _counter_change(x, y):
        return True
    # Compare quantities/operators in order, including signs. Ignore a
    # short non-mathematical byline after the same heading, if present.
    if not any(cmd in x + y for cmd in (r"\boldsymbol", r"\mathbf", r"\textbf", r"\displaystyle")):
        return False

    def body(t: str) -> str:
        parts = t.strip().split("\n", 1)
        return parts[-1].lstrip()

    a, b = body(x), body(y)
    if a.count("?") != b.count("?") or a.count("=") != b.count("="):
        return False
    for first, other in ((a, b), (b, a)):
        note, sep, tail = first.partition("\n")
        if (
            sep
            and 0 < len(note) < 140
            and not re.search(r"[\\$=+?^<>%]|(?:solve|find|calculate|tax|ratio|price)\b", note, re.IGNORECASE)
            and tail.lstrip()[:120] == other[:120]
        ):
            a, b = tail.lstrip(), other
            break
    if _QUANTITIES.findall(a) != _QUANTITIES.findall(b):
        return False

    return _same_problem_prose(a, b)


def _same_problem_prose(a: str, b: str) -> bool:
    # Check actual prose, not only numbers. Preserve case and token order.
    def words(t: str) -> list[str]:
        return re.findall(r"[^\W\d_]{2,}", re.sub(r"\\[A-Za-z]+", " ", t))

    left, right = words(a), words(b)
    if left == right:
        return True
    # Be conservative on long mathematical pages containing many commands.
    # Allow isolated rendering changes outside the numeric task itself.
    cues = re.compile(
        r"\b(?:sales?|tax|scale|ratio|percent|price|cost|discount|solve|calculate|find|less|more|than|before|after|per|twice|half|each|not|plus|minus|remaining|total)\b",
        re.IGNORECASE,
    )
    if min(len(left), len(right)) < 600 or max(len(left), len(right)) > 5000 or cues.findall(a) != cues.findall(b):
        return False
    if abs(a.count(r"\boldsymbol") - b.count(r"\boldsymbol")) < 5:
        return False
    from difflib import SequenceMatcher

    changes = [
        (j - i, right_end - k)
        for tag, i, j, k, right_end in SequenceMatcher(None, left, right, autojunk=False).get_opcodes()
        if tag != "equal"
    ]
    return len(changes) <= 3 and all(max(p, q) <= 1 for p, q in changes)


_MATH_SPAN = re.compile(r"(?<![\\$])\$([^$\n]{3,480})\$(?!\$)")
_SUBSTANTIVE = re.compile(
    r"\\(?:frac|dfrac|sqrt|int|sum|prod|lim|sin|cos|tan|cot|alpha|beta|gamma|pi|theta|delta|sigma|omega|lambda|mu|phi|rho|tau|epsilon|infty)(?![A-Za-z])"
)


def _missing_equations(x: str, y: str) -> str | None:
    if x.count("$") < 2 or "\\" not in x or _head(x) != _head(y):
        return None
    if x.count(r"\int") > y.count(r"\int"):
        for line in x.splitlines():
            if (
                line.count(r"\int") >= 2
                and line.count("=") >= 2
                and line.count("$") >= 2
                and r"\frac" in line
                and " ".join(line.split()) not in " ".join(y.split())
            ):
                return "integral_derivation"
    if x.count("$") < y.count("$") + 6 or x.count("\\") < y.count("\\") + 3:
        return None
    # Require separate formula lines, not a few isolated inline references.
    if sum(s.count("$") == 2 and bool(_MATH_SPAN.search(s)) for s in x.splitlines()) < 3:
        return None
    return _missing_spans(x, y)


def _missing_spans(x: str, y: str) -> str | None:
    def spans(t: str) -> set[str]:
        return {
            re.sub(r"\\(?:left|right|displaystyle)\b|[ \t]+", "", s)
            for s in _MATH_SPAN.findall(t)
            if _SUBSTANTIVE.search(s)
        }

    left = spans(x)
    if len(left) < 3:
        return None
    right = spans(y)
    if right <= left and len(left - right) >= 3 and not re.search(r"\\(?:newcommand|renewcommand|def)\b", x):
        return "missing_math_spans"
    return None


_SENSITIVE_LAYOUT = re.compile(
    r"(?m)^[ \t]*(?:def |return |class |for |if |while |import |function |print\s*\(|#include|\x60\x60\x60|[{}]\s*$)"
    r"|\t|\\begin\{(?:verbatim|lstlisting|[bp]?matrix)\}"
)


def _ordered_body(short: str, full: str) -> bool:
    if len(short) < 512 or len(short) >= len(full) or short.count("\n") < 2 or len(full) > _MAX_VERIFY_CHARS:
        return False
    a = [s.rstrip() for s in short.splitlines() if s.strip()]
    b = [s.rstrip() for s in full.splitlines() if s.strip()]
    if len(a) < 3 or len(b) <= len(a) or sum(map(len, a)) < 512:
        return False
    if a[0] != b[0]:
        title = a[0].strip()
        if (
            len(title) < 4
            or (" " + title + " ") not in (" " + b[0].strip() + " ")
            or re.search(r"[?=\\^$]", title)
            or re.findall(r"\d+", title) != re.findall(r"\d+", b[0])
        ):
            return False
        a, b = a[1:], b[1:]

    return _covered_paragraphs(short, full, a, b)


def _covered_paragraphs(short: str, full: str, a: list[str], b: list[str]) -> bool:
    def covered(u: list[str], v: list[str]) -> bool:
        it = iter(v)
        return all(line in it for line in u)

    if covered(a, b):
        return True
    if _SENSITIVE_LAYOUT.search(short) or _SENSITIVE_LAYOUT.search(full):
        return False
    # Keep numeric tokens intact; never strip all whitespace.
    u = [" ".join(s.split()) for s in a]
    v = [" ".join(s.split()) for s in b]
    if covered(u, v):
        return True
    # Do not infer containment from a word subsequence. Text inserted
    # inside a sentence can reverse its meaning.
    return (" " + " ".join(u) + " ") in (" " + " ".join(v) + " ")


def verification_order(texts: Sequence[str]) -> list[int]:
    order = _order_by_subsequence(texts)
    if not 2 <= len(texts) <= _MAX_ORDER_GROUP:
        return order
    # For a matching word-problem layout keep the version with intact
    # vector notation. This changes selection only; verify still decides.
    if len(order) == 2:
        first, second = (texts[i] for i in order)
        if (
            second.count(r"\boldsymbol") >= first.count(r"\boldsymbol") + 5
            and "=" in first
            and "?" in first
            and re.search(r"\bsolve\b", first, re.IGNORECASE)
            and re.search(
                r"\b(?:sales|tax|scale|ratio|percent|price|cost|discount)\b", first + " " + second, re.IGNORECASE
            )
            and _head(first) == _head(second)
            and _same_problem_layout(first, second)
            and not _escape_loss(first, second)
            and not _missing_equations(first, second)
        ):
            order.reverse()
    for i in sorted(order.copy(), key=lambda j: len(texts[j])):
        earlier = [
            j
            for j in order[: order.index(i)]
            if len(texts[j]) < len(texts[i])
            and _ordered_body(_without_reply_widget(texts[j]), _without_reply_widget(texts[i]))
        ]
        if earlier:
            order.remove(i)
            order.insert(order.index(earlier[0]), i)
    return order
