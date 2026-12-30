"""Deterministic, dependency-free complexity scorer for ``model: "auto"`` (P2-T02).

``score = min(100, sum of feature points)``; the weights live in ``routing.default.yaml``
(``complexity:`` block, loaded into ``config.ComplexityWeights``). The router compares the score
with the tenant's ``auto_threshold``: ``score >= threshold`` -> ``frontier_tier``, else
``fast_tier``.

Cost control (target p95 < 2 ms on a 32 KB prompt): the token estimate only sums string lengths of
the whole prompt (no scan), and every text-based feature scans just the last ``SCAN_CHARS`` chars
of system/developer/user text, with one precompiled alternation regex for the keywords.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from llmgw.config import ComplexityWeights
from llmgw.gateway.api.schemas import ChatCompletionRequest, ChatMessage

SCAN_CHARS = 8_000
MAX_SCORE = 100
_SCANNED_ROLES = frozenset({"system", "developer", "user"})
_JSON_FORMATS = frozenset({"json_schema", "json_object"})
_FENCE = "```"
_MIN_CODE_LINES = 3  # code-like lines that stand in for a fenced block when there is no fence

_CODE_LINE = re.compile(
    r"^[ \t]*(?:def |class |import |from \w+ import |function |const |let |var |#include|"
    r"public |private |return\b)|[;{}][ \t]*$",
    re.MULTILINE,
)


@dataclass(frozen=True, slots=True)
class ComplexityResult:
    """``score`` in ``[0, 100]`` and the points each feature contributed (before the cap)."""

    score: int
    features: dict[str, int] = field(default_factory=dict)


def _text(message: ChatMessage) -> str:
    content = message.content
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p["text"] for p in content if isinstance(p.get("text"), str))
    return ""


def _highest(points: list[int]) -> int:
    return max(points, default=0)


def _is_word_char(char: str) -> bool:
    return char.isalnum() or char == "_"


class ComplexityScorer:
    def __init__(self, weights: ComplexityWeights | None = None) -> None:
        self.weights = weights or ComplexityWeights()
        words = sorted(self.weights.keywords.words, key=len, reverse=True)
        # No leading \b: a plain literal alternation lets the regex engine skip quickly over
        # non-matching text. The start boundary is checked per hit in ``_keyword_points``.
        self._keywords = (
            re.compile("(?:" + "|".join(re.escape(w.lower()) for w in words) + r")(?!\w)")
            if words
            else None
        )

    def score(self, request: ChatCompletionRequest) -> ComplexityResult:
        w = self.weights
        total_chars = 0
        turns = 0
        pieces: list[str] = []
        remaining = SCAN_CHARS
        texts = [(m.role, _text(m)) for m in request.messages]
        for role, text in texts:
            total_chars += len(text)
            if role not in ("system", "developer"):
                turns += 1
        for role, text in reversed(texts):  # newest text first, stop once the scan budget is used
            if remaining > 0 and role in _SCANNED_ROLES and text:
                pieces.append(text[-remaining:])
                remaining -= len(pieces[-1])
        tail = "\n".join(reversed(pieces))
        lowered = tail.lower()

        tokens = -(-total_chars // 4)
        features = {
            "prompt_tokens": next(
                (b.points for b in w.prompt_tokens if b.below is None or tokens < b.below), 0
            ),
            "code": self._code_points(tail),
            "json": w.json_constraint if self._wants_json(request, lowered) else 0,
            "conversation_depth": _highest(
                [b.points for b in w.conversation_depth if turns > b.over]
            ),
            "keywords": self._keyword_points(lowered),
            "tools": self._tool_points(request),
            "max_tokens": _highest(
                [
                    b.points
                    for b in w.max_tokens
                    if (request.max_completion_tokens or request.max_tokens or 0) >= b.at_least
                ]
            ),
        }
        return ComplexityResult(max(0, min(MAX_SCORE, sum(features.values()))), features)

    def _code_points(self, tail: str) -> int:
        blocks = (tail.count(_FENCE) + 1) // 2
        if blocks == 0 and len(_CODE_LINE.findall(tail)) >= _MIN_CODE_LINES:
            blocks = 1
        if blocks == 0:
            return 0
        code = self.weights.code
        return min(code.cap, code.first_block + code.extra_block * (blocks - 1))

    @staticmethod
    def _wants_json(request: ChatCompletionRequest, lowered: str) -> bool:
        fmt = request.response_format
        if fmt is not None and fmt.get("type") in _JSON_FORMATS:
            return True
        return "valid json" in lowered or "json schema" in lowered

    def _keyword_points(self, lowered: str) -> int:
        if self._keywords is None:
            return 0
        kw = self.weights.keywords
        hits = {
            m.group()
            for m in self._keywords.finditer(lowered)
            if m.start() == 0 or not _is_word_char(lowered[m.start() - 1])
        }
        return min(kw.cap, kw.points_each * len(hits))

    def _tool_points(self, request: ChatCompletionRequest) -> int:
        if not request.tools:
            return 0
        tools = self.weights.tools
        return tools.present + (tools.many_extra if len(request.tools) > tools.many_over else 0)
