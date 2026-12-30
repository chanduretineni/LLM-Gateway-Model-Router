"""Deterministic completion generator: same last user message => same bytes (§7.8)."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterator, Mapping, Sequence
from typing import Any

from llmgw.shared.tokens import message_text

VOCAB: tuple[str, ...] = (
    "alpha", "bravo", "cobalt", "delta", "ember", "falcon", "garnet", "harbor",
    "indigo", "juniper", "kepler", "lantern", "meadow", "nectar", "orchid", "pebble",
    "quartz", "river", "saffron", "tundra", "umber", "velvet", "willow", "xenon",
    "yonder", "zephyr", "anchor", "breeze", "canyon", "dune", "echo", "forest",
    "glacier", "horizon", "island", "jungle", "kite", "lagoon", "mist", "north",
    "ocean", "prairie", "quill", "ridge", "summit", "thunder", "unity", "valley",
    "wander", "yarrow", "zenith", "aurora", "beacon", "cascade", "drift", "equinox",
    "fjord", "grove", "haven", "isle", "journey", "knoll", "lumen", "mosaic",
)  # fmt: skip

_CHUNK_RE = re.compile(r"\S+\s*")
COMPLETION_CREATED = 1_700_000_000  # fixed so identical prompts produce identical bytes


def last_user_message(messages: Sequence[Mapping[str, Any]]) -> str:
    for message in reversed(messages):
        if message.get("role") == "user":
            return message_text(message)
    return ""


def _byte_stream(seed: bytes) -> Iterator[int]:
    counter = 0
    while True:
        yield from hashlib.sha256(seed + counter.to_bytes(4, "big")).digest()
        counter += 1


def completion_text(last_user: str, fixed_completion_tokens: int | None = None) -> str:
    """Deterministic text. With ``fixed_completion_tokens=n`` the text has exactly ``n`` tokens
    (``ceil(len/4) == n``)."""
    digest = hashlib.sha256(last_user.encode()).digest()
    rand = _byte_stream(digest)
    if fixed_completion_tokens is not None:
        target = fixed_completion_tokens * 4
        if target == 0:
            return ""
        parts: list[str] = []
        length = 0
        while length < target:
            word = VOCAB[next(rand) % len(VOCAB)]
            parts.append(word)
            length += len(word) + 1
        return " ".join(parts)[:target]
    words = [VOCAB[next(rand) % len(VOCAB)] for _ in range(8 + digest[0] % 25)]
    return " ".join(words) + "."


def split_chunks(text: str) -> list[str]:
    """Word-sized stream pieces; ``"".join(split_chunks(t)) == t`` for text without leading
    whitespace."""
    return _CHUNK_RE.findall(text)


def completion_id(last_user: str) -> str:
    return "chatcmpl-mock-" + hashlib.sha256(last_user.encode()).hexdigest()[:16]
