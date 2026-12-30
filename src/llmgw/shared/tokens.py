"""Deterministic token estimation shared by the mock LLM and the gateway (§7.8).

Single source of truth: ``ceil(len(text) / 4)``. Never import a tokenizer here — the mock
server and the gateway estimator must agree byte-for-byte.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def estimate_tokens(text: str) -> int:
    """``ceil(len(text) / 4)`` (0 for empty text)."""
    return -(-len(text) // 4)


def message_text(message: Mapping[str, Any]) -> str:
    """Text of one chat message: string content, or the ``text`` parts of a content list."""
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, Sequence):
        return "".join(
            part["text"]
            for part in content
            if isinstance(part, Mapping) and isinstance(part.get("text"), str)
        )
    return ""


def estimate_prompt_tokens(messages: Sequence[Mapping[str, Any]]) -> int:
    """Prompt tokens for a message list: ``ceil(total text chars of all messages / 4)``."""
    return estimate_tokens("".join(message_text(m) for m in messages))
