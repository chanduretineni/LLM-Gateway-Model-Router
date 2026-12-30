"""Cache keys (§5): canonical request hash, semantic ``context_hash`` and the exact-cache Redis key.

The hash covers the *post-guardrail* messages and every sampling parameter that changes the
answer. ``stream`` and ``user`` are deliberately not part of it, so one entry serves both a JSON
and an SSE replay.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

import orjson

from llmgw.gateway.providers.base import UpstreamRequest


def canonical_json(value: Any) -> bytes:
    """Sorted keys, no whitespace."""
    return orjson.dumps(value, option=orjson.OPT_SORT_KEYS)


def _params(request: UpstreamRequest, model_effective: str) -> dict[str, Any]:
    return {
        "model_effective": model_effective,
        "temperature": request.temperature,
        "top_p": request.top_p,
        "max_tokens": request.max_tokens,
        "stop": request.stop,
        "response_format": request.response_format,
        "seed": request.seed,
    }


def canonical_request_hash(request: UpstreamRequest, model_effective: str) -> str:
    """``sha256(canonical_json({model_effective, messages, temperature, top_p, max_tokens, stop,
    response_format, seed}))`` (hex)."""
    payload = {**_params(request, model_effective), "messages": request.messages}
    return hashlib.sha256(canonical_json(payload)).hexdigest()


def _without_last_user_message(messages: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    for index in range(len(messages) - 1, -1, -1):
        if messages[index].get("role") == "user":
            return [*messages[:index], *messages[index + 1 :]]
    return list(messages)


def last_user_message_text(messages: Sequence[Mapping[str, Any]]) -> str | None:
    """Extract string content of the last user message for embedding (§5)."""
    for index in range(len(messages) - 1, -1, -1):
        if messages[index].get("role") == "user":
            content = messages[index].get("content")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                parts = [
                    p.get("text", "")
                    for p in content
                    if isinstance(p, Mapping) and p.get("type") == "text"
                ]
                return "".join(parts)
            return str(content or "") if content is not None else None
    return None


def context_hash(request: UpstreamRequest, model_effective: str) -> str:
    """Hash of everything *except* the last user message (used by the semantic tier, ADR-5)."""
    payload = {
        **_params(request, model_effective),
        "messages": _without_last_user_message(request.messages),
    }
    return hashlib.sha256(canonical_json(payload)).hexdigest()


def exact_cache_key(tenant_id: uuid.UUID, policy_hash: str, request_hash: str) -> str:
    """``ec:{t:<tid>}:<policy_hash>:<sha256>`` (§4)."""
    return f"ec:{{t:{tenant_id}}}:{policy_hash}:{request_hash}"
