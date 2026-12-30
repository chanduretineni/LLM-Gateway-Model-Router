"""Exact-cache key canonicalisation (§5)."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.cache.keys import (
    canonical_request_hash,
    context_hash,
    exact_cache_key,
)
from llmgw.gateway.pipeline import build_upstream_request
from llmgw.gateway.providers.base import UpstreamRequest

MSGS = [{"role": "user", "content": "hello"}]
BASE: dict[str, Any] = {
    "temperature": 0,
    "top_p": 1.0,
    "max_tokens": 50,
    "stop": ["x"],
    "response_format": {"type": "json_object"},
    "seed": 7,
}


def upstream(messages: list[dict[str, Any]] | None = None, **fields: Any) -> UpstreamRequest:
    request = ChatCompletionRequest(
        model="tier-fast", messages=messages or MSGS, **{**BASE, **fields}
    )
    return build_upstream_request(request, 4096)


def h(model: str = "mock-fast", **fields: Any) -> str:
    return canonical_request_hash(upstream(**fields), model)


def test_hash_is_stable_sha256_hex() -> None:
    value = h()
    assert value == h() and len(value) == 64 and int(value, 16) >= 0


def test_key_order_independence() -> None:
    a = upstream(
        [{"role": "user", "content": "hi"}],
        response_format={"type": "json_object", "x": {"a": 1, "b": 2}},
    )
    b = upstream(
        [{"content": "hi", "role": "user"}],
        response_format={"x": {"b": 2, "a": 1}, "type": "json_object"},
    )
    assert canonical_request_hash(a, "m") == canonical_request_hash(b, "m")


def test_stream_and_user_are_excluded() -> None:
    assert h() == h(stream=True) == h(user="alice") == h(stream_options={"include_usage": True})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("temperature", 0.2),
        ("top_p", 0.5),
        ("max_tokens", 51),
        ("stop", ["y"]),
        ("response_format", {"type": "json_schema"}),
        ("seed", 8),
        ("messages", [{"role": "user", "content": "other"}]),
    ],
)
def test_included_fields_change_the_hash(field: str, value: Any) -> None:
    assert h(**{field: value}) != h()


def test_model_effective_changes_the_hash() -> None:
    assert h("mock-fast") != h("mock-frontier")


def test_stop_string_and_single_item_list_are_the_same() -> None:
    assert h(stop="x") == h(stop=["x"])


def test_hash_is_computed_from_the_post_guardrail_messages() -> None:
    """The pipeline hashes ``ctx.upstream.messages`` (what guardrails left), never the raw body."""
    raw = upstream([{"role": "user", "content": "mail bob@example.com"}])
    redacted = upstream([{"role": "user", "content": "mail [EMAIL]"}])
    again = upstream([{"role": "user", "content": "mail [EMAIL]"}])
    assert canonical_request_hash(raw, "m") != canonical_request_hash(redacted, "m")
    assert canonical_request_hash(redacted, "m") == canonical_request_hash(again, "m")


def test_key_namespaces_tenant_and_policy_hash() -> None:
    tid = uuid.uuid4()
    digest = h()
    key = exact_cache_key(tid, "abcdef0123456789", digest)
    assert key == f"ec:{{t:{tid}}}:abcdef0123456789:{digest}"
    assert key != exact_cache_key(uuid.uuid4(), "abcdef0123456789", digest)
    assert key != exact_cache_key(tid, "0000000000000000", digest)


def test_context_hash_ignores_only_the_last_user_message() -> None:
    system = {"role": "system", "content": "be brief"}
    answer = {"role": "assistant", "content": "ok"}
    first = {"role": "user", "content": "first"}
    a = upstream([system, first, answer, {"role": "user", "content": "question A"}])
    b = upstream([system, first, answer, {"role": "user", "content": "question B"}])
    other = upstream(
        [system, {"role": "user", "content": "other"}, answer, {"role": "user", "content": "A"}]
    )
    assert context_hash(a, "m") == context_hash(b, "m")
    assert context_hash(a, "m") != context_hash(other, "m")
    assert context_hash(a, "m") != context_hash(a, "other-model")
    assert canonical_request_hash(a, "m") != canonical_request_hash(b, "m")
