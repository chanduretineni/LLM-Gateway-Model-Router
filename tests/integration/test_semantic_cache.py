"""Semantic cache through the real gateway app, Qdrant, Redis DB 15, and compose mocks (P2-T04)."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
import pytest
import pytest_asyncio
from qdrant_client import AsyncQdrantClient
from redis.asyncio import Redis

from llmgw.gateway.metrics import REGISTRY
from tests.conftest import MockControl
from tests.gateway_harness import (
    Gateway,
    bearer,
    content_pieces,
    read_sse,
    running_gateway,
    served_gateway,
    wait_until,
)

pytestmark = pytest.mark.integration

TEST_COLLECTION = "semantic_cache_test"
TOOLS = [{"type": "function", "function": {"name": "f", "parameters": {"type": "object"}}}]


@pytest_asyncio.fixture
async def qdrant_client() -> AsyncIterator[AsyncQdrantClient]:
    client = AsyncQdrantClient("http://localhost:6333")
    try:
        yield client
    finally:
        await client.close()


@pytest_asyncio.fixture
async def gateway(
    seeded_database_url: str, test_redis_url: str, qdrant_client: AsyncQdrantClient
) -> AsyncIterator[Gateway]:
    async with running_gateway(
        seeded_database_url,
        test_redis_url,
        qdrant_collection=TEST_COLLECTION,
        embedder="mock",
    ) as gw:
        # Wait until Qdrant bootstrap is ready
        await wait_until(lambda: getattr(gw.app.state.semantic_cache, "available", False))
        yield gw


@pytest_asyncio.fixture
async def served(
    seeded_database_url: str, test_redis_url: str, qdrant_client: AsyncQdrantClient
) -> AsyncIterator[Gateway]:
    async with served_gateway(
        seeded_database_url,
        test_redis_url,
        qdrant_collection=TEST_COLLECTION,
        embedder="mock",
    ) as gw:
        await wait_until(lambda: getattr(gw.app.state.semantic_cache, "available", False))
        yield gw


@pytest_asyncio.fixture
async def mock_a(mock_control: Callable[[str], MockControl]) -> MockControl:
    control = mock_control("mock-a")
    await control.reset()
    return control


@pytest_asyncio.fixture
async def redis(test_redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(test_redis_url)
    try:
        yield client
    finally:
        await client.aclose()


async def upstream_calls(mock: MockControl) -> int:
    return int((await mock.stats())["requests"])


async def settle(gateway: Gateway) -> None:
    """Wait for background tasks (where cache writes occur)."""
    await wait_until(lambda: gateway.app.state.tasks.pending == 0)


def text_of(resp: httpx.Response) -> str:
    return str(resp.json()["choices"][0]["message"]["content"])


async def stream_chat(
    gateway: Gateway, key: str, content: str, **body: Any
) -> tuple[httpx.Headers, list[Any]]:
    payload = {
        "model": "tier-fast",
        "messages": [{"role": "user", "content": content}],
        "stream": True,
        **body,
    }
    async with gateway.client.stream(
        "POST", "/v1/chat/completions", json=payload, headers=bearer(key)
    ) as resp:
        assert resp.status_code == 200
        return resp.headers, await read_sse(resp)


async def test_miss_then_semantic_hit_calls_upstream_once(
    gateway: Gateway, mock_a: MockControl
) -> None:
    key = await gateway.tenant_key(semantic_threshold=0.8)
    first = await gateway.chat(key, "tier-fast", "What is the capital of France?", temperature=0)
    assert first.status_code == 200, first.text
    assert first.headers["x-gateway-cache"] == "MISS"
    assert first.headers["x-gateway-provider"] == "mock-a"
    await settle(gateway)

    # Paraphrased query with identical context and low stopword/case variation
    second = await gateway.chat(key, "tier-fast", "capital France", temperature=0)
    assert second.status_code == 200, second.text
    h = second.headers
    assert h["x-gateway-cache"] == "SEMANTIC_HIT"
    assert h["x-gateway-provider"] == "cache"
    assert h["x-gateway-model"] == "mock-fast"
    assert h["x-gateway-cost-usd"] == "0.000000"
    assert h["x-gateway-fallback-count"] == "0"
    assert h["x-gateway-ttft-ms"].isdigit()
    assert text_of(second) == text_of(first)
    assert second.json()["id"] != first.json()["id"]
    assert second.json()["usage"] == first.json()["usage"]
    assert await upstream_calls(mock_a) == 1


async def test_different_system_prompt_is_a_semantic_miss(
    gateway: Gateway, mock_a: MockControl
) -> None:
    key = await gateway.tenant_key(semantic_threshold=0.8)
    first = await gateway.client.post(
        "/v1/chat/completions",
        json={
            "model": "tier-fast",
            "messages": [
                {"role": "system", "content": "You are a concise assistant."},
                {"role": "user", "content": "What is the capital of France?"},
            ],
            "temperature": 0,
        },
        headers=bearer(key),
    )
    assert first.status_code == 200, first.text
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)

    # Different system prompt -> different context_hash -> must be a MISS
    second = await gateway.client.post(
        "/v1/chat/completions",
        json={
            "model": "tier-fast",
            "messages": [
                {"role": "system", "content": "You are a verbose academic assistant."},
                {"role": "user", "content": "capital France"},
            ],
            "temperature": 0,
        },
        headers=bearer(key),
    )
    assert second.status_code == 200, second.text
    assert second.headers["x-gateway-cache"] == "MISS"
    assert await upstream_calls(mock_a) == 2


async def test_strict_threshold_misses(gateway: Gateway, mock_a: MockControl) -> None:
    # Threshold 0.999 requires near-exact similarity
    key = await gateway.tenant_key(semantic_threshold=0.999)
    first = await gateway.chat(key, "tier-fast", "What is the capital of France?", temperature=0)
    assert first.status_code == 200, first.text
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)

    second = await gateway.chat(key, "tier-fast", "Tell me about France's capital", temperature=0)
    assert second.status_code == 200, second.text
    assert second.headers["x-gateway-cache"] == "MISS"
    assert await upstream_calls(mock_a) == 2


async def test_semantic_cache_is_tenant_isolated(gateway: Gateway, mock_a: MockControl) -> None:
    key_a = await gateway.tenant_key(semantic_threshold=0.8)
    key_b = await gateway.tenant_key(semantic_threshold=0.8)

    first = await gateway.chat(key_a, "tier-fast", "What is the capital of France?", temperature=0)
    assert first.status_code == 200, first.text
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)

    # Tenant A gets a semantic hit
    hit_a = await gateway.chat(key_a, "tier-fast", "capital France", temperature=0)
    assert hit_a.headers["x-gateway-cache"] == "SEMANTIC_HIT"

    # Tenant B with same paraphrase gets a MISS
    miss_b = await gateway.chat(key_b, "tier-fast", "capital France", temperature=0)
    assert miss_b.headers["x-gateway-cache"] == "MISS"
    assert await upstream_calls(mock_a) == 2


async def test_semantic_cache_expires_after_ttl(gateway: Gateway, mock_a: MockControl) -> None:
    tenant = await gateway.new_tenant(cache_ttl_s=1, semantic_threshold=0.8)
    key = await gateway.new_key(tenant["id"])

    first = await gateway.chat(key, "tier-fast", "What is the capital of France?", temperature=0)
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)

    # Wait 2 seconds for TTL to expire
    import asyncio

    await asyncio.sleep(2.0)

    again = await gateway.chat(key, "tier-fast", "capital France", temperature=0)
    assert again.headers["x-gateway-cache"] == "MISS"
    assert await upstream_calls(mock_a) == 2


@pytest.mark.parametrize(
    ("policy", "headers", "body"),
    [
        ({"semantic_cache_enabled": False}, {}, {"temperature": 0}),
        ({"semantic_bypass_tiers": ["tier-fast"]}, {}, {"temperature": 0}),
        ({}, {"Cache-Control": "no-cache"}, {"temperature": 0}),
        ({}, {}, {"temperature": 0.5}),
        ({}, {}, {"temperature": 0, "tools": TOOLS}),
    ],
    ids=["semantic-disabled", "bypass-tier", "no-cache", "temperature", "tools"],
)
async def test_semantic_bypass_reports_miss(
    gateway: Gateway,
    mock_a: MockControl,
    policy: dict[str, Any],
    headers: dict[str, str],
    body: dict[str, Any],
) -> None:
    tenant = await gateway.new_tenant(**policy)
    key = await gateway.new_key(tenant["id"])
    first = await gateway.chat(
        key, "tier-fast", "What is the capital of France?", headers=headers, **body
    )
    assert first.status_code == 200, first.text
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)

    second = await gateway.chat(key, "tier-fast", "capital France", headers=headers, **body)
    assert second.status_code == 200, second.text
    assert second.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)
    assert await upstream_calls(mock_a) == 2


async def test_qdrant_unavailable_degrades_to_miss(
    seeded_database_url: str, test_redis_url: str, mock_a: MockControl
) -> None:
    def errors() -> float:
        return REGISTRY.get_sample_value("gateway_cache_errors_total", {"tier": "semantic"}) or 0.0

    before = errors()
    dead_qdrant = "http://127.0.0.1:1"
    async with running_gateway(
        seeded_database_url,
        test_redis_url,
        qdrant_url=dead_qdrant,
        qdrant_collection=TEST_COLLECTION,
        embedder="mock",
        reset_breakers=False,
    ) as gw:
        key = await gw.tenant_key(semantic_threshold=0.8)
        for _ in range(2):
            resp = await gw.chat(key, "tier-fast", f"dead qdrant {uuid.uuid4()}", temperature=0)
            assert resp.status_code == 200, resp.text
            assert resp.headers["x-gateway-cache"] == "MISS"
        await settle(gw)
    assert errors() > before
    assert await upstream_calls(mock_a) == 2


async def test_semantic_hit_replays_as_stream(served: Gateway, mock_a: MockControl) -> None:
    key = await served.tenant_key(semantic_threshold=0.8)
    first = await served.chat(key, "tier-fast", "What is the capital of France?", temperature=0)
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(served)

    headers, frames = await stream_chat(
        served,
        key,
        "capital France",
        temperature=0,
        stream_options={"include_usage": True},
    )
    assert headers["x-gateway-cache"] == "SEMANTIC_HIT"
    assert headers["x-gateway-provider"] == "cache"
    assert headers["x-gateway-cost-usd"] == "0.000000"
    assert headers["content-type"].startswith("text/event-stream")
    data = [f for f in frames if f.data is not None]
    assert data[-1].data == "[DONE]"
    chunks = [f.json() for f in data[:-1]]
    assert chunks[0]["choices"][0]["delta"] == {"role": "assistant", "content": ""}
    assert "".join(f.json()["choices"][0]["delta"]["content"] for f in content_pieces(frames)) == (
        text_of(first)
    )
    assert chunks[-1]["choices"] == [] and chunks[-1]["usage"] == first.json()["usage"]
    assert [f.comment for f in frames if f.comment is not None] == ["gateway-cost-usd=0.000000"]
    assert await upstream_calls(mock_a) == 1


async def test_semantic_hit_does_not_write_to_exact_cache(
    gateway: Gateway, mock_a: MockControl, redis: Redis
) -> None:
    tenant = await gateway.new_tenant(semantic_threshold=0.8)
    key = await gateway.new_key(tenant["id"])

    # First request: original prompt -> MISS -> stores into exact cache for prompt 1
    resp1 = await gateway.chat(key, "tier-fast", "What is the capital of France?", temperature=0)
    assert resp1.headers["x-gateway-cache"] == "MISS"
    await settle(gateway)

    # Second request: paraphrase -> SEMANTIC_HIT -> must NOT populate exact cache for paraphrase
    resp2 = await gateway.chat(key, "tier-fast", "capital France", temperature=0)
    assert resp2.headers["x-gateway-cache"] == "SEMANTIC_HIT"
    await settle(gateway)

    # Let's inspect exact cache keys in Redis
    exact_keys = [k async for k in redis.scan_iter(f"ec:{{t:{tenant['id']}}}:*")]
    # Exactly one exact cache key exists (from the first request), NOT two!
    assert len(exact_keys) == 1
    assert await upstream_calls(mock_a) == 1
