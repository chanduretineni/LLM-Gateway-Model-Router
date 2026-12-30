"""Exact cache through the real gateway app, Redis DB 15 and the compose mocks (P2-T03)."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
import pytest
import pytest_asyncio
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

TOOLS = [{"type": "function", "function": {"name": "f", "parameters": {"type": "object"}}}]


@pytest_asyncio.fixture
async def gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with running_gateway(seeded_database_url, test_redis_url) as gw:
        yield gw


@pytest_asyncio.fixture
async def served(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with served_gateway(seeded_database_url, test_redis_url) as gw:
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
    """Wait for the finalize background tasks (where the cache write happens)."""
    await wait_until(lambda: gateway.app.state.tasks.pending == 0)


async def entry_keys(redis: Redis, tenant_id: str) -> list[bytes]:
    return [key async for key in redis.scan_iter(f"ec:{{t:{tenant_id}}}:*")]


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


async def test_miss_then_exact_hit_calls_upstream_once(
    gateway: Gateway, mock_a: MockControl
) -> None:
    key = await gateway.tenant_key()
    first = await gateway.chat(key, "tier-fast", "cache me", temperature=0)
    assert first.status_code == 200, first.text
    assert first.headers["x-gateway-cache"] == "MISS"
    assert first.headers["x-gateway-provider"] == "mock-a"
    await settle(gateway)

    second = await gateway.chat(key, "tier-fast", "cache me", temperature=0)
    assert second.status_code == 200, second.text
    h = second.headers
    assert h["x-gateway-cache"] == "EXACT_HIT"
    assert h["x-gateway-provider"] == "cache"
    assert h["x-gateway-model"] == "mock-fast"
    assert h["x-gateway-cost-usd"] == "0.000000"
    assert h["x-gateway-fallback-count"] == "0"
    assert h["x-gateway-ttft-ms"].isdigit()
    assert text_of(second) == text_of(first)
    assert second.json()["id"] != first.json()["id"]
    assert second.json()["usage"] == first.json()["usage"]
    assert await upstream_calls(mock_a) == 1


async def test_cache_is_tenant_isolated(gateway: Gateway, mock_a: MockControl) -> None:
    key_a, key_b = await gateway.tenant_key(), await gateway.tenant_key()
    assert (await gateway.chat(key_a, "tier-fast", "same prompt", temperature=0)).status_code == 200
    await settle(gateway)
    hit = await gateway.chat(key_a, "tier-fast", "same prompt", temperature=0)
    other = await gateway.chat(key_b, "tier-fast", "same prompt", temperature=0)
    assert hit.headers["x-gateway-cache"] == "EXACT_HIT"
    assert other.headers["x-gateway-cache"] == "MISS"
    assert await upstream_calls(mock_a) == 2


async def test_json_entry_replays_as_stream(served: Gateway, mock_a: MockControl) -> None:
    key = await served.tenant_key()
    first = await served.chat(key, "tier-fast", "json first", temperature=0)
    assert first.headers["x-gateway-cache"] == "MISS"
    await settle(served)

    headers, frames = await stream_chat(
        served,
        key,
        "json first",
        temperature=0,
        stream_options={"include_usage": True},
    )
    assert headers["x-gateway-cache"] == "EXACT_HIT"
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


async def test_stream_entry_replays_as_json(served: Gateway, mock_a: MockControl) -> None:
    key = await served.tenant_key()
    headers, frames = await stream_chat(served, key, "stream first", temperature=0)
    assert headers["x-gateway-cache"] == "MISS"
    streamed = "".join(f.json()["choices"][0]["delta"]["content"] for f in content_pieces(frames))
    await settle(served)

    hit = await served.chat(key, "tier-fast", "stream first", temperature=0)
    assert hit.headers["x-gateway-cache"] == "EXACT_HIT"
    assert text_of(hit) == streamed
    assert hit.json()["choices"][0]["finish_reason"] == "stop"
    assert await upstream_calls(mock_a) == 1


async def test_entry_expires_after_ttl(gateway: Gateway, mock_a: MockControl, redis: Redis) -> None:
    tenant = await gateway.new_tenant(cache_ttl_s=1)
    key = await gateway.new_key(tenant["id"])
    await gateway.chat(key, "tier-fast", "short lived", temperature=0)
    await settle(gateway)
    assert await entry_keys(redis, tenant["id"])

    async def expired() -> bool:
        return not await entry_keys(redis, tenant["id"])

    await wait_until(expired, timeout=5.0)
    again = await gateway.chat(key, "tier-fast", "short lived", temperature=0)
    assert again.headers["x-gateway-cache"] == "MISS"
    assert await upstream_calls(mock_a) == 2


@pytest.mark.parametrize(
    ("policy", "headers", "body"),
    [
        ({}, {}, {}),  # temperature omitted
        ({}, {}, {"temperature": 0.5}),
        ({}, {}, {"temperature": 0, "tools": TOOLS}),
        ({}, {"Cache-Control": "no-cache"}, {"temperature": 0}),
        ({}, {"Cache-Control": "no-store"}, {"temperature": 0}),
        ({"cache_enabled": False}, {}, {"temperature": 0}),
    ],
    ids=["no-temperature", "temperature", "tools", "no-cache", "no-store", "tenant-disabled"],
)
async def test_bypass_reports_miss_and_always_calls_upstream(
    gateway: Gateway,
    mock_a: MockControl,
    redis: Redis,
    policy: dict[str, Any],
    headers: dict[str, str],
    body: dict[str, Any],
) -> None:
    tenant = await gateway.new_tenant(**policy)
    key = await gateway.new_key(tenant["id"])
    for _ in range(2):
        resp = await gateway.chat(key, "tier-fast", "never cached", headers=headers, **body)
        assert resp.status_code == 200, resp.text
        assert resp.headers["x-gateway-cache"] == "MISS"
        await settle(gateway)
    assert await upstream_calls(mock_a) == 2
    assert await entry_keys(redis, tenant["id"]) == []  # a bypass never writes either


async def test_different_epoch_or_tier_is_a_miss(gateway: Gateway, mock_a: MockControl) -> None:
    tenant = await gateway.new_tenant()
    key = await gateway.new_key(tenant["id"])

    async def cache_header(model: str = "tier-fast") -> str:
        resp = await gateway.chat(key, model, "scoped", temperature=0)
        assert resp.status_code == 200, resp.text
        await settle(gateway)
        return str(resp.headers["x-gateway-cache"])

    assert [await cache_header(), await cache_header()] == ["MISS", "EXACT_HIT"]
    assert await cache_header("tier-frontier") == "MISS"  # other tier / model
    await gateway.set_policy(tenant["id"], cache_epoch=2)  # invalidates the tenant's entries
    assert await cache_header() == "MISS"
    assert await cache_header() == "EXACT_HIT"


async def test_redis_unavailable_degrades_to_miss(
    seeded_database_url: str, mock_a: MockControl
) -> None:
    def errors() -> float:
        return REGISTRY.get_sample_value("gateway_cache_errors_total", {"tier": "exact"}) or 0.0

    before = errors()
    dead_redis = "redis://127.0.0.1:1/0"
    async with running_gateway(seeded_database_url, dead_redis, reset_breakers=False) as gw:
        key = await gw.tenant_key()
        for _ in range(2):
            resp = await gw.chat(key, "tier-fast", f"dead redis {uuid.uuid4()}", temperature=0)
            assert resp.status_code == 200, resp.text
            assert resp.headers["x-gateway-cache"] == "MISS"
        await settle(gw)
    assert errors() > before
    assert await upstream_calls(mock_a) == 2
