"""Stream failover (pre-first-token), mid-stream interruption and client disconnect."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import httpx
import pytest
import pytest_asyncio

from tests.conftest import MockControl
from tests.gateway_harness import (
    Gateway,
    bearer,
    content_pieces,
    read_sse,
    record_finalizations,
    served_gateway,
    wait_until,
)

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with served_gateway(seeded_database_url, test_redis_url) as gw:
        yield gw


@pytest_asyncio.fixture
async def mocks(
    mock_control: Callable[[str], MockControl],
) -> tuple[MockControl, MockControl]:
    a, b = mock_control("mock-a"), mock_control("mock-b")
    await a.reset()
    await b.reset()
    return a, b


@asynccontextmanager
async def stream_chat(
    gateway: Gateway, key: str, headers: dict[str, str] | None = None
) -> AsyncIterator[httpx.Response]:
    payload = {
        "model": "tier-fast",
        "messages": [{"role": "user", "content": "failover stream"}],
        "stream": True,
    }
    async with gateway.client.stream(
        "POST", "/v1/chat/completions", json=payload, headers={**bearer(key), **(headers or {})}
    ) as resp:
        yield resp


async def test_pre_first_token_error_falls_back_transparently(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(fail_next_n=1, status=500)
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key) as resp:
        assert resp.status_code == 200
        assert resp.headers["x-gateway-provider"] == "mock-b"
        assert resp.headers["x-gateway-fallback-count"] == "1"
        frames = await read_sse(resp)
    assert content_pieces(frames)
    assert frames[-1].data == "[DONE]"
    assert not any(f.data and '"error"' in f.data for f in frames)
    assert (await mock_b.stats())["completed"] == 1


async def test_slow_first_token_times_out_and_falls_back(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(ttft_ms=5000)
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key, {"X-Request-Timeout-Ms": "2000"}) as resp:
        assert resp.status_code == 200
        assert resp.headers["x-gateway-provider"] == "mock-b"
        assert resp.headers["x-gateway-fallback-count"] == "1"
        frames = await read_sse(resp)
    assert frames[-1].data == "[DONE]"
    await wait_until(lambda: _cancelled(mock_a))  # the abandoned upstream was cancelled


async def _cancelled(mock: MockControl) -> bool:
    return int((await mock.stats())["cancelled"]) >= 1


async def test_mid_stream_drop_emits_error_chunk_then_done(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(
        mode="stream_drop",
        rate=1.0,
        drop_after_chunks=3,
        tokens_per_s=0,
        fixed_completion_tokens=20,
    )
    outcomes = record_finalizations(gateway)
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key) as resp:
        assert resp.status_code == 200
        assert resp.headers["x-gateway-provider"] == "mock-a"
        frames = await read_sse(resp)

    assert len(content_pieces(frames)) == 3
    assert frames[-1].data == "[DONE]"
    error = frames[-2].json()
    assert error["error"]["code"] == "stream_interrupted"
    assert not any(f.comment for f in frames)  # no cost comment on an interrupted stream
    assert (await mock_b.stats())["requests"] == 0  # no failover after the first token

    await wait_until(lambda: len(outcomes) == 1)
    assert outcomes[0].status == 502 and outcomes[0].error_code == "stream_interrupted"


async def test_client_disconnect_cancels_upstream_and_finalizes_once(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, _ = mocks
    await mock_a.set_faults(tokens_per_s=5, fixed_completion_tokens=40)
    outcomes = record_finalizations(gateway)
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if '"content":"' in line and '"content":""' not in line:
                break
        await resp.aclose()

    await wait_until(lambda: _cancelled(mock_a), timeout=5.0)
    await wait_until(lambda: len(outcomes) == 1)
    assert outcomes[0].status == 499 and outcomes[0].error_code == "client_disconnected"
    stats = await mock_a.stats()
    assert stats["completed"] == 0


async def test_all_hops_fail_before_first_token_returns_json_error(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(mode="error", rate=1.0, status=500)
    await mock_b.set_faults(mode="error", rate=1.0, status=500)
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key) as resp:
        assert resp.status_code == 502
        assert resp.headers["content-type"].startswith("application/json")
        body = (await resp.aread()).decode()
    assert '"error"' in body and "[DONE]" not in body
