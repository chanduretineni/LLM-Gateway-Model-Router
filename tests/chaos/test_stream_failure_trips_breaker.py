"""Chaos: stream failures and the breaker (pre-first-token is seamless, mid-stream is counted)."""

from __future__ import annotations

import httpx
import pytest

from tests.conftest import MockControl, WaitForBreakerState
from tests.gateway_harness import (
    CHAOS_BREAKER,
    Gateway,
    bearer,
    content_pieces,
    read_sse,
    wait_until,
)

pytestmark = pytest.mark.chaos

THRESHOLD = CHAOS_BREAKER["failure_count"]


async def stream_once(gateway: Gateway, key: str) -> tuple[httpx.Headers, list[str | None]]:
    payload = {
        "model": "tier-fast",
        "messages": [{"role": "user", "content": "chaos stream"}],
        "stream": True,
    }
    async with gateway.client.stream(
        "POST", "/v1/chat/completions", json=payload, headers=bearer(key)
    ) as resp:
        assert resp.status_code == 200
        frames = await read_sse(resp)
        assert frames[-1].data == "[DONE]"
        pieces = content_pieces(frames)
        error_codes = [
            f.json()["error"]["code"] for f in frames if f.data and f.data.startswith('{"error"')
        ]
        return resp.headers, [str(len(pieces)), *error_codes]


async def test_pre_first_token_failure_is_seamless_with_breaker_enabled(
    chaos_served_gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(fail_next_n=1, status=500)
    key = await chaos_served_gateway.tenant_key()
    headers, info = await stream_once(chaos_served_gateway, key)
    assert headers["x-gateway-provider"] == "mock-b"
    assert headers["x-gateway-fallback-count"] == "1"
    assert int(info[0]) > 0 and info[1:] == []  # content, no error frame
    assert (await mock_b.stats())["completed"] == 1
    snap = await chaos_served_gateway.breaker("mock-a")
    assert snap["state"] == "CLOSED" and snap["window_failures"] == 1


async def test_mid_stream_failures_are_counted_and_trip_the_breaker(
    chaos_served_gateway: Gateway,
    mocks: tuple[MockControl, MockControl],
    wait_for_breaker_state: WaitForBreakerState,
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(
        mode="stream_drop",
        rate=1.0,
        drop_after_chunks=3,
        tokens_per_s=0,
        fixed_completion_tokens=20,
    )
    gw = chaos_served_gateway
    key = await gw.tenant_key()

    for attempt in range(1, THRESHOLD + 1):
        headers, info = await stream_once(gw, key)
        assert headers["x-gateway-provider"] == "mock-a"
        assert info == ["3", "stream_interrupted"]  # 3 chunks, clean error termination, [DONE]

        async def failures_recorded(expected: int = attempt) -> bool:
            return int((await gw.breaker("mock-a"))["window_failures"]) == expected

        await wait_until(failures_recorded, timeout=5.0)  # failure count increments per stream

    await wait_for_breaker_state(gw, "mock-a", "OPEN")
    assert (await mock_b.stats())["requests"] == 0  # never retried after the first token

    headers, info = await stream_once(gw, key)  # breaker open: next stream skips mock-a
    assert headers["x-gateway-provider"] == "mock-b"
    assert headers["x-gateway-fallback-count"] == "1"
    assert int(info[0]) > 0 and info[1:] == []
    assert (await mock_a.stats())["requests"] == THRESHOLD
