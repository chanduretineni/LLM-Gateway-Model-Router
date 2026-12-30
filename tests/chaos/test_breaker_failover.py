"""Chaos: provider fault bursts open the shared breaker; recovery goes through ONE probe."""

from __future__ import annotations

import asyncio

import pytest
from redis.asyncio import Redis

from tests.conftest import MockControl, WaitForBreakerState
from tests.gateway_harness import CHAOS_BREAKER, Gateway, wait_until

pytestmark = pytest.mark.chaos

COOLDOWN_MS = CHAOS_BREAKER["cooldown_ms"]
THRESHOLD = CHAOS_BREAKER["failure_count"]


async def mock_requests(mock: MockControl) -> int:
    return int((await mock.stats())["requests"])


async def open_mock_a_breaker(
    gateway: Gateway, key: str, mock_a: MockControl, wait: WaitForBreakerState
) -> None:
    """429 burst until the breaker for mock-a is OPEN; every client request must still be 200."""
    await mock_a.set_faults(mode="error", status=429, rate=1.0, retry_after_s=0)
    for _ in range(THRESHOLD + 3):
        resp = await gateway.chat(key, "tier-fast")
        assert resp.status_code == 200, resp.text
        assert resp.headers["x-gateway-provider"] == "mock-b"
    await wait(gateway, "mock-a", "OPEN")


async def wait_cooldown_elapsed(gateway: Gateway, redis: Redis) -> None:
    """Poll Redis ``TIME`` against ``opened_at_ms`` (no traffic, so no state change)."""

    async def elapsed() -> bool:
        opened = (await gateway.breaker("mock-a"))["opened_at_ms"]
        seconds, micros = await redis.time()
        return bool(int(seconds) * 1000 + int(micros) // 1000 - opened >= COOLDOWN_MS)

    await wait_until(elapsed, timeout=COOLDOWN_MS / 1000 + 5, interval=0.05)


async def test_429_burst_opens_breaker_then_single_probe_recovers(
    chaos_gateway: Gateway,
    mocks: tuple[MockControl, MockControl],
    wait_for_breaker_state: WaitForBreakerState,
) -> None:
    mock_a, mock_b = mocks
    key = await chaos_gateway.tenant_key()
    statuses: list[int] = []

    await mock_a.set_faults(mode="error", status=429, rate=1.0, retry_after_s=0)
    for _ in range(12):
        resp = await chaos_gateway.chat(key, "tier-fast")
        statuses.append(resp.status_code)
        assert resp.headers["x-gateway-provider"] == "mock-b"
        assert resp.headers["x-gateway-fallback-count"] == "1"
    await wait_for_breaker_state(chaos_gateway, "mock-a", "OPEN")
    # mock-a was hit only until the breaker tripped; the rest of the burst skipped it instantly.
    assert await mock_requests(mock_a) == THRESHOLD
    assert (await chaos_gateway.breaker("mock-a"))["window_failures"] >= THRESHOLD

    # Provider recovers (faults cleared, stats kept) while the breaker is still cooling down.
    await mock_a.set_faults()

    async def drive() -> None:
        resp = await chaos_gateway.chat(key, "tier-fast")
        statuses.append(resp.status_code)

    await wait_for_breaker_state(chaos_gateway, "mock-a", "CLOSED", drive=drive)
    assert set(statuses) == {200}  # client error rate was 0 throughout
    # During the cooldown nothing reached mock-a; the single HALF_OPEN probe was its only call.
    assert await mock_requests(mock_a) == THRESHOLD + 1
    served_b = await mock_requests(mock_b)

    resp = await chaos_gateway.chat(key, "tier-fast")  # traffic returns to the primary
    assert resp.status_code == 200
    assert resp.headers["x-gateway-provider"] == "mock-a"
    assert resp.headers["x-gateway-fallback-count"] == "0"
    assert await mock_requests(mock_b) == served_b


async def test_fifty_concurrent_requests_at_cooldown_expiry_send_one_probe(
    chaos_gateway: Gateway,
    mocks: tuple[MockControl, MockControl],
    wait_for_breaker_state: WaitForBreakerState,
    redis: Redis,
) -> None:
    mock_a, _ = mocks
    key = await chaos_gateway.tenant_key()
    await open_mock_a_breaker(chaos_gateway, key, mock_a, wait_for_breaker_state)
    before = await mock_requests(mock_a)

    # Healthy again but slow, so the probe is still in flight while the 50 requests arrive.
    await mock_a.set_faults(mode="latency", rate=1.0, latency_ms=800)
    await wait_cooldown_elapsed(chaos_gateway, redis)

    burst = asyncio.gather(*(chaos_gateway.chat(key, "tier-fast") for _ in range(50)))
    # While the slow probe is in flight the breaker is HALF_OPEN (OPEN -> HALF_OPEN -> CLOSED).
    await wait_for_breaker_state(chaos_gateway, "mock-a", "HALF_OPEN")
    responses = await burst
    assert [r.status_code for r in responses] == [200] * 50
    providers = [r.headers["x-gateway-provider"] for r in responses]
    assert providers.count("mock-a") == 1  # the probe
    assert providers.count("mock-b") == 49
    assert await mock_requests(mock_a) - before == 1
    await wait_for_breaker_state(chaos_gateway, "mock-a", "CLOSED")
