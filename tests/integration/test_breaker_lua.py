"""The §4.4/§4.5 Lua breaker against real Redis (DB 15): transitions, windows, leases, races."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable

import pytest
import pytest_asyncio
from redis.asyncio import Redis

from llmgw.gateway.metrics import REGISTRY
from llmgw.gateway.resilience.breaker import (
    BreakerConfig,
    BreakerRegistry,
    BreakerSnapshot,
    RedisBreaker,
)
from llmgw.gateway.resilience.failover import Acquisition, Decision
from tests.gateway_harness import wait_until

pytestmark = pytest.mark.integration

Factory = Callable[..., tuple[RedisBreaker, str]]


@pytest_asyncio.fixture
async def redis(test_redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(test_redis_url)
    try:
        yield client
    finally:
        await client.aclose()


@pytest_asyncio.fixture
async def make_breaker(redis: Redis) -> AsyncIterator[Factory]:
    """``make_breaker(**config) -> (RedisBreaker, unique_provider_name)``; keys cleaned up after."""
    providers: list[str] = []

    def factory(**config: float) -> tuple[RedisBreaker, str]:
        provider = f"lua-{uuid.uuid4().hex[:10]}"
        providers.append(provider)
        registry = BreakerRegistry({provider: BreakerConfig.from_mapping(config)})
        return RedisBreaker(redis, registry), provider

    try:
        yield factory
    finally:
        for provider in providers:
            keys = [key async for key in redis.scan_iter(f"cb:{{p:{provider}}}:*")]
            if keys:
                await redis.delete(*keys)


async def snapshot_of(breaker: RedisBreaker) -> BreakerSnapshot:
    (snap,) = await breaker.snapshot()
    return snap


async def redis_now_ms(redis: Redis) -> int:
    seconds, micros = await redis.time()
    return int(seconds) * 1000 + int(micros) // 1000


async def wait_cooldown_elapsed(redis: Redis, breaker: RedisBreaker, cooldown_ms: int) -> None:
    """Poll (Redis TIME vs ``opened_at_ms``) without touching breaker state."""

    async def elapsed() -> bool:
        opened = (await snapshot_of(breaker)).opened_at_ms
        assert opened is not None
        return await redis_now_ms(redis) - opened >= cooldown_ms

    await wait_until(elapsed, timeout=5.0, interval=0.02)


async def fail(breaker: RedisBreaker, provider: str, times: int = 1) -> None:
    for _ in range(times):
        await breaker.record(provider, False, False)


COOLDOWN_MS = 250
FAST = {
    "window_ms": 10_000,
    "min_calls": 5,
    "failure_count": 5,
    "cooldown_ms": COOLDOWN_MS,
    "probe_lease_ms": 5_000,
}


async def test_full_transition_table(redis: Redis, make_breaker: Factory) -> None:
    breaker, p = make_breaker(**FAST)

    assert await breaker.acquire(p) == Acquisition(Decision.ALLOW)  # CLOSED
    await fail(breaker, p, 4)
    assert (await snapshot_of(breaker)).state == "CLOSED"  # below failure_count
    await fail(breaker, p)  # 5th failure trips it
    snap = await snapshot_of(breaker)
    assert snap.state == "OPEN" and snap.opened_at_ms is not None and snap.source == "redis"

    denied = await breaker.acquire(p)  # OPEN + cooling down
    assert denied.decision is Decision.DENY and 0 < denied.retry_in_ms <= COOLDOWN_MS

    await wait_cooldown_elapsed(redis, breaker, COOLDOWN_MS)
    assert (await breaker.acquire(p)).decision is Decision.PROBE  # OPEN -> HALF_OPEN
    assert (await snapshot_of(breaker)).state == "HALF_OPEN"
    assert (await breaker.acquire(p)).decision is Decision.DENY  # single probe lease

    await breaker.record(p, False, True)  # probe failed -> OPEN, fresh cooldown
    assert (await snapshot_of(breaker)).state == "OPEN"
    assert (await breaker.acquire(p)).decision is Decision.DENY

    await wait_cooldown_elapsed(redis, breaker, COOLDOWN_MS)
    assert (await breaker.acquire(p)).decision is Decision.PROBE
    await breaker.record(p, True, True)  # probe ok -> CLOSED, window forgotten
    snap = await snapshot_of(breaker)
    assert (snap.state, snap.window_calls, snap.window_failures) == ("CLOSED", 0, 0)
    assert snap.opened_at_ms is None and snap.probe_until_ms is None
    assert await breaker.acquire(p) == Acquisition(Decision.ALLOW)


async def test_failure_rate_threshold_needs_min_calls(make_breaker: Factory) -> None:
    breaker, p = make_breaker(**{**FAST, "failure_count": 100, "min_calls": 10})
    for _ in range(5):
        await breaker.record(p, True, False)
    await fail(breaker, p, 4)  # 9 calls, 4/9 failing: under min_calls and under the rate
    assert (await snapshot_of(breaker)).state == "CLOSED"
    await fail(breaker, p)  # 10 calls, 5/10 = 0.5 >= failure_rate
    assert (await snapshot_of(breaker)).state == "OPEN"


async def test_failures_age_out_of_the_window(make_breaker: Factory) -> None:
    breaker, p = make_breaker(window_ms=300, min_calls=100, failure_count=3, cooldown_ms=1000)
    await fail(breaker, p, 2)
    assert (await snapshot_of(breaker)).window_failures == 2

    async def aged_out() -> bool:
        return (await snapshot_of(breaker)).window_failures == 0

    await wait_until(aged_out, timeout=3.0, interval=0.05)
    await fail(breaker, p)  # old failures were evicted: 1 < failure_count
    snap = await snapshot_of(breaker)
    assert snap.state == "CLOSED" and snap.window_failures == 1


async def test_stray_result_while_open_is_ignored(make_breaker: Factory) -> None:
    breaker, p = make_breaker(**{**FAST, "cooldown_ms": 60_000})
    await fail(breaker, p, 5)
    before = await snapshot_of(breaker)
    await fail(breaker, p, 3)
    await breaker.record(p, True, False)
    after = await snapshot_of(breaker)
    assert after.state == "OPEN" and after.opened_at_ms == before.opened_at_ms
    assert after.window_failures == before.window_failures


async def test_stale_probe_lease_can_be_retaken(redis: Redis, make_breaker: Factory) -> None:
    breaker, p = make_breaker(**{**FAST, "probe_lease_ms": 200})
    await fail(breaker, p, 5)
    await wait_cooldown_elapsed(redis, breaker, COOLDOWN_MS)
    assert (await breaker.acquire(p)).decision is Decision.PROBE  # owner then "crashes"
    assert (await breaker.acquire(p)).decision is Decision.DENY

    async def retaken() -> bool:
        return (await breaker.acquire(p)).decision is Decision.PROBE

    await wait_until(retaken, timeout=3.0, interval=0.05)


async def test_concurrent_acquire_at_cooldown_expiry_grants_one_probe(
    redis: Redis, make_breaker: Factory
) -> None:
    breaker, p = make_breaker(**FAST)
    await fail(breaker, p, 5)
    await wait_cooldown_elapsed(redis, breaker, COOLDOWN_MS)
    results = await asyncio.gather(*(breaker.acquire(p) for _ in range(50)))
    decisions = [r.decision for r in results]
    assert decisions.count(Decision.PROBE) == 1
    assert decisions.count(Decision.DENY) == 49


async def test_redis_failure_falls_back_to_local_breaker() -> None:
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.2)
    p = f"lua-{uuid.uuid4().hex[:10]}"
    registry = BreakerRegistry({p: BreakerConfig.from_mapping(FAST)})
    breaker = RedisBreaker(dead, registry, retry_redis_after_s=60.0)
    try:
        assert (await breaker.acquire(p)).decision is Decision.ALLOW  # no exception reaches callers
        await fail(breaker, p, 5)
        assert (await breaker.acquire(p)).decision is Decision.DENY  # local breaker tripped
        (snap,) = await breaker.snapshot()
        assert snap.source == "local" and snap.state == "OPEN"
        errors = REGISTRY.get_sample_value("gateway_breaker_redis_errors_total", {"op": "acquire"})
        assert errors is not None and errors >= 1
    finally:
        await dead.aclose()
