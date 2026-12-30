"""``LocalBreaker`` (the Redis-outage fallback) mirrors the Lua state machine; config merging."""

from __future__ import annotations

import pytest

from llmgw.gateway.resilience.breaker import BreakerConfig, BreakerRegistry, LocalBreaker
from llmgw.gateway.resilience.failover import Decision

CONFIG = BreakerConfig(
    window_ms=10_000, min_calls=5, failure_count=5, cooldown_ms=2_000, probe_lease_ms=1_000
)


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000

    def __call__(self) -> int:
        return self.now


def make() -> tuple[LocalBreaker, Clock]:
    clock = Clock()
    return LocalBreaker(BreakerRegistry({"p": CONFIG}), clock_ms=clock), clock


async def trip(breaker: LocalBreaker) -> None:
    for _ in range(5):
        await breaker.record("p", False, False)


async def test_trips_denies_probes_once_and_closes_on_probe_success() -> None:
    breaker, clock = make()
    assert (await breaker.acquire("p")).decision is Decision.ALLOW
    await trip(breaker)
    denied = await breaker.acquire("p")
    assert denied.decision is Decision.DENY and denied.retry_in_ms == 2_000

    clock.now += 2_000
    assert (await breaker.acquire("p")).decision is Decision.PROBE
    assert (await breaker.acquire("p")).decision is Decision.DENY  # lease held
    await breaker.record("p", True, True)
    assert (await breaker.acquire("p")).decision is Decision.ALLOW
    assert breaker.snapshot("p").window_calls == 0


async def test_failed_probe_reopens_and_stale_lease_is_retaken() -> None:
    breaker, clock = make()
    await trip(breaker)
    clock.now += 2_000
    assert (await breaker.acquire("p")).decision is Decision.PROBE
    clock.now += 1_000  # lease expired without a report
    assert (await breaker.acquire("p")).decision is Decision.PROBE
    await breaker.record("p", False, True)
    assert breaker.snapshot("p").state == "OPEN"
    assert (await breaker.acquire("p")).decision is Decision.DENY


async def test_window_expiry_and_stray_results() -> None:
    breaker, clock = make()
    for _ in range(4):
        await breaker.record("p", False, False)
    clock.now += 10_000  # all four age out
    await breaker.record("p", False, False)
    assert breaker.snapshot("p").state == "CLOSED"
    for _ in range(4):
        await breaker.record("p", False, False)
    assert breaker.snapshot("p").state == "OPEN"
    opened = breaker.snapshot("p").opened_at_ms
    await breaker.record("p", False, False)  # stray late result while open
    assert breaker.snapshot("p").opened_at_ms == opened


def test_config_layers_and_unknown_keys() -> None:
    cfg = BreakerConfig.from_mapping({"cooldown_ms": 5, "min_calls": "3"}, {"cooldown_ms": 7})
    assert (cfg.cooldown_ms, cfg.min_calls, cfg.window_ms) == (7, 3, 30_000)
    with pytest.raises(ValueError, match="unknown breaker setting"):
        BreakerConfig.from_mapping({"cooldown": 1})
