"""Chaos: two replicas (separate ``create_app()``) share one Redis breaker view."""

from __future__ import annotations

import pytest

from tests.conftest import MockControl, WaitForBreakerState
from tests.gateway_harness import Gateway

pytestmark = pytest.mark.chaos


async def test_failures_seen_by_replica_a_open_the_breaker_for_replica_b(
    two_gateways: tuple[Gateway, Gateway],
    mocks: tuple[MockControl, MockControl],
    wait_for_breaker_state: WaitForBreakerState,
) -> None:
    gw_a, gw_b = two_gateways
    assert gw_a.app is not gw_b.app and gw_a.app.state.breaker is not gw_b.app.state.breaker
    mock_a, _ = mocks
    key_a = await gw_a.tenant_key()
    key_b = await gw_b.tenant_key()  # tenants/keys live in the shared Postgres
    await mock_a.set_faults(mode="error", status=503, rate=1.0, retry_after_s=0)

    for _ in range(8):  # only replica A ever talks to the failing provider
        resp = await gw_a.chat(key_a, "tier-fast")
        assert resp.status_code == 200
    await wait_for_breaker_state(gw_a, "mock-a", "OPEN")
    hits_after_a = int((await mock_a.stats())["requests"])

    # Replica B never saw a failure, yet it sees the breaker OPEN and skips mock-a instantly.
    await wait_for_breaker_state(gw_b, "mock-a", "OPEN")
    for _ in range(5):
        resp = await gw_b.chat(key_b, "tier-fast")
        assert resp.status_code == 200
        assert resp.headers["x-gateway-provider"] == "mock-b"
        assert resp.headers["x-gateway-fallback-count"] == "1"
    assert int((await mock_a.stats())["requests"]) == hits_after_a
