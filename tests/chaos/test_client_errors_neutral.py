"""Chaos: client/config errors (400/401/403/404/422) must never trip the breaker."""

from __future__ import annotations

import pytest

from tests.conftest import MockControl
from tests.gateway_harness import Gateway

pytestmark = pytest.mark.chaos


async def test_hundred_provider_400s_keep_breaker_closed(
    chaos_gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(mode="error", status=400, rate=1.0)
    key = await chaos_gateway.tenant_key()
    for _ in range(100):
        resp = await chaos_gateway.chat(key, "tier-fast")
        assert resp.status_code == 400  # surfaced to the client, never retried on mock-b
    snap = await chaos_gateway.breaker("mock-a")
    assert snap["state"] == "CLOSED" and snap["window_calls"] == 0
    assert (await mock_a.stats())["requests"] == 100  # never skipped
    assert (await mock_b.stats())["requests"] == 0


@pytest.mark.parametrize("status", [401, 403, 404, 422])
async def test_other_neutral_statuses_do_not_trip_the_breaker(
    chaos_gateway: Gateway, mocks: tuple[MockControl, MockControl], status: int
) -> None:
    mock_a, _ = mocks
    await mock_a.set_faults(mode="error", status=status, rate=1.0)
    key = await chaos_gateway.tenant_key()
    for _ in range(20):
        resp = await chaos_gateway.chat(key, "tier-fast")
        assert resp.status_code in (200, status)  # 401/403 fall back, 404/422 are client errors
    snap = await chaos_gateway.breaker("mock-a")
    assert snap["state"] == "CLOSED" and snap["window_calls"] == 0
