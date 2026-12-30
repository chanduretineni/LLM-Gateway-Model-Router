"""Sync fallback orchestration with fake adapters: triggers, neutrality, deadline, breaker."""

from __future__ import annotations

import pytest

from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.providers.base import UpstreamRequest
from llmgw.gateway.providers.errors import (
    ClientRequestError,
    ConnectTimeoutError,
    ProviderAuthError,
    UpstreamStatusError,
)
from llmgw.gateway.resilience.deadline import RequestDeadline
from llmgw.gateway.resilience.failover import Acquisition, Decision, FailoverOrchestrator
from tests.unit.fake_providers import (
    FakeAdapter,
    FakeBreaker,
    FakeProviders,
    chain,
    ok_result,
)
from tests.unit.helpers import FakeClock

REQUEST = UpstreamRequest(model="client-model", messages=[{"role": "user", "content": "hi"}])


def make(*adapters: FakeAdapter) -> FailoverOrchestrator:
    return FailoverOrchestrator(FakeProviders(*adapters))


def deadline(ms: int = 30_000, clock: FakeClock | None = None) -> RequestDeadline:
    return RequestDeadline(ms, clock or FakeClock())


async def test_primary_success_has_no_fallbacks_and_hop_model_is_used() -> None:
    a = FakeAdapter("a", [ok_result()])
    outcome = await make(a).run_sync(chain("a", "b", model="mock-fast"), REQUEST, deadline())
    assert outcome.hop.provider == "a" and outcome.fallback_count == 0
    assert a.calls[0][0].model == "mock-fast"  # the hop's model replaces the client alias


async def test_primary_500_falls_back_to_secondary_with_count_one() -> None:
    a = FakeAdapter("a", [UpstreamStatusError(500)])
    b = FakeAdapter("b", [ok_result("from b")])
    breaker = FakeBreaker()
    outcome = await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert outcome.hop.provider == "b" and outcome.fallback_count == 1
    assert outcome.result.text == "from b"
    assert breaker.recorded == [("a", False, False), ("b", True, False)]


async def test_client_error_is_not_retried_and_is_returned_as_400() -> None:
    a = FakeAdapter("a", [ClientRequestError(400, "bad temperature")])
    b = FakeAdapter("b", [ok_result()])
    breaker = FakeBreaker()
    with pytest.raises(GatewayHTTPError) as info:
        await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert info.value.status == 400 and info.value.message == "bad temperature"
    assert b.calls == []
    assert breaker.recorded == []  # neutral for a non-probe


async def test_all_hops_fail_returns_502_upstream_unavailable() -> None:
    a = FakeAdapter("a", [UpstreamStatusError(503)])
    b = FakeAdapter("b", [ConnectTimeoutError("t")])
    with pytest.raises(GatewayHTTPError) as info:
        await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline())
    assert info.value.status == 502 and info.value.code == "upstream_unavailable"


async def test_provider_401_falls_back_and_is_neutral_to_the_breaker() -> None:
    a = FakeAdapter("a", [ProviderAuthError(401)])
    b = FakeAdapter("b", [ok_result()])
    breaker = FakeBreaker()
    outcome = await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert outcome.hop.provider == "b" and outcome.fallback_count == 1
    assert ("a", False, False) not in breaker.recorded
    assert [r for r in breaker.recorded if r[0] == "a"] == []


async def test_neutral_result_from_a_probe_counts_as_reachable() -> None:
    a = FakeAdapter("a", [ProviderAuthError(403)])
    b = FakeAdapter("b", [ok_result()])
    breaker = FakeBreaker({"a": Acquisition(Decision.PROBE)})
    await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert breaker.recorded[0] == ("a", True, True)


async def test_failed_probe_records_a_probe_failure() -> None:
    a = FakeAdapter("a", [UpstreamStatusError(429)])
    b = FakeAdapter("b", [ok_result()])
    breaker = FakeBreaker({"a": Acquisition(Decision.PROBE)})
    await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert breaker.recorded[0] == ("a", False, True)


async def test_open_breaker_skips_hop_instantly_and_counts_as_fallback() -> None:
    a = FakeAdapter("a", [ok_result()])
    b = FakeAdapter("b", [ok_result("b")])
    breaker = FakeBreaker({"a": Acquisition(Decision.DENY, retry_in_ms=1500)})
    outcome = await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert a.calls == [] and outcome.hop.provider == "b" and outcome.fallback_count == 1


async def test_all_breakers_open_returns_503_with_retry_after() -> None:
    breaker = FakeBreaker(
        {
            "a": Acquisition(Decision.DENY, retry_in_ms=1500),
            "b": Acquisition(Decision.DENY, retry_in_ms=4200),
        }
    )
    orchestrator = make(FakeAdapter("a", [ok_result()]), FakeAdapter("b", [ok_result()]))
    with pytest.raises(GatewayHTTPError) as info:
        await orchestrator.run_sync(chain("a", "b"), REQUEST, deadline(), breaker)
    assert info.value.status == 503 and info.value.code == "upstream_unavailable"
    assert info.value.headers == {"Retry-After": "2"}


async def test_empty_chain_is_502() -> None:
    with pytest.raises(GatewayHTTPError) as info:
        await make().run_sync([], REQUEST, deadline())
    assert info.value.status == 502


async def test_deadline_exhausted_before_next_hop_is_504() -> None:
    clock = FakeClock()
    a = FakeAdapter("a", [UpstreamStatusError(500)], clock=clock, burn_s=0.9)
    b = FakeAdapter("b", [ok_result()])
    with pytest.raises(GatewayHTTPError) as info:
        await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(1000, clock))
    assert info.value.status == 504 and info.value.code == "deadline_exceeded"
    assert b.calls == []


async def test_last_hop_failing_after_the_deadline_is_504() -> None:
    clock = FakeClock()
    a = FakeAdapter("a", [UpstreamStatusError(500)], clock=clock, burn_s=2.0)
    with pytest.raises(GatewayHTTPError) as info:
        await make(a).run_sync(chain("a"), REQUEST, deadline(1000, clock))
    assert info.value.status == 504


async def test_hop_timeouts_follow_the_60_percent_rule() -> None:
    a = FakeAdapter("a", [UpstreamStatusError(500)])
    b = FakeAdapter("b", [ok_result()])
    await make(a, b).run_sync(chain("a", "b"), REQUEST, deadline(10_000))
    first, second = a.calls[0][1], b.calls[0][1]
    assert first.ttft == pytest.approx(6.0, abs=0.05)  # 60 % of ~10 s while b remains
    assert second.ttft == pytest.approx(10.0, abs=0.05)  # last candidate: everything left
