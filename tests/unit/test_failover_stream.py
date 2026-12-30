"""Stream orchestration with fake adapters: commit point, pre-commit failover, holdback."""

from __future__ import annotations

import pytest

from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.providers.base import StreamEvent, UpstreamRequest, Usage
from llmgw.gateway.providers.errors import (
    ClientRequestError,
    StreamInterruptedError,
    TTFTTimeoutError,
    UpstreamStatusError,
)
from llmgw.gateway.resilience.deadline import RequestDeadline
from llmgw.gateway.resilience.failover import Acquisition, Decision, FailoverOrchestrator
from tests.unit.fake_providers import (
    FakeAdapter,
    FakeBreaker,
    FakeProviders,
    StreamScript,
    chain,
    content,
    finish,
)
from tests.unit.helpers import FakeClock

REQUEST = UpstreamRequest(model="alias", messages=[{"role": "user", "content": "hi"}], stream=True)
PREAMBLE = StreamEvent()  # role-only chunk: no delta, no finish


def make(*adapters: FakeAdapter) -> FailoverOrchestrator:
    return FailoverOrchestrator(FakeProviders(*adapters))


def deadline() -> RequestDeadline:
    return RequestDeadline(30_000, FakeClock())


async def collect(stream: object) -> list[StreamEvent]:
    return [e async for e in stream.events()]  # type: ignore[attr-defined]


async def test_commits_on_first_content_and_replays_held_preamble_in_order() -> None:
    script = StreamScript([PREAMBLE, content("Hel"), content("lo"), finish(Usage(3, 2))])
    a = FakeAdapter("a", [script])
    committed = await make(a).open_stream_with_failover(chain("a"), REQUEST, deadline())
    assert committed.hop.provider == "a" and committed.fallback_count == 0
    events = await collect(committed)
    assert [e.delta for e in events] == ["", "Hel", "lo", ""]
    assert events[-1].usage == Usage(3, 2)


async def test_open_failure_before_first_token_falls_back_silently() -> None:
    a = FakeAdapter("a", [UpstreamStatusError(500)])
    b = FakeAdapter("b", [StreamScript([content("from b"), finish()])])
    breaker = FakeBreaker()
    committed = await make(a, b).open_stream_with_failover(
        chain("a", "b"), REQUEST, deadline(), breaker
    )
    assert committed.hop.provider == "b" and committed.fallback_count == 1
    assert breaker.recorded == [("a", False, False)]  # success is recorded when the stream ends
    await committed.record_completed()
    assert breaker.recorded == [("a", False, False), ("b", True, False)]


async def test_drop_before_first_token_falls_back_and_closes_the_failed_stream() -> None:
    a = FakeAdapter("a", [StreamScript([PREAMBLE], error=StreamInterruptedError("drop"))])
    b = FakeAdapter("b", [StreamScript([content("ok"), finish()])])
    committed = await make(a, b).open_stream_with_failover(chain("a", "b"), REQUEST, deadline())
    assert committed.hop.provider == "b"
    assert a.closed_streams == 1


async def test_ttft_timeout_before_first_token_falls_back() -> None:
    a = FakeAdapter("a", [StreamScript(error=TTFTTimeoutError("slow"))])
    b = FakeAdapter("b", [StreamScript([content("ok"), finish()])])
    committed = await make(a, b).open_stream_with_failover(chain("a", "b"), REQUEST, deadline())
    assert committed.hop.provider == "b" and committed.fallback_count == 1


async def test_stream_that_ends_without_any_content_is_a_failure() -> None:
    a = FakeAdapter("a", [StreamScript([PREAMBLE])])
    b = FakeAdapter("b", [StreamScript([content("ok"), finish()])])
    committed = await make(a, b).open_stream_with_failover(chain("a", "b"), REQUEST, deadline())
    assert committed.hop.provider == "b"


async def test_failure_after_commit_is_not_failed_over_and_trips_via_record_interrupted() -> None:
    a = FakeAdapter(
        "a", [StreamScript([content("a"), content("b")], error=StreamInterruptedError("cut"))]
    )
    b = FakeAdapter("b", [StreamScript([content("never"), finish()])])
    breaker = FakeBreaker()
    committed = await make(a, b).open_stream_with_failover(
        chain("a", "b"), REQUEST, deadline(), breaker
    )
    seen: list[str] = []
    with pytest.raises(StreamInterruptedError):
        async for event in committed.events():
            seen.append(event.delta)
    assert seen == ["a", "b"] and b.calls == []

    await committed.record_interrupted()
    assert breaker.recorded == [("a", False, False)]  # no phantom success before the failure


async def test_client_error_before_first_token_is_returned_without_fallback() -> None:
    a = FakeAdapter("a", [ClientRequestError(400, "bad request")])
    b = FakeAdapter("b", [StreamScript([content("ok"), finish()])])
    with pytest.raises(GatewayHTTPError) as info:
        await make(a, b).open_stream_with_failover(chain("a", "b"), REQUEST, deadline())
    assert info.value.status == 400 and b.calls == []


async def test_all_hops_failing_before_first_token_is_502() -> None:
    a = FakeAdapter("a", [UpstreamStatusError(503)])
    b = FakeAdapter("b", [StreamScript(error=StreamInterruptedError("x"))])
    with pytest.raises(GatewayHTTPError) as info:
        await make(a, b).open_stream_with_failover(chain("a", "b"), REQUEST, deadline())
    assert info.value.status == 502 and info.value.code == "upstream_unavailable"


async def test_stream_hop_model_replaces_the_alias() -> None:
    a = FakeAdapter("a", [StreamScript([content("x"), finish()])])
    await make(a).open_stream_with_failover(chain("a", model="mock-fast"), REQUEST, deadline())
    assert a.calls[0][0].model == "mock-fast"


async def test_probe_stream_reports_reachable_at_commit_not_again_on_completion() -> None:
    a = FakeAdapter("a", [StreamScript([content("ok"), finish()])])
    breaker = FakeBreaker({"a": Acquisition(Decision.PROBE)})
    committed = await make(a).open_stream_with_failover(chain("a"), REQUEST, deadline(), breaker)
    assert breaker.recorded == [("a", True, True)]
    await committed.record_completed()
    assert breaker.recorded == [("a", True, True)]
