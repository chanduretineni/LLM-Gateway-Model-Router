"""Request deadline math: 60 % hop cap, 250 ms skip rule, header override cap."""

from __future__ import annotations

import pytest

from llmgw.gateway.providers.base import HopTimeouts
from llmgw.gateway.resilience.deadline import RequestDeadline, effective_budget_ms
from tests.unit.helpers import FakeClock

PROVIDER = HopTimeouts(connect=2.0, ttft=10.0, read_idle=30.0, total=60.0)


def test_header_override_is_capped_by_policy() -> None:
    assert effective_budget_ms(None, 30000) == 30000
    assert effective_budget_ms(5000, 30000) == 5000
    assert effective_budget_ms(120000, 30000) == 30000


def test_hop_gets_at_most_60_percent_while_candidates_remain() -> None:
    clock = FakeClock()
    deadline = RequestDeadline(10_000, clock)
    hop = deadline.hop_timeouts(PROVIDER, more_candidates=True)
    assert hop is not None
    assert hop.connect == 2.0  # already under the cap
    assert hop.ttft == pytest.approx(6.0)  # min(10, 0.6 * 10)
    assert hop.total == pytest.approx(6.0)
    assert hop.read_idle == 30.0


def test_last_candidate_may_use_all_remaining_time() -> None:
    clock = FakeClock()
    deadline = RequestDeadline(10_000, clock)
    clock.advance(4.0)
    hop = deadline.hop_timeouts(PROVIDER, more_candidates=False)
    assert hop is not None
    assert hop.ttft == pytest.approx(6.0) and hop.total == pytest.approx(6.0)
    assert hop.connect == 2.0


def test_connect_is_bounded_by_the_remaining_budget() -> None:
    clock = FakeClock()
    deadline = RequestDeadline(1_000, clock)
    hop = deadline.hop_timeouts(PROVIDER, more_candidates=True)
    assert hop is not None
    assert hop.connect == pytest.approx(0.6) and hop.ttft == pytest.approx(0.6)


def test_hop_is_not_started_below_250_ms() -> None:
    clock = FakeClock()
    deadline = RequestDeadline(1_000, clock)
    clock.advance(0.74)  # 260 ms left
    assert deadline.hop_timeouts(PROVIDER, more_candidates=False) is not None
    clock.advance(0.02)  # 240 ms left
    assert deadline.hop_timeouts(PROVIDER, more_candidates=False) is None
    assert deadline.hop_timeouts(PROVIDER, more_candidates=True) is None
    assert not deadline.can_start_hop()


def test_expired_deadline_has_zero_remaining() -> None:
    clock = FakeClock()
    deadline = RequestDeadline(100, clock)
    clock.advance(5.0)
    assert deadline.remaining_s() == 0.0


def test_stream_hop_keeps_capped_ttft_but_owns_remaining_time_for_the_body() -> None:
    clock = FakeClock()
    deadline = RequestDeadline(10_000, clock)
    hop = deadline.hop_timeouts(PROVIDER, more_candidates=True, stream=True)
    assert hop is not None
    assert hop.ttft == pytest.approx(6.0)
    assert hop.total == pytest.approx(10.0)
