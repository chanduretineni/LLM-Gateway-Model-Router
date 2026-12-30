"""Request deadline budget shared by every hop of a fallback chain (P1-T07)."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import replace

from llmgw.gateway.providers.base import HopTimeouts

MIN_HOP_S = 0.25  # a hop is not started with less than 250 ms left
HOP_SHARE = 0.6  # a hop may use at most 60 % of the remaining time while candidates remain


def effective_budget_ms(header_ms: int | None, policy_ms: int) -> int:
    """``min(X-Request-Timeout-Ms or policy.request_deadline_ms, policy.request_deadline_ms)``."""
    return policy_ms if header_ms is None else min(header_ms, policy_ms)


class RequestDeadline:
    """Monotonic deadline; ``hop_timeouts`` derives each hop's budget from what is left."""

    def __init__(self, budget_ms: int, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self.budget_ms = budget_ms
        self._expires_at = clock() + budget_ms / 1000

    def remaining_s(self) -> float:
        return max(self._expires_at - self._clock(), 0.0)

    def can_start_hop(self) -> bool:
        return self.remaining_s() >= MIN_HOP_S

    def hop_timeouts(
        self, provider: HopTimeouts, *, more_candidates: bool, stream: bool = False
    ) -> HopTimeouts | None:
        """Per-hop budgets, or ``None`` when too little time is left to start the hop.

        While later candidates remain, connect/ttft/total are capped at 60 % of the remaining
        time so they keep a share. A stream that wins its hop owns the whole remaining time for
        the body (``total``), but its time to first token is still capped.
        """
        remaining = self.remaining_s()
        if remaining < MIN_HOP_S:
            return None
        cap = remaining * HOP_SHARE if more_candidates else remaining
        total_cap = remaining if stream else cap
        return replace(
            provider,
            connect=min(provider.connect, cap),
            ttft=min(provider.ttft, cap),
            total=min(provider.total, total_cap),
        )
