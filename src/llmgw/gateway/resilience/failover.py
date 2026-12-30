"""Fallback orchestration across a chain of hops, bounded by one request deadline (§4.5, ADR-1/3).

The orchestrator owns hop ordering, deadline budgets, breaker ``acquire``/``record`` calls and
error classification. Adapters only raise ``ProviderError`` subclasses; everything else here is
transport-agnostic and unit-testable with fake adapters.
"""

from __future__ import annotations

import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Protocol, TypeVar

from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.providers.base import (
    HopTimeouts,
    ProviderAdapter,
    StreamEvent,
    UpstreamRequest,
    UpstreamResult,
    UpstreamStream,
)
from llmgw.gateway.providers.errors import (
    ClientRequestError,
    ProviderError,
    StreamInterruptedError,
)
from llmgw.gateway.providers.registry import ProviderSpec
from llmgw.gateway.resilience.deadline import RequestDeadline
from llmgw.gateway.routing.policy import Candidate
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

_T = TypeVar("_T")


class Decision(StrEnum):
    ALLOW = "ALLOW"
    PROBE = "PROBE"
    DENY = "DENY"


@dataclass(frozen=True, slots=True)
class Acquisition:
    decision: Decision
    retry_in_ms: int = 0


class BreakerPort(Protocol):
    """Circuit breaker as seen by the orchestrator (P1-T09 implements it on Redis)."""

    async def acquire(self, provider: str) -> Acquisition: ...

    async def record(self, provider: str, ok: bool, was_probe: bool) -> None: ...

    async def peek(self, provider: str) -> str:
        """Current state name (``CLOSED``/``OPEN``/``HALF_OPEN``); strictly read-only."""
        ...


class NoopBreaker:
    """Always allows, records nothing."""

    async def acquire(self, provider: str) -> Acquisition:
        return Acquisition(Decision.ALLOW)

    async def record(self, provider: str, ok: bool, was_probe: bool) -> None:
        return None

    async def peek(self, provider: str) -> str:
        return "CLOSED"


NOOP_BREAKER = NoopBreaker()


class ProviderLookup(Protocol):
    """The slice of ``ProviderRegistry`` the orchestrator needs."""

    def get(self, name: str) -> ProviderAdapter: ...

    def spec(self, name: str) -> ProviderSpec: ...


@dataclass(frozen=True, slots=True)
class SyncOutcome:
    result: UpstreamResult
    hop: Candidate
    fallback_count: int
    latency_ms: int


class CommittedStream:
    """A stream past its commit point: the first content chunk is in hand, hop is final.

    ``events()`` replays any held-back preamble then the live upstream events. After commit the
    client already has HTTP 200, so failures are reported through ``record_interrupted`` and
    cleanup is always ``aclose()``.
    """

    def __init__(
        self,
        *,
        hop: Candidate,
        fallback_count: int,
        ttft_ms: int,
        stream: UpstreamStream,
        held: list[StreamEvent],
        breaker: BreakerPort,
        was_probe: bool = False,
    ) -> None:
        self.hop = hop
        self.was_probe = was_probe
        self.fallback_count = fallback_count
        self.ttft_ms = ttft_ms
        self._stream = stream
        self._held = held
        self._breaker = breaker

    async def events(self) -> AsyncIterator[StreamEvent]:
        for event in self._held:
            yield event
        async for event in self._stream:
            yield event

    async def record_completed(self) -> None:
        """Clean finish counts as a success (a probe already reported "reachable" at commit)."""
        if not self.was_probe:
            await self._breaker.record(self.hop.provider, True, False)

    async def record_interrupted(self) -> None:
        """Mid-stream upstream failure: counts toward the breaker (§4.5)."""
        await self._breaker.record(self.hop.provider, False, False)

    async def aclose(self) -> None:
        await self._stream.aclose()


def _is_commit_event(event: StreamEvent) -> bool:
    """Commit point (ADR-1): first chunk with content/tool delta or a finish reason."""
    return bool(event.delta or event.finish_reason or event.tool_calls)


def deadline_exceeded() -> GatewayHTTPError:
    return GatewayHTTPError(
        504, "deadline_exceeded", "The request deadline was exceeded.", error_type="upstream_error"
    )


class FailoverOrchestrator:
    def __init__(self, providers: ProviderLookup) -> None:
        self._providers = providers

    async def run_sync(
        self,
        chain: Sequence[Candidate],
        request: UpstreamRequest,
        deadline: RequestDeadline,
        breaker: BreakerPort = NOOP_BREAKER,
    ) -> SyncOutcome:
        """Try each hop in order; return the first success or raise a ``GatewayHTTPError``."""
        started = time.monotonic()

        async def attempt(
            adapter: ProviderAdapter, hop: Candidate, timeouts: HopTimeouts
        ) -> UpstreamResult:
            return await adapter.complete(replace(request, model=hop.model), timeouts)

        result, hop, fallbacks, _ = await self._walk(
            chain, deadline, breaker, stream=False, attempt=attempt
        )
        return SyncOutcome(result, hop, fallbacks, round((time.monotonic() - started) * 1000))

    async def open_stream_with_failover(
        self,
        chain: Sequence[Candidate],
        request: UpstreamRequest,
        deadline: RequestDeadline,
        breaker: BreakerPort = NOOP_BREAKER,
    ) -> CommittedStream:
        """Open streams hop by hop until one produces its first content chunk (ADR-1).

        Any failure before that point (connect, status, TTFT, early drop) falls back to the next
        hop with no client-visible error; role-only preamble events are held back.
        """
        started = time.monotonic()

        async def attempt(
            adapter: ProviderAdapter, hop: Candidate, timeouts: HopTimeouts
        ) -> tuple[UpstreamStream, list[StreamEvent]]:
            stream = await adapter.open_stream(replace(request, model=hop.model), timeouts)
            held: list[StreamEvent] = []
            try:
                async for event in stream:
                    held.append(event)
                    if _is_commit_event(event):
                        return stream, held
                raise StreamInterruptedError("stream ended before the first token")
            except BaseException:
                await stream.aclose()
                raise

        (stream, held), hop, fallbacks, was_probe = await self._walk(
            chain, deadline, breaker, stream=True, attempt=attempt
        )
        return CommittedStream(
            hop=hop,
            fallback_count=fallbacks,
            ttft_ms=round((time.monotonic() - started) * 1000),
            stream=stream,
            held=held,
            breaker=breaker,
            was_probe=was_probe,
        )

    async def _walk(
        self,
        chain: Sequence[Candidate],
        deadline: RequestDeadline,
        breaker: BreakerPort,
        *,
        stream: bool,
        attempt: Callable[[ProviderAdapter, Candidate, HopTimeouts], Awaitable[_T]],
    ) -> tuple[_T, Candidate, int, bool]:
        """Shared hop loop: ``(value, serving hop, skipped-or-failed hop count, was_probe)``.

        A sync success is recorded here. A stream success is only known when the stream ends
        (``CommittedStream.record_completed``), except for a probe, which reports at commit so its
        lease is released promptly.
        """
        fallbacks = 0
        attempted = 0
        retry_after_ms: list[int] = []
        last = len(chain) - 1
        for index, hop in enumerate(chain):
            # Budget first: an acquired probe lease must never be wasted on a hop we can't start.
            timeouts = deadline.hop_timeouts(
                self._providers.spec(hop.provider).timeouts,
                more_candidates=index < last,
                stream=stream,
            )
            if timeouts is None:
                raise deadline_exceeded()

            acquisition = await breaker.acquire(hop.provider)
            if acquisition.decision is Decision.DENY:
                logger.info("hop_skipped_breaker_open", provider=hop.provider)
                retry_after_ms.append(acquisition.retry_in_ms)
                fallbacks += 1
                continue
            was_probe = acquisition.decision is Decision.PROBE

            attempted += 1
            try:
                value = await attempt(self._providers.get(hop.provider), hop, timeouts)
            except ProviderError as exc:
                await self._record_failure(breaker, hop, exc, was_probe)
                if isinstance(exc, ClientRequestError):
                    raise GatewayHTTPError(
                        exc.status,
                        exc.code,
                        exc.detail or "The upstream provider rejected the request.",
                    ) from exc
                logger.warning(
                    "hop_failed", provider=hop.provider, model=hop.model, error=type(exc).__name__
                )
                if not exc.fallback_allowed:
                    raise
                fallbacks += 1
                continue
            if not stream or was_probe:
                await breaker.record(hop.provider, True, was_probe)
            return value, hop, fallbacks, was_probe

        if attempted and not deadline.can_start_hop():
            raise deadline_exceeded()
        if not attempted and retry_after_ms:
            retry_after = max(1, math.ceil(min(retry_after_ms) / 1000))
            raise GatewayHTTPError(
                503,
                "upstream_unavailable",
                "All upstream providers are temporarily unavailable.",
                error_type="upstream_error",
                headers={"Retry-After": str(retry_after)},
            )
        raise GatewayHTTPError(
            502,
            "upstream_unavailable",
            "All upstream providers failed.",
            error_type="upstream_error",
        )

    @staticmethod
    async def _record_failure(
        breaker: BreakerPort, hop: Candidate, exc: ProviderError, was_probe: bool
    ) -> None:
        """Failures feed the breaker; neutral results only matter to a probe ("reachable")."""
        if exc.counts_toward_breaker:
            await breaker.record(hop.provider, False, was_probe)
        elif was_probe:
            await breaker.record(hop.provider, True, True)
