"""Fake providers / breaker for orchestrator unit tests (no network)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from decimal import Decimal

from llmgw.gateway.providers.base import (
    HopTimeouts,
    ProviderAdapter,
    StreamEvent,
    UpstreamRequest,
    UpstreamResult,
    UpstreamStream,
    Usage,
)
from llmgw.gateway.providers.errors import ProviderError
from llmgw.gateway.providers.registry import ProviderSpec
from llmgw.gateway.resilience.failover import Acquisition, Decision
from llmgw.gateway.routing.policy import Candidate
from tests.unit.helpers import FakeClock

TIMEOUTS = HopTimeouts(connect=2.0, ttft=10.0, read_idle=30.0, total=60.0)


def ok_result(text: str = "hello", model: str = "m") -> UpstreamResult:
    return UpstreamResult(
        text=text, finish_reason="stop", usage=Usage(3, 2), raw_model=model, tool_calls=None
    )


@dataclass
class StreamScript:
    """A scripted stream: ``events`` are yielded in order, then ``error`` is raised (if any)."""

    events: list[StreamEvent] = field(default_factory=list)
    error: ProviderError | None = None
    open_error: ProviderError | None = None  # raised by open_stream itself


def content(text: str) -> StreamEvent:
    return StreamEvent(delta=text)


def finish(usage: Usage | None = None) -> StreamEvent:
    return StreamEvent(finish_reason="stop", usage=usage)


class FakeAdapter(ProviderAdapter):
    """Pops one scripted item per call (the last one repeats); can burn fake-clock time."""

    provider_type = "fake"
    supports_tools = True

    def __init__(
        self,
        name: str,
        script: list[UpstreamResult | StreamScript | ProviderError],
        *,
        clock: FakeClock | None = None,
        burn_s: float = 0.0,
    ) -> None:
        super().__init__(name)
        self._script = list(script)
        self._clock = clock
        self._burn_s = burn_s
        self.calls: list[tuple[UpstreamRequest, HopTimeouts]] = []
        self.closed_streams = 0

    def _next(self) -> UpstreamResult | StreamScript | ProviderError:
        item = self._script[0] if len(self._script) == 1 else self._script.pop(0)
        if self._clock is not None:
            self._clock.advance(self._burn_s)
        return item

    async def complete(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamResult:
        self.calls.append((request, timeouts))
        item = self._next()
        if isinstance(item, ProviderError):
            raise item
        assert isinstance(item, UpstreamResult)
        return item

    async def open_stream(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamStream:
        self.calls.append((request, timeouts))
        item = self._next()
        if isinstance(item, ProviderError):
            raise item
        assert isinstance(item, StreamScript)
        if item.open_error is not None:
            raise item.open_error
        return UpstreamStream(self._events(item), self._close)

    async def _events(self, script: StreamScript) -> AsyncIterator[StreamEvent]:
        for event in script.events:
            yield event
        if script.error is not None:
            raise script.error

    async def _close(self) -> None:
        self.closed_streams += 1


class FakeProviders:
    """``ProviderLookup`` over fake adapters."""

    def __init__(self, *adapters: FakeAdapter, timeouts: HopTimeouts = TIMEOUTS) -> None:
        self._adapters = {a.name: a for a in adapters}
        self._timeouts = timeouts

    def get(self, name: str) -> FakeAdapter:
        return self._adapters[name]

    def spec(self, name: str) -> ProviderSpec:
        return ProviderSpec(
            name=name,
            type="fake",
            base_url="",
            api_key_env=None,
            timeouts=self._timeouts,
            raw={},
        )


class FakeBreaker:
    """Scripted ``BreakerPort``; records every acquire/record call."""

    def __init__(self, decisions: dict[str, Acquisition] | None = None) -> None:
        self._decisions = decisions or {}
        self.acquired: list[str] = []
        self.recorded: list[tuple[str, bool, bool]] = []

    async def acquire(self, provider: str) -> Acquisition:
        self.acquired.append(provider)
        return self._decisions.get(provider, Acquisition(Decision.ALLOW))

    async def record(self, provider: str, ok: bool, was_probe: bool) -> None:
        self.recorded.append((provider, ok, was_probe))

    async def peek(self, provider: str) -> str:
        return "CLOSED"


def chain(*providers: str, model: str = "m") -> list[Candidate]:
    return [Candidate(p, model, Decimal(0), Decimal(0), 8192) for p in providers]
