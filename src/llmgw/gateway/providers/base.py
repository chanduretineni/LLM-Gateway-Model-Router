"""Normalized adapter contract: request/result/stream types and ``ProviderAdapter``."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any, ClassVar, Self


@dataclass(frozen=True, slots=True)
class HopTimeouts:
    """Per-hop budgets in seconds (§4.5 / P1-T07 compute these from the request deadline)."""

    connect: float
    ttft: float
    read_idle: float
    total: float


@dataclass(frozen=True, slots=True)
class Usage:
    prompt_tokens: int
    completion_tokens: int

    @property
    def total_tokens(self) -> int:
        return self.prompt_tokens + self.completion_tokens


@dataclass(frozen=True, slots=True)
class UpstreamRequest:
    """OpenAI-shaped normalized request; adapters translate it to their native API."""

    model: str
    messages: list[dict[str, Any]]
    stream: bool = False
    temperature: float | None = None
    top_p: float | None = None
    max_tokens: int | None = None
    stop: list[str] | None = None
    seed: int | None = None
    response_format: dict[str, Any] | None = None
    tools: list[dict[str, Any]] | None = None
    tool_choice: Any = None
    user: str | None = None


@dataclass(frozen=True, slots=True)
class UpstreamResult:
    text: str
    finish_reason: str | None
    usage: Usage | None
    raw_model: str
    tool_calls: list[dict[str, Any]] | None = None


@dataclass(frozen=True, slots=True)
class StreamEvent:
    """One normalized stream delta. Role-only preambles have ``delta == ""`` and no finish."""

    delta: str = ""
    finish_reason: str | None = None
    usage: Usage | None = None
    tool_calls: list[dict[str, Any]] | None = None


class UpstreamStream:
    """Async iterator of ``StreamEvent`` that owns the upstream response; always ``aclose()`` it."""

    def __init__(
        self,
        events: AsyncIterator[StreamEvent],
        close: Callable[[], Awaitable[None]],
    ) -> None:
        self._events = events
        self._close = close

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> StreamEvent:
        return await self._events.__anext__()

    async def aclose(self) -> None:
        aclose = getattr(self._events, "aclose", None)
        try:
            if aclose is not None:
                await aclose()
        finally:
            await self._close()


class ProviderAdapter(ABC):
    """One upstream provider. Raises only ``ProviderError`` subclasses."""

    provider_type: ClassVar[str]
    supports_tools: ClassVar[bool]

    def __init__(self, name: str) -> None:
        self.name = name

    @abstractmethod
    async def complete(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamResult:
        """Non-streaming completion."""

    @abstractmethod
    async def open_stream(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamStream:
        """Send the request and return once response headers are in; iterate for events."""
