"""HTTP plumbing shared by all adapters: timeout mapping, error classification, SSE reading."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import httpx
import orjson

from llmgw.gateway.providers.base import HopTimeouts, Usage
from llmgw.gateway.providers.errors import (
    ClientRequestError,
    ConnectTimeoutError,
    ProviderAuthError,
    ProviderError,
    StreamInterruptedError,
    TTFTTimeoutError,
    UpstreamNetworkError,
    UpstreamStatusError,
)

_MAX_DETAIL_CHARS = 500


def to_httpx_timeout(timeouts: HopTimeouts) -> httpx.Timeout:
    """Header phase: connect budget for connect/write/pool, TTFT budget for the first byte."""
    return httpx.Timeout(
        connect=timeouts.connect,
        read=timeouts.ttft,
        write=timeouts.connect,
        pool=timeouts.connect,
    )


def parse_retry_after(value: str | None) -> float | None:
    """Seconds from a ``Retry-After`` header (HTTP-date form is ignored)."""
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None
    return seconds if seconds >= 0 else None


def extract_error_message(body: bytes) -> str:
    """``error.message`` from an OpenAI/Anthropic/Gemini-style error body, truncated."""
    try:
        data = orjson.loads(body)
        message = data["error"]["message"]
    except (ValueError, KeyError, TypeError):
        return ""
    return str(message)[:_MAX_DETAIL_CHARS]


def error_for_status(status: int, headers: Mapping[str, str], body: bytes) -> ProviderError:
    """Classify a non-2xx upstream response (§4.5)."""
    if status in (401, 403):
        return ProviderAuthError(status)
    if status == 429 or status == 408 or status >= 500 or status < 400:
        return UpstreamStatusError(status, parse_retry_after(headers.get("retry-after")))
    return ClientRequestError(status, extract_error_message(body))


def malformed_response() -> UpstreamStatusError:
    return UpstreamStatusError(502)


def parse_usage(raw: Any, prompt_key: str, completion_key: str) -> Usage | None:
    if not isinstance(raw, dict):
        return None
    prompt, completion = raw.get(prompt_key), raw.get(completion_key)
    if isinstance(prompt, int) and isinstance(completion, int):
        return Usage(prompt_tokens=prompt, completion_tokens=completion)
    return None


@contextmanager
def translate_request_errors() -> Iterator[None]:
    """Map httpx/asyncio failures during connect + wait-for-headers onto the taxonomy."""
    try:
        yield
    except httpx.ConnectTimeout as exc:
        raise ConnectTimeoutError("connect timed out") from exc
    except (httpx.ReadTimeout, TimeoutError) as exc:
        raise TTFTTimeoutError("no response within the TTFT budget") from exc
    except httpx.TransportError as exc:
        raise UpstreamNetworkError(type(exc).__name__) from exc


class StreamTimer:
    """Budget for one stream: TTFT until the first token, then idle gaps, all within ``total``."""

    def __init__(self, timeouts: HopTimeouts, started: float | None = None) -> None:
        self._timeouts = timeouts
        self._started = time.monotonic() if started is None else started
        self.first_token_seen = False

    def next_limit(self) -> tuple[float, bool]:
        """(seconds allowed for the next read, whether that limit is the TTFT budget)."""
        now = time.monotonic()
        total_left = self._started + self._timeouts.total - now
        if self.first_token_seen:
            return max(min(self._timeouts.read_idle, total_left), 0.0), False
        ttft_left = self._started + self._timeouts.ttft - now
        return max(min(ttft_left, total_left), 0.0), True


async def iter_sse_data(response: httpx.Response, timer: StreamTimer) -> AsyncIterator[str]:
    """Yield the payload of every ``data:`` line, enforcing the stream timer.

    Raises ``TTFTTimeoutError`` if no first token arrives in time and ``StreamInterruptedError``
    for idle/total timeouts and transport failures mid-stream.
    """
    lines = response.aiter_lines().__aiter__()
    while True:
        limit, is_ttft = timer.next_limit()
        try:
            async with asyncio.timeout(limit):
                line = await lines.__anext__()
        except StopAsyncIteration:
            return
        except TimeoutError as exc:
            if is_ttft:
                raise TTFTTimeoutError("no first token within the TTFT budget") from exc
            raise StreamInterruptedError("stream stalled") from exc
        except httpx.TransportError as exc:
            raise StreamInterruptedError(type(exc).__name__) from exc
        if line.startswith("data:"):
            yield line[5:].lstrip()
