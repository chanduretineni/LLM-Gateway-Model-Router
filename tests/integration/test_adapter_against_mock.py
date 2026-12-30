"""OpenAI-compat adapter over real HTTP against the compose ``mock-a`` (fault-injected)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable

import httpx
import pytest
import pytest_asyncio

from llmgw.config import Settings
from llmgw.gateway.providers.base import HopTimeouts, UpstreamRequest
from llmgw.gateway.providers.errors import (
    StreamInterruptedError,
    TTFTTimeoutError,
    UpstreamStatusError,
)
from llmgw.gateway.providers.openai_compat import OpenAICompatAdapter
from llmgw.shared.tokens import estimate_prompt_tokens, estimate_tokens
from tests.conftest import MockControl

pytestmark = pytest.mark.integration

T = HopTimeouts(connect=2.0, ttft=5.0, read_idle=5.0, total=20.0)
MESSAGES = [{"role": "user", "content": "integration hello"}]


def request(stream: bool = False) -> UpstreamRequest:
    return UpstreamRequest(model="mock-fast", messages=MESSAGES, stream=stream)


@pytest_asyncio.fixture
async def mock_a(
    mock_control: Callable[[str], MockControl],
) -> AsyncIterator[tuple[OpenAICompatAdapter, MockControl]]:
    control = mock_control("mock-a")
    await control.reset()
    async with httpx.AsyncClient() as client:
        yield (
            OpenAICompatAdapter("mock-a", base_url=Settings().mock_a_url, client=client),
            control,
        )


async def test_complete_is_deterministic_with_ceil4_usage(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, _ = mock_a
    first = await adapter.complete(request(), T)
    second = await adapter.complete(request(), T)
    assert first == second and first.finish_reason == "stop"
    assert first.usage is not None
    assert first.usage.prompt_tokens == estimate_prompt_tokens(MESSAGES)
    assert first.usage.completion_tokens == estimate_tokens(first.text)


async def test_stream_matches_nonstream_text_and_reports_usage(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, control = mock_a
    await control.set_faults(tokens_per_s=0)
    plain = await adapter.complete(request(), T)
    stream = await adapter.open_stream(request(stream=True), T)
    events = [e async for e in stream]
    assert "".join(e.delta for e in events) == plain.text
    assert events[-1].usage == plain.usage
    assert any(e.finish_reason == "stop" for e in events)


async def test_drop_after_chunks_raises_stream_interrupted_after_three_chunks(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, control = mock_a
    await control.set_faults(mode="stream_drop", rate=1.0, drop_after_chunks=3, tokens_per_s=0)
    stream = await adapter.open_stream(request(stream=True), T)
    contents: list[str] = []
    with pytest.raises(StreamInterruptedError):
        async for event in stream:
            if event.delta:
                contents.append(event.delta)
    assert len(contents) == 3
    assert (await control.stats())["dropped"] == 1


async def test_hang_times_out_as_ttft_timeout(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, control = mock_a
    await control.set_faults(mode="timeout", rate=1.0)
    tight = HopTimeouts(connect=2.0, ttft=0.4, read_idle=5.0, total=20.0)
    with pytest.raises(TTFTTimeoutError):
        await adapter.open_stream(request(stream=True), tight)
    with pytest.raises(TTFTTimeoutError):
        await adapter.complete(request(), tight)


async def test_hang_cancelled_by_caller_wait_for(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, control = mock_a
    await control.set_faults(mode="timeout", rate=1.0)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(adapter.open_stream(request(stream=True), T), 0.4)
    # the adapter is still healthy afterwards (connection was released, not leaked)
    await control.reset()
    assert (await adapter.complete(request(), T)).text


async def test_injected_429_carries_retry_after(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, control = mock_a
    await control.set_faults(mode="error", rate=1.0, status=429, retry_after_s=2)
    with pytest.raises(UpstreamStatusError) as info:
        await adapter.complete(request(), T)
    assert info.value.status == 429 and info.value.retry_after == 2.0


async def test_fail_next_n_then_recovery(
    mock_a: tuple[OpenAICompatAdapter, MockControl],
) -> None:
    adapter, control = mock_a
    await control.set_faults(fail_next_n=1, status=500)
    with pytest.raises(UpstreamStatusError):
        await adapter.complete(request(), T)
    assert (await adapter.complete(request(), T)).text
