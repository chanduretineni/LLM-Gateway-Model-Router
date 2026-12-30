"""``stream: true`` through a real uvicorn-served gateway (httpx ASGITransport would buffer)."""

from __future__ import annotations

import re
import statistics
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import httpx
import pytest
import pytest_asyncio

from llmgw.gateway.api.headers import format_cost_usd
from llmgw.shared.money import cost_micro
from llmgw.shared.tokens import estimate_prompt_tokens, estimate_tokens
from tests.conftest import MockControl
from tests.gateway_harness import (
    Gateway,
    SSEFrame,
    bearer,
    content_pieces,
    read_sse,
    served_gateway,
)

pytestmark = pytest.mark.integration

COST_COMMENT_RE = re.compile(r"^gateway-cost-usd=(\d+\.\d{6})$")


@pytest_asyncio.fixture
async def gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with served_gateway(seeded_database_url, test_redis_url) as gw:
        yield gw


@pytest_asyncio.fixture
async def mocks(
    mock_control: Callable[[str], MockControl],
) -> tuple[MockControl, MockControl]:
    a, b = mock_control("mock-a"), mock_control("mock-b")
    await a.reset()
    await b.reset()
    return a, b


@asynccontextmanager
async def stream_chat(
    gateway: Gateway,
    key: str,
    content: str = "stream me",
    model: str = "tier-fast",
    headers: dict[str, str] | None = None,
    **body: object,
) -> AsyncIterator[httpx.Response]:
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": content}],
        "stream": True,
        **body,
    }
    async with gateway.client.stream(
        "POST",
        "/v1/chat/completions",
        json=payload,
        headers={**bearer(key), **(headers or {})},
    ) as resp:
        yield resp


def streamed_text(frames: list[SSEFrame]) -> str:
    return "".join(f.json()["choices"][0]["delta"]["content"] for f in content_pieces(frames))


async def test_stream_happy_path_frames_headers_and_cost(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, _ = mocks
    await mock_a.set_faults(fixed_completion_tokens=20, tokens_per_s=0)
    key = await gateway.tenant_key()
    prompt = "stream happy path"
    async with stream_chat(gateway, key, prompt, max_tokens=64) as resp:
        assert resp.status_code == 200
        h = resp.headers
        assert h["content-type"].startswith("text/event-stream")
        assert h["cache-control"] == "no-cache"
        assert h["x-accel-buffering"] == "no"
        assert h["x-request-id"].startswith("req_")
        assert h["x-gateway-provider"] == "mock-a"
        assert h["x-gateway-model"] == "mock-fast"
        assert h["x-gateway-cache"] == "MISS"
        assert h["x-gateway-fallback-count"] == "0"
        assert h["x-gateway-cost-kind"] == "reserved"
        assert re.match(r"^\d+\.\d{6}$", h["x-gateway-cost-usd"])
        assert h["x-gateway-ttft-ms"].isdigit()
        frames = await read_sse(resp)

    data = [f for f in frames if f.data is not None]
    assert data[-1].data == "[DONE]"
    chunks = [f.json() for f in data[:-1]]
    assert all(c["object"] == "chat.completion.chunk" for c in chunks)
    assert len({c["id"] for c in chunks}) == 1 and chunks[0]["id"].startswith("chatcmpl-")
    assert chunks[0]["choices"][0]["delta"] == {"role": "assistant", "content": ""}
    finishes = [c for c in chunks if c["choices"] and c["choices"][0]["finish_reason"]]
    assert len(finishes) == 1 and finishes[0]["choices"][0]["finish_reason"] == "stop"
    assert chunks[-1] is finishes[0]  # no usage chunk unless include_usage
    assert not any("usage" in c and c["usage"] for c in chunks)

    text_out = streamed_text(frames)
    assert text_out
    comments = [f.comment for f in frames if f.comment is not None]
    assert len(comments) == 1
    match = COST_COMMENT_RE.match(comments[0])
    assert match
    expected = format_cost_usd(
        cost_micro(
            estimate_prompt_tokens([{"content": prompt}]), estimate_tokens(text_out), "0.10", "0.40"
        )
    )
    assert match.group(1) == expected
    assert frames[-1].data == "[DONE]" and frames[-2].comment == comments[0]


async def test_stream_include_usage_adds_usage_chunk(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key, stream_options={"include_usage": True}) as resp:
        assert resp.status_code == 200
        frames = await read_sse(resp)
    chunks = [f.json() for f in frames if f.data not in (None, "[DONE]")]
    usage_chunks = [c for c in chunks if c.get("usage")]
    assert len(usage_chunks) == 1 and usage_chunks[0]["choices"] == []
    usage = usage_chunks[0]["usage"]
    assert usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"] > 0
    assert chunks[-1] is usage_chunks[0]


async def test_stream_text_matches_sync_text(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    key = await gateway.tenant_key()
    sync = await gateway.chat(key, "tier-fast", "same prompt")
    assert sync.status_code == 200
    sync_text = sync.json()["choices"][0]["message"]["content"]
    async with stream_chat(gateway, key, "same prompt") as resp:
        frames = await read_sse(resp)
    assert streamed_text(frames) == sync_text


async def test_stream_chunks_are_not_buffered(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, _ = mocks
    await mock_a.set_faults(fixed_completion_tokens=12, tokens_per_s=20)  # 50 ms apart
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key) as resp:
        frames = await read_sse(resp)
    pieces = content_pieces(frames)
    assert len(pieces) >= 6
    gaps = [b.at - a.at for a, b in zip(pieces, pieces[1:], strict=False)]
    assert statistics.median(gaps) >= 0.03, gaps
    span = pieces[-1].at - pieces[0].at
    assert span >= 0.6 * (len(pieces) - 1) / 20, (span, len(pieces))


async def test_headers_withheld_until_first_token(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, _ = mocks
    await mock_a.set_faults(ttft_ms=600, tokens_per_s=0)
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key) as resp:
        assert resp.status_code == 200
        assert int(resp.headers["x-gateway-ttft-ms"]) >= 550
        await read_sse(resp)


async def test_stream_validation_error_is_plain_json(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    key = await gateway.tenant_key()
    async with stream_chat(gateway, key, n=2) as resp:
        assert resp.status_code == 400
        assert resp.headers["content-type"].startswith("application/json")
        await resp.aread()
