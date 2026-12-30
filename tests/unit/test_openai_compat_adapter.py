"""OpenAI-compatible adapter against respx-mocked upstreams (no network)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import respx

from llmgw.gateway.providers.base import HopTimeouts, StreamEvent, UpstreamRequest
from llmgw.gateway.providers.errors import (
    ClientRequestError,
    ConnectTimeoutError,
    ProviderAuthError,
    ProviderError,
    StreamInterruptedError,
    TTFTTimeoutError,
    UnsupportedFeatureError,
    UpstreamNetworkError,
    UpstreamStatusError,
)
from llmgw.gateway.providers.ollama import OllamaAdapter
from llmgw.gateway.providers.openai_compat import OpenAICompatAdapter
from llmgw.shared.tokens import estimate_tokens

BASE = "http://upstream.test/v1"
URL = f"{BASE}/chat/completions"
T = HopTimeouts(connect=1.0, ttft=1.0, read_idle=1.0, total=5.0)
REQ = UpstreamRequest(model="mock-fast", messages=[{"role": "user", "content": "hi"}])

OK_BODY = {
    "id": "chatcmpl-1",
    "model": "mock-fast-2024",
    "choices": [
        {"index": 0, "message": {"role": "assistant", "content": "Hello"}, "finish_reason": "stop"}
    ],
    "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
}


def sse(*payloads: dict[str, Any] | str) -> bytes:
    lines = [p if isinstance(p, str) else json.dumps(p) for p in payloads]
    return "".join(f"data: {line}\n\n" for line in lines).encode()


def chunk(delta: dict[str, Any], finish: str | None = None) -> dict[str, Any]:
    return {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}


HAPPY_STREAM = sse(
    chunk({"role": "assistant", "content": ""}),
    chunk({"content": "Hel"}),
    chunk({"content": "lo"}),
    chunk({}, "stop"),
    {"choices": [], "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}},
    "[DONE]",
)


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient() as c:
        yield c


def adapter(client: httpx.AsyncClient, api_key: str | None = "sk-test") -> OpenAICompatAdapter:
    return OpenAICompatAdapter("mock-a", base_url=BASE, client=client, api_key=api_key)


async def collect(stream: Any) -> list[StreamEvent]:
    return [event async for event in stream]


# ------------------------------------------------------------------- non-streaming


@respx.mock
async def test_complete_200_maps_result_and_request(client: httpx.AsyncClient) -> None:
    route = respx.post(URL).respond(200, json=OK_BODY)
    request = UpstreamRequest(
        model="mock-fast",
        messages=[{"role": "user", "content": "hi"}],
        temperature=0.2,
        max_tokens=50,
        stop=["x"],
        seed=3,
        user="u1",
    )
    result = await adapter(client).complete(request, T)

    assert (result.text, result.finish_reason, result.raw_model) == (
        "Hello",
        "stop",
        "mock-fast-2024",
    )
    assert result.usage is not None and (
        result.usage.prompt_tokens,
        result.usage.completion_tokens,
    ) == (3, 2)
    sent = route.calls.last.request
    body = json.loads(sent.content)
    assert body == {
        "model": "mock-fast",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": False,
        "temperature": 0.2,
        "max_tokens": 50,
        "stop": ["x"],
        "seed": 3,
        "user": "u1",
    }
    assert sent.headers["authorization"] == "Bearer sk-test"


@respx.mock
async def test_no_api_key_sends_no_auth_header_and_ollama_defaults(
    client: httpx.AsyncClient,
) -> None:
    route = respx.post("http://localhost:11434/v1/chat/completions").respond(200, json=OK_BODY)
    await OllamaAdapter("ollama", client=client).complete(REQ, T)
    assert "authorization" not in route.calls.last.request.headers


@respx.mock
async def test_tool_calls_pass_through(client: httpx.AsyncClient) -> None:
    calls = [{"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{}"}}]
    body = {
        **OK_BODY,
        "choices": [
            {
                "message": {"role": "assistant", "content": None, "tool_calls": calls},
                "finish_reason": "tool_calls",
            }
        ],
    }
    respx.post(URL).respond(200, json=body)
    request = UpstreamRequest(
        model="m", messages=[], tools=[{"type": "function"}], tool_choice="auto"
    )
    result = await adapter(client).complete(request, T)
    assert result.text == "" and result.tool_calls == calls and result.finish_reason == "tool_calls"
    assert adapter(client).supports_tools is True


@pytest.mark.parametrize(
    ("status", "headers", "exc_type", "counts", "fallback"),
    [
        (429, {"retry-after": "2"}, UpstreamStatusError, True, True),
        (500, {}, UpstreamStatusError, True, True),
        (503, {}, UpstreamStatusError, True, True),
        (401, {}, ProviderAuthError, False, True),
        (403, {}, ProviderAuthError, False, True),
        (400, {}, ClientRequestError, False, False),
        (422, {}, ClientRequestError, False, False),
    ],
)
@respx.mock
async def test_status_mapping_and_flags(
    client: httpx.AsyncClient,
    status: int,
    headers: dict[str, str],
    exc_type: type[ProviderError],
    counts: bool,
    fallback: bool,
) -> None:
    respx.post(URL).respond(status, headers=headers, json={"error": {"message": "nope"}})
    with pytest.raises(exc_type) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.counts_toward_breaker is counts
    assert info.value.fallback_allowed is fallback
    if isinstance(info.value, UpstreamStatusError):
        assert info.value.status == status
        assert info.value.retry_after == (2.0 if status == 429 else None)
    if isinstance(info.value, ClientRequestError):
        assert info.value.status == status and info.value.detail == "nope"
    assert "nope" not in str(info.value)  # upstream text never leaks via str(exc)


@respx.mock
async def test_malformed_200_is_a_counted_502(client: httpx.AsyncClient) -> None:
    respx.post(URL).respond(200, content=b"<html>not json</html>")
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.status == 502


@pytest.mark.parametrize(
    ("side_effect", "exc_type"),
    [
        (httpx.ConnectTimeout("t"), ConnectTimeoutError),
        (httpx.ReadTimeout("t"), TTFTTimeoutError),
        (httpx.ConnectError("refused"), UpstreamNetworkError),
        (httpx.RemoteProtocolError("closed"), UpstreamNetworkError),
    ],
)
@respx.mock
async def test_transport_errors_map_to_taxonomy(
    client: httpx.AsyncClient, side_effect: Exception, exc_type: type[ProviderError]
) -> None:
    respx.post(URL).mock(side_effect=side_effect)
    with pytest.raises(exc_type) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.counts_toward_breaker is True and info.value.fallback_allowed is True


def test_every_error_class_declares_both_flags() -> None:
    for cls in (
        ConnectTimeoutError,
        TTFTTimeoutError,
        UpstreamNetworkError,
        UpstreamStatusError,
        StreamInterruptedError,
        ClientRequestError,
        UnsupportedFeatureError,
        ProviderAuthError,
    ):
        assert isinstance(cls.counts_toward_breaker, bool)
        assert isinstance(cls.fallback_allowed, bool)
    assert UnsupportedFeatureError("x").status == 400
    assert UnsupportedFeatureError("x").code == "unsupported_feature"


# --------------------------------------------------------------------- streaming


@respx.mock
async def test_stream_happy_path_with_usage_and_done(client: httpx.AsyncClient) -> None:
    route = respx.post(URL).respond(
        200, content=HAPPY_STREAM, headers={"content-type": "text/event-stream"}
    )
    stream = await adapter(client).open_stream(REQ, T)
    events = await collect(stream)

    body = json.loads(route.calls.last.request.content)
    assert body["stream"] is True and body["stream_options"] == {"include_usage": True}
    assert [e.delta for e in events] == ["", "Hel", "lo", "", ""]
    assert events[3].finish_reason == "stop"
    assert events[4].usage is not None and events[4].usage.total_tokens == 5
    await stream.aclose()  # idempotent


@respx.mock
async def test_stream_without_usage_or_done_but_with_finish_is_complete(
    client: httpx.AsyncClient,
) -> None:
    respx.post(URL).respond(200, content=sse(chunk({"content": "x"}), chunk({}, "stop")))
    events = await collect(await adapter(client).open_stream(REQ, T))
    assert [e.finish_reason for e in events] == [None, "stop"]


@respx.mock
async def test_truncated_stream_raises_stream_interrupted_after_partial_events(
    client: httpx.AsyncClient,
) -> None:
    respx.post(URL).respond(
        200, content=sse(chunk({"role": "assistant"}), chunk({"content": "par"}))
    )
    stream = await adapter(client).open_stream(REQ, T)
    seen: list[str] = []
    with pytest.raises(StreamInterruptedError) as info:
        async for event in stream:
            seen.append(event.delta)
    assert seen == ["", "par"]
    assert info.value.counts_toward_breaker and info.value.fallback_allowed


@respx.mock
async def test_stream_error_status_raises_from_open_stream(client: httpx.AsyncClient) -> None:
    respx.post(URL).respond(
        429, headers={"retry-after": "1.5"}, json={"error": {"message": "slow"}}
    )
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).open_stream(REQ, T)
    assert info.value.status == 429 and info.value.retry_after == 1.5


@respx.mock
async def test_error_chunk_mid_stream_is_stream_interrupted(client: httpx.AsyncClient) -> None:
    respx.post(URL).respond(
        200, content=sse(chunk({"content": "a"}), {"error": {"message": "boom"}})
    )
    with pytest.raises(StreamInterruptedError):
        await collect(await adapter(client).open_stream(REQ, T))


class FlakyStream(httpx.AsyncByteStream):
    """Yields preamble bytes, then optionally stalls or fails."""

    def __init__(
        self, first: bytes, *, stall_s: float = 0.0, error: Exception | None = None
    ) -> None:
        self._first, self._stall_s, self._error = first, stall_s, error

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self._first
        if self._error is not None:
            raise self._error
        await asyncio.sleep(self._stall_s)


@respx.mock
async def test_transport_error_mid_stream_is_stream_interrupted(client: httpx.AsyncClient) -> None:
    first = sse(chunk({"content": "a"}))
    respx.post(URL).mock(
        return_value=httpx.Response(200, stream=FlakyStream(first, error=httpx.ReadError("reset")))
    )
    stream = await adapter(client).open_stream(REQ, T)
    with pytest.raises(StreamInterruptedError):
        await collect(stream)


@respx.mock
async def test_ttft_budget_applies_to_first_content_not_role_preamble(
    client: httpx.AsyncClient,
) -> None:
    preamble = sse(chunk({"role": "assistant", "content": ""}))
    respx.post(URL).mock(return_value=httpx.Response(200, stream=FlakyStream(preamble, stall_s=5)))
    tight = HopTimeouts(connect=1.0, ttft=0.2, read_idle=5.0, total=10.0)
    stream = await adapter(client).open_stream(REQ, tight)
    seen: list[StreamEvent] = []
    with pytest.raises(TTFTTimeoutError):
        async for event in stream:
            seen.append(event)
    assert len(seen) == 1 and seen[0].delta == ""


@respx.mock
async def test_idle_timeout_after_first_token_is_stream_interrupted(
    client: httpx.AsyncClient,
) -> None:
    content = sse(chunk({"content": "a"}))
    respx.post(URL).mock(return_value=httpx.Response(200, stream=FlakyStream(content, stall_s=5)))
    tight = HopTimeouts(connect=1.0, ttft=5.0, read_idle=0.2, total=10.0)
    stream = await adapter(client).open_stream(REQ, tight)
    with pytest.raises(StreamInterruptedError):
        await collect(stream)


def test_token_counter_is_shared_single_function() -> None:
    assert estimate_tokens("abcdefghi") == 3
