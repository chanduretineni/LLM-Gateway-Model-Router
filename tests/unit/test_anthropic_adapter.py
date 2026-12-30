"""Anthropic adapter against respx-mocked, hand-authored recorded-shape fixtures (no network)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from llmgw.gateway.providers.anthropic import DEFAULT_MAX_TOKENS, AnthropicAdapter
from llmgw.gateway.providers.base import HopTimeouts, StreamEvent, UpstreamRequest
from llmgw.gateway.providers.errors import (
    ClientRequestError,
    ProviderAuthError,
    ProviderError,
    StreamInterruptedError,
    UnsupportedFeatureError,
    UpstreamNetworkError,
    UpstreamStatusError,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "anthropic"
URL = "http://anthropic.test/v1/messages"
T = HopTimeouts(connect=1.0, ttft=1.0, read_idle=1.0, total=5.0)
REQ = UpstreamRequest(model="claude-3-5-haiku", messages=[{"role": "user", "content": "hi"}])


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient() as c:
        yield c


def adapter(client: httpx.AsyncClient, api_key: str | None = "sk-ant") -> AnthropicAdapter:
    return AnthropicAdapter(
        "anthropic", base_url="http://anthropic.test", client=client, api_key=api_key
    )


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def fixture_json(name: str) -> Any:
    return json.loads(fixture_bytes(name))


async def collect(stream: Any) -> list[StreamEvent]:
    return [event async for event in stream]


# ------------------------------------------------------------------ request mapping


def test_body_golden_system_hoisted_and_params_mapped() -> None:
    request = UpstreamRequest(
        model="claude-3-5-haiku",
        messages=[
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello"},
            {"role": "system", "content": "Use French."},
            {
                "role": "user",
                "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}],
            },
        ],
        temperature=0.3,
        top_p=0.9,
        max_tokens=77,
        stop=["END"],
        user="u1",
    )
    assert AnthropicAdapter.build_body(request) == {
        "model": "claude-3-5-haiku",
        "max_tokens": 77,
        "messages": [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello"},
            {"role": "user", "content": "ab"},
        ],
        "stream": False,
        "system": "Be brief.\n\nUse French.",
        "temperature": 0.3,
        "top_p": 0.9,
        "stop_sequences": ["END"],
        "metadata": {"user_id": "u1"},
    }


def test_max_tokens_is_injected_when_absent() -> None:
    body = AnthropicAdapter.build_body(REQ)
    assert body["max_tokens"] == DEFAULT_MAX_TOKENS
    assert "system" not in body and "temperature" not in body


@respx.mock
async def test_headers_and_endpoint(client: httpx.AsyncClient) -> None:
    route = respx.post(URL).respond(200, json=fixture_json("message.json"))
    await adapter(client).complete(REQ, T)
    sent = route.calls.last.request
    assert sent.headers["x-api-key"] == "sk-ant"
    assert sent.headers["anthropic-version"] == "2023-06-01"
    assert "authorization" not in sent.headers


# ---------------------------------------------------------------------- tools


@pytest.mark.parametrize(
    "request_",
    [
        UpstreamRequest(model="m", messages=[], tools=[{"type": "function"}]),
        UpstreamRequest(
            model="m", messages=[{"role": "assistant", "content": None, "tool_calls": [{}]}]
        ),
        UpstreamRequest(model="m", messages=[{"role": "tool", "content": "x"}]),
    ],
)
@respx.mock
async def test_tools_raise_unsupported_feature_without_calling_upstream(
    client: httpx.AsyncClient, request_: UpstreamRequest
) -> None:
    route = respx.post(URL).respond(200, json=fixture_json("message.json"))
    with pytest.raises(UnsupportedFeatureError) as info:
        await adapter(client).complete(request_, T)
    with pytest.raises(UnsupportedFeatureError):
        await adapter(client).open_stream(request_, T)
    assert (info.value.status, info.value.code) == (400, "unsupported_feature")
    assert not route.called
    assert AnthropicAdapter.supports_tools is False


# ------------------------------------------------------------------ non-streaming


@respx.mock
async def test_complete_maps_result_and_usage(client: httpx.AsyncClient) -> None:
    respx.post(URL).respond(200, json=fixture_json("message.json"))
    result = await adapter(client).complete(REQ, T)
    assert (result.text, result.finish_reason, result.raw_model) == (
        "Hello there!",
        "stop",
        "claude-3-5-haiku-20241022",
    )
    assert result.usage is not None
    assert (result.usage.prompt_tokens, result.usage.completion_tokens) == (12, 6)


@pytest.mark.parametrize(
    ("stop_reason", "expected"),
    [
        ("end_turn", "stop"),
        ("max_tokens", "length"),
        ("stop_sequence", "stop"),
        ("tool_use", "tool_calls"),
    ],
)
@respx.mock
async def test_finish_reason_map(
    client: httpx.AsyncClient, stop_reason: str, expected: str
) -> None:
    respx.post(URL).respond(200, json={**fixture_json("message.json"), "stop_reason": stop_reason})
    assert (await adapter(client).complete(REQ, T)).finish_reason == expected


@respx.mock
async def test_malformed_200_is_a_counted_502(client: httpx.AsyncClient) -> None:
    respx.post(URL).respond(200, json={"unexpected": True})
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.status == 502


@respx.mock
async def test_429_fixture_maps_to_status_error_with_retry_after(
    client: httpx.AsyncClient,
) -> None:
    respx.post(URL).respond(
        429, headers={"retry-after": "3"}, content=fixture_bytes("error_429.json")
    )
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).complete(REQ, T)
    assert (info.value.status, info.value.retry_after) == (429, 3.0)
    assert info.value.counts_toward_breaker and info.value.fallback_allowed
    assert "rate limit" not in str(info.value)


@pytest.mark.parametrize(
    ("status", "exc_type", "counts", "fallback"),
    [
        (500, UpstreamStatusError, True, True),
        (529, UpstreamStatusError, True, True),  # Anthropic "overloaded"
        (401, ProviderAuthError, False, True),
        (403, ProviderAuthError, False, True),
        (400, ClientRequestError, False, False),
    ],
)
@respx.mock
async def test_status_mapping_and_flags(
    client: httpx.AsyncClient,
    status: int,
    exc_type: type[ProviderError],
    counts: bool,
    fallback: bool,
) -> None:
    respx.post(URL).respond(status, content=fixture_bytes("error_429.json"))
    with pytest.raises(exc_type) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.counts_toward_breaker is counts
    assert info.value.fallback_allowed is fallback


@respx.mock
async def test_transport_error_maps_to_network_error(client: httpx.AsyncClient) -> None:
    respx.post(URL).mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(UpstreamNetworkError):
        await adapter(client).complete(REQ, T)


# --------------------------------------------------------------------- streaming


@respx.mock
async def test_stream_fixture_golden_events(client: httpx.AsyncClient) -> None:
    route = respx.post(URL).respond(
        200, content=fixture_bytes("stream.sse"), headers={"content-type": "text/event-stream"}
    )
    stream = await adapter(client).open_stream(REQ, T)
    events = await collect(stream)

    assert json.loads(route.calls.last.request.content)["stream"] is True
    assert [e.delta for e in events] == ["Hello", " there!", ""]
    assert [e.finish_reason for e in events] == [None, None, "length"]
    final = events[-1]
    assert final.usage is not None
    # input tokens come from message_start, output tokens from message_delta
    assert (final.usage.prompt_tokens, final.usage.completion_tokens) == (12, 6)
    await stream.aclose()


@respx.mock
async def test_stream_without_message_stop_is_interrupted(client: httpx.AsyncClient) -> None:
    truncated = fixture_bytes("stream.sse").split(b"event: message_delta")[0]
    respx.post(URL).respond(200, content=truncated)
    stream = await adapter(client).open_stream(REQ, T)
    seen: list[str] = []
    with pytest.raises(StreamInterruptedError):
        async for event in stream:
            seen.append(event.delta)
    assert seen == ["Hello", " there!"]


@respx.mock
async def test_error_event_mid_stream_is_interrupted(client: httpx.AsyncClient) -> None:
    body = (
        b'data: {"type":"message_start","message":{"usage":{"input_tokens":1}}}\n\n'
        b'event: error\ndata: {"type":"error","error":{"type":"overloaded_error"}}\n\n'
    )
    respx.post(URL).respond(200, content=body)
    with pytest.raises(StreamInterruptedError):
        await collect(await adapter(client).open_stream(REQ, T))


@respx.mock
async def test_stream_error_status_raises_from_open_stream(client: httpx.AsyncClient) -> None:
    respx.post(URL).respond(
        429, headers={"retry-after": "1"}, content=fixture_bytes("error_429.json")
    )
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).open_stream(REQ, T)
    assert info.value.status == 429 and info.value.retry_after == 1.0
