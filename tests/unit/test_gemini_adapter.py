"""Gemini adapter against respx-mocked, hand-authored recorded-shape fixtures (no network)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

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
from llmgw.gateway.providers.gemini import GeminiAdapter

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "gemini"
BASE = "http://gemini.test"
GENERATE = f"{BASE}/v1beta/models/gemini-2.0-flash:generateContent"
STREAM = f"{BASE}/v1beta/models/gemini-2.0-flash:streamGenerateContent"
T = HopTimeouts(connect=1.0, ttft=1.0, read_idle=1.0, total=5.0)
REQ = UpstreamRequest(model="gemini-2.0-flash", messages=[{"role": "user", "content": "hi"}])


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient() as c:
        yield c


def adapter(client: httpx.AsyncClient, api_key: str | None = "g-key") -> GeminiAdapter:
    return GeminiAdapter("gemini", base_url=BASE, client=client, api_key=api_key)


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def fixture_json(name: str) -> Any:
    return json.loads(fixture_bytes(name))


async def collect(stream: Any) -> list[StreamEvent]:
    return [event async for event in stream]


# ------------------------------------------------------------------ request mapping


def test_body_golden_roles_system_and_generation_config() -> None:
    request = UpstreamRequest(
        model="gemini-2.0-flash",
        messages=[
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "hello"},
            {"role": "user", "content": "bye"},
        ],
        temperature=0.3,
        top_p=0.9,
        max_tokens=77,
        stop=["END"],
    )
    assert GeminiAdapter.build_body(request) == {
        "contents": [
            {"role": "user", "parts": [{"text": "hi"}]},
            {"role": "model", "parts": [{"text": "hello"}]},
            {"role": "user", "parts": [{"text": "bye"}]},
        ],
        "systemInstruction": {"parts": [{"text": "Be brief."}]},
        "generationConfig": {
            "temperature": 0.3,
            "topP": 0.9,
            "maxOutputTokens": 77,
            "stopSequences": ["END"],
        },
    }


def test_minimal_body_has_no_optional_sections() -> None:
    body = GeminiAdapter.build_body(REQ)
    assert body == {"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}


@respx.mock
async def test_endpoints_and_api_key_header(client: httpx.AsyncClient) -> None:
    gen = respx.post(GENERATE).respond(200, json=fixture_json("generate.json"))
    stream = respx.post(url__startswith=STREAM).respond(200, content=fixture_bytes("stream.sse"))

    await adapter(client).complete(REQ, T)
    await collect(await adapter(client).open_stream(REQ, T))

    assert gen.calls.last.request.headers["x-goog-api-key"] == "g-key"
    assert "authorization" not in gen.calls.last.request.headers
    streamed = stream.calls.last.request
    assert streamed.url.params["alt"] == "sse"
    assert streamed.url.path == "/v1beta/models/gemini-2.0-flash:streamGenerateContent"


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
    route = respx.route().respond(200, json=fixture_json("generate.json"))
    with pytest.raises(UnsupportedFeatureError) as info:
        await adapter(client).complete(request_, T)
    with pytest.raises(UnsupportedFeatureError):
        await adapter(client).open_stream(request_, T)
    assert (info.value.status, info.value.code) == (400, "unsupported_feature")
    assert not route.called
    assert GeminiAdapter.supports_tools is False


# ------------------------------------------------------------------ non-streaming


@respx.mock
async def test_complete_maps_result_and_usage(client: httpx.AsyncClient) -> None:
    respx.post(GENERATE).respond(200, json=fixture_json("generate.json"))
    result = await adapter(client).complete(REQ, T)
    assert (result.text, result.finish_reason, result.raw_model) == (
        "Hello there!",
        "stop",
        "gemini-2.0-flash",
    )
    assert result.usage is not None
    assert (result.usage.prompt_tokens, result.usage.completion_tokens) == (12, 6)


@pytest.mark.parametrize(
    ("reason", "expected"),
    [("STOP", "stop"), ("MAX_TOKENS", "length"), ("SAFETY", "content_filter")],
)
@respx.mock
async def test_finish_reason_map(client: httpx.AsyncClient, reason: str, expected: str) -> None:
    body = fixture_json("generate.json")
    body["candidates"][0]["finishReason"] = reason
    respx.post(GENERATE).respond(200, json=body)
    assert (await adapter(client).complete(REQ, T)).finish_reason == expected


@respx.mock
async def test_prompt_blocked_without_candidates_is_content_filter(
    client: httpx.AsyncClient,
) -> None:
    respx.post(GENERATE).respond(200, json={"promptFeedback": {"blockReason": "SAFETY"}})
    result = await adapter(client).complete(REQ, T)
    assert (result.text, result.finish_reason, result.usage) == ("", "content_filter", None)


@respx.mock
async def test_malformed_200_is_a_counted_502(client: httpx.AsyncClient) -> None:
    respx.post(GENERATE).respond(200, json={"unexpected": True})
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.status == 502


@respx.mock
async def test_503_fixture_maps_to_status_error(client: httpx.AsyncClient) -> None:
    respx.post(GENERATE).respond(503, content=fixture_bytes("error_503.json"))
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.status == 503
    assert info.value.counts_toward_breaker and info.value.fallback_allowed
    assert "overloaded" not in str(info.value)


@pytest.mark.parametrize(
    ("status", "exc_type", "counts", "fallback"),
    [
        (429, UpstreamStatusError, True, True),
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
    respx.post(GENERATE).respond(status, content=fixture_bytes("error_503.json"))
    with pytest.raises(exc_type) as info:
        await adapter(client).complete(REQ, T)
    assert info.value.counts_toward_breaker is counts
    assert info.value.fallback_allowed is fallback


@respx.mock
async def test_transport_error_maps_to_network_error(client: httpx.AsyncClient) -> None:
    respx.post(GENERATE).mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(UpstreamNetworkError):
        await adapter(client).complete(REQ, T)


# --------------------------------------------------------------------- streaming


@respx.mock
async def test_stream_fixture_golden_events(client: httpx.AsyncClient) -> None:
    respx.post(url__startswith=STREAM).respond(
        200, content=fixture_bytes("stream.sse"), headers={"content-type": "text/event-stream"}
    )
    stream = await adapter(client).open_stream(REQ, T)
    events = await collect(stream)

    assert [e.delta for e in events] == ["Hello", " there!"]
    assert [e.finish_reason for e in events] == [None, "length"]
    assert events[0].usage is None
    assert events[1].usage is not None
    assert (events[1].usage.prompt_tokens, events[1].usage.completion_tokens) == (12, 6)
    await stream.aclose()


@respx.mock
async def test_stream_without_finish_reason_is_interrupted(client: httpx.AsyncClient) -> None:
    first_chunk = fixture_bytes("stream.sse").split(b"\n\n")[0] + b"\n\n"
    respx.post(url__startswith=STREAM).respond(200, content=first_chunk)
    stream = await adapter(client).open_stream(REQ, T)
    seen: list[str] = []
    with pytest.raises(StreamInterruptedError):
        async for event in stream:
            seen.append(event.delta)
    assert seen == ["Hello"]


@respx.mock
async def test_error_chunk_mid_stream_is_interrupted(client: httpx.AsyncClient) -> None:
    respx.post(url__startswith=STREAM).respond(
        200, content=b'data: {"error":{"code":503,"message":"x","status":"UNAVAILABLE"}}\n\n'
    )
    with pytest.raises(StreamInterruptedError):
        await collect(await adapter(client).open_stream(REQ, T))


@respx.mock
async def test_stream_error_status_raises_from_open_stream(client: httpx.AsyncClient) -> None:
    respx.post(url__startswith=STREAM).respond(503, content=fixture_bytes("error_503.json"))
    with pytest.raises(UpstreamStatusError) as info:
        await adapter(client).open_stream(REQ, T)
    assert info.value.status == 503
