"""Replay of cache entries: JSON body and simulated SSE (§7.5 shape)."""

from __future__ import annotations

import json
import time
from typing import Any

from llmgw.gateway.cache.exact import CacheEntryV1
from llmgw.gateway.cache.replay import ReplayBuilder

TEXT = "one two three four five six seven eight nine  ten\n"


def entry(text: str = TEXT) -> CacheEntryV1:
    return CacheEntryV1(
        text=text,
        finish_reason="stop",
        prompt_tokens=11,
        completion_tokens=22,
        provider="mock-a",
        model="mock-fast",
        created_at=1,
    )


async def frames(include_usage: bool = False, text: str = TEXT, delay_ms: int = 0) -> list[bytes]:
    stream = ReplayBuilder(delay_ms).sse(
        entry(text), "chatcmpl-x", 123, include_usage=include_usage
    )
    return [chunk async for chunk in stream]


def data(chunks: list[bytes]) -> list[dict[str, Any]]:
    prefix = b"data: {"
    return [json.loads(c[len(b"data: ") :]) for c in chunks if c.startswith(prefix)]


def test_json_body_has_fresh_id_and_same_content() -> None:
    body = ReplayBuilder.json_body(entry(), "chatcmpl-new", 999)
    assert body["id"] == "chatcmpl-new" and body["created"] == 999
    assert body["object"] == "chat.completion" and body["model"] == "mock-fast"
    choice = body["choices"][0]
    assert choice["message"] == {"role": "assistant", "content": TEXT}
    assert choice["finish_reason"] == "stop"
    assert body["usage"] == {"prompt_tokens": 11, "completion_tokens": 22, "total_tokens": 33}


async def test_sse_frame_order_and_shape_match_the_live_stream() -> None:
    chunks = await frames()
    parsed = data(chunks)
    assert parsed[0]["choices"][0]["delta"] == {"role": "assistant", "content": ""}
    assert all(c["object"] == "chat.completion.chunk" for c in parsed)
    assert {c["id"] for c in parsed} == {"chatcmpl-x"} and {c["created"] for c in parsed} == {123}
    assert {c["model"] for c in parsed} == {"mock-fast"}
    assert parsed[-1]["choices"][0] == {"index": 0, "delta": {}, "finish_reason": "stop"}
    assert not any("usage" in c for c in parsed)  # only when stream_options.include_usage
    assert chunks[-2] == b": gateway-cost-usd=0.000000\n\n"
    assert chunks[-1] == b"data: [DONE]\n\n"


async def test_content_is_chunked_by_four_words_and_reassembles_exactly() -> None:
    parsed = data(await frames())
    pieces = [c["choices"][0]["delta"]["content"] for c in parsed[1:-1]]
    assert "".join(pieces) == TEXT
    assert [len(p.split()) for p in pieces] == [4, 4, 2]


async def test_usage_chunk_only_when_requested() -> None:
    parsed = data(await frames(include_usage=True))
    assert parsed[-1]["choices"] == []
    assert parsed[-1]["usage"] == {"prompt_tokens": 11, "completion_tokens": 22, "total_tokens": 33}
    assert parsed[-2]["choices"][0]["finish_reason"] == "stop"  # usage comes after the finish


async def test_empty_text_has_no_content_chunks() -> None:
    parsed = data(await frames(text=""))
    assert [c["choices"][0]["delta"] for c in parsed] == [{"role": "assistant", "content": ""}, {}]


async def test_delay_is_applied_between_content_chunks() -> None:
    started = time.monotonic()
    await frames(delay_ms=40)
    assert time.monotonic() - started >= 0.1  # 3 content chunks x 40 ms (with timer slack)
