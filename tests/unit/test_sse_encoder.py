"""SSE encoders, the disconnect-aware ``SSEResponse`` and ``BackgroundTasks``."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest
from starlette.types import Message

from llmgw.gateway.api.sse import (
    DONE,
    SSEResponse,
    completion_chunk,
    encode_chunk,
    encode_comment,
    encode_error,
)
from llmgw.gateway.tasks import BackgroundTasks


def test_encode_chunk_is_a_single_data_frame() -> None:
    frame = encode_chunk({"a": 1})
    assert frame == b'data: {"a":1}\n\n'


def test_done_and_comment_frames() -> None:
    assert DONE == b"data: [DONE]\n\n"
    assert encode_comment("gateway-cost-usd=0.000123") == b": gateway-cost-usd=0.000123\n\n"


def test_error_frame_is_openai_shaped() -> None:
    frame = encode_error()
    assert frame.startswith(b"data: ") and frame.endswith(b"\n\n")
    assert json.loads(frame[6:]) == {
        "error": {
            "message": "upstream provider failed mid-stream",
            "type": "upstream_error",
            "code": "stream_interrupted",
            "param": None,
        }
    }


def test_completion_chunk_shapes() -> None:
    content = completion_chunk("id1", 5, "m", {"content": "Hi"})
    assert content["object"] == "chat.completion.chunk"
    assert content["choices"] == [{"index": 0, "delta": {"content": "Hi"}, "finish_reason": None}]
    assert "usage" not in content

    finish = completion_chunk("id1", 5, "m", {}, "stop")
    assert finish["choices"][0] == {"index": 0, "delta": {}, "finish_reason": "stop"}

    usage = completion_chunk(
        "id1", 5, "m", None, usage={"prompt_tokens": 1, "completion_tokens": 2}
    )
    assert usage["choices"] == [] and usage["usage"]["completion_tokens"] == 2


class Harness:
    """Drives an ASGI callable with a scripted ``receive`` and a recording ``send``."""

    def __init__(self) -> None:
        self.inbox: asyncio.Queue[Message] = asyncio.Queue()
        self.sent: list[Message] = []
        self.first_body = asyncio.Event()

    async def receive(self) -> Message:
        return await self.inbox.get()

    async def send(self, message: Message) -> None:
        self.sent.append(message)
        if message["type"] == "http.response.body" and message.get("body"):
            self.first_body.set()


async def test_sse_response_headers_and_clean_completion() -> None:
    cleaned: list[bool] = []

    async def body() -> AsyncIterator[bytes]:
        yield b"data: 1\n\n"
        yield b"data: 2\n\n"

    async def cleanup() -> None:
        cleaned.append(True)

    h = Harness()
    response = SSEResponse(body(), {"X-Gateway-Provider": "p"}, cleanup)
    await response({"type": "http"}, h.receive, h.send)

    start = h.sent[0]
    headers = {k.decode(): v.decode() for k, v in start["headers"]}
    assert start["status"] == 200
    assert headers["content-type"] == "text/event-stream; charset=utf-8"
    assert headers["cache-control"] == "no-cache"
    assert headers["x-accel-buffering"] == "no"
    assert headers["x-gateway-provider"] == "p"
    assert "content-length" not in headers
    assert [m.get("body") for m in h.sent[1:]] == [b"data: 1\n\n", b"data: 2\n\n", b""]
    assert h.sent[-1]["more_body"] is False
    assert cleaned == [True]


async def test_client_disconnect_cancels_body_and_runs_cleanup() -> None:
    state: dict[str, Any] = {"cancelled": False, "cleaned": False}

    async def body() -> AsyncIterator[bytes]:
        try:
            yield b"data: first\n\n"
            await asyncio.sleep(3600)  # an upstream that never produces another chunk
        except asyncio.CancelledError:
            state["cancelled"] = True
            raise

    async def cleanup() -> None:
        state["cleaned"] = True

    h = Harness()
    task = asyncio.create_task(
        SSEResponse(body(), {}, cleanup)({"type": "http"}, h.receive, h.send)
    )
    await asyncio.wait_for(h.first_body.wait(), 2.0)
    await h.inbox.put({"type": "http.disconnect"})
    await asyncio.wait_for(task, 2.0)

    assert state == {"cancelled": True, "cleaned": True}
    assert all(m.get("more_body") is not False for m in h.sent[1:])  # no terminating frame


async def test_cleanup_runs_even_if_the_response_start_fails() -> None:
    cleaned: list[bool] = []

    async def body() -> AsyncIterator[bytes]:
        yield b"x"

    async def cleanup() -> None:
        cleaned.append(True)

    async def broken_send(message: Message) -> None:
        raise OSError("client gone")

    h = Harness()
    with pytest.raises(OSError):
        await SSEResponse(body(), {}, cleanup)({"type": "http"}, h.receive, broken_send)
    assert cleaned == [True]


async def test_background_tasks_drain_waits_then_cancels_stragglers() -> None:
    tasks = BackgroundTasks()
    done: list[str] = []

    async def quick() -> None:
        await asyncio.sleep(0.01)
        done.append("quick")

    async def stuck() -> None:
        await asyncio.sleep(3600)

    tasks.spawn(quick())
    straggler = tasks.spawn(stuck())
    assert tasks.pending == 2
    await tasks.drain(0.2)
    assert done == ["quick"] and straggler.cancelled() and tasks.pending == 0


async def test_background_task_failure_is_contained() -> None:
    tasks = BackgroundTasks()

    async def boom() -> None:
        raise RuntimeError("nope")

    tasks.spawn(boom())
    await tasks.drain(1.0)
    assert tasks.pending == 0
