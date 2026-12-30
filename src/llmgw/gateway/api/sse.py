"""SSE wire format (§7.5): chunk/error/comment encoders and the disconnect-aware response."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import orjson
from starlette.responses import Response
from starlette.types import Receive, Scope, Send

DONE = b"data: [DONE]\n\n"


def encode_chunk(payload: dict[str, Any]) -> bytes:
    return b"data: " + orjson.dumps(payload) + b"\n\n"


def encode_comment(text: str) -> bytes:
    return f": {text}\n\n".encode()


def encode_error(
    message: str = "upstream provider failed mid-stream",
    code: str = "stream_interrupted",
    error_type: str = "upstream_error",
) -> bytes:
    """OpenAI-shaped error event sent after the first chunk (HTTP 200 is already out)."""
    return encode_chunk(
        {"error": {"message": message, "type": error_type, "code": code, "param": None}}
    )


def completion_chunk(
    completion_id: str,
    created: int,
    model: str,
    delta: dict[str, Any] | None = None,
    finish_reason: str | None = None,
    usage: dict[str, int] | None = None,
) -> dict[str, Any]:
    """``chat.completion.chunk``; ``delta=None`` yields the empty ``choices`` of a usage chunk."""
    chunk: dict[str, Any] = {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": []
        if delta is None
        else [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
    }
    if usage is not None:
        chunk["usage"] = usage
    return chunk


class SSEResponse(Response):
    """Streams ``body`` and cancels it promptly on ``http.disconnect``.

    Pure ASGI (no ``BaseHTTPMiddleware``): a pump task sends chunks while a watcher task waits
    for the client to go away. Whichever ends first cancels the other, and the body iterator is
    always closed so its ``finally`` (upstream ``aclose()``, finalize) runs deterministically.
    """

    media_type = "text/event-stream"

    def __init__(
        self,
        body: AsyncIterator[bytes],
        headers: dict[str, str],
        cleanup: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(status_code=200, headers=headers, media_type=self.media_type)
        self._body = body
        self._cleanup = cleanup
        self.headers["content-type"] = "text/event-stream; charset=utf-8"
        self.headers["cache-control"] = "no-cache"
        self.headers["x-accel-buffering"] = "no"
        # A streamed response has no length; ``Response.__init__`` set one for the empty body.
        if "content-length" in self.headers:
            del self.headers["content-length"]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        pump: asyncio.Task[None] | None = None
        watcher: asyncio.Task[None] | None = None
        try:
            await send(
                {
                    "type": "http.response.start",
                    "status": self.status_code,
                    "headers": self.raw_headers,
                }
            )
            pump = asyncio.create_task(self._pump(send))
            watcher = asyncio.create_task(self._wait_for_disconnect(receive))
            await asyncio.wait({pump, watcher}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            tasks = [t for t in (pump, watcher) if t is not None]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            aclose = getattr(self._body, "aclose", None)
            if aclose is not None:
                await aclose()
            if self._cleanup is not None:  # covers a body that never started running
                await self._cleanup()
        assert pump is not None  # noqa: S101 - the try block completed
        if pump.cancelled():  # the client went away; nothing left to send
            return
        error = pump.exception()
        if error is not None:
            raise error
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    async def _pump(self, send: Send) -> None:
        async for chunk in self._body:
            await send({"type": "http.response.body", "body": chunk, "more_body": True})

    @staticmethod
    async def _wait_for_disconnect(receive: Receive) -> None:
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
