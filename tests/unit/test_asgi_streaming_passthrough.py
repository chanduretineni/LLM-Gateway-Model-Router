"""SSE-safety proof: chunks flow through the full middleware stack without buffering (§10.1)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from llmgw.gateway.asgi import build_asgi_stack
from tests.unit.helpers import VALID_KEY, FakeKeyStore, make_authenticator

CHUNKS = 5
INTERVAL_S = 0.05


async def streaming_app(scope: Scope, receive: Receive, send: Send) -> None:
    async def gen() -> AsyncIterator[bytes]:
        for i in range(CHUNKS):
            if i:
                await asyncio.sleep(INTERVAL_S)
            yield f"data: chunk-{i}\n\n".encode()

    await StreamingResponse(gen(), media_type="text/event-stream")(scope, receive, send)


async def test_five_chunks_50ms_apart_arrive_unbuffered_through_full_stack() -> None:
    store = FakeKeyStore()
    store.add()
    stack = build_asgi_stack(streaming_app, make_authenticator(store))

    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "path": "/v1/stream",
        "raw_path": b"/v1/stream",
        "query_string": b"",
        "root_path": "",
        "scheme": "http",
        "headers": [(b"authorization", f"Bearer {VALID_KEY}".encode())],
        "client": ("127.0.0.1", 1),
        "server": ("testserver", 80),
    }
    arrivals: list[float] = []
    start_status: list[int] = []

    request_sent = False

    async def receive() -> dict[str, object]:
        # Like a real server: deliver the request once, then block until disconnect (which
        # Starlette's StreamingResponse listens for and cancels when the stream completes).
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def send(message: dict[str, object]) -> None:
        if message["type"] == "http.response.start":
            start_status.append(int(message["status"]))  # type: ignore[call-overload]
        elif message["type"] == "http.response.body" and message.get("body"):
            arrivals.append(time.perf_counter())

    await stack(scope, receive, send)  # type: ignore[arg-type]

    assert start_status == [200]
    assert len(arrivals) == CHUNKS
    gaps = [b - a for a, b in zip(arrivals, arrivals[1:], strict=False)]
    assert all(gap >= 0.040 for gap in gaps), gaps
