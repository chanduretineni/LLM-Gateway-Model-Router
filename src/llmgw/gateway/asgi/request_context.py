"""Outermost pure-ASGI middleware: request id, client id echo, log context, duration."""

from __future__ import annotations

import re
import time
import uuid

from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from llmgw.shared.logging import bind_request_context, clear_request_context

# A valid inbound X-Request-Id is echoed as X-Client-Request-Id (never used as our id, §7.4).
_CLIENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def new_request_id() -> str:
    return f"req_{uuid.uuid4().hex}"


class RequestContextMiddleware:
    """Sets ``scope["state"]`` request fields, response headers and structlog context."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = new_request_id()
        client_request_id: str | None = None
        for name, value in scope.get("headers", ()):
            if name == b"x-request-id":
                candidate = value.decode("latin-1")
                if _CLIENT_ID_RE.match(candidate):
                    client_request_id = candidate
                break

        state = scope.setdefault("state", {})
        state["request_id"] = request_id
        state["client_request_id"] = client_request_id
        state["start_time"] = time.perf_counter()
        bind_request_context(request_id=request_id)

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Request-Id"] = request_id
                if client_request_id is not None:
                    headers["X-Client-Request-Id"] = client_request_id
            await send(message)

        try:
            await self.app(scope, receive, send_with_headers)
        finally:
            clear_request_context()
