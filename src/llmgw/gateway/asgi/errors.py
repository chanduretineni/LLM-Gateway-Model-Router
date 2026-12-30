"""OpenAI-shaped error envelope (§7.6) for pure-ASGI code and FastAPI handlers."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import orjson
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import Send


def error_type_for_status(status: int) -> str:
    """Default OpenAI ``error.type`` for an HTTP status."""
    if status == 401 or status == 403:
        return "authentication_error"
    if status == 429:
        return "rate_limit_error"
    if status in (502, 504):
        return "upstream_error"
    if status >= 500:
        return "server_error"
    return "invalid_request_error"


def error_payload(
    code: str,
    message: str,
    *,
    status: int,
    error_type: str | None = None,
    param: str | None = None,
) -> dict[str, Any]:
    return {
        "error": {
            "message": message,
            "type": error_type or error_type_for_status(status),
            "code": code,
            "param": param,
        }
    }


async def send_error(
    send: Send,
    status: int,
    code: str,
    message: str,
    *,
    error_type: str | None = None,
    param: str | None = None,
    headers: Sequence[tuple[bytes, bytes]] = (),
) -> None:
    """Emit a complete JSON error response on a raw ASGI ``send``."""
    body = orjson.dumps(
        error_payload(code, message, status=status, error_type=error_type, param=param)
    )
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                *headers,
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


class GatewayHTTPError(Exception):
    """Raise from routers to produce an OpenAI-shaped error response."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        error_type: str | None = None,
        param: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.error_type = error_type
        self.param = param
        self.headers = headers


def register_exception_handlers(app: FastAPI) -> None:
    async def gateway_error(_: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, GatewayHTTPError)  # noqa: S101
        return JSONResponse(
            error_payload(
                exc.code,
                exc.message,
                status=exc.status,
                error_type=exc.error_type,
                param=exc.param,
            ),
            status_code=exc.status,
            headers=exc.headers,
        )

    async def validation_error(_: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, RequestValidationError)  # noqa: S101
        first = exc.errors()[0] if exc.errors() else {}
        loc = ".".join(str(p) for p in first.get("loc", ()) if p != "body")
        message = f"{loc}: {first.get('msg', 'invalid request')}" if loc else "invalid request"
        return JSONResponse(
            error_payload("invalid_request", message, status=400, param=loc or None),
            status_code=400,
        )

    async def http_error(_: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, StarletteHTTPException)  # noqa: S101
        code = {404: "not_found", 405: "method_not_allowed"}.get(exc.status_code, "http_error")
        return JSONResponse(
            error_payload(code, str(exc.detail), status=exc.status_code),
            status_code=exc.status_code,
            headers=exc.headers,
        )

    app.add_exception_handler(GatewayHTTPError, gateway_error)
    app.add_exception_handler(RequestValidationError, validation_error)
    app.add_exception_handler(StarletteHTTPException, http_error)
