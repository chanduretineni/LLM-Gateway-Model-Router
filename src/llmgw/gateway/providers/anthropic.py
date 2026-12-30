"""Anthropic Messages API adapter (``POST /v1/messages``), normalized to the OpenAI shape."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any, ClassVar

import httpx
import orjson

from llmgw.gateway.providers._http import (
    StreamTimer,
    error_for_status,
    iter_sse_data,
    malformed_response,
    parse_usage,
    to_httpx_timeout,
    translate_request_errors,
)
from llmgw.gateway.providers._messages import reject_tools, split_system
from llmgw.gateway.providers.base import (
    HopTimeouts,
    ProviderAdapter,
    StreamEvent,
    UpstreamRequest,
    UpstreamResult,
    UpstreamStream,
    Usage,
)
from llmgw.gateway.providers.errors import StreamInterruptedError

ANTHROPIC_VERSION = "2023-06-01"
DEFAULT_MAX_TOKENS = 4096  # Anthropic requires max_tokens; used when the request has none.

_FINISH_MAP = {
    "end_turn": "stop",
    "max_tokens": "length",
    "stop_sequence": "stop",
    "tool_use": "tool_calls",
    "refusal": "content_filter",
}


def _finish(stop_reason: Any) -> str | None:
    if not isinstance(stop_reason, str):
        return None
    return _FINISH_MAP.get(stop_reason, "stop")


class AnthropicAdapter(ProviderAdapter):
    provider_type: ClassVar[str] = "anthropic"
    supports_tools: ClassVar[bool] = False

    def __init__(
        self,
        name: str,
        *,
        base_url: str,
        client: httpx.AsyncClient,
        api_key: str | None = None,
    ) -> None:
        super().__init__(name)
        self._url = f"{base_url.rstrip('/')}/v1/messages"
        self._client = client
        self._api_key = api_key

    # ------------------------------------------------------------------ request

    def _headers(self) -> dict[str, str]:
        headers = {"content-type": "application/json", "anthropic-version": ANTHROPIC_VERSION}
        if self._api_key:
            headers["x-api-key"] = self._api_key
        return headers

    @staticmethod
    def build_body(request: UpstreamRequest) -> dict[str, Any]:
        reject_tools(request, "anthropic")
        system, turns = split_system(request.messages, "anthropic")
        body: dict[str, Any] = {
            "model": request.model,
            "max_tokens": request.max_tokens or DEFAULT_MAX_TOKENS,
            "messages": [{"role": role, "content": text} for role, text in turns],
            "stream": request.stream,
        }
        optional = {
            "system": system,
            "temperature": request.temperature,
            "top_p": request.top_p,
            "stop_sequences": request.stop,
        }
        body.update({k: v for k, v in optional.items() if v is not None})
        if request.user is not None:
            body["metadata"] = {"user_id": request.user}
        return body

    # ----------------------------------------------------------------- non-stream

    async def complete(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamResult:
        body = self.build_body(replace(request, stream=False))
        with translate_request_errors():
            async with asyncio.timeout(timeouts.total):
                response = await self._client.post(
                    self._url,
                    content=orjson.dumps(body),
                    headers=self._headers(),
                    timeout=to_httpx_timeout(timeouts),
                )
        if response.status_code >= 300 or response.status_code < 200:
            raise error_for_status(response.status_code, response.headers, response.content)
        try:
            data = orjson.loads(response.content)
            text = "".join(
                str(block.get("text", "")) for block in data["content"] if block["type"] == "text"
            )
            return UpstreamResult(
                text=text,
                finish_reason=_finish(data.get("stop_reason")),
                usage=parse_usage(data.get("usage"), "input_tokens", "output_tokens"),
                raw_model=str(data.get("model") or request.model),
            )
        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
            raise malformed_response() from exc

    # --------------------------------------------------------------------- stream

    async def open_stream(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamStream:
        body = self.build_body(replace(request, stream=True))
        started = time.monotonic()
        http_request = self._client.build_request(
            "POST",
            self._url,
            content=orjson.dumps(body),
            headers=self._headers(),
            timeout=to_httpx_timeout(timeouts),
        )
        with translate_request_errors():
            async with asyncio.timeout(timeouts.total):
                response = await self._client.send(http_request, stream=True)
        if response.status_code >= 300 or response.status_code < 200:
            try:
                error_body = await response.aread()
            finally:
                await response.aclose()
            raise error_for_status(response.status_code, response.headers, error_body)

        timer = StreamTimer(timeouts, started)
        return UpstreamStream(self._events(response, timer), response.aclose)

    async def _events(
        self, response: httpx.Response, timer: StreamTimer
    ) -> AsyncIterator[StreamEvent]:
        """Translate ``message_start`` / ``content_block_delta`` / ``message_delta`` /
        ``message_stop`` (keyed on the JSON ``type``; ``event:`` lines are not needed)."""
        input_tokens = 0
        output_tokens = 0
        finish: str | None = None
        stopped = False
        try:
            async for payload in iter_sse_data(response, timer):
                try:
                    data = orjson.loads(payload)
                except ValueError as exc:
                    raise StreamInterruptedError("unparseable stream chunk") from exc
                if not isinstance(data, dict):
                    raise StreamInterruptedError("unparseable stream chunk")
                kind = data.get("type")
                if kind == "message_start":
                    raw = (data.get("message") or {}).get("usage") or {}
                    input_tokens = raw.get("input_tokens") or 0
                    output_tokens = raw.get("output_tokens") or 0
                elif kind == "content_block_delta":
                    delta = data.get("delta") or {}
                    if delta.get("type") == "text_delta" and delta.get("text"):
                        timer.first_token_seen = True
                        yield StreamEvent(delta=str(delta["text"]))
                elif kind == "message_delta":
                    # May repeat; usage there is cumulative and may be absent.
                    finish = _finish((data.get("delta") or {}).get("stop_reason")) or finish
                    output_tokens = (data.get("usage") or {}).get("output_tokens") or output_tokens
                elif kind == "message_stop":
                    stopped = True
                    usage = Usage(prompt_tokens=input_tokens, completion_tokens=output_tokens)
                    yield StreamEvent(finish_reason=finish or "stop", usage=usage)
                    return
                elif kind == "error":
                    raise StreamInterruptedError("upstream reported an error mid-stream")
            if not stopped:
                raise StreamInterruptedError("stream ended without message_stop")
        finally:
            await response.aclose()
