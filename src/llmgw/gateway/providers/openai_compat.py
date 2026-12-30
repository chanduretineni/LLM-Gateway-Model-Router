"""OpenAI-compatible adapter (OpenAI, vLLM, Ollama's /v1, and the mock providers)."""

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


def _usage(raw: Any) -> Usage | None:
    return parse_usage(raw, "prompt_tokens", "completion_tokens")


class OpenAICompatAdapter(ProviderAdapter):
    provider_type: ClassVar[str] = "openai_compat"
    supports_tools: ClassVar[bool] = True

    def __init__(
        self,
        name: str,
        *,
        base_url: str,
        client: httpx.AsyncClient,
        api_key: str | None = None,
    ) -> None:
        super().__init__(name)
        self._url = f"{base_url.rstrip('/')}/chat/completions"
        self._client = client
        self._api_key = api_key

    # ------------------------------------------------------------------ request

    def _headers(self) -> dict[str, str]:
        headers = {"content-type": "application/json"}
        if self._api_key:
            headers["authorization"] = f"Bearer {self._api_key}"
        return headers

    @staticmethod
    def build_body(request: UpstreamRequest) -> dict[str, Any]:
        body: dict[str, Any] = {
            "model": request.model,
            "messages": request.messages,
            "stream": request.stream,
        }
        optional = {
            "temperature": request.temperature,
            "top_p": request.top_p,
            "max_tokens": request.max_tokens,
            "stop": request.stop,
            "seed": request.seed,
            "response_format": request.response_format,
            "tools": request.tools,
            "tool_choice": request.tool_choice,
            "user": request.user,
        }
        body.update({k: v for k, v in optional.items() if v is not None})
        if request.stream:
            # The gateway always asks upstream for usage; the client-facing usage chunk is
            # emitted separately (only if the client set stream_options.include_usage).
            body["stream_options"] = {"include_usage": True}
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
            choice = data["choices"][0]
            message = choice.get("message") or {}
            return UpstreamResult(
                text=message.get("content") or "",
                finish_reason=choice.get("finish_reason"),
                usage=_usage(data.get("usage")),
                raw_model=str(data.get("model") or request.model),
                tool_calls=message.get("tool_calls"),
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
        finished = False
        try:
            async for payload in iter_sse_data(response, timer):
                if payload == "[DONE]":
                    return
                event = self._parse_chunk(payload)
                if event.delta or event.finish_reason or event.tool_calls:
                    timer.first_token_seen = True
                if event.finish_reason:
                    finished = True
                yield event
            if not finished:
                raise StreamInterruptedError("stream ended without a terminating chunk")
        finally:
            await response.aclose()

    @staticmethod
    def _parse_chunk(payload: str) -> StreamEvent:
        try:
            data = orjson.loads(payload)
        except ValueError as exc:
            raise StreamInterruptedError("unparseable stream chunk") from exc
        if not isinstance(data, dict) or "error" in data:
            raise StreamInterruptedError("upstream reported an error mid-stream")
        usage = _usage(data.get("usage"))
        choices = data.get("choices") or []
        if not choices:
            return StreamEvent(usage=usage)
        choice = choices[0]
        delta = choice.get("delta") or {}
        return StreamEvent(
            delta=delta.get("content") or "",
            finish_reason=choice.get("finish_reason"),
            usage=usage,
            tool_calls=delta.get("tool_calls"),
        )
