"""Gemini adapter (``generateContent`` / ``streamGenerateContent?alt=sse``)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any, ClassVar
from urllib.parse import quote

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

_FINISH_MAP = {
    "STOP": "stop",
    "MAX_TOKENS": "length",
    "SAFETY": "content_filter",
    "RECITATION": "content_filter",
    "BLOCKLIST": "content_filter",
    "PROHIBITED_CONTENT": "content_filter",
    "SPII": "content_filter",
}


def _finish(reason: Any) -> str | None:
    if not isinstance(reason, str):
        return None
    return _FINISH_MAP.get(reason, "stop")


def _usage(raw: Any) -> Usage | None:
    return parse_usage(raw, "promptTokenCount", "candidatesTokenCount")


def _candidate_text(candidate: dict[str, Any]) -> str:
    parts = (candidate.get("content") or {}).get("parts") or []
    return "".join(str(p["text"]) for p in parts if isinstance(p, dict) and "text" in p)


class GeminiAdapter(ProviderAdapter):
    provider_type: ClassVar[str] = "gemini"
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
        self._base = base_url.rstrip("/")
        self._client = client
        self._api_key = api_key

    # ------------------------------------------------------------------ request

    def _headers(self) -> dict[str, str]:
        headers = {"content-type": "application/json"}
        if self._api_key:
            headers["x-goog-api-key"] = self._api_key
        return headers

    def _url(self, model: str, *, stream: bool) -> str:
        method = "streamGenerateContent?alt=sse" if stream else "generateContent"
        return f"{self._base}/v1beta/models/{quote(model, safe='')}:{method}"

    @staticmethod
    def build_body(request: UpstreamRequest) -> dict[str, Any]:
        reject_tools(request, "gemini")
        system, turns = split_system(request.messages, "gemini")
        body: dict[str, Any] = {
            "contents": [
                {"role": "model" if role == "assistant" else "user", "parts": [{"text": text}]}
                for role, text in turns
            ]
        }
        if system is not None:
            body["systemInstruction"] = {"parts": [{"text": system}]}
        config = {
            "temperature": request.temperature,
            "topP": request.top_p,
            "maxOutputTokens": request.max_tokens,
            "stopSequences": request.stop,
        }
        config = {k: v for k, v in config.items() if v is not None}
        if config:
            body["generationConfig"] = config
        return body

    # ----------------------------------------------------------------- non-stream

    async def complete(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamResult:
        body = self.build_body(replace(request, stream=False))
        with translate_request_errors():
            async with asyncio.timeout(timeouts.total):
                response = await self._client.post(
                    self._url(request.model, stream=False),
                    content=orjson.dumps(body),
                    headers=self._headers(),
                    timeout=to_httpx_timeout(timeouts),
                )
        if response.status_code >= 300 or response.status_code < 200:
            raise error_for_status(response.status_code, response.headers, response.content)
        try:
            data = orjson.loads(response.content)
            candidates = data.get("candidates") or []
            if candidates:
                text = _candidate_text(candidates[0])
                finish = _finish(candidates[0].get("finishReason"))
            elif (data.get("promptFeedback") or {}).get("blockReason"):
                text, finish = "", "content_filter"
            else:
                raise KeyError("candidates")
            return UpstreamResult(
                text=text,
                finish_reason=finish,
                usage=_usage(data.get("usageMetadata")),
                raw_model=str(data.get("modelVersion") or request.model),
            )
        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
            raise malformed_response() from exc

    # --------------------------------------------------------------------- stream

    async def open_stream(self, request: UpstreamRequest, timeouts: HopTimeouts) -> UpstreamStream:
        body = self.build_body(replace(request, stream=True))
        started = time.monotonic()
        http_request = self._client.build_request(
            "POST",
            self._url(request.model, stream=True),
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
        """Each SSE ``data:`` is a full ``GenerateContentResponse``; the chunk carrying
        ``finishReason`` ends the stream (Gemini sends no ``[DONE]`` sentinel)."""
        usage: Usage | None = None
        finished = False
        try:
            async for payload in iter_sse_data(response, timer):
                try:
                    data = orjson.loads(payload)
                except ValueError as exc:
                    raise StreamInterruptedError("unparseable stream chunk") from exc
                if not isinstance(data, dict) or "error" in data:
                    raise StreamInterruptedError("upstream reported an error mid-stream")
                usage = _usage(data.get("usageMetadata")) or usage  # cumulative; keep the latest
                candidates = data.get("candidates") or []
                if candidates:
                    text = _candidate_text(candidates[0])
                    finish = _finish(candidates[0].get("finishReason"))
                elif (data.get("promptFeedback") or {}).get("blockReason"):
                    text, finish = "", "content_filter"
                else:
                    continue
                if text or finish:
                    timer.first_token_seen = True
                if finish:
                    finished = True
                    yield StreamEvent(delta=text, finish_reason=finish, usage=usage)
                    return
                if text:
                    yield StreamEvent(delta=text)
            if not finished:
                raise StreamInterruptedError("stream ended without a finishReason")
        finally:
            await response.aclose()
