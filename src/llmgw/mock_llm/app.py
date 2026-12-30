"""Mock LLM server: OpenAI-compatible chat completions + fault-injection control plane (§7.8).

Run as ``uvicorn llmgw.mock_llm.app:app --port 9001`` (``MOCK_NAME`` sets ``x-mock-provider``).
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass, fields
from typing import Any

import orjson
from fastapi import FastAPI, Request
from fastapi.responses import Response, StreamingResponse

from llmgw.mock_llm.content import (
    COMPLETION_CREATED,
    completion_id,
    completion_text,
    last_user_message,
    split_chunks,
)
from llmgw.mock_llm.faults import FaultConfig, FaultDecision, FaultEngine
from llmgw.shared.tokens import estimate_prompt_tokens, estimate_tokens

_HANG_SECONDS = 300.0
MOCK_MODELS = ("mock-fast", "mock-frontier")


class StreamDropError(Exception):
    """Raised mid-stream to make the server close the connection without a terminating chunk."""


@dataclass
class MockStats:
    requests: int = 0
    completed: int = 0
    errors: int = 0
    hangs: int = 0
    dropped: int = 0
    cancelled: int = 0

    def reset(self) -> None:
        for f in fields(self):
            setattr(self, f.name, 0)


def _json(
    payload: dict[str, Any], status: int = 200, headers: dict[str, str] | None = None
) -> Response:
    return Response(
        orjson.dumps(payload),
        status_code=status,
        media_type="application/json",
        headers=headers,
    )


def _error(status: int, message: str, code: str, headers: dict[str, str]) -> Response:
    kind = "invalid_request_error" if status < 500 and status != 429 else "upstream_error"
    return _json(
        {"error": {"message": message, "type": kind, "code": code, "param": None}},
        status,
        headers,
    )


def _sse(payload: dict[str, Any] | str) -> bytes:
    body = payload if isinstance(payload, str) else orjson.dumps(payload).decode()
    return f"data: {body}\n\n".encode()


def create_mock_app(name: str | None = None) -> FastAPI:
    provider = name or os.environ.get("MOCK_NAME", "mock")
    engine = FaultEngine()
    stats = MockStats()
    app = FastAPI(title=f"mock-llm ({provider})", docs_url=None, redoc_url=None)
    base_headers = {"x-mock-provider": provider}

    async def _stream_body(
        *,
        cid: str,
        model: str,
        pieces: list[str],
        prompt_tokens: int,
        completion_tokens: int,
        include_usage: bool,
        decision: FaultDecision,
        tokens_per_s: float,
    ) -> AsyncIterator[bytes]:
        def chunk(delta: dict[str, Any], finish: str | None = None) -> dict[str, Any]:
            return {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": COMPLETION_CREATED,
                "model": model,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            }

        completed = False
        try:
            yield _sse(chunk({"role": "assistant", "content": ""}))
            for sent, piece in enumerate(pieces):
                if decision.drop_after_chunks is not None and sent >= decision.drop_after_chunks:
                    stats.dropped += 1
                    completed = True
                    raise StreamDropError
                if sent and tokens_per_s > 0:
                    await asyncio.sleep(1.0 / tokens_per_s)
                yield _sse(chunk({"content": piece}))
            yield _sse(chunk({}, "stop"))
            if include_usage:
                usage = {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                }
                yield _sse({**chunk({}), "choices": [], "usage": usage})
            yield _sse("[DONE]")
            stats.completed += 1
            completed = True
        finally:
            if not completed:
                stats.cancelled += 1

    @app.post("/v1/chat/completions")
    async def chat(request: Request) -> Response:
        stats.requests += 1
        try:
            body = orjson.loads(await request.body())
            messages = body["messages"]
            if not isinstance(messages, list) or not messages:
                raise ValueError
        except (ValueError, KeyError, TypeError):
            return _error(400, "invalid request body", "invalid_request", base_headers)

        decision = engine.next_decision()
        cfg = engine.config
        if decision.hang:
            stats.hangs += 1
            try:
                await asyncio.sleep(_HANG_SECONDS)
            except asyncio.CancelledError:
                stats.cancelled += 1
                raise
            return _error(504, "mock hang elapsed", "mock_timeout", base_headers)
        if decision.error_status is not None:
            stats.errors += 1
            headers = dict(base_headers)
            if decision.error_status in (429, 503):
                headers["retry-after"] = f"{cfg.retry_after_s:g}"
            return _error(decision.error_status, "mock injected error", "mock_fault", headers)
        try:
            if decision.latency_s:
                await asyncio.sleep(decision.latency_s)
            if cfg.ttft_ms:
                await asyncio.sleep(cfg.ttft_ms / 1000)
        except asyncio.CancelledError:
            stats.cancelled += 1
            raise

        model = str(body.get("model") or "mock-fast")
        last_user = last_user_message(messages)
        text = completion_text(last_user, cfg.fixed_completion_tokens)
        prompt_tokens = estimate_prompt_tokens(messages)
        completion_tokens = estimate_tokens(text)
        cid = completion_id(last_user)

        if body.get("stream"):
            include_usage = bool((body.get("stream_options") or {}).get("include_usage"))
            return StreamingResponse(
                _stream_body(
                    cid=cid,
                    model=model,
                    pieces=split_chunks(text),
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    include_usage=include_usage,
                    decision=decision,
                    tokens_per_s=cfg.tokens_per_s,
                ),
                media_type="text/event-stream",
                headers={**base_headers, "cache-control": "no-cache"},
            )

        stats.completed += 1
        return _json(
            {
                "id": cid,
                "object": "chat.completion",
                "created": COMPLETION_CREATED,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": text},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            },
            headers=base_headers,
        )

    @app.get("/v1/models")
    async def models() -> Response:
        data = [{"id": m, "object": "model", "owned_by": provider} for m in MOCK_MODELS]
        return _json({"object": "list", "data": data}, headers=base_headers)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "provider": provider}

    # ---------------------------------------------------------------- control plane

    def _faults_view() -> dict[str, Any]:
        return {**engine.config.model_dump(), "fail_next_n": engine.fail_remaining}

    @app.put("/__faults")
    async def put_faults(config: FaultConfig) -> dict[str, Any]:
        engine.set(config)
        return _faults_view()

    @app.get("/__faults")
    async def get_faults() -> dict[str, Any]:
        return _faults_view()

    @app.post("/__faults/reset")
    async def reset_faults() -> dict[str, Any]:
        engine.reset()
        stats.reset()
        return _faults_view()

    @app.get("/__stats")
    async def get_stats() -> dict[str, Any]:
        return {"name": provider, **asdict(stats)}

    return app


app = create_mock_app()
