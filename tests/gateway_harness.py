"""In-process gateway harness for integration/chaos tests (Postgres ``llmgw_test``, Redis DB 15).

Each ``Gateway`` is a separate ``create_app()`` instance, so two of them model two replicas
sharing one Redis.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import httpx
import uvicorn
from asgi_lifespan import LifespanManager
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from llmgw.config import Settings
from llmgw.gateway.main import GatewayApp, create_app
from llmgw.gateway.pipeline import ChatContext, FinalizeOutcome

ADMIN = "adm_integration_test_key"
PEPPER = "integration-pepper-0123456789abcdef0123456789"
ADMIN_H = {"Authorization": f"Bearer {ADMIN}"}


# Shortened breaker thresholds for chaos tests (plans/02 P1-T09).
CHAOS_BREAKER: dict[str, int] = {
    "window_ms": 10_000,
    "min_calls": 5,
    "failure_count": 5,
    "cooldown_ms": 2_000,
}


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def make_settings(test_database_url: str, test_redis_url: str, **overrides: Any) -> Settings:
    return Settings(
        **{
            "database_url": test_database_url,
            "redis_url": test_redis_url,
            "admin_api_key": ADMIN,
            "api_key_pepper": PEPPER,
            **overrides,
        }
    )


@dataclass
class Gateway:
    app: GatewayApp
    client: httpx.AsyncClient
    database_url: str
    tenant_ids: list[str] = field(default_factory=list)

    async def new_tenant(self, **policy: Any) -> dict[str, Any]:
        body = {"slug": f"it-{uuid.uuid4().hex[:12]}", "name": "Integration"}
        resp = await self.client.post("/admin/v1/tenants", json=body, headers=ADMIN_H)
        assert resp.status_code == 201, resp.text
        tenant: dict[str, Any] = resp.json()
        self.tenant_ids.append(tenant["id"])
        if policy:
            await self.set_policy(tenant["id"], **policy)
        return tenant

    async def set_policy(self, tenant_id: str, **policy: Any) -> None:
        resp = await self.client.put(
            f"/admin/v1/tenants/{tenant_id}/policy", json=policy, headers=ADMIN_H
        )
        assert resp.status_code == 200, resp.text

    async def new_key(self, tenant_id: str, label: str = "") -> str:
        resp = await self.client.post(
            f"/admin/v1/tenants/{tenant_id}/api-keys", json={"label": label}, headers=ADMIN_H
        )
        assert resp.status_code == 201, resp.text
        return str(resp.json()["api_key"])

    async def tenant_key(self, **policy: Any) -> str:
        """A fresh tenant (optionally with policy overrides) and one API key for it."""
        tenant = await self.new_tenant(**policy)
        return await self.new_key(tenant["id"])

    async def chat(
        self,
        key: str,
        model: str = "tier-fast",
        content: str = "hello",
        *,
        headers: dict[str, str] | None = None,
        **body: Any,
    ) -> httpx.Response:
        payload = {"model": model, "messages": [{"role": "user", "content": content}], **body}
        return await self.client.post(
            "/v1/chat/completions", json=payload, headers={**bearer(key), **(headers or {})}
        )

    async def breaker(self, provider: str) -> dict[str, Any]:
        """This gateway's ``GET /admin/v1/breakers`` entry for ``provider``."""
        resp = await self.client.get("/admin/v1/breakers", headers=ADMIN_H)
        assert resp.status_code == 200, resp.text
        entries: list[dict[str, Any]] = resp.json()["breakers"]
        return next(entry for entry in entries if entry["provider"] == provider)

    async def cleanup(self) -> None:
        if self.tenant_ids:
            await self.sql(
                "DELETE FROM tenants WHERE id = ANY(CAST(:ids AS uuid[]))", ids=self.tenant_ids
            )

    async def sql(self, statement: str, **params: Any) -> list[Any]:
        engine = create_async_engine(self.database_url)
        try:
            async with engine.begin() as conn:
                result = await conn.execute(text(statement), params)
                return list(result.fetchall()) if result.returns_rows else []
        finally:
            await engine.dispose()


@dataclass(frozen=True)
class SSEFrame:
    """One SSE line group with its client-side arrival time (``time.monotonic()``)."""

    at: float
    data: str | None = None
    comment: str | None = None

    def json(self) -> dict[str, Any]:
        assert self.data is not None
        parsed: dict[str, Any] = json.loads(self.data)
        return parsed


async def read_sse(response: httpx.Response) -> list[SSEFrame]:
    frames: list[SSEFrame] = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            frames.append(SSEFrame(time.monotonic(), data=line[5:].strip()))
        elif line.startswith(":"):
            frames.append(SSEFrame(time.monotonic(), comment=line[1:].strip()))
    return frames


def content_pieces(frames: list[SSEFrame]) -> list[SSEFrame]:
    """Frames carrying a non-empty ``delta.content``."""
    out = []
    for frame in frames:
        if frame.data is None or frame.data == "[DONE]":
            continue
        choices = frame.json().get("choices") or []
        if choices and choices[0]["delta"].get("content"):
            out.append(frame)
    return out


def record_finalizations(gateway: Gateway) -> list[FinalizeOutcome]:
    """Capture every *effective* (first-per-request) ``finalize`` outcome of this gateway."""
    pipeline = gateway.app.state.pipeline
    outcomes: list[FinalizeOutcome] = []
    original = pipeline.finalize

    async def recording(ctx: ChatContext, outcome: FinalizeOutcome) -> None:
        if not ctx.finalized:
            outcomes.append(outcome)
        await original(ctx, outcome)

    pipeline.finalize = recording
    return outcomes


async def clear_breaker_keys(redis_url: str) -> None:
    """Forget all circuit breaker state (``cb:*``) so tests never inherit another test's trips."""
    client = Redis.from_url(redis_url)
    try:
        keys = [key async for key in client.scan_iter("cb:*")]
        if keys:
            await client.delete(*keys)
    finally:
        await client.aclose()


async def wait_until(
    predicate: Callable[[], bool | Awaitable[bool]],
    timeout: float = 5.0,  # noqa: ASYNC109
    interval: float = 0.05,
) -> None:
    """Poll until ``predicate`` is truthy (never a bare sleep); fail with ``TimeoutError``."""
    async with asyncio.timeout(timeout):
        while True:
            result = predicate()
            if isinstance(result, bool):
                done = result
            else:
                done = await result
            if done:
                return
            await asyncio.sleep(interval)


@asynccontextmanager
async def running_gateway(
    database_url: str,
    redis_url: str,
    *,
    breaker: Mapping[str, Any] | None = None,
    reset_breakers: bool = True,
    **settings: Any,
) -> AsyncIterator[Gateway]:
    if reset_breakers:
        await clear_breaker_keys(redis_url)
    app = create_app(make_settings(database_url, redis_url, **settings), breaker_overrides=breaker)
    async with (
        LifespanManager(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gw", timeout=30.0
        ) as client,
    ):
        gw = Gateway(app, client, database_url)
        try:
            yield gw
        finally:
            if gw.tenant_ids:
                await gw.sql(
                    "DELETE FROM tenants WHERE id = ANY(CAST(:ids AS uuid[]))", ids=gw.tenant_ids
                )


@asynccontextmanager
async def served_gateway(
    database_url: str,
    redis_url: str,
    *,
    breaker: Mapping[str, Any] | None = None,
    reset_breakers: bool = True,
    **settings: Any,
) -> AsyncIterator[Gateway]:
    """Gateway behind a real uvicorn socket (ASGITransport buffers; streaming needs this)."""
    if reset_breakers:
        await clear_breaker_keys(redis_url)
    app = create_app(make_settings(database_url, redis_url, **settings), breaker_overrides=breaker)
    config = uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="on")
    server = uvicorn.Server(config)
    serve_task = asyncio.create_task(server.serve())
    try:
        await wait_until(lambda: server.started or serve_task.done(), timeout=20.0)
        if serve_task.done():
            serve_task.result()
            raise RuntimeError("uvicorn exited during startup")
        port = server.servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=30.0) as client:
            gw = Gateway(app, client, database_url)
            try:
                yield gw
            finally:
                await gw.cleanup()
    finally:
        server.should_exit = True
        await serve_task
