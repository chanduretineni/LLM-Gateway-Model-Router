"""Liveness and readiness probes."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from llmgw.shared.logging import get_logger

logger = get_logger(__name__)
router = APIRouter()

_CHECK_TIMEOUT_S = 2.0


async def _postgres(request: Request) -> None:
    async with request.app.state.engine.connect() as conn:
        await conn.execute(text("SELECT 1"))


async def _redis(request: Request) -> None:
    await request.app.state.redis.ping()


async def _qdrant(request: Request) -> None:
    sem = getattr(request.app.state, "semantic_cache", None)
    if sem is not None and not sem.available:
        raise RuntimeError("qdrant semantic cache not initialized")
    url = request.app.state.settings.qdrant_url.rstrip("/")
    response = await request.app.state.health_client.get(f"{url}/readyz")
    response.raise_for_status()


async def _kafka(request: Request) -> None:
    first = request.app.state.settings.kafka_bootstrap_servers.split(",")[0].strip()
    host, _, port = first.rpartition(":")
    _, writer = await asyncio.open_connection(host, int(port))
    writer.close()
    await writer.wait_closed()


async def _run(
    name: str, check: Callable[[Request], Awaitable[None]], request: Request
) -> tuple[str, bool]:
    try:
        async with asyncio.timeout(_CHECK_TIMEOUT_S):
            await check(request)
    except Exception as exc:
        logger.warning("readiness_check_failed", dependency=name, error=type(exc).__name__)
        return name, False
    return name, True


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request) -> JSONResponse:
    """503 if Postgres or Redis is down; Qdrant/Kafka down => ``degraded`` (still 200)."""
    results = dict(
        await asyncio.gather(
            _run("postgres", _postgres, request),
            _run("redis", _redis, request),
            _run("qdrant", _qdrant, request),
            _run("kafka", _kafka, request),
        )
    )
    checks = {name: "ok" if ok else "down" for name, ok in results.items()}
    if not (results["postgres"] and results["redis"]):
        status, code = "unavailable", 503
    elif not (results["qdrant"] and results["kafka"]):
        status, code = "degraded", 200
    else:
        status, code = "ok", 200
    return JSONResponse({"status": status, "checks": checks}, status_code=code)
