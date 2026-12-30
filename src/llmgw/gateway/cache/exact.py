"""Exact response cache (Redis STRING, ``CacheEntryV1`` JSON). Every backend failure is a MISS."""

from __future__ import annotations

import asyncio
import time
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from llmgw.gateway.metrics import CACHE_ERRORS, CACHE_LOOKUP_SECONDS
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

TIER = "exact"
# Hot-path bound: a slow Redis must cost a request at most this much before it becomes a MISS.
DEFAULT_TIMEOUT_S = 0.25


class CacheEntryV1(BaseModel):
    """Normalised, provider-independent result; shared with the semantic tier's payload."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    v: Literal[1] = 1
    text: str
    finish_reason: str
    prompt_tokens: int
    completion_tokens: int
    provider: str
    model: str
    created_at: int


class ExactCache:
    def __init__(self, redis: Redis, *, timeout_s: float = DEFAULT_TIMEOUT_S) -> None:
        self._redis = redis
        self._timeout_s = timeout_s

    async def get(self, key: str) -> CacheEntryV1 | None:
        started = time.perf_counter()
        try:
            async with asyncio.timeout(self._timeout_s):
                raw = await self._redis.get(key)
            return CacheEntryV1.model_validate_json(raw) if raw is not None else None
        except (RedisError, OSError, TimeoutError, ValidationError) as exc:
            self._failed("lookup", exc)
            return None
        finally:
            CACHE_LOOKUP_SECONDS.labels(tier=TIER).observe(time.perf_counter() - started)

    async def set(self, key: str, entry: CacheEntryV1, ttl_s: int) -> None:
        try:
            async with asyncio.timeout(self._timeout_s):
                await self._redis.set(key, entry.model_dump_json(), ex=ttl_s)
        except (RedisError, OSError, TimeoutError) as exc:
            self._failed("write", exc)

    @staticmethod
    def _failed(op: str, exc: Exception) -> None:
        CACHE_ERRORS.labels(tier=TIER).inc()
        logger.warning("cache_error", tier=TIER, op=op, error=type(exc).__name__)
