"""Tenant request context and the TTL-cached ``PolicyStore`` (stale-if-error)."""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llmgw.shared.db.repositories import PolicyRepo
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)


class PolicySnapshot(BaseModel):
    """Immutable view of a ``tenant_policies`` row (§3)."""

    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    default_model: str
    auto_threshold: int
    fast_tier: str
    frontier_tier: str
    tier_chains: dict[str, Any]
    allowed_models: list[str]
    request_deadline_ms: int
    cache_enabled: bool
    semantic_cache_enabled: bool
    semantic_threshold: float
    semantic_bypass_tiers: list[str]
    cache_ttl_s: int
    cache_epoch: int
    daily_budget_micro_usd: int | None
    monthly_budget_micro_usd: int | None
    rpm_limit: int | None
    max_output_tokens_cap: int
    budget_fail_open: bool
    pii_mode: str
    injection_action: str
    injection_block_threshold: float
    updated_at: datetime

    @field_validator("semantic_threshold", "injection_block_threshold", mode="after")
    @classmethod
    def _undo_float4_noise(cls, v: float) -> float:
        # Postgres REAL (float4) round-trips as 0.9399999976...; these are thresholds, not money.
        return round(v, 6)


@dataclass(frozen=True, slots=True)
class TenantContext:
    """Set by ``AuthMiddleware`` as ``scope["state"]["tenant"]``."""

    id: uuid.UUID
    slug: str
    policy: PolicySnapshot


PolicyLoader = Callable[[uuid.UUID], Awaitable[PolicySnapshot | None]]


class PolicyNotFoundError(LookupError):
    """A tenant has no ``tenant_policies`` row."""


class PolicyStore:
    """Per-tenant policy cache: 15 s TTL, serves the stale entry when the loader fails."""

    def __init__(
        self,
        loader: PolicyLoader,
        *,
        ttl_s: float = 15.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._loader = loader
        self._ttl_s = ttl_s
        self._clock = clock
        self._entries: dict[uuid.UUID, tuple[float, PolicySnapshot]] = {}

    async def get(self, tenant_id: uuid.UUID) -> PolicySnapshot:
        entry = self._entries.get(tenant_id)
        now = self._clock()
        if entry is not None and now < entry[0]:
            return entry[1]
        try:
            policy = await self._loader(tenant_id)
        except Exception:
            if entry is None:
                raise
            logger.warning("policy_store_stale_served", tenant_id=str(tenant_id))
            return entry[1]
        if policy is None:
            self._entries.pop(tenant_id, None)
            raise PolicyNotFoundError(str(tenant_id))
        self._entries[tenant_id] = (now + self._ttl_s, policy)
        return policy

    def invalidate(self, tenant_id: uuid.UUID) -> None:
        self._entries.pop(tenant_id, None)


def db_policy_loader(
    get_session_factory: Callable[[], async_sessionmaker[AsyncSession]],
) -> PolicyLoader:
    """Build a ``PolicyLoader`` backed by Postgres; the factory is resolved per call."""

    async def load(tenant_id: uuid.UUID) -> PolicySnapshot | None:
        async with get_session_factory()() as session:
            row = await PolicyRepo(session).get(tenant_id)
            return PolicySnapshot.model_validate(row) if row is not None else None

    return load
