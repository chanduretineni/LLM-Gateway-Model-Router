"""Tenant request context and the TTL-cached ``PolicyStore`` (stale-if-error)."""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llmgw.gateway.routing.policy import TenantPolicy
from llmgw.shared.db.repositories import PolicyRepo
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class TenantContext:
    """Set by ``AuthMiddleware`` as ``scope["state"]["tenant"]``."""

    id: uuid.UUID
    slug: str
    policy: TenantPolicy


PolicyLoader = Callable[[uuid.UUID], Awaitable[TenantPolicy | None]]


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
        self._entries: dict[uuid.UUID, tuple[float, TenantPolicy]] = {}

    async def get(self, tenant_id: uuid.UUID) -> TenantPolicy:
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

    async def load(tenant_id: uuid.UUID) -> TenantPolicy | None:
        async with get_session_factory()() as session:
            row = await PolicyRepo(session).get(tenant_id)
            return TenantPolicy.model_validate(row) if row is not None else None

    return load
