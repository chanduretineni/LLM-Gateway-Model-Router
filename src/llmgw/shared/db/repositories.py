"""Thin repositories over the §3 tables used by the gateway request boundary and admin API."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from llmgw.shared.db.models import ApiKey, Tenant, TenantPolicy


@dataclass(frozen=True, slots=True)
class ApiKeyRecord:
    """Everything the auth layer needs to verify a key and identify its tenant."""

    key_id: str
    tenant_id: uuid.UUID
    tenant_slug: str
    tenant_status: str
    key_hash: bytes
    revoked: bool


class TenantRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(self, slug: str, name: str) -> tuple[Tenant, TenantPolicy]:
        """Insert a tenant plus its default policy row (server defaults from §3)."""
        tenant = Tenant(slug=slug, name=name)
        self._session.add(tenant)
        await self._session.flush()
        policy = TenantPolicy(tenant_id=tenant.id)
        self._session.add(policy)
        await self._session.flush()
        await self._session.refresh(tenant)
        await self._session.refresh(policy)
        return tenant, policy

    async def get(self, tenant_id: uuid.UUID) -> Tenant | None:
        return await self._session.get(Tenant, tenant_id)


class ApiKeyRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self, tenant_id: uuid.UUID, key_id: str, key_hash: bytes, label: str
    ) -> ApiKey:
        row = ApiKey(tenant_id=tenant_id, key_id=key_id, key_hash=key_hash, label=label)
        self._session.add(row)
        await self._session.flush()
        await self._session.refresh(row)
        return row

    async def get_record(self, key_id: str) -> ApiKeyRecord | None:
        stmt = (
            select(
                ApiKey.key_id,
                ApiKey.tenant_id,
                Tenant.slug,
                Tenant.status,
                ApiKey.key_hash,
                ApiKey.revoked_at.is_not(None),
            )
            .join(Tenant, Tenant.id == ApiKey.tenant_id)
            .where(ApiKey.key_id == key_id)
        )
        row = (await self._session.execute(stmt)).one_or_none()
        if row is None:
            return None
        return ApiKeyRecord(
            key_id=row[0],
            tenant_id=row[1],
            tenant_slug=row[2],
            tenant_status=row[3],
            key_hash=bytes(row[4]),
            revoked=bool(row[5]),
        )


class PolicyRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, tenant_id: uuid.UUID) -> TenantPolicy | None:
        return await self._session.get(TenantPolicy, tenant_id)

    async def update(self, tenant_id: uuid.UUID, changes: Mapping[str, Any]) -> TenantPolicy | None:
        """Apply ``changes`` (column name -> value) and bump ``updated_at``."""
        stmt = (
            update(TenantPolicy)
            .where(TenantPolicy.tenant_id == tenant_id)
            .values(**changes, updated_at=func.now())
            .execution_options(synchronize_session=False)
        )
        result = await self._session.execute(stmt)
        if result.rowcount == 0:  # type: ignore[attr-defined]
            return None
        self._session.expire_all()
        return await self.get(tenant_id)
