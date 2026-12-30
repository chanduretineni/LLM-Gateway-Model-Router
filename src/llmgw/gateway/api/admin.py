"""Admin API (``Authorization: Bearer <ADMIN_API_KEY>``, enforced by ``AuthMiddleware``)."""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Request
from sqlalchemy.exc import IntegrityError

from llmgw.gateway.api.schemas import (
    ApiKeyCreate,
    ApiKeyCreated,
    PolicyUpdate,
    TenantCreate,
    TenantOut,
)
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.auth_keys import generate_key, hash_key
from llmgw.gateway.tenancy import PolicySnapshot
from llmgw.shared.db.repositories import ApiKeyRepo, PolicyRepo, TenantRepo

router = APIRouter(prefix="/admin/v1")


def _tenant_not_found(tenant_id: uuid.UUID) -> GatewayHTTPError:
    return GatewayHTTPError(404, "tenant_not_found", f"Tenant {tenant_id} not found.")


@router.post("/tenants", status_code=201)
async def create_tenant(body: TenantCreate, request: Request) -> TenantOut:
    try:
        async with request.app.state.session_factory() as session, session.begin():
            tenant, _ = await TenantRepo(session).create(body.slug, body.name)
    except IntegrityError as exc:
        raise GatewayHTTPError(
            409, "tenant_exists", f"Tenant slug '{body.slug}' already exists."
        ) from exc
    return TenantOut.model_validate(tenant)


@router.post("/tenants/{tenant_id}/api-keys", status_code=201)
async def create_api_key(
    tenant_id: uuid.UUID, body: ApiKeyCreate, request: Request
) -> ApiKeyCreated:
    generated = generate_key()
    pepper = request.app.state.settings.api_key_pepper
    async with request.app.state.session_factory() as session, session.begin():
        if await TenantRepo(session).get(tenant_id) is None:
            raise _tenant_not_found(tenant_id)
        row = await ApiKeyRepo(session).create(
            tenant_id, generated.key_id, hash_key(pepper, generated.full_key), body.label
        )
    return ApiKeyCreated(
        id=row.id,
        tenant_id=row.tenant_id,
        key_id=row.key_id,
        label=row.label,
        created_at=row.created_at,
        api_key=generated.full_key,
    )


@router.put("/tenants/{tenant_id}/policy")
async def update_policy(
    tenant_id: uuid.UUID, body: PolicyUpdate, request: Request
) -> PolicySnapshot:
    changes = body.changes()
    async with request.app.state.session_factory() as session, session.begin():
        repo = PolicyRepo(session)
        row = await repo.update(tenant_id, changes) if changes else await repo.get(tenant_id)
        if row is None:
            raise _tenant_not_found(tenant_id)
        snapshot = PolicySnapshot.model_validate(row)
    request.app.state.policy_store.invalidate(tenant_id)
    return snapshot


@router.get("/breakers")
async def list_breakers(request: Request) -> dict[str, list[dict[str, Any]]]:
    """Per-provider circuit breaker state (shared Redis view; local view if Redis is failing)."""
    snapshots = await request.app.state.breaker.snapshot()
    return {"breakers": [snapshot.as_dict() for snapshot in snapshots]}
