"""Admin API (``Authorization: Bearer <ADMIN_API_KEY>``, enforced by ``AuthMiddleware``)."""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Request
from sqlalchemy.exc import IntegrityError

from llmgw.gateway.api.schemas import (
    ApiKeyCreate,
    ApiKeyCreated,
    ChatCompletionRequest,
    DryRunCacheEligibility,
    DryRunComplexity,
    DryRunHop,
    DryRunRequest,
    DryRunResponse,
    PolicyUpdate,
    TenantCreate,
    TenantOut,
)
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.auth_keys import generate_key, hash_key
from llmgw.gateway.cache.safety import decide
from llmgw.gateway.pipeline import ChatPipeline, build_upstream_request
from llmgw.gateway.routing.policy import TenantPolicy
from llmgw.gateway.tenancy import PolicyNotFoundError, TenantContext
from llmgw.shared.db.repositories import ApiKeyRepo, PolicyRepo, TenantRepo
from llmgw.shared.tokens import estimate_prompt_tokens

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
async def update_policy(tenant_id: uuid.UUID, body: PolicyUpdate, request: Request) -> TenantPolicy:
    changes = body.changes()
    async with request.app.state.session_factory() as session, session.begin():
        repo = PolicyRepo(session)
        row = await repo.update(tenant_id, changes) if changes else await repo.get(tenant_id)
        if row is None:
            raise _tenant_not_found(tenant_id)
        snapshot = TenantPolicy.model_validate(row)
    request.app.state.policy_store.invalidate(tenant_id)
    return snapshot


@router.post("/route/dry-run")
async def route_dry_run(body: DryRunRequest, request: Request) -> DryRunResponse:
    """Explain a routing decision without side effects.

    Reads only the tenant policy and model catalog (Postgres) and the breaker state (``peek``);
    no cache read/write, budget, upstream call, Redis write or usage event (the cache decision
    is a pure function of the request and policy).
    """
    state = request.app.state
    try:
        policy = await state.policy_store.get(body.tenant_id)
    except PolicyNotFoundError:
        raise _tenant_not_found(body.tenant_id) from None
    chat: ChatCompletionRequest = body.request
    pipeline: ChatPipeline = state.pipeline
    upstream = build_upstream_request(chat, policy.max_output_tokens_cap)
    plan = await pipeline.router.resolve(
        TenantContext(body.tenant_id, "dry-run", policy),
        chat,
        est_prompt_tokens=estimate_prompt_tokens(upstream.messages),
        max_tokens=upstream.max_tokens or 0,
    )
    # Non-auto models are not scored by the router; report the score for information only.
    scored = plan.complexity or pipeline.router.scorer.score(chat)
    chain = [
        DryRunHop(
            provider=c.provider,
            model=c.model,
            breaker_state=await state.breaker.peek(c.provider),
            input_usd_per_mtok=float(c.in_rate),
            output_usd_per_mtok=float(c.out_rate),
            capability_ok=not chat.tools or state.registry.get(c.provider).supports_tools,
        )
        for c in plan.chain
    ]
    cache = decide(chat, {}, policy, plan)
    return DryRunResponse(
        requested_model=chat.model,
        effective_tier=plan.effective_tier,
        routing_reason=plan.reason,
        complexity=DryRunComplexity(
            score=scored.score, threshold=policy.auto_threshold, features=scored.features
        ),
        chain=chain,
        policy_hash=plan.policy_hash,
        cache_eligibility=DryRunCacheEligibility(
            read=cache.read, write=cache.write, bypass_reason=cache.bypass_reason
        ),
    )


@router.get("/breakers")
async def list_breakers(request: Request) -> dict[str, list[dict[str, Any]]]:
    """Per-provider circuit breaker state (shared Redis view; local view if Redis is failing)."""
    snapshots = await request.app.state.breaker.snapshot()
    return {"breakers": [snapshot.as_dict() for snapshot in snapshots]}
