"""Schema constraint tests against the migrated ``llmgw_test`` database."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from llmgw.shared.db.models import ModelCatalog, Tenant, TenantPolicy, UsageEvent
from llmgw.shared.db.seed import load_seed_rows, seed_catalog

pytestmark = pytest.mark.integration


async def _tenant(session: AsyncSession) -> Tenant:
    tenant = Tenant(slug=f"t-{uuid.uuid4().hex[:12]}", name="Test")
    session.add(tenant)
    await session.flush()
    return tenant


def _event(tenant_id: uuid.UUID, request_id: str) -> UsageEvent:
    return UsageEvent(
        request_id=request_id,
        tenant_id=tenant_id,
        ts=datetime.now(UTC),
        provider="mock-a",
        model="mock-fast",
        routing_reason="test",
        cache_status="MISS",
        total_latency_ms=10,
        status_code=200,
        schema_version=1,
    )


async def test_duplicate_request_id_rejected(db_session: AsyncSession) -> None:
    tenant = await _tenant(db_session)
    db_session.add(_event(tenant.id, "req_dup"))
    await db_session.flush()
    db_session.add(_event(tenant.id, "req_dup"))
    with pytest.raises(IntegrityError, match="uq_usage_events_request_id"):
        await db_session.flush()


async def test_usage_event_fk_violation(db_session: AsyncSession) -> None:
    db_session.add(_event(uuid.uuid4(), "req_fk"))
    with pytest.raises(IntegrityError, match="foreign key"):
        await db_session.flush()


async def test_pii_mode_check_violation(db_session: AsyncSession) -> None:
    tenant = await _tenant(db_session)
    db_session.add(TenantPolicy(tenant_id=tenant.id, pii_mode="nope"))
    with pytest.raises(IntegrityError, match="ck_tenant_policies_pii_mode"):
        await db_session.flush()


async def test_policy_defaults_match_schema(db_session: AsyncSession) -> None:
    tenant = await _tenant(db_session)
    db_session.add(TenantPolicy(tenant_id=tenant.id))
    await db_session.flush()
    policy = (
        await db_session.execute(
            select(TenantPolicy)
            .where(TenantPolicy.tenant_id == tenant.id)
            .execution_options(populate_existing=True)
        )
    ).scalar_one()
    assert (policy.default_model, policy.auto_threshold, policy.pii_mode) == ("auto", 40, "redact")
    assert policy.tier_chains == {} and policy.allowed_models == []
    assert policy.daily_budget_micro_usd is None and policy.budget_fail_open is False


async def test_partial_and_brin_indexes_exist(db_session: AsyncSession) -> None:
    rows = await db_session.execute(
        text("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public'")
    )
    defs = {name: d for name, d in rows}
    assert "WHERE (revoked_at IS NULL)" in defs["ix_api_keys_tenant"]
    assert "WHERE enabled" in defs["ix_model_catalog_tier"]
    assert "USING brin (ts)" in defs["ix_usage_events_ts_brin"]
    assert "(tenant_id, ts DESC)" in defs["ix_usage_events_tenant_ts"]


async def test_catalog_seed_is_idempotent(db_session: AsyncSession) -> None:
    expected = {(r["provider"], r["model"]) for r in load_seed_rows()}
    assert ("mock-a", "mock-fast") in expected

    await seed_catalog(db_session)
    first = (await db_session.execute(select(func.count()).select_from(ModelCatalog))).scalar_one()
    await seed_catalog(db_session)
    second = (await db_session.execute(select(func.count()).select_from(ModelCatalog))).scalar_one()
    assert first == second == len(expected)

    prices = {
        (m.provider, m.model): (str(m.input_usd_per_mtok), str(m.output_usd_per_mtok))
        for m in (await db_session.scalars(select(ModelCatalog)))
    }
    assert prices[("mock-a", "mock-fast")] == ("0.100000", "0.400000")
    assert prices[("mock-c", "mock-frontier")] == ("5.000000", "15.000000")
