"""ORM models mirroring plans/01-architecture-and-schema.md §3 exactly.

All money columns are integer micro-USD (BIGINT); pricing rates are NUMERIC(14,6)
USD per 1M tokens. Server defaults are mirrored here so ``alembic check`` stays quiet;
the authoritative DDL is ``migrations/versions/0001_initial.py``.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    REAL,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    SmallInteger,
    Text,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from llmgw.shared.db.base import Base

_UUID_DEFAULT = text("gen_random_uuid()")
_NOW = text("now()")
_EMPTY_TEXT_ARRAY = text("'{}'")


class Tenant(Base):
    __tablename__ = "tenants"
    __table_args__ = (
        CheckConstraint("status IN ('active','suspended')", name="ck_tenants_status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, server_default=_UUID_DEFAULT)
    slug: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'active'"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=_NOW
    )


class ApiKey(Base):
    __tablename__ = "api_keys"
    __table_args__ = (
        Index("ix_api_keys_tenant", "tenant_id", postgresql_where=text("revoked_at IS NULL")),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, server_default=_UUID_DEFAULT)
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False
    )
    key_id: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    key_hash: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    label: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("''"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=_NOW
    )
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TenantPolicy(Base):
    __tablename__ = "tenant_policies"
    __table_args__ = (
        CheckConstraint(
            "auto_threshold BETWEEN 0 AND 100", name="ck_tenant_policies_auto_threshold"
        ),
        CheckConstraint(
            "semantic_threshold BETWEEN 0.5 AND 1.0", name="ck_tenant_policies_semantic_threshold"
        ),
        CheckConstraint(
            "daily_budget_micro_usd IS NULL OR daily_budget_micro_usd >= 0",
            name="ck_tenant_policies_daily_budget",
        ),
        CheckConstraint(
            "monthly_budget_micro_usd IS NULL OR monthly_budget_micro_usd >= 0",
            name="ck_tenant_policies_monthly_budget",
        ),
        CheckConstraint("pii_mode IN ('redact','block','off')", name="ck_tenant_policies_pii_mode"),
        CheckConstraint(
            "injection_action IN ('block','audit','off')",
            name="ck_tenant_policies_injection_action",
        ),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("tenants.id", ondelete="CASCADE"), primary_key=True
    )
    # routing
    default_model: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'auto'"))
    auto_threshold: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("40")
    )
    fast_tier: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'tier-fast'"))
    frontier_tier: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'tier-frontier'")
    )
    tier_chains: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    allowed_models: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, server_default=_EMPTY_TEXT_ARRAY
    )
    # timeouts
    request_deadline_ms: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("30000")
    )
    # cache
    cache_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("TRUE")
    )
    semantic_cache_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("TRUE")
    )
    semantic_threshold: Mapped[float] = mapped_column(
        REAL, nullable=False, server_default=text("0.94")
    )
    semantic_bypass_tiers: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, server_default=_EMPTY_TEXT_ARRAY
    )
    cache_ttl_s: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("3600"))
    cache_epoch: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    # budgets (NULL = unlimited)
    daily_budget_micro_usd: Mapped[int | None] = mapped_column(BigInteger)
    monthly_budget_micro_usd: Mapped[int | None] = mapped_column(BigInteger)
    rpm_limit: Mapped[int | None] = mapped_column(Integer)
    max_output_tokens_cap: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("4096")
    )
    budget_fail_open: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("FALSE")
    )
    # guardrails
    pii_mode: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'redact'"))
    injection_action: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'audit'")
    )
    injection_block_threshold: Mapped[float] = mapped_column(
        REAL, nullable=False, server_default=text("0.80")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=_NOW
    )


class ModelCatalog(Base):
    __tablename__ = "model_catalog"
    __table_args__ = (
        UniqueConstraint("provider", "model"),
        Index("ix_model_catalog_tier", "tier", postgresql_where=text("enabled")),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    provider: Mapped[str] = mapped_column(Text, nullable=False)
    model: Mapped[str] = mapped_column(Text, nullable=False)
    tier: Mapped[str] = mapped_column(Text, nullable=False)
    input_usd_per_mtok: Mapped[Decimal] = mapped_column(Numeric(14, 6), nullable=False)
    output_usd_per_mtok: Mapped[Decimal] = mapped_column(Numeric(14, 6), nullable=False)
    context_window: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("8192")
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("TRUE"))


class UsageEvent(Base):
    __tablename__ = "usage_events"
    __table_args__ = (
        CheckConstraint(
            "cache_status IN ('MISS','EXACT_HIT','SEMANTIC_HIT','BYPASS')",
            name="ck_usage_events_cache_status",
        ),
        UniqueConstraint("request_id", name="uq_usage_events_request_id"),
        Index("ix_usage_events_tenant_ts", "tenant_id", text("ts DESC")),
        Index("ix_usage_events_ts_brin", "ts", postgresql_using="brin"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    request_id: Mapped[str] = mapped_column(Text, nullable=False)
    tenant_id: Mapped[uuid.UUID] = mapped_column(Uuid, ForeignKey("tenants.id"), nullable=False)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    provider: Mapped[str] = mapped_column(Text, nullable=False)
    model: Mapped[str] = mapped_column(Text, nullable=False)
    routing_reason: Mapped[str] = mapped_column(Text, nullable=False)
    cache_status: Mapped[str] = mapped_column(Text, nullable=False)
    fallback_count: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("0")
    )
    guardrail_flags: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, server_default=_EMPTY_TEXT_ARRAY
    )
    prompt_tokens: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    completion_tokens: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )
    cost_micro_usd: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    saved_micro_usd: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    ttft_ms: Mapped[int | None] = mapped_column(Integer)
    total_latency_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    status_code: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    stream: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("FALSE"))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=_NOW
    )


class UsageRollupDaily(Base):
    __tablename__ = "usage_rollup_daily"

    tenant_id: Mapped[uuid.UUID] = mapped_column(Uuid, ForeignKey("tenants.id"), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    provider: Mapped[str] = mapped_column(Text, primary_key=True)
    model: Mapped[str] = mapped_column(Text, primary_key=True)
    cache_status: Mapped[str] = mapped_column(Text, primary_key=True)
    requests: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    errors: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    prompt_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    completion_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    cost_micro_usd: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    saved_micro_usd: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
