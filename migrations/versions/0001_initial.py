"""Initial schema (plans/01-architecture-and-schema.md section 3).

Revision ID: 0001
Revises:
Create Date: 2026-12-29

Downgrade drops every table created here but intentionally leaves the ``pgcrypto``
extension installed (it may be shared with other objects in the database).
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_UUID_DEFAULT = sa.text("gen_random_uuid()")
_NOW = sa.text("now()")
_EMPTY_ARRAY = sa.text("'{}'")


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")

    op.create_table(
        "tenants",
        sa.Column("id", sa.Uuid(), server_default=_UUID_DEFAULT, nullable=False),
        sa.Column("slug", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), server_default=sa.text("'active'"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=_NOW, nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("slug"),
        sa.CheckConstraint("status IN ('active','suspended')", name="ck_tenants_status"),
    )

    op.create_table(
        "api_keys",
        sa.Column("id", sa.Uuid(), server_default=_UUID_DEFAULT, nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("key_id", sa.Text(), nullable=False),
        sa.Column("key_hash", sa.LargeBinary(), nullable=False),
        sa.Column("label", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=_NOW, nullable=False),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("key_id"),
    )
    op.create_index(
        "ix_api_keys_tenant",
        "api_keys",
        ["tenant_id"],
        postgresql_where=sa.text("revoked_at IS NULL"),
    )

    op.create_table(
        "tenant_policies",
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        # routing
        sa.Column("default_model", sa.Text(), server_default=sa.text("'auto'"), nullable=False),
        sa.Column(
            "auto_threshold", sa.SmallInteger(), server_default=sa.text("40"), nullable=False
        ),
        sa.Column("fast_tier", sa.Text(), server_default=sa.text("'tier-fast'"), nullable=False),
        sa.Column(
            "frontier_tier", sa.Text(), server_default=sa.text("'tier-frontier'"), nullable=False
        ),
        sa.Column(
            "tier_chains",
            postgresql.JSONB(),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "allowed_models",
            postgresql.ARRAY(sa.Text()),
            server_default=_EMPTY_ARRAY,
            nullable=False,
        ),
        # timeouts
        sa.Column(
            "request_deadline_ms", sa.Integer(), server_default=sa.text("30000"), nullable=False
        ),
        # cache
        sa.Column("cache_enabled", sa.Boolean(), server_default=sa.text("TRUE"), nullable=False),
        sa.Column(
            "semantic_cache_enabled", sa.Boolean(), server_default=sa.text("TRUE"), nullable=False
        ),
        sa.Column("semantic_threshold", sa.REAL(), server_default=sa.text("0.94"), nullable=False),
        sa.Column(
            "semantic_bypass_tiers",
            postgresql.ARRAY(sa.Text()),
            server_default=_EMPTY_ARRAY,
            nullable=False,
        ),
        sa.Column("cache_ttl_s", sa.Integer(), server_default=sa.text("3600"), nullable=False),
        sa.Column("cache_epoch", sa.Integer(), server_default=sa.text("1"), nullable=False),
        # budgets (NULL = unlimited)
        sa.Column("daily_budget_micro_usd", sa.BigInteger(), nullable=True),
        sa.Column("monthly_budget_micro_usd", sa.BigInteger(), nullable=True),
        sa.Column("rpm_limit", sa.Integer(), nullable=True),
        sa.Column(
            "max_output_tokens_cap", sa.Integer(), server_default=sa.text("4096"), nullable=False
        ),
        sa.Column(
            "budget_fail_open", sa.Boolean(), server_default=sa.text("FALSE"), nullable=False
        ),
        # guardrails
        sa.Column("pii_mode", sa.Text(), server_default=sa.text("'redact'"), nullable=False),
        sa.Column("injection_action", sa.Text(), server_default=sa.text("'audit'"), nullable=False),
        sa.Column(
            "injection_block_threshold", sa.REAL(), server_default=sa.text("0.80"), nullable=False
        ),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=_NOW, nullable=False),
        sa.PrimaryKeyConstraint("tenant_id"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.CheckConstraint(
            "auto_threshold BETWEEN 0 AND 100", name="ck_tenant_policies_auto_threshold"
        ),
        sa.CheckConstraint(
            "semantic_threshold BETWEEN 0.5 AND 1.0", name="ck_tenant_policies_semantic_threshold"
        ),
        sa.CheckConstraint(
            "daily_budget_micro_usd IS NULL OR daily_budget_micro_usd >= 0",
            name="ck_tenant_policies_daily_budget",
        ),
        sa.CheckConstraint(
            "monthly_budget_micro_usd IS NULL OR monthly_budget_micro_usd >= 0",
            name="ck_tenant_policies_monthly_budget",
        ),
        sa.CheckConstraint(
            "pii_mode IN ('redact','block','off')", name="ck_tenant_policies_pii_mode"
        ),
        sa.CheckConstraint(
            "injection_action IN ('block','audit','off')",
            name="ck_tenant_policies_injection_action",
        ),
    )

    op.create_table(
        "model_catalog",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("model", sa.Text(), nullable=False),
        sa.Column("tier", sa.Text(), nullable=False),
        sa.Column("input_usd_per_mtok", sa.Numeric(14, 6), nullable=False),
        sa.Column("output_usd_per_mtok", sa.Numeric(14, 6), nullable=False),
        sa.Column("context_window", sa.Integer(), server_default=sa.text("8192"), nullable=False),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("TRUE"), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("provider", "model"),
    )
    op.create_index(
        "ix_model_catalog_tier", "model_catalog", ["tier"], postgresql_where=sa.text("enabled")
    )

    op.create_table(
        "usage_events",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("request_id", sa.Text(), nullable=False),
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("ts", sa.DateTime(timezone=True), nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("model", sa.Text(), nullable=False),
        sa.Column("routing_reason", sa.Text(), nullable=False),
        sa.Column("cache_status", sa.Text(), nullable=False),
        sa.Column("fallback_count", sa.SmallInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "guardrail_flags",
            postgresql.ARRAY(sa.Text()),
            server_default=_EMPTY_ARRAY,
            nullable=False,
        ),
        sa.Column("prompt_tokens", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("completion_tokens", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("cost_micro_usd", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("saved_micro_usd", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("ttft_ms", sa.Integer(), nullable=True),
        sa.Column("total_latency_ms", sa.Integer(), nullable=False),
        sa.Column("status_code", sa.SmallInteger(), nullable=False),
        sa.Column("stream", sa.Boolean(), server_default=sa.text("FALSE"), nullable=False),
        sa.Column("schema_version", sa.SmallInteger(), nullable=False),
        sa.Column("ingested_at", sa.DateTime(timezone=True), server_default=_NOW, nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"]),
        sa.CheckConstraint(
            "cache_status IN ('MISS','EXACT_HIT','SEMANTIC_HIT','BYPASS')",
            name="ck_usage_events_cache_status",
        ),
        sa.UniqueConstraint("request_id", name="uq_usage_events_request_id"),
    )
    op.create_index("ix_usage_events_tenant_ts", "usage_events", ["tenant_id", sa.text("ts DESC")])
    op.create_index("ix_usage_events_ts_brin", "usage_events", ["ts"], postgresql_using="brin")

    op.create_table(
        "usage_rollup_daily",
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("day", sa.Date(), nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("model", sa.Text(), nullable=False),
        sa.Column("cache_status", sa.Text(), nullable=False),
        sa.Column("requests", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("errors", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("prompt_tokens", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "completion_tokens", sa.BigInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("cost_micro_usd", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("saved_micro_usd", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.PrimaryKeyConstraint("tenant_id", "day", "provider", "model", "cache_status"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"]),
    )


def downgrade() -> None:
    op.drop_table("usage_rollup_daily")
    op.drop_index("ix_usage_events_ts_brin", table_name="usage_events")
    op.drop_index("ix_usage_events_tenant_ts", table_name="usage_events")
    op.drop_table("usage_events")
    op.drop_index("ix_model_catalog_tier", table_name="model_catalog")
    op.drop_table("model_catalog")
    op.drop_table("tenant_policies")
    op.drop_index("ix_api_keys_tenant", table_name="api_keys")
    op.drop_table("api_keys")
    op.drop_table("tenants")
