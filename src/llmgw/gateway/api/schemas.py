"""DTOs for the admin API; policy ranges mirror the §3 CHECK constraints."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

# Nullable policy columns (§3): everything else rejects an explicit null.
_NULLABLE_POLICY_FIELDS = frozenset(
    {"daily_budget_micro_usd", "monthly_budget_micro_usd", "rpm_limit"}
)


class ErrorDetail(BaseModel):
    message: str
    type: str
    code: str
    param: str | None = None


class ErrorResponse(BaseModel):
    """OpenAI-shaped error envelope (§7.6)."""

    error: ErrorDetail


class TenantCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{1,62}$")
    name: str = Field(min_length=1, max_length=200)


class TenantOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    slug: str
    name: str
    status: str
    created_at: datetime


class ApiKeyCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    label: str = Field(default="", max_length=200)


class ApiKeyCreated(BaseModel):
    """Returned once; ``api_key`` is the only time the plaintext key is ever exposed."""

    id: uuid.UUID
    tenant_id: uuid.UUID
    key_id: str
    label: str
    created_at: datetime
    api_key: str


class PolicyUpdate(BaseModel):
    """Partial policy update: only fields present in the body are changed (null allowed only
    for the nullable budget/rpm columns)."""

    model_config = ConfigDict(extra="forbid")

    default_model: str | None = Field(default=None, min_length=1)
    auto_threshold: int | None = Field(default=None, ge=0, le=100)
    fast_tier: str | None = Field(default=None, min_length=1)
    frontier_tier: str | None = Field(default=None, min_length=1)
    tier_chains: dict[str, list[str]] | None = None
    allowed_models: list[str] | None = None
    request_deadline_ms: int | None = Field(default=None, gt=0)
    cache_enabled: bool | None = None
    semantic_cache_enabled: bool | None = None
    semantic_threshold: float | None = Field(default=None, ge=0.5, le=1.0)
    semantic_bypass_tiers: list[str] | None = None
    cache_ttl_s: int | None = Field(default=None, gt=0)
    cache_epoch: int | None = Field(default=None, ge=1)
    daily_budget_micro_usd: int | None = Field(default=None, ge=0)
    monthly_budget_micro_usd: int | None = Field(default=None, ge=0)
    rpm_limit: int | None = Field(default=None, gt=0)
    max_output_tokens_cap: int | None = Field(default=None, gt=0)
    budget_fail_open: bool | None = None
    pii_mode: Literal["redact", "block", "off"] | None = None
    injection_action: Literal["block", "audit", "off"] | None = None
    injection_block_threshold: float | None = Field(default=None, ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _reject_null_for_non_nullable(self) -> PolicyUpdate:
        for name in self.model_fields_set - _NULLABLE_POLICY_FIELDS:
            if getattr(self, name) is None:
                raise ValueError(f"{name} cannot be null")
        return self

    def changes(self) -> dict[str, Any]:
        """Column -> value for the fields the caller explicitly provided."""
        return {name: getattr(self, name) for name in self.model_fields_set}
