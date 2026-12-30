"""Typed routing data: ``TenantPolicy`` (§3 ``tenant_policies`` row), ``Candidate``, ``RoutePlan``.

This module has no gateway imports so ``tenancy`` and the router can both depend on it.
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict, field_validator

if TYPE_CHECKING:
    from llmgw.gateway.routing.complexity import ComplexityResult

# Bump to invalidate every cache entry after a change to the cached-entry layout (§5).
CACHE_SCHEMA_VERSION = 1


class TenantPolicy(BaseModel):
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
class Candidate:
    """One fallback hop: a provider, the model id to ask it for, and its catalog pricing/limits.

    Rates are USD per 1M tokens (= micro-USD per token), exact ``Decimal`` (§3).
    """

    provider: str
    model: str
    in_rate: Decimal
    out_rate: Decimal
    context_window: int


@dataclass(frozen=True, slots=True)
class RoutePlan:
    """Routing decision: tier, ordered candidates (<= 3 hops), reason, cache-key policy hash.

    ``complexity`` is set only when the complexity scorer ran (``model="auto"``).
    """

    effective_tier: str
    chain: tuple[Candidate, ...]
    reason: str
    policy_hash: str
    complexity: ComplexityResult | None = None


def compute_policy_hash(tier: str, pii_mode: str, cache_epoch: int) -> str:
    """§5: first 16 hex of ``sha256("{tier}|{pii_mode}|{cache_epoch}|{CACHE_SCHEMA_VERSION}")``."""
    raw = f"{tier}|{pii_mode}|{cache_epoch}|{CACHE_SCHEMA_VERSION}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]
