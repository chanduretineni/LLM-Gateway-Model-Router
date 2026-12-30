"""Cache safety rules: when a request may read from / write to the cache.

A bypass skips both the read and the write. On the wire a bypass still reports
``X-Gateway-Cache: MISS`` (§7.4); the reason is for metrics and the usage event.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from enum import StrEnum

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.routing.policy import RoutePlan, TenantPolicy

# OpenAI's default temperature is 1.0 (non-deterministic): callers opt in with <= this value.
MAX_CACHEABLE_TEMPERATURE = 0.2

# Guardrail flag set by the prompt-injection screener in ``audit`` mode (P2-T06).
INJECTION_FLAG = "injection"


class BypassReason(StrEnum):
    TEMPERATURE = "temperature"
    TOOLS = "tools"
    CLIENT_NO_CACHE = "client_no_cache"
    TENANT_DISABLED = "tenant_disabled"
    GUARDRAIL_FLAGGED = "guardrail_flagged"
    SENSITIVE_TIER = "sensitive_tier"  # semantic tier only (P2-T04)
    MULTI_CHOICE = "n"


@dataclass(frozen=True, slots=True)
class CacheDecision:
    read: bool
    write: bool
    bypass_reason: BypassReason | None = None


def _client_opted_out(headers: Mapping[str, str]) -> bool:
    directives = {d.strip().lower() for d in headers.get("cache-control", "").split(",")}
    return bool(directives & {"no-cache", "no-store"})


def decide(
    request: ChatCompletionRequest,
    headers: Mapping[str, str],
    policy: TenantPolicy,
    plan: RoutePlan,
    guardrail_flags: Collection[str] = (),
    *,
    semantic: bool = False,
) -> CacheDecision:
    """Cache safety decision; the first matching rule wins (order = reason precedence)."""
    reason: BypassReason | None = None
    if not policy.cache_enabled or (semantic and not policy.semantic_cache_enabled):
        reason = BypassReason.TENANT_DISABLED
    elif _client_opted_out(headers):
        reason = BypassReason.CLIENT_NO_CACHE
    elif semantic and plan.effective_tier in policy.semantic_bypass_tiers:
        reason = BypassReason.SENSITIVE_TIER
    elif request.temperature is None or request.temperature > MAX_CACHEABLE_TEMPERATURE:
        reason = BypassReason.TEMPERATURE
    elif request.tools:
        reason = BypassReason.TOOLS
    elif request.n not in (None, 1):
        reason = BypassReason.MULTI_CHOICE
    elif INJECTION_FLAG in guardrail_flags:
        reason = BypassReason.GUARDRAIL_FLAGGED
    if reason is not None:
        return CacheDecision(read=False, write=False, bypass_reason=reason)
    return CacheDecision(read=True, write=True)
