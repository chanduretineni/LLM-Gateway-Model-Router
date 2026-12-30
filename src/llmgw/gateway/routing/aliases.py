"""Static alias / model -> fallback chain resolver (P2-T01 swaps it in behind this interface)."""

from __future__ import annotations

from collections.abc import Container, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.tenancy import TenantContext

AUTO_ALIAS = "auto"


@dataclass(frozen=True, slots=True)
class Hop:
    """One fallback candidate: a provider and the model id to ask it for."""

    provider: str
    model: str


@dataclass(frozen=True, slots=True)
class RoutePlan:
    requested_model: str
    chain: tuple[Hop, ...]
    reason: str


def parse_hop(entry: str) -> Hop:
    provider, sep, model = entry.partition(":")
    if not sep or not provider or not model:
        raise ValueError(f"invalid chain hop {entry!r}; expected 'provider:model'")
    return Hop(provider, model)


class ChainResolver:
    """``tier -> [provider:model, ...]`` from ``routing.default.yaml`` (+ tenant overrides).

    A tier alias resolves to its chain; ``auto`` resolves to the tenant's fast tier until the
    complexity router lands (P2-T01); a concrete model id resolves to every hop serving it.
    Hops whose provider is not active are dropped.
    """

    def __init__(self, tiers: Mapping[str, list[str]], active_providers: Container[str]) -> None:
        self._tiers = {tier: [parse_hop(h) for h in hops] for tier, hops in tiers.items()}
        self._active = active_providers

    def aliases(self) -> list[str]:
        return [AUTO_ALIAS, *self._tiers]

    def resolve(self, tenant: TenantContext, request: ChatCompletionRequest) -> RoutePlan:
        tiers = self._tiers_for(tenant)
        model = request.model
        if model == AUTO_ALIAS:
            tier = tenant.policy.fast_tier
            chain, reason = tiers.get(tier, []), f"auto->{tier}"
        elif model in tiers:
            chain, reason = tiers[model], f"alias:{model}"
        else:
            chain = _dedupe(h for hops in tiers.values() for h in hops if h.model == model)
            reason = f"model:{model}"
        if not chain:
            raise GatewayHTTPError(
                400, "model_not_found", f"The model '{model}' does not exist.", param="model"
            )
        active = tuple(h for h in chain if h.provider in self._active)
        return RoutePlan(requested_model=model, chain=active, reason=reason)

    def _tiers_for(self, tenant: TenantContext) -> dict[str, list[Hop]]:
        overrides: Mapping[str, Any] = tenant.policy.tier_chains
        if not overrides:
            return self._tiers
        merged = dict(self._tiers)
        for tier, hops in overrides.items():
            merged[tier] = [parse_hop(h) for h in hops]
        return merged


def _dedupe(hops: Iterable[Hop]) -> list[Hop]:
    return list(dict.fromkeys(hops))
