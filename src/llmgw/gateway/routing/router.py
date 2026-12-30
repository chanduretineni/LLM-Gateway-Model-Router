"""Policy-driven ``Router``: ``(tenant, request)`` -> ``RoutePlan`` (tier, <= 3 candidates, reason).

Resolution rules (``request.model``), tried in this order:

1. ``"auto"`` -> the complexity scorer: ``score >= policy.auto_threshold`` selects
   ``policy.frontier_tier``, otherwise ``policy.fast_tier``; that tier is then resolved by rule 2.
   (``policy.default_model`` plays no part.)
2. A tier name (``"tier-fast"``, ``"tier-frontier"`` or any custom tier) -> the tenant's
   ``tier_chains[tier]`` if set, else the global default chain from ``routing.default.yaml``.
   Chain entries are ``provider:model``; entries absent from (or disabled in) ``model_catalog``
   are dropped.
3. A catalog model id (e.g. ``"mock-fast"``) -> every enabled catalog row hosting that model,
   ordered by default-chain priority. Same model, provider failover only: the gateway never
   silently downgrades to a different model. Ids are matched before rule 4, so a model id that
   contains ``":"`` (e.g. ``llama3:8b``) is still a model id.
4. ``"<provider>:<model>"`` -> pins exactly that catalog row; no fallback.
5. Anything else -> ``404 model_not_found``.

Filters, applied strictly in this order after selection:

1. ``allowed_models`` (non-empty = allowlist) is checked against the *requested name* (``auto``,
   a tier, a model id, or ``provider:model`` / its model part); denial is ``404 model_not_found``
   (same as an unknown model, so the allowlist does not leak what exists). An allowed alias
   authorizes its whole chain.
2. Provider active (present in the ``ProviderRegistry``).
3. Capability: request has ``tools`` => adapter ``supports_tools``.
4. Context window: ``est_prompt + max_tokens <= context_window``; candidates that cannot fit are
   dropped, and if none fit => ``400 context_length_exceeded``.
5. Nothing left after steps 2-3 => ``503 no_provider_available``.
6. The chain is truncated to ``MAX_HOPS`` (3).

``RoutePlan.reason`` is ``alias:<tier>``, ``model:<id>``, ``pinned:<provider>:<model>`` or
``auto:score=<s><op><threshold>-><tier>`` (``op`` is ``>=`` or ``<``; ``RoutePlan.complexity``
carries the score and per-feature points). ``RoutePlan.policy_hash`` is §5's hash of
``(effective_tier, pii_mode, cache_epoch)``; for a model id / pinned route the effective tier is
the catalog tier of the first candidate.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.budget.pricing import ModelPrice
from llmgw.gateway.providers.base import ProviderAdapter
from llmgw.gateway.routing.catalog import CatalogSnapshot, CatalogStore
from llmgw.gateway.routing.complexity import ComplexityResult, ComplexityScorer
from llmgw.gateway.routing.policy import Candidate, RoutePlan, TenantPolicy, compute_policy_hash
from llmgw.gateway.tenancy import TenantContext
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

AUTO_ALIAS = "auto"
MAX_HOPS = 3
_UNRANKED = 1_000_000


class ProviderView(Protocol):
    """The slice of ``ProviderRegistry`` the router needs (active providers only)."""

    def __contains__(self, name: object) -> bool: ...

    def get(self, name: str) -> ProviderAdapter: ...


@dataclass(frozen=True, slots=True)
class _Selection:
    tier: str
    candidates: list[Candidate]
    reason: str
    complexity: ComplexityResult | None = None


def _candidate(row: ModelPrice) -> Candidate:
    return Candidate(
        row.provider, row.model, row.input_usd_per_mtok, row.output_usd_per_mtok, row.context_window
    )


def _model_not_found(model: str) -> GatewayHTTPError:
    return GatewayHTTPError(
        404,
        "model_not_found",
        f"The model '{model}' does not exist or you do not have access to it.",
        param="model",
    )


class Router:
    def __init__(
        self,
        tiers: Mapping[str, Sequence[str]],
        providers: ProviderView,
        catalog: CatalogStore,
        scorer: ComplexityScorer | None = None,
    ) -> None:
        self._tiers = {tier: list(hops) for tier, hops in tiers.items()}
        self._providers = providers
        self._catalog = catalog
        self.scorer = scorer or ComplexityScorer()
        # Default-chain position of each (provider, model): orders providers for a model id.
        self._priority: dict[tuple[str, str], int] = {}
        for hops in self._tiers.values():
            for index, entry in enumerate(hops):
                parsed = _parse_hop(entry)
                if parsed is not None:
                    self._priority[parsed] = min(index, self._priority.get(parsed, index))

    async def resolve(
        self,
        tenant: TenantContext,
        request: ChatCompletionRequest,
        *,
        est_prompt_tokens: int,
        max_tokens: int,
    ) -> RoutePlan:
        policy = tenant.policy
        model = request.model
        self._check_allowed(model, policy)
        selection = self._select(request, policy, await self._catalog.snapshot())

        chain = [c for c in selection.candidates if c.provider in self._providers]
        if request.tools:
            chain = [c for c in chain if self._providers.get(c.provider).supports_tools]
        if not chain:  # context filtering can only empty a non-empty chain, so check first
            raise GatewayHTTPError(
                503,
                "no_provider_available",
                f"No active provider can serve '{model}'"
                + (" with tools." if request.tools else "."),
                error_type="server_error",
            )
        fitting = [c for c in chain if est_prompt_tokens + max_tokens <= c.context_window]
        if not fitting:
            raise GatewayHTTPError(
                400,
                "context_length_exceeded",
                f"The prompt (~{est_prompt_tokens} tokens) plus max_tokens ({max_tokens}) exceeds "
                "the context window of every candidate model.",
                param="messages",
            )
        return RoutePlan(
            effective_tier=selection.tier,
            chain=tuple(fitting[:MAX_HOPS]),
            reason=selection.reason,
            policy_hash=compute_policy_hash(selection.tier, policy.pii_mode, policy.cache_epoch),
            complexity=selection.complexity,
        )

    async def visible_models(self, tenant: TenantContext) -> list[tuple[str, str]]:
        """``(id, owned_by)`` for ``GET /v1/models``: aliases then routable catalog models."""
        policy = tenant.policy
        entries = [(alias, "gateway") for alias in (AUTO_ALIAS, *self._chains_for(policy))]
        seen: set[str] = set()
        for row in (await self._catalog.snapshot()).rows():
            if row.provider in self._providers and row.model not in seen:
                seen.add(row.model)
                entries.append((row.model, row.provider))
        allowed = policy.allowed_models
        return [e for e in entries if not allowed or e[0] in allowed]

    # ------------------------------------------------------------------ internals

    @staticmethod
    def _check_allowed(model: str, policy: TenantPolicy) -> None:
        allowed = policy.allowed_models
        if allowed and model not in allowed and model.partition(":")[2] not in allowed:
            raise _model_not_found(model)

    def _chains_for(self, policy: TenantPolicy) -> dict[str, list[str]]:
        overrides: Mapping[str, Any] = policy.tier_chains
        return {**self._tiers, **{tier: list(hops) for tier, hops in overrides.items()}}

    def _select(
        self, request: ChatCompletionRequest, policy: TenantPolicy, snap: CatalogSnapshot
    ) -> _Selection:
        if request.model == AUTO_ALIAS:
            result = self.scorer.score(request)
            frontier = result.score >= policy.auto_threshold
            tier = policy.frontier_tier if frontier else policy.fast_tier
            inner = self._select_named(tier, policy, snap)
            op = ">=" if frontier else "<"
            reason = f"auto:score={result.score}{op}{policy.auto_threshold}->{tier}"
            return _Selection(inner.tier, inner.candidates, reason, result)
        return self._select_named(request.model, policy, snap)

    def _select_named(self, model: str, policy: TenantPolicy, snap: CatalogSnapshot) -> _Selection:
        chains = self._chains_for(policy)
        if model in chains:
            rows = [snap.get(*hop) for hop in map(_parse_hop, chains[model]) if hop is not None]
            candidates = list(dict.fromkeys(_candidate(r) for r in rows if r is not None))
            return _Selection(model, candidates, f"alias:{model}")

        hosts = snap.hosts(model)
        if hosts:
            hosts.sort(
                key=lambda r: (self._priority.get((r.provider, r.model), _UNRANKED), r.provider)
            )
            return _Selection(hosts[0].tier, [_candidate(r) for r in hosts], f"model:{model}")

        provider, sep, upstream_model = model.partition(":")
        pinned = snap.get(provider, upstream_model) if sep else None
        if pinned is not None:
            return _Selection(pinned.tier, [_candidate(pinned)], f"pinned:{model}")
        raise _model_not_found(model)


def _parse_hop(entry: Any) -> tuple[str, str] | None:
    """``"provider:model"`` -> ``(provider, model)``; malformed (admin-supplied) entries -> None."""
    provider, sep, model = entry.partition(":") if isinstance(entry, str) else ("", "", "")
    if not (sep and provider and model):
        logger.warning("route_chain_entry_invalid", entry=repr(entry))
        return None
    return provider, model
