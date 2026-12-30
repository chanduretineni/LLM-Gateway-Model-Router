"""Unit tests for the policy-driven ``Router`` and ``CatalogStore`` (no network, no database)."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.budget.pricing import ModelPrice
from llmgw.gateway.providers.anthropic import AnthropicAdapter
from llmgw.gateway.providers.base import ProviderAdapter
from llmgw.gateway.providers.gemini import GeminiAdapter
from llmgw.gateway.routing.catalog import CatalogStore
from llmgw.gateway.routing.policy import RoutePlan, compute_policy_hash
from llmgw.gateway.routing.router import Router
from llmgw.gateway.tenancy import TenantContext
from tests.unit.fake_providers import FakeAdapter
from tests.unit.helpers import FakeClock, make_policy

DEFAULT_TIERS = {
    "tier-fast": ["mock-a:mock-fast", "mock-b:mock-fast"],
    "tier-frontier": ["mock-a:mock-frontier", "mock-b:mock-frontier", "mock-c:mock-frontier"],
}
TOOLS = [{"type": "function", "function": {"name": "f", "parameters": {}}}]


class NoToolsAdapter(FakeAdapter):
    supports_tools = False


class FakeProviders:
    """Active providers only: ``name -> supports_tools`` (an absent name is inactive)."""

    def __init__(self, supports_tools: dict[str, bool]) -> None:
        self._adapters: dict[str, ProviderAdapter] = {
            name: (FakeAdapter(name, []) if tools else NoToolsAdapter(name, []))
            for name, tools in supports_tools.items()
        }

    def __contains__(self, name: object) -> bool:
        return name in self._adapters

    def get(self, name: str) -> ProviderAdapter:
        return self._adapters[name]


def price(
    provider: str, model: str, tier: str = "tier-fast", *, context: int = 8192, enabled: bool = True
) -> ModelPrice:
    return ModelPrice(provider, model, tier, Decimal("0.10"), Decimal("0.40"), context, enabled)


CATALOG = [
    price("mock-a", "mock-fast"),
    price("mock-b", "mock-fast"),
    price("mock-c", "mock-fast"),
    price("mock-d", "mock-fast"),
    price("mock-a", "mock-frontier", "tier-frontier"),
    price("mock-b", "mock-frontier", "tier-frontier"),
    price("mock-c", "mock-frontier", "tier-frontier"),
    price("anthropic", "claude-x", "tier-frontier"),
    price("gemini", "gemini-x", "tier-frontier"),
    price("mock-a", "tiny", context=1000),
    price("mock-b", "disabled-model", enabled=False),
]
MOCKS = dict.fromkeys(["mock-a", "mock-b", "mock-c", "mock-d"], True)


def make_router(providers: dict[str, bool] | None = None) -> Router:
    async def load() -> list[ModelPrice]:
        return CATALOG

    return Router(DEFAULT_TIERS, FakeProviders(providers or MOCKS), CatalogStore(load))


def tenant(**policy: Any) -> TenantContext:
    tenant_id = uuid.uuid4()
    return TenantContext(tenant_id, "acme", make_policy(tenant_id).model_copy(update=policy))


async def route(
    router: Router,
    model: str,
    *,
    ctx: TenantContext | None = None,
    est: int = 10,
    max_tokens: int = 100,
    **extra: Any,
) -> RoutePlan:
    request = ChatCompletionRequest(
        model=model, messages=[{"role": "user", "content": "hi"}], **extra
    )
    return await router.resolve(
        ctx or tenant(), request, est_prompt_tokens=est, max_tokens=max_tokens
    )


def hops(plan: RoutePlan) -> list[str]:
    return [f"{c.provider}:{c.model}" for c in plan.chain]


async def error_of(coro: Any) -> tuple[int, str]:
    with pytest.raises(GatewayHTTPError) as exc:
        await coro
    return exc.value.status, exc.value.code


@pytest.mark.parametrize(
    ("model", "tier", "reason", "expected"),
    [
        ("tier-fast", "tier-fast", "alias:tier-fast", ["mock-a:mock-fast", "mock-b:mock-fast"]),
        (
            "tier-frontier",
            "tier-frontier",
            "alias:tier-frontier",
            ["mock-a:mock-frontier", "mock-b:mock-frontier", "mock-c:mock-frontier"],
        ),
        # concrete id, several hosts: default-chain priority first, capped at 3 hops
        (
            "mock-fast",
            "tier-fast",
            "model:mock-fast",
            ["mock-a:mock-fast", "mock-b:mock-fast", "mock-c:mock-fast"],
        ),
        ("tiny", "tier-fast", "model:tiny", ["mock-a:tiny"]),  # concrete id, single host
        ("mock-b:mock-fast", "tier-fast", "pinned:mock-b:mock-fast", ["mock-b:mock-fast"]),
        # auto: "hi" scores 0 < 40 -> fast tier
        (
            "auto",
            "tier-fast",
            "auto:score=0<40->tier-fast",
            ["mock-a:mock-fast", "mock-b:mock-fast"],
        ),
    ],
)
async def test_resolution_rules(model: str, tier: str, reason: str, expected: list[str]) -> None:
    plan = await route(make_router(), model)
    assert (plan.effective_tier, plan.reason, hops(plan)) == (tier, reason, expected)


async def test_candidate_carries_catalog_pricing_and_context() -> None:
    first = (await route(make_router(), "tier-fast")).chain[0]
    assert (first.in_rate, first.out_rate, first.context_window) == (
        Decimal("0.10"),
        Decimal("0.40"),
        8192,
    )


async def test_auto_uses_scorer_and_tenant_tiers() -> None:
    plan = await route(make_router(), "auto", ctx=tenant(auto_threshold=0))
    assert (
        plan.reason == "auto:score=0>=0->tier-frontier" and plan.effective_tier == "tier-frontier"
    )
    assert plan.complexity is not None and plan.complexity.score == 0
    ctx = tenant(auto_threshold=0, frontier_tier="mock-fast")  # any resolvable tier/model works
    assert (await route(make_router(), "auto", ctx=ctx)).reason == "auto:score=0>=0->mock-fast"


async def test_model_id_is_provider_failover_only() -> None:
    router = make_router({"mock-a": True, "mock-b": True})  # mock-c inactive
    plan = await route(router, "mock-frontier")
    assert hops(plan) == ["mock-a:mock-frontier", "mock-b:mock-frontier"]


async def test_tenant_chain_override_and_custom_tier() -> None:
    ctx = tenant(
        tier_chains={
            "tier-fast": ["mock-c:mock-fast"],
            "tier-eu": ["mock-b:mock-frontier", "mock-a:mock-frontier"],
        }
    )
    router = make_router()
    assert hops(await route(router, "tier-fast", ctx=ctx)) == ["mock-c:mock-fast"]
    eu = await route(router, "tier-eu", ctx=ctx)
    assert (eu.effective_tier, eu.reason) == ("tier-eu", "alias:tier-eu")
    assert hops(eu) == ["mock-b:mock-frontier", "mock-a:mock-frontier"]
    # untouched tiers and other tenants keep the default chain
    assert hops(await route(router, "tier-frontier", ctx=ctx))[0] == "mock-a:mock-frontier"
    assert hops(await route(router, "tier-fast"))[0] == "mock-a:mock-fast"


async def test_chain_entries_not_in_catalog_or_malformed_are_dropped() -> None:
    ctx = tenant(tier_chains={"tier-fast": ["nope:mock-fast", "garbage", "mock-b:mock-fast"]})
    assert hops(await route(make_router(), "tier-fast", ctx=ctx)) == ["mock-b:mock-fast"]


@pytest.mark.parametrize("model", ["no-such-model", "nope:mock-fast", "disabled-model"])
async def test_unknown_model_is_404(model: str) -> None:
    assert await error_of(route(make_router(), model)) == (404, "model_not_found")


@pytest.mark.parametrize(
    ("allowed", "model", "ok"),
    [
        (["tier-fast"], "tier-fast", True),
        (["tier-fast"], "tier-frontier", False),
        (["tier-fast"], "mock-fast", False),
        (["tier-fast"], "auto", False),
        (["auto"], "auto", True),
        (["mock-fast"], "mock-fast", True),
        (["mock-fast"], "mock-a:mock-fast", True),  # pinned: allowed via its model part
        (["mock-a:mock-fast"], "mock-a:mock-fast", True),
        (["mock-fast"], "mock-a:mock-frontier", False),
        ([], "tier-frontier", True),  # empty = everything
    ],
)
async def test_allowlist(allowed: list[str], model: str, ok: bool) -> None:
    ctx = tenant(allowed_models=allowed)
    if ok:
        assert (await route(make_router(), model, ctx=ctx)).chain
    else:
        assert await error_of(route(make_router(), model, ctx=ctx)) == (404, "model_not_found")


async def test_inactive_provider_dropped_and_none_active_is_503() -> None:
    assert hops(await route(make_router({"mock-b": True}), "tier-fast")) == ["mock-b:mock-fast"]

    router = make_router({"mock-d": True})  # nothing in these routes is active
    for model in ("tier-fast", "tier-frontier", "mock-frontier", "mock-a:mock-fast"):
        assert await error_of(route(router, model)) == (503, "no_provider_available")


async def test_tools_filter_drops_adapters_without_tool_support() -> None:
    assert AnthropicAdapter.supports_tools is False and GeminiAdapter.supports_tools is False
    ctx = tenant(
        tier_chains={"tier-x": ["anthropic:claude-x", "gemini:gemini-x", "mock-c:mock-fast"]}
    )
    router = make_router({"mock-c": True, "anthropic": False, "gemini": False})
    assert hops(await route(router, "tier-x", ctx=ctx)) == [
        "anthropic:claude-x",
        "gemini:gemini-x",
        "mock-c:mock-fast",
    ]
    assert hops(await route(router, "tier-x", ctx=ctx, tools=TOOLS)) == ["mock-c:mock-fast"]
    # only tool-less hops left -> 503
    assert await error_of(route(router, "anthropic:claude-x", tools=TOOLS)) == (
        503,
        "no_provider_available",
    )


async def test_context_window_filter() -> None:
    ctx = tenant(tier_chains={"tier-x": ["mock-a:tiny", "mock-b:mock-fast"]})
    router = make_router()
    # 900 + 200 > 1000 drops the small-window hop; the 8192 one fits
    assert hops(await route(router, "tier-x", ctx=ctx, est=900, max_tokens=200)) == [
        "mock-b:mock-fast"
    ]
    # exactly equal fits
    assert len((await route(router, "tier-x", ctx=ctx, est=900, max_tokens=100)).chain) == 2
    # nothing fits -> 400
    assert await error_of(route(router, "tier-x", ctx=ctx, est=8000, max_tokens=500)) == (
        400,
        "context_length_exceeded",
    )


async def test_chain_is_truncated_to_three_hops_after_filtering() -> None:
    four = ["mock-a:mock-fast", "mock-b:mock-fast", "mock-c:mock-fast", "mock-d:mock-fast"]
    ctx = tenant(tier_chains={"tier-x": four})
    assert hops(await route(make_router(), "tier-x", ctx=ctx)) == four[:3]
    router = make_router({"mock-b": True, "mock-c": True, "mock-d": True})  # mock-a inactive
    assert hops(await route(router, "tier-x", ctx=ctx)) == four[1:]


async def test_policy_hash_stable_and_sensitive_to_pii_mode_and_cache_epoch() -> None:
    router = make_router()
    base = (await route(router, "tier-fast")).policy_hash
    assert base == (await route(router, "tier-fast")).policy_hash
    assert len(base) == 16 and int(base, 16) >= 0
    assert base == compute_policy_hash("tier-fast", "redact", 1)

    others = {
        (await route(router, "tier-fast", ctx=tenant(pii_mode="block"))).policy_hash,
        (await route(router, "tier-fast", ctx=tenant(cache_epoch=2))).policy_hash,
        (await route(router, "tier-frontier")).policy_hash,
    }
    assert base not in others and len(others) == 3


async def test_visible_models_aliases_catalog_and_allowlist() -> None:
    router = make_router({"mock-a": True, "mock-b": True})
    ids = [i for i, _ in await router.visible_models(tenant())]
    assert ids[:3] == ["auto", "tier-fast", "tier-frontier"]
    assert {"mock-fast", "mock-frontier", "tiny"} <= set(ids)
    assert "claude-x" not in ids and "disabled-model" not in ids  # inactive provider / disabled
    assert len(ids) == len(set(ids))

    only = await router.visible_models(tenant(allowed_models=["tier-fast", "mock-fast"]))
    assert [i for i, _ in only] == ["tier-fast", "mock-fast"]


class Loader:
    def __init__(self) -> None:
        self.calls = 0
        self.fail = False

    async def __call__(self) -> list[ModelPrice]:
        self.calls += 1
        if self.fail:
            raise RuntimeError("db down")
        return [price("mock-a", "mock-fast"), price("mock-b", "mock-fast", enabled=False)]


async def test_catalog_ttl_and_stale_if_error() -> None:
    clock = FakeClock()
    loader = Loader()
    store = CatalogStore(loader, ttl_s=15.0, clock=clock)

    first = await store.snapshot()
    assert [r.provider for r in first.hosts("mock-fast")] == ["mock-a"]  # disabled row excluded
    assert await store.snapshot() is first and loader.calls == 1  # cached within the TTL

    clock.advance(16)
    loader.fail = True
    assert await store.snapshot() is first and loader.calls == 2  # reload failed -> stale served
    assert await store.snapshot() is first and loader.calls == 2  # not retried until next TTL

    clock.advance(16)
    loader.fail = False
    assert await store.snapshot() is not first and loader.calls == 3


async def test_catalog_error_without_snapshot_propagates() -> None:
    loader = Loader()
    loader.fail = True
    with pytest.raises(RuntimeError):
        await CatalogStore(loader).snapshot()
