"""Unit tests for PricingCatalog (no network, no database)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from llmgw.gateway.budget.pricing import ModelPrice, PricingCatalog, UnknownModelError


def _price(provider: str, model: str, in_rate: str, out_rate: str) -> ModelPrice:
    return ModelPrice(
        provider=provider,
        model=model,
        tier="tier-fast",
        input_usd_per_mtok=Decimal(in_rate),
        output_usd_per_mtok=Decimal(out_rate),
        context_window=8192,
        enabled=True,
    )


class _Loader:
    def __init__(self, prices: list[ModelPrice]) -> None:
        self.prices = prices
        self.calls = 0

    async def __call__(self) -> list[ModelPrice]:
        self.calls += 1
        return self.prices


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


PRICES = [
    _price("mock-a", "mock-fast", "0.10", "0.40"),
    _price("mock-a", "mock-frontier", "5.00", "15.00"),
    _price("x", "cheap", "0.15", "0.60"),
]


async def test_one_token_at_015_per_mtok_is_one_micro() -> None:
    catalog = PricingCatalog(_Loader(PRICES))
    assert await catalog.cost_micro("x", "cheap", 1, 0) == 1


async def test_zero_tokens_cost_zero() -> None:
    catalog = PricingCatalog(_Loader(PRICES))
    assert await catalog.cost_micro("x", "cheap", 0, 0) == 0


async def test_fractional_total_rounds_up_once_not_per_side() -> None:
    catalog = PricingCatalog(_Loader(PRICES))
    # 3*0.15 + 1*0.60 = 1.05 -> 2 (single ceil on the sum)
    assert await catalog.cost_micro("x", "cheap", 3, 1) == 2
    # 2*0.15 + 1*0.60 = 0.90 -> 1 (per-side ceil would give 2)
    assert await catalog.cost_micro("x", "cheap", 2, 1) == 1


async def test_large_token_counts_are_exact() -> None:
    catalog = PricingCatalog(_Loader(PRICES))
    # 10M in @0.15 + 5M out @0.60 = 1_500_000 + 3_000_000 micro (exactly $4.50)
    assert await catalog.cost_micro("x", "cheap", 10_000_000, 5_000_000) == 4_500_000
    # 3B tokens would lose precision as float; Decimal keeps it exact
    assert await catalog.cost_micro("mock-a", "mock-frontier", 3_000_000_001, 0) == 15_000_000_005


async def test_mock_prices() -> None:
    catalog = PricingCatalog(_Loader(PRICES))
    assert await catalog.cost_micro("mock-a", "mock-fast", 1000, 1000) == 500
    assert await catalog.cost_micro("mock-a", "mock-frontier", 1000, 1000) == 20_000


async def test_unknown_model_raises() -> None:
    catalog = PricingCatalog(_Loader(PRICES))
    with pytest.raises(UnknownModelError):
        await catalog.cost_micro("nope", "nope", 1, 1)


async def test_cache_ttl_is_15_seconds() -> None:
    loader = _Loader(PRICES)
    clock = _Clock()
    catalog = PricingCatalog(loader, clock=clock)

    await catalog.cost_micro("x", "cheap", 1, 1)
    clock.now += 14.9
    await catalog.cost_micro("x", "cheap", 1, 1)
    assert loader.calls == 1

    loader.prices = [_price("x", "cheap", "1.00", "1.00")]
    clock.now += 0.2  # 15.1 s since load -> expired
    assert await catalog.cost_micro("x", "cheap", 1, 0) == 1
    assert loader.calls == 2
    assert (await catalog.get("x", "cheap")).input_usd_per_mtok == Decimal("1.00")
