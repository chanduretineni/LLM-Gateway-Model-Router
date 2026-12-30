"""In-process pricing catalog with exact Decimal / integer micro-USD math."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llmgw.shared.db.models import ModelCatalog
from llmgw.shared.money import cost_micro

PRICING_TTL_S = 15.0


@dataclass(frozen=True, slots=True)
class ModelPrice:
    provider: str
    model: str
    tier: str
    input_usd_per_mtok: Decimal
    output_usd_per_mtok: Decimal
    context_window: int
    enabled: bool


class UnknownModelError(LookupError):
    """Raised when ``(provider, model)`` is not present in the pricing catalog."""


PriceLoader = Callable[[], Awaitable[Iterable[ModelPrice]]]


def db_price_loader(session_factory: async_sessionmaker[AsyncSession]) -> PriceLoader:
    """Build a loader that reads every ``model_catalog`` row."""

    async def _load() -> list[ModelPrice]:
        async with session_factory() as session:
            result = await session.scalars(select(ModelCatalog))
            return [
                ModelPrice(
                    provider=r.provider,
                    model=r.model,
                    tier=r.tier,
                    input_usd_per_mtok=r.input_usd_per_mtok,
                    output_usd_per_mtok=r.output_usd_per_mtok,
                    context_window=r.context_window,
                    enabled=r.enabled,
                )
                for r in result
            ]

    return _load


class PricingCatalog:
    """Price lookups cached in-process for ``ttl_s`` seconds (default 15 s)."""

    def __init__(
        self,
        loader: PriceLoader,
        ttl_s: float = PRICING_TTL_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._loader = loader
        self._ttl_s = ttl_s
        self._clock = clock
        self._prices: dict[tuple[str, str], ModelPrice] = {}
        self._expires_at = float("-inf")
        self._lock = asyncio.Lock()

    async def _snapshot(self) -> dict[tuple[str, str], ModelPrice]:
        if self._clock() < self._expires_at:
            return self._prices
        async with self._lock:
            if self._clock() >= self._expires_at:
                loaded = await self._loader()
                self._prices = {(p.provider, p.model): p for p in loaded}
                self._expires_at = self._clock() + self._ttl_s
            return self._prices

    async def prices(self) -> list[ModelPrice]:
        """Every catalog row (cached like lookups)."""
        return list((await self._snapshot()).values())

    async def get(self, provider: str, model: str) -> ModelPrice:
        price = (await self._snapshot()).get((provider, model))
        if price is None:
            raise UnknownModelError(f"no pricing for {provider}:{model}")
        return price

    async def cost_micro(
        self, provider: str, model: str, prompt_tokens: int, completion_tokens: int
    ) -> int:
        """Exact cost in integer micro-USD, ceil-rounded (see ``llmgw.shared.money``)."""
        price = await self.get(provider, model)
        return cost_micro(
            prompt_tokens,
            completion_tokens,
            price.input_usd_per_mtok,
            price.output_usd_per_mtok,
        )
