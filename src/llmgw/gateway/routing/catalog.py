"""In-memory ``model_catalog`` snapshot: 15 s TTL, stale-if-error (the router never hits the DB)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Iterable

from llmgw.gateway.budget.pricing import ModelPrice, PriceLoader
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

CATALOG_TTL_S = 15.0


class CatalogSnapshot:
    """Immutable view of the **enabled** catalog rows, indexed for routing."""

    def __init__(self, rows: Iterable[ModelPrice]) -> None:
        self._by_key: dict[tuple[str, str], ModelPrice] = {}
        self._by_model: dict[str, list[ModelPrice]] = {}
        for row in rows:
            if not row.enabled:
                continue
            self._by_key[(row.provider, row.model)] = row
            self._by_model.setdefault(row.model, []).append(row)

    def get(self, provider: str, model: str) -> ModelPrice | None:
        return self._by_key.get((provider, model))

    def hosts(self, model: str) -> list[ModelPrice]:
        """Every enabled row serving ``model`` (any provider)."""
        return list(self._by_model.get(model, ()))

    def rows(self) -> list[ModelPrice]:
        return list(self._by_key.values())


class CatalogStore:
    """Caches the catalog for ``ttl_s``; a failed reload serves the previous snapshot."""

    def __init__(
        self,
        loader: PriceLoader,
        ttl_s: float = CATALOG_TTL_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._loader = loader
        self._ttl_s = ttl_s
        self._clock = clock
        self._snapshot: CatalogSnapshot | None = None
        self._expires_at = float("-inf")
        self._lock = asyncio.Lock()

    async def snapshot(self) -> CatalogSnapshot:
        if self._snapshot is not None and self._clock() < self._expires_at:
            return self._snapshot
        async with self._lock:
            if self._snapshot is not None and self._clock() < self._expires_at:
                return self._snapshot
            try:
                self._snapshot = CatalogSnapshot(await self._loader())
            except Exception:
                if self._snapshot is None:
                    raise
                logger.warning("catalog_stale_served")
            self._expires_at = self._clock() + self._ttl_s
            return self._snapshot
