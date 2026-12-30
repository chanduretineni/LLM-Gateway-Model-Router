"""Tiny in-process TTL cache with a size bound (no background tasks)."""

from __future__ import annotations

import time
from collections.abc import Callable, Hashable


class TTLCache[K: Hashable, V]:
    """Monotonic-clock TTL cache; oldest entries are evicted when ``max_size`` is reached."""

    def __init__(
        self,
        ttl_s: float,
        *,
        max_size: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ttl_s = ttl_s
        self._max_size = max_size
        self._clock = clock
        self._data: dict[K, tuple[float, V]] = {}

    def get(self, key: K) -> V | None:
        entry = self._data.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if self._clock() >= expires_at:
            self._data.pop(key, None)
            return None
        return value

    def set(self, key: K, value: V) -> None:
        if key not in self._data and len(self._data) >= self._max_size:
            self._evict()
        self._data[key] = (self._clock() + self._ttl_s, value)

    def pop(self, key: K) -> None:
        self._data.pop(key, None)

    def _evict(self) -> None:
        now = self._clock()
        for k in [k for k, (exp, _) in self._data.items() if now >= exp]:
            del self._data[k]
        if len(self._data) >= self._max_size:
            del self._data[next(iter(self._data))]
