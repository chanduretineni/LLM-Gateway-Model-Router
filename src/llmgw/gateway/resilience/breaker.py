"""Distributed circuit breaker (§4.4/§4.5, ADR-3).

``RedisBreaker`` keeps the CLOSED/OPEN/HALF_OPEN state machine in Redis (two atomic Lua scripts,
timed with Redis ``TIME``) so every gateway replica shares one view of a provider's health.
``LocalBreaker`` is the same state machine in-process; it takes over for a short while when Redis
fails, so a Redis outage degrades to per-replica breaking instead of failing requests.
"""

from __future__ import annotations

import secrets
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field, fields
from importlib import resources
from typing import Any, Protocol

from redis.asyncio import Redis
from redis.exceptions import RedisError

from llmgw.gateway.metrics import BREAKER_REDIS_ERRORS, BREAKER_STATE, BREAKER_TRANSITIONS
from llmgw.gateway.resilience.failover import Acquisition, Decision
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

CLOSED = "CLOSED"
OPEN = "OPEN"
HALF_OPEN = "HALF_OPEN"
STATE_VALUE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}

# Redis failures that must never fail a request: fall back to the in-process breaker.
_REDIS_ERRORS = (RedisError, OSError, TimeoutError)


@dataclass(frozen=True, slots=True)
class BreakerConfig:
    """Per-provider thresholds; defaults are the §4.5 values."""

    window_ms: int = 30_000
    min_calls: int = 10
    failure_rate: float = 0.5
    failure_count: int = 5
    cooldown_ms: int = 15_000
    probe_lease_ms: int = 10_000

    @classmethod
    def from_mapping(cls, *layers: Mapping[str, Any]) -> BreakerConfig:
        """Later layers override earlier ones; unknown keys are a configuration error."""
        merged: dict[str, Any] = {}
        for layer in layers:
            merged.update(layer)
        known = {f.name for f in fields(cls)}
        unknown = set(merged) - known
        if unknown:
            raise ValueError(f"unknown breaker setting(s): {sorted(unknown)}")
        defaults = cls()
        return cls(**{k: type(getattr(defaults, k))(v) for k, v in merged.items()})


class SpecLookup(Protocol):
    """The slice of ``ProviderRegistry`` the breaker registry needs."""

    def names(self) -> list[str]: ...

    def spec(self, name: str) -> Any: ...


class BreakerRegistry:
    """Breaker settings per provider (``providers.yaml`` ``breaker:`` over global overrides)."""

    def __init__(
        self,
        configs: Mapping[str, BreakerConfig] | None = None,
        default: BreakerConfig | None = None,
    ) -> None:
        self._configs = dict(configs or {})
        self._default = default or BreakerConfig()

    @classmethod
    def from_providers(
        cls, providers: SpecLookup, overrides: Mapping[str, Any] | None = None
    ) -> BreakerRegistry:
        """``overrides`` apply to every provider (tests shorten windows); YAML wins per provider."""
        base = overrides or {}
        configs = {
            name: BreakerConfig.from_mapping(base, providers.spec(name).raw.get("breaker") or {})
            for name in providers.names()
        }
        return cls(configs, BreakerConfig.from_mapping(base))

    def config(self, provider: str) -> BreakerConfig:
        return self._configs.get(provider, self._default)

    def providers(self) -> list[str]:
        return list(self._configs)


@dataclass(frozen=True, slots=True)
class BreakerSnapshot:
    provider: str
    state: str
    opened_at_ms: int | None
    probe_until_ms: int | None
    window_calls: int
    window_failures: int
    source: str  # "redis" | "local"
    config: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def state_key(provider: str) -> str:
    return f"cb:{{p:{provider}}}:state"


def window_key(provider: str) -> str:
    return f"cb:{{p:{provider}}}:win"


def failures_key(provider: str) -> str:
    return f"cb:{{p:{provider}}}:winf"


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _load_lua(name: str) -> str:
    return (resources.files("llmgw.gateway.resilience") / "lua" / name).read_text("utf-8")


class _Observer:
    """Counts state transitions this replica observes and mirrors the state gauge."""

    def __init__(self) -> None:
        self._last: dict[str, str] = {}

    def observe(self, provider: str, state: str) -> None:
        previous = self._last.get(provider, CLOSED)
        if previous != state:
            BREAKER_TRANSITIONS.labels(provider, previous, state).inc()
            self._last[provider] = state
            logger.info(
                "breaker_transition", provider=provider, from_state=previous, to_state=state
            )
        BREAKER_STATE.labels(provider).set(STATE_VALUE.get(state, 0))


def _monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


@dataclass(slots=True)
class _LocalState:
    state: str = CLOSED
    opened_at_ms: int = 0
    probe_until_ms: int = 0
    window: deque[tuple[int, bool]] = field(default_factory=deque)  # (ts_ms, ok)


class LocalBreaker:
    """In-process twin of the two Lua scripts (same transitions, same thresholds)."""

    def __init__(
        self,
        registry: BreakerRegistry,
        *,
        clock_ms: Callable[[], int] = _monotonic_ms,
        observer: _Observer | None = None,
    ) -> None:
        self._registry = registry
        self._clock_ms = clock_ms
        self._observer = observer or _Observer()
        self._states: dict[str, _LocalState] = {}

    def _state(self, provider: str) -> _LocalState:
        return self._states.setdefault(provider, _LocalState())

    async def acquire(self, provider: str) -> Acquisition:
        cfg, st, now = self._registry.config(provider), self._state(provider), self._clock_ms()
        if st.state == CLOSED:
            return Acquisition(Decision.ALLOW)
        if st.state == OPEN:
            elapsed = now - st.opened_at_ms
            if elapsed < cfg.cooldown_ms:
                return Acquisition(Decision.DENY, cfg.cooldown_ms - elapsed)
            st.state, st.probe_until_ms = HALF_OPEN, now + cfg.probe_lease_ms
            self._observer.observe(provider, HALF_OPEN)
            return Acquisition(Decision.PROBE)
        if now >= st.probe_until_ms:  # HALF_OPEN with a stale lease
            st.probe_until_ms = now + cfg.probe_lease_ms
            return Acquisition(Decision.PROBE)
        return Acquisition(Decision.DENY, st.probe_until_ms - now)

    async def record(self, provider: str, ok: bool, was_probe: bool) -> None:
        cfg, st, now = self._registry.config(provider), self._state(provider), self._clock_ms()
        if was_probe:
            if ok:
                st.state, st.opened_at_ms, st.probe_until_ms = CLOSED, 0, 0
                st.window.clear()
            else:
                st.state, st.opened_at_ms, st.probe_until_ms = OPEN, now, 0
            self._observer.observe(provider, st.state)
            return
        if st.state != CLOSED:
            return  # stray late result while open: ignore
        st.window.append((now, ok))
        while st.window and st.window[0][0] <= now - cfg.window_ms:
            st.window.popleft()
        total = len(st.window)
        fails = sum(1 for _, was_ok in st.window if not was_ok)
        if fails >= cfg.failure_count or (
            total >= cfg.min_calls and fails / total >= cfg.failure_rate
        ):
            st.state, st.opened_at_ms = OPEN, now
        self._observer.observe(provider, st.state)

    async def peek(self, provider: str) -> str:
        """State name without side effects (no lazy transition, metric or state creation)."""
        st = self._states.get(provider)
        return st.state if st is not None else CLOSED

    def snapshot(self, provider: str) -> BreakerSnapshot:
        cfg, st = self._registry.config(provider), self._state(provider)
        return BreakerSnapshot(
            provider=provider,
            state=st.state,
            opened_at_ms=st.opened_at_ms or None,
            probe_until_ms=st.probe_until_ms or None,
            window_calls=len(st.window),
            window_failures=sum(1 for _, ok in st.window if not ok),
            source="local",
            config=asdict(cfg),
        )


class RedisBreaker:
    """``BreakerPort`` on Redis; degrades to ``LocalBreaker`` while Redis is failing."""

    def __init__(
        self,
        redis: Redis,
        registry: BreakerRegistry,
        *,
        fallback: LocalBreaker | None = None,
        retry_redis_after_s: float = 1.0,
    ) -> None:
        self._redis = redis
        self._registry = registry
        self._observer = _Observer()
        self._fallback = fallback or LocalBreaker(registry, observer=self._observer)
        self._acquire = redis.register_script(_load_lua("breaker_acquire.lua"))
        self._record = redis.register_script(_load_lua("breaker_record.lua"))
        self._retry_after_s = retry_redis_after_s
        self._redis_down_until = 0.0

    def _redis_usable(self) -> bool:
        return time.monotonic() >= self._redis_down_until

    def _degrade(self, op: str, provider: str, exc: BaseException) -> None:
        BREAKER_REDIS_ERRORS.labels(op).inc()
        self._redis_down_until = time.monotonic() + self._retry_after_s
        logger.warning("breaker_redis_error", op=op, provider=provider, error=type(exc).__name__)

    async def acquire(self, provider: str) -> Acquisition:
        if not self._redis_usable():
            return await self._fallback.acquire(provider)
        cfg = self._registry.config(provider)
        try:
            raw = await self._acquire(
                keys=[state_key(provider)], args=[cfg.cooldown_ms, cfg.probe_lease_ms]
            )
        except _REDIS_ERRORS as exc:
            self._degrade("acquire", provider, exc)
            return await self._fallback.acquire(provider)
        decision, state, retry_in_ms = Decision(_text(raw[0])), _text(raw[1]), int(raw[2])
        self._observer.observe(provider, state)
        return Acquisition(decision, retry_in_ms)

    async def record(self, provider: str, ok: bool, was_probe: bool) -> None:
        if not self._redis_usable():
            await self._fallback.record(provider, ok, was_probe)
            return
        cfg = self._registry.config(provider)
        try:
            state = await self._record(
                keys=[state_key(provider), window_key(provider), failures_key(provider)],
                args=[
                    int(ok),
                    int(was_probe),
                    cfg.window_ms,
                    cfg.min_calls,
                    cfg.failure_rate,
                    cfg.failure_count,
                    secrets.token_hex(4),
                ],
            )
        except _REDIS_ERRORS as exc:
            self._degrade("record", provider, exc)
            await self._fallback.record(provider, ok, was_probe)
            return
        self._observer.observe(provider, _text(state))

    async def peek(self, provider: str) -> str:
        """Read-only ``HGET`` of the shared state (no Lua, no writes, no metrics)."""
        if not self._redis_usable():
            return await self._fallback.peek(provider)
        try:
            raw = await self._redis.hget(state_key(provider), "state")
        except _REDIS_ERRORS as exc:
            self._degrade("peek", provider, exc)
            return await self._fallback.peek(provider)
        return _text(raw) if raw is not None else CLOSED

    async def snapshot(self) -> list[BreakerSnapshot]:
        """Per-provider state for ``GET /admin/v1/breakers`` (local view if Redis is failing)."""
        out: list[BreakerSnapshot] = []
        for provider in self._registry.providers():
            if not self._redis_usable():
                out.append(self._fallback.snapshot(provider))
                continue
            try:
                out.append(await self._snapshot_one(provider))
            except _REDIS_ERRORS as exc:
                self._degrade("snapshot", provider, exc)
                out.append(self._fallback.snapshot(provider))
        return out

    async def _snapshot_one(self, provider: str) -> BreakerSnapshot:
        cfg = self._registry.config(provider)
        seconds, micros = await self._redis.time()
        now = int(seconds) * 1000 + int(micros) // 1000
        async with self._redis.pipeline(transaction=False) as pipe:
            pipe.hgetall(state_key(provider))
            pipe.zcount(window_key(provider), now - cfg.window_ms + 1, "+inf")
            pipe.zcount(failures_key(provider), now - cfg.window_ms + 1, "+inf")
            fields_, calls, failures = await pipe.execute()
        data = {_text(k): _text(v) for k, v in fields_.items()}
        state = data.get("state", CLOSED)
        self._observer.observe(provider, state)
        return BreakerSnapshot(
            provider=provider,
            state=state,
            opened_at_ms=int(data["opened_at_ms"]) if "opened_at_ms" in data else None,
            probe_until_ms=int(data["probe_until_ms"]) if "probe_until_ms" in data else None,
            window_calls=int(calls),
            window_failures=int(failures),
            source="redis",
            config=asdict(cfg),
        )
