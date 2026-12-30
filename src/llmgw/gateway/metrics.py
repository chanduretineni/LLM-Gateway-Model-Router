"""Prometheus registry for the gateway (breaker metrics: P1-T09; the rest: P3-T04)."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge

REGISTRY = CollectorRegistry()

# 0 = CLOSED, 1 = HALF_OPEN, 2 = OPEN (see ``resilience.breaker.STATE_VALUE``).
BREAKER_STATE = Gauge(
    "gateway_breaker_state",
    "Circuit breaker state as last observed by this replica (0=CLOSED, 1=HALF_OPEN, 2=OPEN).",
    ["provider"],
    registry=REGISTRY,
)
BREAKER_TRANSITIONS = Counter(
    "gateway_breaker_transitions_total",
    "Circuit breaker state transitions observed by this replica.",
    ["provider", "from_state", "to_state"],
    registry=REGISTRY,
)
BREAKER_REDIS_ERRORS = Counter(
    "gateway_breaker_redis_errors_total",
    "Redis failures inside breaker calls (the in-process LocalBreaker took over).",
    ["op"],
    registry=REGISTRY,
)
