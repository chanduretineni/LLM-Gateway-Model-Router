"""Prometheus registry for the gateway (breaker metrics: P1-T09; the rest: P3-T04)."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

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
ROUTE_COMPLEXITY_SCORE = Histogram(
    "gateway_route_complexity_score",
    "Complexity score (0-100) of requests routed with model=auto (real chat path only).",
    buckets=tuple(range(10, 101, 10)),
    registry=REGISTRY,
)
CACHE_REQUESTS = Counter(
    "gateway_cache_requests_total",
    "Cache outcome per request (exact_hit | semantic_hit | miss | bypass).",
    ["result"],
    registry=REGISTRY,
)
CACHE_LOOKUP_SECONDS = Histogram(
    "gateway_cache_lookup_seconds",
    "Cache lookup latency by tier.",
    ["tier"],
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25),
    registry=REGISTRY,
)
CACHE_ERRORS = Counter(
    "gateway_cache_errors_total",
    "Cache backend errors/timeouts (the request degraded to a miss).",
    ["tier"],
    registry=REGISTRY,
)
