"""``X-Gateway-*`` response headers (§7.4)."""

from __future__ import annotations

from llmgw.shared.money import micro_to_usd


def format_cost_usd(cost_micro_usd: int) -> str:
    """Exact 6-decimal USD string from integer micro-USD (never via float)."""
    return f"{micro_to_usd(cost_micro_usd):.6f}"


def build_gateway_headers(
    *,
    provider: str,
    model: str,
    cache: str,
    fallback_count: int,
    cost_micro_usd: int,
    ttft_ms: int,
    cost_kind: str | None = None,
) -> dict[str, str]:
    headers = {
        "X-Gateway-Provider": provider,
        "X-Gateway-Model": model,
        "X-Gateway-Cache": cache,
        "X-Gateway-Fallback-Count": str(fallback_count),
        "X-Gateway-Cost-Usd": format_cost_usd(cost_micro_usd),
        "X-Gateway-TTFT-Ms": str(ttft_ms),
    }
    if cost_kind is not None:
        headers["X-Gateway-Cost-Kind"] = cost_kind
    return headers
