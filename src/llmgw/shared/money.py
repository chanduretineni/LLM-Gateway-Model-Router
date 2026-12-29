"""Money primitives and micro-USD accounting.

Never use float for money. Money is represented as either:
1. Decimal USD (for human display and external APIs)
2. Integer micro-USD (1 USD = 1,000,000 micro-USD) with ceil rounding
"""

from __future__ import annotations

from decimal import ROUND_CEILING, Decimal

MICRO_PER_USD = Decimal("1000000")


def usd_to_micro(usd: Decimal | str | int) -> int:
    """Convert USD amount to integer micro-USD with ceil rounding."""
    d = Decimal(str(usd)) if not isinstance(usd, Decimal) else usd
    micro = d * MICRO_PER_USD
    return int(micro.to_integral_value(rounding=ROUND_CEILING))


def micro_to_usd(micro: int) -> Decimal:
    """Convert integer micro-USD to Decimal USD."""
    return Decimal(micro) / MICRO_PER_USD


def cost_micro(
    in_tok: int,
    out_tok: int,
    in_rate_per_mtok: Decimal | str | int,
    out_rate_per_mtok: Decimal | str | int,
) -> int:
    """Calculate total token cost in integer micro-USD with ceil rounding.

    Rates are in USD per Million tokens (Mtok).
    Since 1 USD = 1,000,000 micro-USD and 1 Mtok = 1,000,000 tokens:
    Cost in micro-USD = ceil(in_tok * in_rate_per_mtok + out_tok * out_rate_per_mtok).
    """
    in_rate = (
        Decimal(str(in_rate_per_mtok))
        if not isinstance(in_rate_per_mtok, Decimal)
        else in_rate_per_mtok
    )
    out_rate = (
        Decimal(str(out_rate_per_mtok))
        if not isinstance(out_rate_per_mtok, Decimal)
        else out_rate_per_mtok
    )

    raw_micro = Decimal(in_tok) * in_rate + Decimal(out_tok) * out_rate
    return int(raw_micro.to_integral_value(rounding=ROUND_CEILING))


def cost_usd(
    in_tok: int,
    out_tok: int,
    in_rate_per_mtok: Decimal | str | int,
    out_rate_per_mtok: Decimal | str | int,
) -> Decimal:
    """Calculate total token cost in Decimal USD."""
    return micro_to_usd(cost_micro(in_tok, out_tok, in_rate_per_mtok, out_rate_per_mtok))
