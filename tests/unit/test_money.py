"""Unit tests for money and token cost calculations."""

from __future__ import annotations

from decimal import Decimal

from llmgw.shared.money import cost_micro, cost_usd, micro_to_usd, usd_to_micro


def test_usd_to_micro_exact() -> None:
    """Test exact conversion from USD to micro-USD."""
    assert usd_to_micro(Decimal("1.00")) == 1_000_000
    assert usd_to_micro(Decimal("0.50")) == 500_000
    assert usd_to_micro(Decimal("0.000001")) == 1
    assert usd_to_micro(Decimal("0")) == 0
    assert usd_to_micro("1.25") == 1_250_000
    assert usd_to_micro(2) == 2_000_000


def test_usd_to_micro_ceil_rounding() -> None:
    """Test that sub-micro amounts round up (ceil)."""
    # 0.1 micro-USD -> rounds up to 1 micro-USD
    assert usd_to_micro(Decimal("0.0000001")) == 1
    # 1.0000001 USD -> rounds up to 1_000_001 micro-USD
    assert usd_to_micro(Decimal("1.0000001")) == 1_000_001


def test_micro_to_usd() -> None:
    """Test conversion from micro-USD to Decimal USD."""
    assert micro_to_usd(1_000_000) == Decimal("1.0")
    assert micro_to_usd(500_000) == Decimal("0.5")
    assert micro_to_usd(1) == Decimal("0.000001")
    assert micro_to_usd(0) == Decimal("0")


def test_cost_micro_zero_tokens() -> None:
    """Test cost calculation with zero tokens."""
    assert cost_micro(0, 0, Decimal("0.15"), Decimal("0.60")) == 0


def test_cost_micro_sub_micro_ceil() -> None:
    """Test that a single token at $0.15/Mtok rounds up to 1 micro-USD."""
    # 1 token at $0.15 / Mtok = 0.15 micro-USD -> ceil to 1 micro-USD
    cost = cost_micro(
        in_tok=1,
        out_tok=0,
        in_rate_per_mtok=Decimal("0.15"),
        out_rate_per_mtok=Decimal("0.60"),
    )
    assert cost == 1


def test_cost_micro_standard_calculation() -> None:
    """Test cost calculation for typical prompt and completion counts."""
    # 1,000 in tokens at $5.00/Mtok = 5,000 micro-USD ($0.005)
    # 500 out tokens at $15.00/Mtok = 7,500 micro-USD ($0.0075)
    # Total = 12,500 micro-USD ($0.0125)
    cost = cost_micro(
        in_tok=1000,
        out_tok=500,
        in_rate_per_mtok=Decimal("5.00"),
        out_rate_per_mtok=Decimal("15.00"),
    )
    assert cost == 12500

    usd = cost_usd(
        in_tok=1000,
        out_tok=500,
        in_rate_per_mtok=Decimal("5.00"),
        out_rate_per_mtok=Decimal("15.00"),
    )
    assert usd == Decimal("0.0125")


def test_cost_micro_large_counts() -> None:
    """Test calculation with large token counts."""
    # 1,000,000 in tokens at $2.50/Mtok = 2,500,000 micro-USD ($2.50)
    # 2,000,000 out tokens at $10.00/Mtok = 20,000,000 micro-USD ($20.00)
    cost = cost_micro(
        in_tok=1_000_000,
        out_tok=2_000_000,
        in_rate_per_mtok=Decimal("2.50"),
        out_rate_per_mtok=Decimal("10.00"),
    )
    assert cost == 22_500_000
    assert micro_to_usd(cost) == Decimal("22.5")
