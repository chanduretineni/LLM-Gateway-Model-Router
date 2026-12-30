"""Exact-cache bypass truth table (P2-T03)."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.cache.safety import INJECTION_FLAG, BypassReason, decide
from llmgw.gateway.routing.policy import RoutePlan
from tests.unit.helpers import make_policy

PLAN = RoutePlan("tier-fast", (), "alias:tier-fast", "0123456789abcdef")


def run(
    *,
    headers: dict[str, str] | None = None,
    flags: tuple[str, ...] = (),
    policy: dict[str, Any] | None = None,
    **request: Any,
) -> tuple[bool, bool, BypassReason | None]:
    body = {"model": "tier-fast", "messages": [{"role": "user", "content": "hi"}], **request}
    decision = decide(
        ChatCompletionRequest(**body),
        headers or {},
        make_policy(uuid.uuid4()).model_copy(update=policy or {}),
        PLAN,
        flags,
    )
    return decision.read, decision.write, decision.bypass_reason


def test_temperature_zero_is_cacheable() -> None:
    assert run(temperature=0) == (True, True, None)


def test_boundary_0_2_allowed_and_0_21_bypassed() -> None:
    assert run(temperature=0.2) == (True, True, None)
    assert run(temperature=0.21) == (False, False, BypassReason.TEMPERATURE)


def test_omitted_temperature_bypasses() -> None:
    assert run() == (False, False, BypassReason.TEMPERATURE)


def test_high_temperature_bypasses() -> None:
    assert run(temperature=1.0)[2] is BypassReason.TEMPERATURE


def test_tools_bypass() -> None:
    tools = [{"type": "function", "function": {"name": "f"}}]
    assert run(temperature=0, tools=tools) == (False, False, BypassReason.TOOLS)


@pytest.mark.parametrize("value", ["no-cache", "no-store", "NO-CACHE", "max-age=0, no-store"])
def test_client_cache_control_bypasses(value: str) -> None:
    result = run(temperature=0, headers={"cache-control": value})
    assert result == (False, False, BypassReason.CLIENT_NO_CACHE)


def test_unrelated_cache_control_does_not_bypass() -> None:
    assert run(temperature=0, headers={"cache-control": "max-age=60"})[2] is None


def test_tenant_disabled_bypasses() -> None:
    result = run(temperature=0, policy={"cache_enabled": False})
    assert result == (False, False, BypassReason.TENANT_DISABLED)


def test_n_other_than_one_bypasses() -> None:
    assert run(temperature=0, n=2)[2] is BypassReason.MULTI_CHOICE
    assert run(temperature=0, n=1)[2] is None


def test_injection_flag_bypasses_but_other_flags_do_not() -> None:
    assert run(temperature=0, flags=(INJECTION_FLAG,)) == (
        False,
        False,
        BypassReason.GUARDRAIL_FLAGGED,
    )
    assert run(temperature=0, flags=("pii_redacted",))[2] is None


def test_reasons_are_the_documented_strings() -> None:
    assert {r.value for r in BypassReason} >= {
        "temperature",
        "tools",
        "client_no_cache",
        "tenant_disabled",
        "guardrail_flagged",
        "sensitive_tier",
    }
