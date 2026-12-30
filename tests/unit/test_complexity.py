"""Golden, determinism and routing tests for the ``model: "auto"`` complexity scorer."""

from __future__ import annotations

from typing import Any

import pytest

from llmgw.config import ComplexityWeights, load_complexity_weights, load_routing_yaml
from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.routing.complexity import ComplexityScorer
from llmgw.gateway.routing.policy import RoutePlan
from tests.unit.test_router import hops, make_router, tenant

SCORER = ComplexityScorer()
TOOL = {"type": "function", "function": {"name": "f", "parameters": {}}}

PYTHON_SNIPPET = """```python
import json
from dataclasses import dataclass


@dataclass
class Order:
    order_id: str
    items: list[dict]
    currency: str = "USD"

    def total(self) -> float:
        total = 0.0
        for item in self.items:
            price = item.get("price", 0.0)
            qty = item.get("qty", 1)
            total += price * qty
        return round(total, 2)


def load_orders(path: str) -> list[Order]:
    orders = []
    with open(path) as handle:
        for line in handle:
            raw = json.loads(line)
            orders.append(Order(raw["id"], raw["items"], raw.get("currency", "USD")))
    return orders


def summarize(orders: list[Order]) -> dict[str, float]:
    summary: dict[str, float] = {}
    for order in orders:
        summary[order.currency] = summary.get(order.currency, 0.0) + order.total()
    return summary
```"""


def req(*messages: tuple[str, str], **extra: Any) -> ChatCompletionRequest:
    return ChatCompletionRequest(
        model="auto", messages=[{"role": r, "content": c} for r, c in messages], **extra
    )


def user(text: str, **extra: Any) -> ChatCompletionRequest:
    return req(("user", text), **extra)


def code_review() -> ChatCompletionRequest:
    return req(
        ("user", "I have an order-processing module."),
        ("assistant", "Share it and tell me what you want."),
        ("user", f"{PYTHON_SNIPPET}\nPlease refactor and explain trade-offs."),
    )


async def route_auto(request: ChatCompletionRequest, threshold: int = 40) -> RoutePlan:
    return await make_router().resolve(
        tenant(auto_threshold=threshold), request, est_prompt_tokens=20, max_tokens=50
    )


def test_trivial_prompt_scores_zero() -> None:
    result = SCORER.score(user("What's 2+2?"))
    assert result.score == 0
    assert set(result.features) == {
        "prompt_tokens",
        "code",
        "json",
        "conversation_depth",
        "keywords",
        "tools",
        "max_tokens",
    }


def test_code_review_with_reasoning_keywords_is_frontier_scored() -> None:
    result = SCORER.score(code_review())
    assert result.features["code"] == 15
    assert result.features["keywords"] == 16  # refactor + trade-offs
    assert result.features["prompt_tokens"] == 10
    assert result.score >= 40


async def test_golden_prompts_route_to_expected_tier() -> None:
    cheap = await route_auto(user("What's 2+2?"))
    assert (cheap.effective_tier, cheap.reason) == ("tier-fast", "auto:score=0<40->tier-fast")
    big = await route_auto(code_review())
    assert big.complexity is not None
    assert big.effective_tier == "tier-frontier"
    assert big.reason == f"auto:score={big.complexity.score}>=40->tier-frontier"
    assert hops(big)[0] == "mock-a:mock-frontier"


@pytest.mark.parametrize(
    ("request_", "feature", "points"),
    [
        (user("hi", tools=[TOOL]), "tools", 15),
        (user("hi", tools=[TOOL] * 4), "tools", 20),
        (user("hi", max_tokens=1000), "max_tokens", 5),
        (user("hi", max_completion_tokens=4000), "max_tokens", 10),
        (user("hi", response_format={"type": "json_object"}), "json", 15),
        (user("hi", response_format={"type": "text"}), "json", 0),
        (user("Reply with valid JSON only."), "json", 15),
        (user("x" * 800), "prompt_tokens", 10),
        (user("x" * 4000), "prompt_tokens", 20),
        (user("x" * 16000), "prompt_tokens", 30),
        (user("Why? Prove it, then derive it, step by step."), "keywords", 24),  # capped
        (user("why why why"), "keywords", 8),  # distinct hits only
        (user("```a```\n```b```\n```c```\n```d```\n```e```"), "code", 25),  # capped
        (user("```a```\n```b```"), "code", 20),
        (user("def f(x):\n    return x\nimport os\nclass A: pass"), "code", 15),
    ],
)
def test_feature_points(request_: ChatCompletionRequest, feature: str, points: int) -> None:
    assert SCORER.score(request_).features[feature] == points


def test_conversation_depth_ignores_system_turns() -> None:
    def turns(n: int) -> ChatCompletionRequest:
        return req(("system", "be brief"), *[("user", "q")] * n)

    assert SCORER.score(turns(6)).features["conversation_depth"] == 0
    assert SCORER.score(turns(7)).features["conversation_depth"] == 10
    assert SCORER.score(turns(13)).features["conversation_depth"] == 15


def test_tools_bump_the_score() -> None:
    base = SCORER.score(user("hello")).score
    assert SCORER.score(user("hello", tools=[TOOL])).score == base + 15


def test_only_the_last_8000_chars_are_scanned_for_keywords() -> None:
    assert SCORER.score(user("refactor and debug " + "x" * 9000)).features["keywords"] == 0
    assert SCORER.score(user("x" * 9000 + " refactor and debug")).features["keywords"] == 16


def test_score_is_capped_at_100() -> None:
    result = SCORER.score(
        user(
            "x" * 20_000 + f"{PYTHON_SNIPPET * 3} plan analyze debug why valid JSON",
            tools=[TOOL] * 5,
            max_tokens=4000,
        )
    )
    assert sum(result.features.values()) > 100
    assert result.score == 100


def test_deterministic_over_1000_runs() -> None:
    request = code_review()
    first = SCORER.score(request)
    assert all(SCORER.score(request) == first for _ in range(1000))


@pytest.mark.parametrize("delta", [-1, 0, 1])
async def test_threshold_boundary_is_inclusive(delta: int) -> None:
    request = code_review()
    score = SCORER.score(request).score
    plan = await route_auto(request, score + delta)
    fast = delta == 1  # threshold above the score -> fast; threshold == score -> frontier
    assert plan.effective_tier == ("tier-fast" if fast else "tier-frontier")
    assert plan.reason.startswith(f"auto:score={score}{'<' if fast else '>='}{score + delta}")


async def test_per_tenant_threshold_flips_tier() -> None:
    request = user("Please analyze this and plan the architecture.")  # 3 keywords = 24
    low, high = await route_auto(request, 20), await route_auto(request, 60)
    assert (low.effective_tier, high.effective_tier) == ("tier-frontier", "tier-fast")
    assert high.reason == "auto:score=24<60->tier-fast"


async def test_tenant_fast_and_frontier_tiers_are_used() -> None:
    ctx = tenant(auto_threshold=10, fast_tier="tier-frontier", frontier_tier="tier-fast")
    plan = await make_router().resolve(
        ctx, user("analyze and plan"), est_prompt_tokens=5, max_tokens=50
    )
    assert plan.effective_tier == "tier-fast" and plan.reason.endswith("->tier-fast")


def test_weights_load_from_default_yaml_and_match_builtin_defaults() -> None:
    assert load_complexity_weights(load_routing_yaml("config")) == ComplexityWeights()


def test_weights_are_editable() -> None:
    weights = load_complexity_weights({"complexity": {"tools": {"present": 40}}})
    assert ComplexityScorer(weights).score(user("hi", tools=[TOOL])).score == 40
    with pytest.raises(ValueError):
        load_complexity_weights({"complexity": {"bogus": 1}})
