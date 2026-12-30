"""``POST /v1/chat/completions`` (sync) + ``GET /v1/models`` through the real gateway app,
real Postgres/Redis and the compose mock providers (fault-injected)."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Callable
from decimal import Decimal

import pytest
import pytest_asyncio

from llmgw.gateway.api.headers import format_cost_usd
from llmgw.shared.money import cost_micro
from llmgw.shared.tokens import estimate_prompt_tokens, estimate_tokens
from tests.conftest import MockControl
from tests.gateway_harness import Gateway, bearer, running_gateway

pytestmark = pytest.mark.integration

COST_RE = re.compile(r"^\d+\.\d{6}$")


@pytest_asyncio.fixture
async def gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with running_gateway(seeded_database_url, test_redis_url) as gw:
        yield gw


@pytest_asyncio.fixture
async def mocks(
    mock_control: Callable[[str], MockControl],
) -> tuple[MockControl, MockControl]:
    a, b = mock_control("mock-a"), mock_control("mock-b")
    await a.reset()
    await b.reset()
    return a, b


async def test_sync_response_body_and_gateway_headers(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    key = await gateway.tenant_key()
    prompt = "integration headers"
    resp = await gateway.chat(key, "tier-fast", prompt, max_tokens=50)
    assert resp.status_code == 200, resp.text
    body = resp.json()

    text_out = body["choices"][0]["message"]["content"]
    prompt_tokens = estimate_prompt_tokens([{"content": prompt}])
    completion_tokens = estimate_tokens(text_out)
    assert body["object"] == "chat.completion" and body["id"].startswith("chatcmpl-")
    assert body["choices"][0]["finish_reason"] == "stop"
    assert body["usage"] == {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
    }

    h = resp.headers
    assert h["x-request-id"].startswith("req_")
    assert h["x-gateway-provider"] == "mock-a"
    assert h["x-gateway-model"] == "mock-fast"
    assert h["x-gateway-cache"] == "MISS"
    assert h["x-gateway-fallback-count"] == "0"
    assert COST_RE.match(h["x-gateway-cost-usd"])
    expected = format_cost_usd(cost_micro(prompt_tokens, completion_tokens, "0.10", "0.40"))
    assert h["x-gateway-cost-usd"] == expected
    assert Decimal(h["x-gateway-cost-usd"]) > 0
    assert h["x-gateway-ttft-ms"].isdigit()


async def test_concrete_model_id_and_tolerant_unknown_fields(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    key = await gateway.tenant_key()
    resp = await gateway.chat(
        key, "mock-frontier", "hi", some_future_field={"x": 1}, logit_bias={"1": 2}
    )
    assert resp.status_code == 200, resp.text
    assert resp.headers["x-gateway-model"] == "mock-frontier"


async def test_fallback_to_secondary_via_mock_fault(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    mock_a, mock_b = mocks
    await mock_a.set_faults(fail_next_n=1, status=500)
    key = await gateway.tenant_key()
    resp = await gateway.chat(key, "tier-fast")
    assert resp.status_code == 200, resp.text
    assert resp.headers["x-gateway-provider"] == "mock-b"
    assert resp.headers["x-gateway-fallback-count"] == "1"
    assert (await mock_a.stats())["errors"] == 1
    assert (await mock_b.stats())["completed"] == 1


async def test_all_providers_failing_is_502(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    for mock in mocks:
        await mock.set_faults(mode="error", rate=1.0, status=500)
    key = await gateway.tenant_key()
    resp = await gateway.chat(key, "tier-fast")
    assert resp.status_code == 502
    assert resp.json()["error"]["code"] == "upstream_unavailable"


async def test_request_deadline_header_yields_504(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    for mock in mocks:
        await mock.set_faults(mode="timeout", rate=1.0)
    key = await gateway.tenant_key()
    # 400 ms budget: hop 1 may use 60 % (240 ms), leaving 160 ms (< 250 ms) -> hop 2 not started
    resp = await gateway.chat(key, "tier-fast", headers={"X-Request-Timeout-Ms": "400"})
    assert resp.status_code == 504
    assert resp.json()["error"]["code"] == "deadline_exceeded"
    assert (await mocks[1].stats())["requests"] == 0


async def test_invalid_requests(gateway: Gateway) -> None:
    key = await gateway.tenant_key()

    resp = await gateway.chat(key, n=2)
    assert resp.status_code == 400
    assert resp.json()["error"]["code"] == "unsupported_parameter"
    assert resp.json()["error"]["param"] == "n"

    resp = await gateway.client.post(
        "/v1/chat/completions", json={"model": "tier-fast", "messages": []}, headers=bearer(key)
    )
    assert resp.status_code == 400 and resp.json()["error"]["code"] == "invalid_request"

    resp = await gateway.chat(key, "no-such-model")
    assert resp.status_code == 400 and resp.json()["error"]["code"] == "model_not_found"

    resp = await gateway.chat(key, headers={"X-Request-Timeout-Ms": "soon"})
    assert resp.status_code == 400 and resp.json()["error"]["code"] == "invalid_request"


async def test_tenant_tier_chain_override_changes_routing(
    gateway: Gateway, mocks: tuple[MockControl, MockControl]
) -> None:
    key = await gateway.tenant_key(tier_chains={"tier-fast": ["mock-b:mock-fast"]})
    resp = await gateway.chat(key, "tier-fast")
    assert resp.status_code == 200
    assert resp.headers["x-gateway-provider"] == "mock-b"


async def test_models_lists_aliases_and_enabled_catalog_models(gateway: Gateway) -> None:
    key = await gateway.tenant_key()
    resp = await gateway.client.get("/v1/models", headers=bearer(key))
    assert resp.status_code == 200
    ids = [m["id"] for m in resp.json()["data"]]
    assert {"auto", "tier-fast", "tier-frontier", "mock-fast", "mock-frontier"} <= set(ids)
    assert len(ids) == len(set(ids))


async def test_invalid_key_is_401(gateway: Gateway) -> None:
    resp = await gateway.chat("llmgw_abcdefabcdef_not-a-real-secret")
    assert resp.status_code == 401
    assert resp.json()["error"]["code"] == "invalid_api_key"
    missing = await gateway.client.post(
        "/v1/chat/completions", json={"model": "tier-fast", "messages": []}
    )
    assert missing.status_code == 401
