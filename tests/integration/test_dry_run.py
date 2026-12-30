"""``POST /admin/v1/route/dry-run``: full contract, admin-only, zero side effects."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable

import pytest
import pytest_asyncio
from redis.asyncio import Redis

from tests.conftest import MockControl
from tests.gateway_harness import ADMIN_H, Gateway, bearer, running_gateway

pytestmark = pytest.mark.integration

URL = "/admin/v1/route/dry-run"
PROMPT = "Refactor this module step by step and compare trade-offs"


@pytest_asyncio.fixture
async def gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with running_gateway(seeded_database_url, test_redis_url) as gw:
        yield gw


def body(tenant_id: str, model: str = "auto", content: str = PROMPT, **extra: object) -> dict:
    return {
        "tenant_id": tenant_id,
        "request": {"model": model, "messages": [{"role": "user", "content": content}], **extra},
    }


async def test_admin_auth_required(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    payload = body(tenant["id"])
    assert (await gateway.client.post(URL, json=payload)).status_code == 401
    wrong = await gateway.client.post(URL, json=payload, headers=bearer("adm_wrong"))
    assert wrong.status_code == 401
    key = await gateway.new_key(tenant["id"])  # a tenant key is not an admin key
    assert (await gateway.client.post(URL, json=payload, headers=bearer(key))).status_code in (
        401,
        403,
    )


async def test_dry_run_returns_the_full_contract(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant(auto_threshold=20)
    resp = await gateway.client.post(URL, json=body(tenant["id"]), headers=ADMIN_H)
    assert resp.status_code == 200, resp.text
    out = resp.json()
    assert set(out) == {
        "requested_model",
        "effective_tier",
        "routing_reason",
        "complexity",
        "chain",
        "policy_hash",
        "cache_eligibility",
    }
    assert out["requested_model"] == "auto"
    # no temperature in the request => the exact cache is bypassed (OpenAI default is 1.0)
    assert out["cache_eligibility"] == {
        "read": False,
        "write": False,
        "bypass_reason": "temperature",
    }
    complexity = out["complexity"]
    assert complexity["threshold"] == 20 and complexity["score"] >= 16  # refactor + trade-offs
    assert complexity["features"]["keywords"] == 24  # step by step + refactor + trade-offs
    assert out["effective_tier"] == "tier-frontier"
    assert out["routing_reason"] == f"auto:score={complexity['score']}>=20->tier-frontier"
    assert len(out["policy_hash"]) == 16
    assert [h["provider"] for h in out["chain"]] == ["mock-a", "mock-b", "mock-c"]
    first = out["chain"][0]
    assert set(first) == {
        "provider",
        "model",
        "breaker_state",
        "input_usd_per_mtok",
        "output_usd_per_mtok",
        "capability_ok",
    }
    assert first["model"] == "mock-frontier" and first["capability_ok"] is True
    assert first["breaker_state"] == "CLOSED"
    assert first["input_usd_per_mtok"] > 0 and first["output_usd_per_mtok"] > 0


async def test_dry_run_non_auto_model_and_errors(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    fast = await gateway.client.post(
        URL, json=body(tenant["id"], "tier-fast", "hi"), headers=ADMIN_H
    )
    assert fast.status_code == 200, fast.text
    assert fast.json()["routing_reason"] == "alias:tier-fast"
    assert fast.json()["complexity"]["score"] == 0

    unknown = await gateway.client.post(URL, json=body(tenant["id"], "nope"), headers=ADMIN_H)
    assert (unknown.status_code, unknown.json()["error"]["code"]) == (404, "model_not_found")
    missing = await gateway.client.post(
        URL, json=body("00000000-0000-0000-0000-000000000000"), headers=ADMIN_H
    )
    assert (missing.status_code, missing.json()["error"]["code"]) == (404, "tenant_not_found")


async def test_dry_run_has_no_side_effects(
    gateway: Gateway,
    test_redis_url: str,
    mock_control: Callable[[str], MockControl],
) -> None:
    tenant = await gateway.new_tenant()
    redis = Redis.from_url(test_redis_url)
    mocks = [mock_control(name) for name in ("mock-a", "mock-b", "mock-c")]
    try:
        keys_before = sorted(await redis.keys("*"))
        size_before = await redis.dbsize()
        stats_before = [await m.stats() for m in mocks]

        for model in ("auto", "tier-frontier", "mock-fast"):
            resp = await gateway.client.post(URL, json=body(tenant["id"], model), headers=ADMIN_H)
            assert resp.status_code == 200, resp.text

        assert await redis.dbsize() == size_before
        assert sorted(await redis.keys("*")) == keys_before
        assert [await m.stats() for m in mocks] == stats_before
    finally:
        await redis.aclose()
