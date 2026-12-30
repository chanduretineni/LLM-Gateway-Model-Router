"""Policy-driven routing through the real gateway app, Postgres catalog and compose mocks."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from tests.gateway_harness import Gateway, bearer, running_gateway

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with running_gateway(seeded_database_url, test_redis_url) as gw:
        yield gw


async def test_default_chain_serves_from_mock_a(gateway: Gateway) -> None:
    key = await gateway.tenant_key()
    resp = await gateway.chat(key, "tier-fast")
    assert resp.status_code == 200, resp.text
    assert resp.headers["x-gateway-provider"] == "mock-a"


async def test_tenant_tier_chains_pick_the_serving_provider(gateway: Gateway) -> None:
    key = await gateway.tenant_key(
        tier_chains={
            "tier-fast": ["mock-c:mock-fast", "mock-a:mock-fast"],
            "tier-eu": ["mock-b:mock-frontier"],
        }
    )
    fast = await gateway.chat(key, "tier-fast")
    assert fast.status_code == 200, fast.text
    assert (fast.headers["x-gateway-provider"], fast.headers["x-gateway-model"]) == (
        "mock-c",
        "mock-fast",
    )

    custom = await gateway.chat(key, "tier-eu")
    assert custom.status_code == 200, custom.text
    assert (custom.headers["x-gateway-provider"], custom.headers["x-gateway-model"]) == (
        "mock-b",
        "mock-frontier",
    )

    # an untouched tier keeps the global default chain
    frontier = await gateway.chat(key, "tier-frontier")
    assert frontier.headers["x-gateway-provider"] == "mock-a"


async def test_pinned_model_and_auto_default(gateway: Gateway) -> None:
    key = await gateway.tenant_key()
    pinned = await gateway.chat(key, "mock-c:mock-frontier")
    assert pinned.status_code == 200, pinned.text
    assert pinned.headers["x-gateway-provider"] == "mock-c"
    assert pinned.headers["x-gateway-model"] == "mock-frontier"

    auto = await gateway.chat(key, "auto")  # default_model "auto" -> fast tier until P2-T02
    assert auto.status_code == 200, auto.text
    assert auto.headers["x-gateway-model"] == "mock-fast"


async def test_allowlist_and_context_window_errors(gateway: Gateway) -> None:
    key = await gateway.tenant_key(allowed_models=["tier-fast"])
    denied = await gateway.chat(key, "tier-frontier")
    assert denied.status_code == 404
    assert denied.json()["error"]["code"] == "model_not_found"
    assert (await gateway.chat(key, "tier-fast")).status_code == 200

    models = await gateway.client.get("/v1/models", headers=bearer(key))
    assert [m["id"] for m in models.json()["data"]] == ["tier-fast"]

    big = await gateway.chat(key, "tier-fast", "x" * 40_000)  # ~10k tokens > 8192 window
    assert big.status_code == 400
    assert big.json()["error"]["code"] == "context_length_exceeded"
