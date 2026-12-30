"""Admin API + tenant-key auth against the real ``llmgw_test`` Postgres and Redis (DB 15)."""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
import pytest_asyncio
from asgi_lifespan import LifespanManager
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from llmgw.config import Settings
from llmgw.gateway.auth_keys import hash_key
from llmgw.gateway.main import GatewayApp, create_app

pytestmark = pytest.mark.integration

ADMIN = "adm_integration_test_key"
PEPPER = "integration-pepper-0123456789abcdef0123456789"
ADMIN_H = {"Authorization": f"Bearer {ADMIN}"}
KEY_RE = re.compile(r"^llmgw_[A-Za-z0-9]{12}_[A-Za-z0-9_-]{43}$")


@dataclass
class Gateway:
    app: GatewayApp
    client: httpx.AsyncClient
    database_url: str
    tenant_ids: list[str]

    async def new_tenant(self, **extra: Any) -> dict[str, Any]:
        body = {"slug": f"it-{uuid.uuid4().hex[:12]}", "name": "Integration", **extra}
        resp = await self.client.post("/admin/v1/tenants", json=body, headers=ADMIN_H)
        assert resp.status_code == 201, resp.text
        self.tenant_ids.append(resp.json()["id"])
        out: dict[str, Any] = resp.json()
        return out

    async def new_key(self, tenant_id: str, label: str = "") -> dict[str, Any]:
        resp = await self.client.post(
            f"/admin/v1/tenants/{tenant_id}/api-keys", json={"label": label}, headers=ADMIN_H
        )
        assert resp.status_code == 201, resp.text
        out: dict[str, Any] = resp.json()
        return out

    async def sql(self, statement: str, **params: Any) -> list[Any]:
        engine = create_async_engine(self.database_url)
        try:
            async with engine.begin() as conn:
                result = await conn.execute(text(statement), params)
                return list(result.fetchall()) if result.returns_rows else []
        finally:
            await engine.dispose()


def make_settings(test_database_url: str, test_redis_url: str, **overrides: Any) -> Settings:
    return Settings(
        **{
            "database_url": test_database_url,
            "redis_url": test_redis_url,
            "admin_api_key": ADMIN,
            "api_key_pepper": PEPPER,
            **overrides,
        }
    )


@pytest_asyncio.fixture
async def gateway(test_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    app = create_app(make_settings(test_database_url, test_redis_url))
    created: list[str] = []
    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as client,
    ):
        gw = Gateway(app, client, test_database_url, created)
        try:
            yield gw
        finally:
            if created:
                await gw.sql(
                    "DELETE FROM tenants WHERE id = ANY(CAST(:ids AS uuid[]))", ids=created
                )


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def test_create_tenant_key_then_authenticated_call(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    assert tenant["status"] == "active"

    created = await gateway.new_key(tenant["id"], "ci")
    key = created["api_key"]
    assert KEY_RE.match(key)
    assert created["key_id"] in key and created["label"] == "ci"

    resp = await gateway.client.get("/v1/models", headers=bearer(key))
    assert resp.status_code == 200
    assert resp.headers["x-request-id"].startswith("req_")

    # default policy row was created with the §3 defaults
    policy = await gateway.client.put(
        f"/admin/v1/tenants/{tenant['id']}/policy", json={}, headers=ADMIN_H
    )
    assert policy.status_code == 200
    assert policy.json()["default_model"] == "auto"
    assert policy.json()["semantic_threshold"] == 0.94
    assert policy.json()["daily_budget_micro_usd"] is None


async def test_plaintext_key_is_never_stored_or_retrievable(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    created = await gateway.new_key(tenant["id"])
    key = created["api_key"]

    rows = await gateway.sql(
        "SELECT key_id, key_hash, label FROM api_keys WHERE tenant_id = :t", t=tenant["id"]
    )
    assert len(rows) == 1
    key_id, key_hash, label = rows[0]
    assert bytes(key_hash) == hash_key(PEPPER, key) and len(bytes(key_hash)) == 32
    assert key not in f"{key_id}{label}" and key.encode() not in bytes(key_hash)

    # no endpoint returns it again
    for method, path in [
        ("PUT", f"/admin/v1/tenants/{tenant['id']}/policy"),
        ("GET", f"/admin/v1/tenants/{tenant['id']}/api-keys"),
        ("GET", f"/admin/v1/tenants/{tenant['id']}"),
    ]:
        resp = await gateway.client.request(
            method, path, headers=ADMIN_H, json={} if method == "PUT" else None
        )
        assert key not in resp.text
    second = await gateway.new_key(tenant["id"])
    assert second["api_key"] != key


async def test_admin_requires_admin_key(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    key = (await gateway.new_key(tenant["id"]))["api_key"]
    body = {"slug": "nope-nope", "name": "x"}
    for headers in ({}, bearer(key), bearer("wrong")):
        resp = await gateway.client.post("/admin/v1/tenants", json=body, headers=headers)
        assert resp.status_code == 401
        assert resp.json()["error"]["code"] == "invalid_api_key"


async def test_tenant_key_checks(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    key = (await gateway.new_key(tenant["id"]))["api_key"]
    wrong = key[:-4] + ("AAAA" if not key.endswith("AAAA") else "BBBB")
    resp = await gateway.client.get("/v1/models", headers=bearer(wrong))
    assert resp.status_code == 401
    assert (await gateway.client.get("/v1/models")).status_code == 401

    # revoked / suspended are rejected on first use (nothing cached yet for these keys)
    revoked_key = (await gateway.new_key(tenant["id"]))["api_key"]
    await gateway.sql(
        "UPDATE api_keys SET revoked_at = now() WHERE key_id = :k", k=revoked_key.split("_")[1]
    )
    assert (await gateway.client.get("/v1/models", headers=bearer(revoked_key))).status_code == 401

    other = await gateway.new_tenant()
    other_key = (await gateway.new_key(other["id"]))["api_key"]
    await gateway.sql("UPDATE tenants SET status = 'suspended' WHERE id = :i", i=other["id"])
    resp = await gateway.client.get("/v1/models", headers=bearer(other_key))
    assert resp.status_code == 403
    assert resp.json()["error"]["code"] == "tenant_suspended"


async def test_duplicate_slug_and_unknown_tenant(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    dup = await gateway.client.post(
        "/admin/v1/tenants", json={"slug": tenant["slug"], "name": "again"}, headers=ADMIN_H
    )
    assert dup.status_code == 409 and dup.json()["error"]["code"] == "tenant_exists"

    missing = str(uuid.uuid4())
    for method, path, body in [
        ("POST", f"/admin/v1/tenants/{missing}/api-keys", {}),
        ("PUT", f"/admin/v1/tenants/{missing}/policy", {"auto_threshold": 10}),
    ]:
        resp = await gateway.client.request(method, path, json=body, headers=ADMIN_H)
        assert resp.status_code == 404 and resp.json()["error"]["code"] == "tenant_not_found"

    bad = await gateway.client.post(
        "/admin/v1/tenants", json={"slug": "Bad Slug", "name": "x"}, headers=ADMIN_H
    )
    assert bad.status_code == 400 and bad.json()["error"]["code"] == "invalid_request"


async def test_policy_update_validation_and_cache_invalidation(gateway: Gateway) -> None:
    tenant = await gateway.new_tenant()
    tid = tenant["id"]
    url = f"/admin/v1/tenants/{tid}/policy"

    ok = await gateway.client.put(
        url,
        json={
            "default_model": "tier-fast",
            "auto_threshold": 55,
            "semantic_threshold": 0.9,
            "daily_budget_micro_usd": 5_000_000,
            "pii_mode": "block",
            "tier_chains": {"tier-fast": ["mock-a:mock-fast"]},
        },
        headers=ADMIN_H,
    )
    assert ok.status_code == 200, ok.text
    assert ok.json()["auto_threshold"] == 55 and ok.json()["pii_mode"] == "block"
    assert ok.json()["daily_budget_micro_usd"] == 5_000_000

    # partial update leaves other columns alone; explicit null clears a nullable budget
    cleared = await gateway.client.put(url, json={"daily_budget_micro_usd": None}, headers=ADMIN_H)
    assert cleared.json()["daily_budget_micro_usd"] is None
    assert cleared.json()["auto_threshold"] == 55

    # the in-process PolicyStore sees the change immediately on this instance
    policy = await gateway.app.state.policy_store.get(uuid.UUID(tid))
    assert policy.default_model == "tier-fast"

    for bad in (
        {"auto_threshold": 101},
        {"auto_threshold": -1},
        {"semantic_threshold": 0.49},
        {"semantic_threshold": 1.01},
        {"daily_budget_micro_usd": -1},
        {"monthly_budget_micro_usd": -5},
        {"pii_mode": "nope"},
        {"injection_action": "nope"},
        {"default_model": None},
        {"unknown_field": 1},
    ):
        resp = await gateway.client.put(url, json=bad, headers=ADMIN_H)
        assert resp.status_code == 400, bad
        assert resp.json()["error"]["type"] == "invalid_request_error"


async def test_health_and_ready(gateway: Gateway) -> None:
    assert (await gateway.client.get("/healthz")).json() == {"status": "ok"}
    resp = await gateway.client.get("/readyz")
    body = resp.json()
    assert resp.status_code == 200, body
    assert body["checks"]["postgres"] == "ok" and body["checks"]["redis"] == "ok"
    assert body["status"] in {"ok", "degraded"}


async def test_readyz_degraded_when_qdrant_down_and_503_when_redis_down(
    test_database_url: str, test_redis_url: str
) -> None:
    app = create_app(
        make_settings(test_database_url, test_redis_url, qdrant_url="http://127.0.0.1:1")
    )
    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as client,
    ):
        resp = await client.get("/readyz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "degraded" and resp.json()["checks"]["qdrant"] == "down"

    app = create_app(make_settings(test_database_url, "redis://127.0.0.1:1/0"))
    async with (
        LifespanManager(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw") as client,
    ):
        resp = await client.get("/readyz")
    assert resp.status_code == 503
    assert resp.json()["status"] == "unavailable" and resp.json()["checks"]["redis"] == "down"
