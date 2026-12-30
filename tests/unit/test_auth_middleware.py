"""AuthMiddleware / RequestContextMiddleware / PolicyStore behaviour (no network, no DB)."""

from __future__ import annotations

import hmac
import json
import uuid
from typing import Any

import httpx
import pytest
from starlette.types import Receive, Scope, Send

from llmgw.gateway.asgi import build_asgi_stack
from llmgw.gateway.routing.policy import TenantPolicy
from llmgw.gateway.tenancy import PolicyStore
from tests.unit.helpers import (
    ADMIN_KEY,
    KEY_ID,
    VALID_KEY,
    FakeClock,
    FakeKeyStore,
    make_authenticator,
    make_policy,
)


async def echo_app(scope: Scope, receive: Receive, send: Send) -> None:
    state = scope["state"]
    tenant = state.get("tenant")
    body = json.dumps(
        {
            "request_id": state["request_id"],
            "tenant": tenant.slug if tenant else None,
            "tenant_id": str(tenant.id) if tenant else None,
            "policy_default_model": tenant.policy.default_model if tenant else None,
        }
    ).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"application/json")],
        }
    )
    await send({"type": "http.response.body", "body": body})


def client_for(store: FakeKeyStore, clock: FakeClock | None = None) -> httpx.AsyncClient:
    stack = build_asgi_stack(echo_app, make_authenticator(store, clock))
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=stack), base_url="http://t")


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def assert_envelope(resp: httpx.Response, status: int, code: str) -> None:
    assert resp.status_code == status
    err = resp.json()["error"]
    assert err["code"] == code
    assert set(err) == {"message", "type", "code", "param"}


async def test_valid_key_sets_tenant_context_and_request_id() -> None:
    store = FakeKeyStore()
    record = store.add()
    async with client_for(store) as client:
        resp = await client.get("/v1/models", headers=bearer(VALID_KEY))
    assert resp.status_code == 200
    body = resp.json()
    assert body["tenant"] == "acme"
    assert body["tenant_id"] == str(record.tenant_id)
    assert body["policy_default_model"] == "auto"
    assert resp.headers["x-request-id"] == body["request_id"]
    assert body["request_id"].startswith("req_") and len(body["request_id"]) == 4 + 32


async def test_client_request_id_is_echoed_but_never_used_as_our_id() -> None:
    store = FakeKeyStore()
    store.add()
    async with client_for(store) as client:
        ok = await client.get(
            "/v1/models", headers={**bearer(VALID_KEY), "X-Request-Id": "client-abc_123"}
        )
        bad = await client.get(
            "/v1/models", headers={**bearer(VALID_KEY), "X-Request-Id": "has space!"}
        )
    assert ok.headers["x-client-request-id"] == "client-abc_123"
    assert ok.headers["x-request-id"].startswith("req_")
    assert "x-client-request-id" not in bad.headers


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Basic abc"},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer not-a-key"},
        {"Authorization": "Bearer llmgw_short_x"},
        {"Authorization": f"Bearer llmgw_{KEY_ID}"},
    ],
)
async def test_missing_or_malformed_key_is_401_envelope(headers: dict[str, str]) -> None:
    store = FakeKeyStore()
    store.add()
    async with client_for(store) as client:
        resp = await client.get("/v1/models", headers=headers)
    assert_envelope(resp, 401, "invalid_api_key")
    assert resp.json()["error"]["type"] == "authentication_error"
    assert "x-request-id" in resp.headers  # errors carry the request id too
    assert store.calls == 0  # malformed keys never hit the database


async def test_wrong_secret_is_401() -> None:
    store = FakeKeyStore()
    store.add()
    async with client_for(store) as client:
        resp = await client.get(
            "/v1/models", headers=bearer(f"llmgw_{KEY_ID}_WrongWrongWrongWrongWrongWrongWrong")
        )
    assert_envelope(resp, 401, "invalid_api_key")


async def test_unknown_key_id_is_401() -> None:
    store = FakeKeyStore()
    async with client_for(store) as client:
        resp = await client.get("/v1/models", headers=bearer(VALID_KEY))
    assert_envelope(resp, 401, "invalid_api_key")


async def test_revoked_key_is_401() -> None:
    store = FakeKeyStore()
    store.add(revoked=True)
    async with client_for(store) as client:
        resp = await client.get("/v1/models", headers=bearer(VALID_KEY))
    assert_envelope(resp, 401, "invalid_api_key")


async def test_suspended_tenant_is_403() -> None:
    store = FakeKeyStore()
    store.add(status="suspended")
    async with client_for(store) as client:
        resp = await client.get("/v1/models", headers=bearer(VALID_KEY))
    assert_envelope(resp, 403, "tenant_suspended")


async def test_admin_routes_require_admin_key_not_tenant_key() -> None:
    store = FakeKeyStore()
    store.add()
    async with client_for(store) as client:
        none = await client.get("/admin/v1/tenants")
        tenant_key = await client.get("/admin/v1/tenants", headers=bearer(VALID_KEY))
        wrong = await client.get("/admin/v1/tenants", headers=bearer("adm_wrong"))
        ok = await client.get("/admin/v1/tenants", headers=bearer(ADMIN_KEY))
    for resp in (none, tenant_key, wrong):
        assert_envelope(resp, 401, "invalid_api_key")
    assert ok.status_code == 200
    assert ok.json()["tenant"] is None  # admin calls carry no tenant context


async def test_admin_key_does_not_open_tenant_routes() -> None:
    store = FakeKeyStore()
    async with client_for(store) as client:
        resp = await client.get("/v1/models", headers=bearer(ADMIN_KEY))
    assert_envelope(resp, 401, "invalid_api_key")


@pytest.mark.parametrize("path", ["/healthz", "/readyz", "/metrics", "/docs", "/openapi.json"])
async def test_public_paths_need_no_auth(path: str) -> None:
    async with client_for(FakeKeyStore()) as client:
        resp = await client.get(path)
    assert resp.status_code == 200


async def test_compare_digest_is_used_for_admin_and_key_checks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[Any, Any]] = []
    real = hmac.compare_digest

    def spy(a: Any, b: Any) -> bool:
        calls.append((a, b))
        return real(a, b)

    monkeypatch.setattr(hmac, "compare_digest", spy)
    store = FakeKeyStore()
    store.add()
    async with client_for(store) as client:
        await client.get("/admin/v1/tenants", headers=bearer(ADMIN_KEY))
        assert len(calls) == 1
        await client.get("/v1/models", headers=bearer(VALID_KEY))
    assert len(calls) == 2


async def test_positive_cache_30s_ttl() -> None:
    store, clock = FakeKeyStore(), FakeClock()
    store.add()
    async with client_for(store, clock) as client:
        for _ in range(3):
            assert (await client.get("/v1/models", headers=bearer(VALID_KEY))).status_code == 200
        assert store.calls == 1
        clock.advance(29.0)
        await client.get("/v1/models", headers=bearer(VALID_KEY))
        assert store.calls == 1
        clock.advance(1.5)
        await client.get("/v1/models", headers=bearer(VALID_KEY))
        assert store.calls == 2


async def test_negative_cache_5s_ttl() -> None:
    store, clock = FakeKeyStore(), FakeClock()
    async with client_for(store, clock) as client:
        for _ in range(3):
            assert (await client.get("/v1/models", headers=bearer(VALID_KEY))).status_code == 401
        assert store.calls == 1
        store.add()  # key created after the failed attempts
        clock.advance(4.0)
        assert (await client.get("/v1/models", headers=bearer(VALID_KEY))).status_code == 401
        clock.advance(1.5)
        assert (await client.get("/v1/models", headers=bearer(VALID_KEY))).status_code == 200
        assert store.calls == 2


async def test_lookup_failure_is_503_not_401() -> None:
    class Boom(FakeKeyStore):
        async def __call__(self, key_id: str) -> Any:
            raise ConnectionError("db down")

    async with client_for(Boom()) as client:
        resp = await client.get("/v1/models", headers=bearer(VALID_KEY))
    assert_envelope(resp, 503, "auth_unavailable")


# ---------------------------------------------------------------- PolicyStore


async def test_policy_store_ttl_and_invalidate() -> None:
    clock, tid, calls = FakeClock(), uuid.uuid4(), []

    async def loader(tenant_id: uuid.UUID) -> TenantPolicy:
        calls.append(tenant_id)
        return make_policy(tenant_id)

    store = PolicyStore(loader, ttl_s=15.0, clock=clock)
    await store.get(tid)
    clock.advance(14.0)
    await store.get(tid)
    assert len(calls) == 1
    clock.advance(1.5)
    await store.get(tid)
    assert len(calls) == 2
    store.invalidate(tid)
    await store.get(tid)
    assert len(calls) == 3


async def test_policy_store_serves_stale_on_error_but_raises_when_cold() -> None:
    clock, tid = FakeClock(), uuid.uuid4()
    fail = False

    async def loader(tenant_id: uuid.UUID) -> TenantPolicy:
        if fail:
            raise ConnectionError("db down")
        return make_policy(tenant_id)

    store = PolicyStore(loader, ttl_s=15.0, clock=clock)
    with_cold = PolicyStore(loader, ttl_s=15.0, clock=clock)
    first = await store.get(tid)
    fail = True
    clock.advance(60.0)  # long expired, loader failing => stale entry is served
    assert await store.get(tid) is first
    with pytest.raises(ConnectionError):
        await with_cold.get(uuid.uuid4())
