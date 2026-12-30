"""Pure-ASGI authentication: HMAC tenant API keys (``/v1/*``) and admin key (``/admin/*``)."""

from __future__ import annotations

import hmac
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass

from starlette.types import ASGIApp, Receive, Scope, Send

from llmgw.gateway.asgi.errors import send_error
from llmgw.gateway.auth_keys import KeyLookup, hash_key, parse_key_id
from llmgw.gateway.tenancy import PolicyStore, TenantContext
from llmgw.shared.logging import bind_request_context, get_logger
from llmgw.shared.ttl_cache import TTLCache

logger = get_logger(__name__)

PUBLIC_PATHS: frozenset[str] = frozenset(
    {"/healthz", "/readyz", "/metrics", "/docs", "/openapi.json"}
)
POSITIVE_TTL_S = 30.0
NEGATIVE_TTL_S = 5.0


@dataclass(frozen=True, slots=True)
class KeyIdentity:
    """A verified key's tenant identity (cached; status is re-checked per request)."""

    tenant_id: uuid.UUID
    tenant_slug: str
    tenant_status: str
    key_id: str


class Authenticator:
    """Verifies keys against Postgres with a 30 s positive / 5 s negative in-process cache."""

    def __init__(
        self,
        *,
        pepper: str,
        admin_api_key: str,
        key_lookup: KeyLookup,
        policy_store: PolicyStore,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._pepper = pepper
        self._admin_key = admin_api_key.encode()
        self._lookup = key_lookup
        self.policy_store = policy_store
        # Cache keys are the key HMAC, never the plaintext key.
        self._positive: TTLCache[bytes, KeyIdentity] = TTLCache(POSITIVE_TTL_S, clock=clock)
        self._negative: TTLCache[bytes, bool] = TTLCache(NEGATIVE_TTL_S, clock=clock)

    def is_admin(self, token: str) -> bool:
        return hmac.compare_digest(token.encode(), self._admin_key)

    async def verify_key(self, token: str) -> KeyIdentity | None:
        """Return the identity for a valid, unrevoked key, else ``None``."""
        key_id = parse_key_id(token)
        if key_id is None:
            return None
        digest = hash_key(self._pepper, token)
        cached = self._positive.get(digest)
        if cached is not None:
            return cached
        if self._negative.get(digest):
            return None
        record = await self._lookup(key_id)
        if record is None or record.revoked or not hmac.compare_digest(digest, record.key_hash):
            self._negative.set(digest, True)
            return None
        identity = KeyIdentity(
            tenant_id=record.tenant_id,
            tenant_slug=record.tenant_slug,
            tenant_status=record.tenant_status,
            key_id=record.key_id,
        )
        self._positive.set(digest, identity)
        return identity

    async def tenant_context(self, identity: KeyIdentity) -> TenantContext:
        policy = await self.policy_store.get(identity.tenant_id)
        return TenantContext(id=identity.tenant_id, slug=identity.tenant_slug, policy=policy)


def _bearer_token(scope: Scope) -> str | None:
    for name, value in scope.get("headers", ()):
        if name == b"authorization":
            raw: str = value.decode("latin-1")
            scheme, _, token = raw.partition(" ")
            token = token.strip()
            if scheme.lower() == "bearer" and token:
                return token
            return None
    return None


def _is_under(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix + "/")


class AuthMiddleware:
    """Gate ``/admin/*`` and ``/v1/*``; sets ``scope["state"]["tenant"]`` for tenant calls."""

    def __init__(self, app: ASGIApp, authenticator: Authenticator) -> None:
        self.app = app
        self._auth = authenticator

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path: str = scope["path"]
        if path in PUBLIC_PATHS:
            await self.app(scope, receive, send)
            return

        if _is_under(path, "/admin"):
            token = _bearer_token(scope)
            if token is None or not self._auth.is_admin(token):
                await self._reject(send, 401, "invalid_api_key", "Invalid admin credentials.")
                return
            await self.app(scope, receive, send)
            return

        if _is_under(path, "/v1"):
            token = _bearer_token(scope)
            if token is None:
                await self._reject(send, 401, "invalid_api_key", "Missing bearer API key.")
                return
            try:
                identity = await self._auth.verify_key(token)
            except Exception:
                logger.exception("auth_lookup_failed")
                await self._reject(send, 503, "auth_unavailable", "Authentication unavailable.")
                return
            if identity is None:
                await self._reject(send, 401, "invalid_api_key", "Incorrect API key provided.")
                return
            if identity.tenant_status != "active":
                await self._reject(send, 403, "tenant_suspended", "Tenant is suspended.")
                return
            try:
                tenant = await self._auth.tenant_context(identity)
            except Exception:
                logger.exception("policy_load_failed", tenant_id=str(identity.tenant_id))
                await self._reject(send, 503, "policy_unavailable", "Tenant policy unavailable.")
                return
            scope.setdefault("state", {})["tenant"] = tenant
            bind_request_context(tenant_id=str(tenant.id))
            await self.app(scope, receive, send)
            return

        await self.app(scope, receive, send)

    @staticmethod
    async def _reject(send: Send, status: int, code: str, message: str) -> None:
        logger.info("auth_rejected", status=status, code=code)
        await send_error(send, status, code, message)
