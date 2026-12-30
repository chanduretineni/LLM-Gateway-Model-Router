"""Shared fakes for unit tests of the request boundary (no network, no database)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from llmgw.gateway.asgi.auth import Authenticator
from llmgw.gateway.auth_keys import hash_key
from llmgw.gateway.routing.policy import TenantPolicy
from llmgw.gateway.tenancy import PolicyStore
from llmgw.shared.db.repositories import ApiKeyRecord

PEPPER = "unit-test-pepper-0123456789abcdef0123456789"
ADMIN_KEY = "adm_unit_test_admin_key"
KEY_ID = "abcdef012345"
VALID_KEY = f"llmgw_{KEY_ID}_S3cretS3cretS3cretS3cretS3cretS3cret"


def make_policy(tenant_id: uuid.UUID) -> TenantPolicy:
    return TenantPolicy(
        tenant_id=tenant_id,
        default_model="auto",
        auto_threshold=40,
        fast_tier="tier-fast",
        frontier_tier="tier-frontier",
        tier_chains={},
        allowed_models=[],
        request_deadline_ms=30000,
        cache_enabled=True,
        semantic_cache_enabled=True,
        semantic_threshold=0.94,
        semantic_bypass_tiers=[],
        cache_ttl_s=3600,
        cache_epoch=1,
        daily_budget_micro_usd=None,
        monthly_budget_micro_usd=None,
        rpm_limit=None,
        max_output_tokens_cap=4096,
        budget_fail_open=False,
        pii_mode="redact",
        injection_action="audit",
        injection_block_threshold=0.8,
        updated_at=datetime.now(UTC),
    )


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeKeyStore:
    """In-memory ``KeyLookup`` that counts calls."""

    def __init__(self) -> None:
        self.records: dict[str, ApiKeyRecord] = {}
        self.calls = 0

    def add(
        self,
        *,
        key: str = VALID_KEY,
        key_id: str = KEY_ID,
        status: str = "active",
        revoked: bool = False,
        slug: str = "acme",
    ) -> ApiKeyRecord:
        record = ApiKeyRecord(
            key_id=key_id,
            tenant_id=uuid.uuid4(),
            tenant_slug=slug,
            tenant_status=status,
            key_hash=hash_key(PEPPER, key),
            revoked=revoked,
        )
        self.records[key_id] = record
        return record

    async def __call__(self, key_id: str) -> ApiKeyRecord | None:
        self.calls += 1
        return self.records.get(key_id)


def make_authenticator(store: FakeKeyStore, clock: FakeClock | None = None) -> Authenticator:
    async def loader(tenant_id: uuid.UUID) -> TenantPolicy:
        return make_policy(tenant_id)

    return Authenticator(
        pepper=PEPPER,
        admin_api_key=ADMIN_KEY,
        key_lookup=store,
        policy_store=PolicyStore(loader),
        clock=clock or FakeClock(),
    )
