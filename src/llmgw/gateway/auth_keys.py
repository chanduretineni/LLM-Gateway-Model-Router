"""Tenant API key format and hashing: ``llmgw_<key_id>_<secret>`` (§3).

The database stores only ``HMAC-SHA256(API_KEY_PEPPER, full_key)``; the plaintext key is
shown exactly once, at creation.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llmgw.shared.db.repositories import ApiKeyRecord, ApiKeyRepo

KEY_PREFIX = "llmgw"
# key_id never contains "_" so the first "_" after the prefix always splits id from secret.
_KEY_RE = re.compile(r"^llmgw_([A-Za-z0-9]{8,32})_([A-Za-z0-9_-]{16,128})$")

KeyLookup = Callable[[str], Awaitable[ApiKeyRecord | None]]


@dataclass(frozen=True, slots=True)
class GeneratedKey:
    key_id: str
    full_key: str


def generate_key() -> GeneratedKey:
    """Create a fresh ``llmgw_<key_id>_<secret>`` key (12 hex key_id, 256-bit url-safe secret)."""
    key_id = secrets.token_hex(6)
    secret = secrets.token_urlsafe(32)
    return GeneratedKey(key_id=key_id, full_key=f"{KEY_PREFIX}_{key_id}_{secret}")


def parse_key_id(token: str) -> str | None:
    """Return the ``key_id`` of a well-formed key, else ``None``."""
    match = _KEY_RE.match(token)
    return match.group(1) if match else None


def hash_key(pepper: str, key: str) -> bytes:
    """``HMAC-SHA256(pepper, key)`` (32 bytes)."""
    return hmac.new(pepper.encode(), key.encode(), hashlib.sha256).digest()


def db_key_lookup(
    get_session_factory: Callable[[], async_sessionmaker[AsyncSession]],
) -> KeyLookup:
    """Build a ``KeyLookup`` backed by Postgres; the factory is resolved per call (lifespan)."""

    async def lookup(key_id: str) -> ApiKeyRecord | None:
        async with get_session_factory()() as session:
            return await ApiKeyRepo(session).get_record(key_id)

    return lookup
