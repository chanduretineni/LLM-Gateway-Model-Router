"""Shared fixtures.

Integration tests never touch the dev database: ``DATABASE_URL`` (env > .env > default, so
host-port overrides such as 5434 are honoured) is only used to derive an admin URL (database
``postgres``) and a test URL (database ``llmgw_test``), which is created if missing and
migrated to Alembic ``head``.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
import pytest_asyncio
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from llmgw.config import Settings
from llmgw.shared.db.session import create_engine, create_session_factory

TEST_DB_NAME = "llmgw_test"
TEST_REDIS_DB = 15


def _asyncpg_dsn(url: str, database: str) -> str:
    return (
        make_url(url)
        .set(drivername="postgresql", database=database)
        .render_as_string(hide_password=False)
    )


async def _ensure_database(admin_dsn: str, name: str) -> None:
    conn = await asyncpg.connect(admin_dsn)
    try:
        exists = await conn.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", name)
        if not exists:
            await conn.execute(f'CREATE DATABASE "{name}"')
    finally:
        await conn.close()


@pytest.fixture(scope="session")
def test_database_url() -> str:
    """Create/reuse ``llmgw_test`` next to the configured DB and migrate it to head."""
    dev_url = Settings().database_url
    asyncio.run(_ensure_database(_asyncpg_dsn(dev_url, "postgres"), TEST_DB_NAME))

    test_url = make_url(dev_url).set(database=TEST_DB_NAME).render_as_string(hide_password=False)
    subprocess.run(  # noqa: S603
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        check=True,
        cwd=Path(__file__).resolve().parent.parent,
        env={**os.environ, "DATABASE_URL": test_url},
    )
    return test_url


@pytest.fixture(scope="session")
def test_redis_url() -> str:
    """Configured ``REDIS_URL`` (honours host-port overrides) pointed at throw-away DB 15."""
    return f"{Settings().redis_url.rsplit('/', 1)[0]}/{TEST_REDIS_DB}"


@pytest_asyncio.fixture
async def db_session(test_database_url: str) -> AsyncIterator[AsyncSession]:
    """Session inside an outer transaction that is always rolled back (savepoint mode)."""
    engine = create_engine(test_database_url)
    try:
        async with engine.connect() as conn:
            outer = await conn.begin()
            session = create_session_factory(engine)(
                bind=conn, join_transaction_mode="create_savepoint"
            )
            try:
                yield session
            finally:
                await session.close()
                await outer.rollback()
    finally:
        await engine.dispose()


class MockControl:
    """Client for one mock provider's fault-injection control plane."""

    def __init__(self, name: str, v1_url: str, client: httpx.AsyncClient) -> None:
        self.name = name
        self.v1_url = v1_url.rstrip("/")
        self.base_url = self.v1_url.removesuffix("/v1")
        self._client = client

    async def set_faults(self, **config: Any) -> dict[str, Any]:
        """Replace the whole fault config (unspecified fields return to defaults)."""
        resp = await self._client.put(f"{self.base_url}/__faults", json=config)
        resp.raise_for_status()
        out: dict[str, Any] = resp.json()
        return out

    async def reset(self) -> None:
        (await self._client.post(f"{self.base_url}/__faults/reset")).raise_for_status()

    async def stats(self) -> dict[str, Any]:
        resp = await self._client.get(f"{self.base_url}/__stats")
        resp.raise_for_status()
        out: dict[str, Any] = resp.json()
        return out


@pytest_asyncio.fixture
async def mock_control() -> AsyncIterator[Callable[[str], MockControl]]:
    """``mock_control("mock-a")`` -> control client; every touched mock is reset on teardown."""
    settings = Settings()
    urls = {
        "mock-a": settings.mock_a_url,
        "mock-b": settings.mock_b_url,
        "mock-c": settings.mock_c_url,
    }
    controls: dict[str, MockControl] = {}
    async with httpx.AsyncClient(timeout=5.0) as client:

        def factory(provider: str) -> MockControl:
            if provider not in controls:
                controls[provider] = MockControl(provider, urls[provider], client)
            return controls[provider]

        try:
            yield factory
        finally:
            for control in controls.values():
                await control.reset()
