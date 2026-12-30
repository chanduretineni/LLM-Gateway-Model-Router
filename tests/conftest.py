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
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
import pytest_asyncio
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from llmgw.config import Settings
from llmgw.shared.db.seed import seed_catalog
from llmgw.shared.db.session import create_engine, create_session_factory
from tests.gateway_harness import CHAOS_BREAKER, Gateway, running_gateway, wait_until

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
def seeded_database_url(test_database_url: str) -> str:
    """``test_database_url`` with the ``model_catalog`` pricing seed upserted."""

    async def _seed() -> None:
        engine = create_engine(test_database_url)
        try:
            async with create_session_factory(engine)() as session, session.begin():
                await seed_catalog(session)
        finally:
            await engine.dispose()

    asyncio.run(_seed())
    return test_database_url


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


@pytest_asyncio.fixture
async def two_gateways(
    seeded_database_url: str, test_redis_url: str
) -> AsyncIterator[tuple[Gateway, Gateway]]:
    """Two independent ``create_app()`` instances (replicas) sharing Redis, Postgres and mocks."""
    async with (
        running_gateway(
            seeded_database_url, test_redis_url, breaker=CHAOS_BREAKER, reset_breakers=True
        ) as first,
        running_gateway(
            seeded_database_url, test_redis_url, breaker=CHAOS_BREAKER, reset_breakers=False
        ) as second,
    ):
        yield first, second


WaitForBreakerState = Callable[..., Awaitable[None]]


@pytest.fixture
def wait_for_breaker_state() -> WaitForBreakerState:
    """``await wait_for_breaker_state(gateway, "mock-a", "OPEN", timeout=10, drive=None)``.

    Polls ``GET /admin/v1/breakers`` (never a bare sleep). OPEN -> HALF_OPEN -> CLOSED only
    advances on traffic, so pass ``drive`` (an async callable) to send a request per poll.
    """

    async def wait(
        gateway: Gateway,
        provider: str,
        state: str,
        timeout: float = 10.0,  # noqa: ASYNC109
        drive: Callable[[], Awaitable[object]] | None = None,
    ) -> None:
        async def reached() -> bool:
            if drive is not None:
                await drive()
            return (await gateway.breaker(provider))["state"] == state

        try:
            await wait_until(reached, timeout=timeout, interval=0.1)
        except TimeoutError:
            last = await gateway.breaker(provider)
            raise AssertionError(f"{provider} breaker never reached {state}: {last}") from None

    return wait
