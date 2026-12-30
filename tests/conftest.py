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
from collections.abc import AsyncIterator
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from llmgw.config import Settings
from llmgw.shared.db.session import create_engine, create_session_factory

TEST_DB_NAME = "llmgw_test"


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
