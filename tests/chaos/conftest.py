"""Chaos fixtures: shortened breaker thresholds (``CHAOS_BREAKER``), clean mocks, clean ``cb:*``."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable

import pytest_asyncio
from redis.asyncio import Redis

from tests.conftest import MockControl
from tests.gateway_harness import CHAOS_BREAKER, Gateway, running_gateway, served_gateway


@pytest_asyncio.fixture
async def mocks(
    mock_control: Callable[[str], MockControl],
) -> tuple[MockControl, MockControl]:
    a, b = mock_control("mock-a"), mock_control("mock-b")
    await a.reset()
    await b.reset()
    return a, b


@pytest_asyncio.fixture
async def chaos_gateway(seeded_database_url: str, test_redis_url: str) -> AsyncIterator[Gateway]:
    async with running_gateway(seeded_database_url, test_redis_url, breaker=CHAOS_BREAKER) as gw:
        yield gw


@pytest_asyncio.fixture
async def chaos_served_gateway(
    seeded_database_url: str, test_redis_url: str
) -> AsyncIterator[Gateway]:
    async with served_gateway(seeded_database_url, test_redis_url, breaker=CHAOS_BREAKER) as gw:
        yield gw


@pytest_asyncio.fixture
async def redis(test_redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(test_redis_url)
    try:
        yield client
    finally:
        await client.aclose()
