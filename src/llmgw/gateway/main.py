"""Gateway app factory: pure-ASGI middleware stack wrapping FastAPI, lifespan-owned resources."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

from llmgw.config import Settings
from llmgw.gateway.api import admin, health, models
from llmgw.gateway.asgi import build_asgi_stack
from llmgw.gateway.asgi.auth import Authenticator
from llmgw.gateway.asgi.errors import register_exception_handlers
from llmgw.gateway.auth_keys import db_key_lookup
from llmgw.gateway.tenancy import PolicyStore, db_policy_loader
from llmgw.shared.db.session import create_engine, create_session_factory
from llmgw.shared.logging import configure_logging, get_logger

logger = get_logger(__name__)


class GatewayApp(FastAPI):
    """FastAPI app whose whole ASGI stack is wrapped by the pure-ASGI middleware chain."""

    def build_middleware_stack(self) -> ASGIApp:
        return build_asgi_stack(super().build_middleware_stack(), self.state.authenticator)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    configure_logging(settings.log_level)
    engine = create_engine(settings.database_url, settings)
    app.state.engine = engine
    app.state.session_factory = create_session_factory(engine)
    app.state.redis = Redis.from_url(
        settings.redis_url, socket_connect_timeout=1.0, socket_timeout=2.0
    )
    app.state.health_client = httpx.AsyncClient(timeout=1.5)
    logger.info("gateway_started")
    try:
        yield
    finally:
        await app.state.health_client.aclose()
        await app.state.redis.aclose()
        await engine.dispose()
        logger.info("gateway_stopped")


def create_app(settings: Settings | None = None) -> GatewayApp:
    settings = settings or Settings()
    app = GatewayApp(title="LLM Gateway Router", lifespan=lifespan, redoc_url=None)
    app.state.settings = settings

    def get_session_factory() -> async_sessionmaker[AsyncSession]:
        factory: async_sessionmaker[AsyncSession] = app.state.session_factory
        return factory

    # Built eagerly (the middleware stack is created before lifespan runs); they resolve the
    # lifespan-owned session factory lazily on each call.
    policy_store = PolicyStore(db_policy_loader(get_session_factory))
    app.state.policy_store = policy_store
    app.state.authenticator = Authenticator(
        pepper=settings.api_key_pepper,
        admin_api_key=settings.admin_api_key,
        key_lookup=db_key_lookup(get_session_factory),
        policy_store=policy_store,
    )

    register_exception_handlers(app)
    app.include_router(health.router)
    app.include_router(models.router)
    app.include_router(admin.router)
    return app
