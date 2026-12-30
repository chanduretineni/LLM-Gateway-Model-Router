"""Gateway app factory: pure-ASGI middleware stack wrapping FastAPI, lifespan-owned resources."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

from llmgw.config import (
    Settings,
    load_complexity_weights,
    load_providers_yaml,
    load_routing_yaml,
    settings_env,
)
from llmgw.gateway.api import admin, chat, health, models
from llmgw.gateway.asgi import build_asgi_stack
from llmgw.gateway.asgi.auth import Authenticator
from llmgw.gateway.asgi.errors import register_exception_handlers
from llmgw.gateway.auth_keys import db_key_lookup
from llmgw.gateway.budget.pricing import PricingCatalog, db_price_loader
from llmgw.gateway.cache.exact import ExactCache
from llmgw.gateway.cache.replay import ReplayBuilder
from llmgw.gateway.pipeline import ChatPipeline
from llmgw.gateway.providers.registry import build_registry, settings_secret_getter
from llmgw.gateway.resilience.breaker import BreakerRegistry, RedisBreaker
from llmgw.gateway.resilience.failover import FailoverOrchestrator
from llmgw.gateway.routing.catalog import CatalogStore
from llmgw.gateway.routing.complexity import ComplexityScorer
from llmgw.gateway.routing.router import Router
from llmgw.gateway.tasks import BackgroundTasks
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

    env = settings_env(settings)
    registry = build_registry(
        load_providers_yaml(settings.config_dir, env),
        get_secret=settings_secret_getter(settings),
    )
    app.state.registry = registry
    routing = load_routing_yaml(settings.config_dir, env)
    tiers = routing.get("tiers") or {}
    scorer = ComplexityScorer(load_complexity_weights(routing))
    tasks = BackgroundTasks()
    app.state.tasks = tasks
    breaker = RedisBreaker(
        app.state.redis, BreakerRegistry.from_providers(registry, app.state.breaker_overrides)
    )
    app.state.breaker = breaker
    app.state.pipeline = ChatPipeline(
        router=Router(
            tiers, registry, CatalogStore(db_price_loader(app.state.session_factory)), scorer
        ),
        orchestrator=FailoverOrchestrator(registry),
        pricing=PricingCatalog(db_price_loader(app.state.session_factory)),
        tasks=tasks,
        breaker=breaker,
        exact_cache=ExactCache(app.state.redis),
        replay=ReplayBuilder(settings.cache_replay_delay_ms),
    )
    logger.info("gateway_started", providers=registry.names(), skipped=registry.skipped)
    try:
        yield
    finally:
        await tasks.drain(timeout=5.0)
        await registry.aclose()
        await app.state.health_client.aclose()
        await app.state.redis.aclose()
        await engine.dispose()
        logger.info("gateway_stopped")


def create_app(
    settings: Settings | None = None, *, breaker_overrides: Mapping[str, Any] | None = None
) -> GatewayApp:
    """``breaker_overrides`` shortens breaker thresholds for every provider (chaos tests)."""
    settings = settings or Settings()
    app = GatewayApp(title="LLM Gateway Router", lifespan=lifespan, redoc_url=None)
    app.state.settings = settings
    app.state.breaker_overrides = breaker_overrides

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
    app.include_router(chat.router)
    app.include_router(admin.router)
    return app
