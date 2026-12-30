"""Provider registry: builds adapters from ``config/providers.yaml``; owns httpx clients."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from llmgw.config import Settings
from llmgw.gateway.providers.anthropic import AnthropicAdapter
from llmgw.gateway.providers.base import HopTimeouts, ProviderAdapter
from llmgw.gateway.providers.gemini import GeminiAdapter
from llmgw.gateway.providers.ollama import DEFAULT_OLLAMA_BASE_URL, OllamaAdapter
from llmgw.gateway.providers.openai_compat import OpenAICompatAdapter
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

_FALLBACK_TIMEOUTS = {"connect_s": 2.0, "ttft_s": 10.0, "read_idle_s": 30.0, "total_s": 60.0}


class UnknownProviderError(KeyError):
    """No active provider with this name (unknown, disabled, or missing its API key)."""


class ProviderConfigError(ValueError):
    """``providers.yaml`` is invalid."""


@dataclass(frozen=True, slots=True)
class ProviderSpec:
    name: str
    type: str
    base_url: str
    api_key_env: str | None
    timeouts: HopTimeouts
    raw: Mapping[str, Any]  # the provider's full YAML entry (breaker settings etc.)


AdapterFactory = Callable[[ProviderSpec, httpx.AsyncClient, str | None], ProviderAdapter]


def _openai_compat(
    spec: ProviderSpec, client: httpx.AsyncClient, key: str | None
) -> ProviderAdapter:
    return OpenAICompatAdapter(spec.name, base_url=spec.base_url, client=client, api_key=key)


def _ollama(spec: ProviderSpec, client: httpx.AsyncClient, key: str | None) -> ProviderAdapter:
    return OllamaAdapter(
        spec.name, client=client, base_url=spec.base_url or DEFAULT_OLLAMA_BASE_URL
    )


def _anthropic(spec: ProviderSpec, client: httpx.AsyncClient, key: str | None) -> ProviderAdapter:
    return AnthropicAdapter(spec.name, base_url=spec.base_url, client=client, api_key=key)


def _gemini(spec: ProviderSpec, client: httpx.AsyncClient, key: str | None) -> ProviderAdapter:
    return GeminiAdapter(spec.name, base_url=spec.base_url, client=client, api_key=key)


ADAPTER_FACTORIES: dict[str, AdapterFactory] = {
    "openai_compat": _openai_compat,
    "ollama": _ollama,
    "anthropic": _anthropic,
    "gemini": _gemini,
}


def default_client() -> httpx.AsyncClient:
    """One pooled client per provider (§10.2)."""
    return httpx.AsyncClient(
        limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        http2=False,
    )


def settings_secret_getter(settings: Settings) -> Callable[[str], str | None]:
    """Resolve ``api_key_env`` from the process env first, then from ``Settings`` (.env file)."""

    def get(name: str) -> str | None:
        return os.environ.get(name) or getattr(settings, name.lower(), None) or None

    return get


class ProviderRegistry:
    def __init__(self) -> None:
        self._adapters: dict[str, ProviderAdapter] = {}
        self._specs: dict[str, ProviderSpec] = {}
        self._clients: list[httpx.AsyncClient] = []
        self.skipped: dict[str, str] = {}

    def get(self, name: str) -> ProviderAdapter:
        try:
            return self._adapters[name]
        except KeyError:
            raise UnknownProviderError(name) from None

    def spec(self, name: str) -> ProviderSpec:
        try:
            return self._specs[name]
        except KeyError:
            raise UnknownProviderError(name) from None

    def names(self) -> list[str]:
        return list(self._adapters)

    def __contains__(self, name: object) -> bool:
        return name in self._adapters

    async def aclose(self) -> None:
        for client in self._clients:
            await client.aclose()
        self._clients.clear()


def _timeouts(defaults: Mapping[str, Any], overrides: Mapping[str, Any]) -> HopTimeouts:
    merged = {**_FALLBACK_TIMEOUTS, **defaults, **overrides}
    return HopTimeouts(
        connect=float(merged["connect_s"]),
        ttft=float(merged["ttft_s"]),
        read_idle=float(merged["read_idle_s"]),
        total=float(merged["total_s"]),
    )


def build_registry(
    config: Mapping[str, Any],
    *,
    get_secret: Callable[[str], str | None] = os.environ.get,
    client_factory: Callable[[], httpx.AsyncClient] = default_client,
) -> ProviderRegistry:
    """Instantiate every active provider. A provider is active iff ``enabled`` (default true)
    and (no ``api_key_env`` or that secret is present); others are recorded in ``skipped``."""
    registry = ProviderRegistry()
    defaults = (config.get("defaults") or {}).get("timeouts") or {}
    for name, entry in (config.get("providers") or {}).items():
        if not entry.get("enabled", True):
            registry.skipped[name] = "disabled"
            continue
        key_env = entry.get("api_key_env")
        api_key = get_secret(key_env) if key_env else None
        if key_env and not api_key:
            registry.skipped[name] = f"missing {key_env}"
            logger.info("provider_skipped", provider=name, reason="missing_api_key")
            continue
        ptype = entry.get("type")
        factory = ADAPTER_FACTORIES.get(ptype)
        if factory is None:
            raise ProviderConfigError(f"provider '{name}': unknown type {ptype!r}")
        spec = ProviderSpec(
            name=name,
            type=ptype,
            base_url=str(entry.get("base_url") or ""),
            api_key_env=key_env,
            timeouts=_timeouts(defaults, entry.get("timeouts") or {}),
            raw=entry,
        )
        client = client_factory()
        registry._clients.append(client)
        registry._adapters[name] = factory(spec, client, api_key)
        registry._specs[name] = spec
    return registry
