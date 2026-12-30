"""ProviderRegistry built from the real ``config/providers.yaml`` (no network)."""

from __future__ import annotations

from pathlib import Path

import pytest

from llmgw.config import load_providers_yaml
from llmgw.gateway.providers.anthropic import AnthropicAdapter
from llmgw.gateway.providers.gemini import GeminiAdapter
from llmgw.gateway.providers.ollama import OllamaAdapter
from llmgw.gateway.providers.openai_compat import OpenAICompatAdapter
from llmgw.gateway.providers.registry import (
    ProviderConfigError,
    UnknownProviderError,
    build_registry,
)

CONFIG_DIR = Path(__file__).resolve().parents[2] / "config"


def providers_config() -> dict:  # type: ignore[type-arg]
    return load_providers_yaml(CONFIG_DIR)


async def test_mocks_and_keyless_ollama_active_real_providers_skipped_without_keys() -> None:
    registry = build_registry(providers_config(), get_secret=lambda _name: None)
    try:
        assert registry.names() == ["mock-a", "mock-b", "mock-c", "ollama"]
        assert registry.skipped == {
            "openai": "missing OPENAI_API_KEY",
            "anthropic": "missing ANTHROPIC_API_KEY",
            "gemini": "missing GEMINI_API_KEY",
        }
        assert isinstance(registry.get("mock-a"), OpenAICompatAdapter)
        assert "openai" not in registry
        with pytest.raises(UnknownProviderError):
            registry.get("openai")
        spec = registry.spec("mock-a")
        assert (spec.timeouts.connect, spec.timeouts.ttft) == (2.0, 10.0)
    finally:
        await registry.aclose()


async def test_openai_activates_when_its_key_is_present_and_url_env_expands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MOCK_A_URL", "http://localhost:9999/v1")
    registry = build_registry(
        providers_config(),
        get_secret=lambda name: "sk-x" if name == "OPENAI_API_KEY" else None,
    )
    try:
        assert "openai" in registry
        assert registry.spec("mock-a").base_url == "http://localhost:9999/v1"
    finally:
        await registry.aclose()


async def test_disabled_provider_is_skipped_and_unknown_type_rejected() -> None:
    config = {
        "providers": {
            "off": {"type": "openai_compat", "base_url": "http://x/v1", "enabled": False},
            "weird": {"type": "nope", "base_url": "http://x/v1"},
        }
    }
    with pytest.raises(ProviderConfigError):
        build_registry(config)
    registry = build_registry({"providers": {"off": config["providers"]["off"]}})
    assert registry.skipped == {"off": "disabled"} and registry.names() == []


async def test_anthropic_and_gemini_activate_with_keys_and_have_no_tool_support() -> None:
    keys = {"ANTHROPIC_API_KEY": "a", "GEMINI_API_KEY": "g"}
    registry = build_registry(providers_config(), get_secret=keys.get)
    try:
        assert isinstance(registry.get("anthropic"), AnthropicAdapter)
        assert isinstance(registry.get("gemini"), GeminiAdapter)
        assert registry.get("anthropic").supports_tools is False
        assert registry.get("gemini").supports_tools is False
        assert registry.get("mock-a").supports_tools is True
    finally:
        await registry.aclose()


async def test_ollama_type_is_supported_and_clients_are_closed() -> None:
    registry = build_registry({"providers": {"local": {"type": "ollama"}}})
    adapter = registry.get("local")
    assert isinstance(adapter, OllamaAdapter)
    clients = list(registry._clients)
    await registry.aclose()
    assert all(c.is_closed for c in clients)
