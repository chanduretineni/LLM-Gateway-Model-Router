"""Unit tests for configuration and settings."""

from __future__ import annotations

from pathlib import Path

import pytest

from llmgw.config import Settings, expand_env_vars, load_yaml_with_env


def test_settings_defaults() -> None:
    """Test that default settings match expected values."""
    settings = Settings(_env_file=None)
    assert settings.environment == "development"
    assert settings.log_level == "INFO"
    assert settings.host == "0.0.0.0"
    assert settings.port == 8000
    assert settings.embedder == "mock"
    assert settings.telemetry_queue_size == 10000
    assert "postgresql" in settings.database_url
    assert "redis" in settings.redis_url
    assert "6333" in settings.qdrant_url
    assert "19092" in settings.kafka_bootstrap_servers
    assert settings.mock_a_url == "http://localhost:9001/v1"
    assert settings.mock_b_url == "http://localhost:9002/v1"
    assert settings.mock_c_url == "http://localhost:9003/v1"
    assert settings.openai_api_key is None


def test_settings_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that environment variables override settings defaults."""
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("PORT", "9000")
    monkeypatch.setenv("EMBEDDER", "fastembed")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-key")

    settings = Settings(_env_file=None)
    assert settings.log_level == "DEBUG"
    assert settings.port == 9000
    assert settings.embedder == "fastembed"
    assert settings.openai_api_key == "sk-test-key"


def test_expand_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test environment variable expansion in strings."""
    monkeypatch.setenv("TEST_HOST", "myhost")
    monkeypatch.setenv("TEST_PORT", "1234")

    # Defined variable with default
    assert expand_env_vars("${TEST_HOST:-fallback}") == "myhost"
    # Defined variable without default
    assert expand_env_vars("http://${TEST_HOST}:${TEST_PORT}/api") == "http://myhost:1234/api"
    # Undefined variable with default
    assert expand_env_vars("${UNSET_VAR:-default_val}") == "default_val"
    # Undefined variable without default
    assert expand_env_vars("${UNSET_VAR}") == ""
    # Plain text without variables
    assert expand_env_vars("plain_string") == "plain_string"


def test_load_yaml_with_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test loading and expanding YAML files."""
    monkeypatch.setenv("MOCK_URL", "http://custom-mock:9001/v1")

    yaml_file = tmp_path / "providers.yaml"
    yaml_file.write_text(
        """
providers:
  mock-a:
    type: openai_compat
    base_url: "${MOCK_URL:-http://default:9001/v1}"
    enabled: true
  mock-b:
    type: openai_compat
    base_url: "${UNSET_URL:-http://fallback:9002/v1}"
    enabled: false
""",
        encoding="utf-8",
    )

    data = load_yaml_with_env(yaml_file)
    assert "providers" in data
    assert data["providers"]["mock-a"]["base_url"] == "http://custom-mock:9001/v1"
    assert data["providers"]["mock-a"]["enabled"] is True
    assert data["providers"]["mock-b"]["base_url"] == "http://fallback:9002/v1"
    assert data["providers"]["mock-b"]["enabled"] is False


def test_load_yaml_file_not_found() -> None:
    """Test that missing YAML file raises FileNotFoundError."""
    with pytest.raises(FileNotFoundError):
        load_yaml_with_env("non_existent_file.yaml")
