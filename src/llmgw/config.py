"""Typed settings and configuration management."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Central gateway configuration loaded from environment and .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Server configuration
    environment: str = Field(default="development", description="Runtime environment")
    log_level: str = Field(default="INFO", description="Logging level")
    host: str = Field(default="0.0.0.0", description="Gateway bind host")  # noqa: S104
    port: int = Field(default=8000, description="Gateway bind port")
    config_dir: str = Field(default="config", description="Directory for configuration YAML files")

    # Security & Authentication
    api_key_pepper: str = Field(
        default="dev-pepper-change-in-production-min-32-chars",
        description="Pepper string for hashing tenant API keys",
    )
    admin_api_key: str = Field(
        default="adm_dev_secret_key_change_in_production",
        description="Secret key for admin API endpoints",
    )

    # Infrastructure
    database_url: str = Field(
        default="postgresql+asyncpg://llmgw:llmgw@localhost:5432/llmgw",
        description="PostgreSQL async connection URL",
    )
    db_pool_size: int = Field(default=10, description="SQLAlchemy connection pool size")
    db_max_overflow: int = Field(default=10, description="SQLAlchemy pool max overflow")
    redis_url: str = Field(
        default="redis://localhost:6379/0",
        description="Redis connection URL",
    )
    qdrant_url: str = Field(
        default="http://localhost:6333",
        description="Qdrant vector database URL",
    )
    qdrant_collection: str = Field(
        default="semantic_cache",
        description="Qdrant collection name for semantic cache",
    )
    kafka_bootstrap_servers: str = Field(
        default="localhost:19092",
        description="Kafka/Redpanda bootstrap servers",
    )

    # Gateway Engine
    embedder: str = Field(
        default="mock",
        description="Embedding model backend (mock | fastembed)",
    )
    semantic_lookup_timeout_ms: int = Field(
        default=75,
        ge=1,
        description="Hard deadline in milliseconds for semantic cache lookup (embed + Qdrant)",
    )
    fastembed_cache_path: str = Field(
        default="/opt/fastembed",
        description="Directory for cached fastembed ONNX models",
    )
    telemetry_queue_size: int = Field(
        default=10000,
        description="Bounded async queue size for telemetry events",
    )
    cache_replay_delay_ms: int = Field(
        default=0,
        ge=0,
        description="Delay between simulated SSE chunks when replaying a cache hit",
    )

    # Mock Providers
    mock_a_url: str = Field(
        default="http://localhost:9001/v1", description="Mock provider A base URL"
    )
    mock_b_url: str = Field(
        default="http://localhost:9002/v1", description="Mock provider B base URL"
    )
    mock_c_url: str = Field(
        default="http://localhost:9003/v1", description="Mock provider C base URL"
    )
    ollama_base_url: str = Field(
        default="http://localhost:11434/v1", description="Ollama / vLLM base URL"
    )

    # Real Provider API Keys
    openai_api_key: str | None = Field(default=None, description="OpenAI API Key")
    anthropic_api_key: str | None = Field(default=None, description="Anthropic API Key")
    gemini_api_key: str | None = Field(default=None, description="Google Gemini API Key")


_ENV_VAR_PATTERN = re.compile(r"\$\{(\w+)(?::-(.*?))?\}")


def settings_env(settings: Settings) -> dict[str, str]:
    """``Settings`` (env > .env > defaults) as ``UPPER_CASE`` strings for YAML expansion.

    Process env wins over ``.env``-backed settings, which win over the YAML ``:-default``.
    """
    from_settings = {k.upper(): str(v) for k, v in settings.model_dump().items() if v is not None}
    return {**from_settings, **os.environ}


def expand_env_vars(text: str, env: Mapping[str, str] | None = None) -> str:
    """Expand ${VAR:-default} or ${VAR} using ``env`` (default: the process environment)."""
    source = os.environ if env is None else env

    def _replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        default_val = match.group(2) if match.group(2) is not None else ""
        return source.get(var_name, default_val)

    return _ENV_VAR_PATTERN.sub(_replace, text)


def load_yaml_with_env(
    file_path: str | Path, env: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Load a YAML file and expand any ${VAR:-default} environment variables."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {file_path}")

    raw_text = path.read_text(encoding="utf-8")
    expanded_text = expand_env_vars(raw_text, env)
    data = yaml.safe_load(expanded_text)
    if not isinstance(data, dict):
        return {}
    return data


def load_providers_yaml(
    config_dir: str | Path = "config", env: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Load providers configuration from providers.yaml."""
    providers_path = Path(config_dir) / "providers.yaml"
    return load_yaml_with_env(providers_path, env)


def load_routing_yaml(
    config_dir: str | Path = "config", env: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Load the default tier -> fallback chain routing from routing.default.yaml."""
    return load_yaml_with_env(Path(config_dir) / "routing.default.yaml", env)


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class PromptTokenBand(_Frozen):
    """First band whose ``below`` exceeds the estimated prompt tokens wins (null = catch-all)."""

    below: int | None
    points: int


class DepthBand(_Frozen):
    """Applies when the non-system turn count is ``> over``; the highest satisfied band wins."""

    over: int
    points: int


class MaxTokensBand(_Frozen):
    """Applies when requested ``max_tokens >= at_least``; the highest satisfied band wins."""

    at_least: int
    points: int


class CodeWeights(_Frozen):
    first_block: int = 15
    extra_block: int = 5
    cap: int = 25


class KeywordWeights(_Frozen):
    points_each: int = 8
    cap: int = 24
    words: tuple[str, ...] = (
        "step by step",
        "prove",
        "derive",
        "analyze",
        "trade-offs",
        "optimize",
        "refactor",
        "debug",
        "architecture",
        "compare and contrast",
        "plan",
        "why",
    )


class ToolWeights(_Frozen):
    present: int = 15
    many_over: int = 3
    many_extra: int = 5


class ComplexityWeights(_Frozen):
    """Feature weights of the ``model: "auto"`` complexity scorer (``complexity:`` YAML block)."""

    prompt_tokens: tuple[PromptTokenBand, ...] = (
        PromptTokenBand(below=200, points=0),
        PromptTokenBand(below=1000, points=10),
        PromptTokenBand(below=4000, points=20),
        PromptTokenBand(below=None, points=30),
    )
    code: CodeWeights = CodeWeights()
    json_constraint: int = 15
    conversation_depth: tuple[DepthBand, ...] = (
        DepthBand(over=6, points=10),
        DepthBand(over=12, points=15),
    )
    keywords: KeywordWeights = KeywordWeights()
    tools: ToolWeights = ToolWeights()
    max_tokens: tuple[MaxTokensBand, ...] = (
        MaxTokensBand(at_least=1000, points=5),
        MaxTokensBand(at_least=4000, points=10),
    )


def load_complexity_weights(routing: Mapping[str, Any] | None = None) -> ComplexityWeights:
    """``ComplexityWeights`` from the ``complexity:`` block of ``routing.default.yaml``.

    Missing keys keep their defaults; unknown keys are a configuration error.
    """
    return ComplexityWeights.model_validate((routing or {}).get("complexity") or {})
