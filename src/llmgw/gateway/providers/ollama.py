"""Ollama (and vLLM-style) endpoint: OpenAI-compatible, no auth header, local default URL."""

from __future__ import annotations

from typing import ClassVar

import httpx

from llmgw.gateway.providers.openai_compat import OpenAICompatAdapter

DEFAULT_OLLAMA_BASE_URL = "http://localhost:11434/v1"


class OllamaAdapter(OpenAICompatAdapter):
    provider_type: ClassVar[str] = "ollama"

    def __init__(
        self,
        name: str,
        *,
        client: httpx.AsyncClient,
        base_url: str = DEFAULT_OLLAMA_BASE_URL,
    ) -> None:
        super().__init__(name, base_url=base_url, client=client, api_key=None)
