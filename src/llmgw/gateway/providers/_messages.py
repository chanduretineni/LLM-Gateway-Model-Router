"""OpenAI-shaped message normalization shared by the non-OpenAI adapters (Anthropic, Gemini)."""

from __future__ import annotations

from typing import Any

from llmgw.gateway.providers.base import UpstreamRequest
from llmgw.gateway.providers.errors import UnsupportedFeatureError


def reject_tools(request: UpstreamRequest, provider_label: str) -> None:
    """Tool calling is not translated for this provider; fail fast with a 400 (§4.5)."""
    if request.tools or any(
        m.get("role") == "tool" or m.get("tool_calls") for m in request.messages
    ):
        raise UnsupportedFeatureError(f"tool calling is not supported by {provider_label}")


def _text_of(content: Any, provider_label: str) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for part in content:
            if not isinstance(part, dict) or part.get("type") != "text":
                raise UnsupportedFeatureError(
                    f"only text content parts are supported by {provider_label}"
                )
            parts.append(str(part.get("text", "")))
        return "".join(parts)
    raise UnsupportedFeatureError(f"unsupported message content for {provider_label}")


def split_system(
    messages: list[dict[str, Any]], provider_label: str
) -> tuple[str | None, list[tuple[str, str]]]:
    """Return (joined system text or None, [(role, text)] for the user/assistant turns)."""
    system: list[str] = []
    turns: list[tuple[str, str]] = []
    for message in messages:
        role = message.get("role")
        text = _text_of(message.get("content"), provider_label)
        if role in ("system", "developer"):
            system.append(text)
        elif role in ("user", "assistant"):
            turns.append((role, text))
        else:
            raise UnsupportedFeatureError(f"unsupported message role for {provider_label}")
    return ("\n\n".join(system) if system else None), turns
