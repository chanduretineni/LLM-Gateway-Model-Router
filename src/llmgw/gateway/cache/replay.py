"""Replay of a ``CacheEntryV1`` as a JSON completion or a simulated SSE stream (§7.5 shape)."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator
from itertools import batched
from typing import Any

from llmgw.gateway.api.headers import format_cost_usd
from llmgw.gateway.api.schemas import (
    ChatChoice,
    ChatChoiceMessage,
    ChatCompletionResponse,
    Usage,
)
from llmgw.gateway.api.sse import (
    DONE,
    completion_chunk,
    encode_chunk,
    encode_comment,
)
from llmgw.gateway.cache.exact import CacheEntryV1

WORDS_PER_CHUNK = 4
_WORD = re.compile(r"\S+\s*|\s+")  # pieces concatenate back to the exact text


def _usage(entry: CacheEntryV1) -> dict[str, int]:
    return {
        "prompt_tokens": entry.prompt_tokens,
        "completion_tokens": entry.completion_tokens,
        "total_tokens": entry.prompt_tokens + entry.completion_tokens,
    }


class ReplayBuilder:
    def __init__(self, delay_ms: int = 0) -> None:
        self._delay_s = delay_ms / 1000

    @staticmethod
    def json_body(entry: CacheEntryV1, completion_id: str, created: int) -> dict[str, Any]:
        """Same content as the origin response, with a fresh ``id`` / ``created``."""
        body = ChatCompletionResponse(
            id=completion_id,
            created=created,
            model=entry.model,
            choices=[
                ChatChoice(
                    message=ChatChoiceMessage(content=entry.text),
                    finish_reason=entry.finish_reason,
                )
            ],
            usage=Usage(**_usage(entry)),
        )
        return body.model_dump(mode="json", exclude_none=True)

    async def sse(
        self, entry: CacheEntryV1, completion_id: str, created: int, *, include_usage: bool
    ) -> AsyncIterator[bytes]:
        """role chunk, 4-word content chunks, finish chunk, [usage chunk], cost comment, DONE."""

        def frame(
            delta: dict[str, Any] | None,
            finish: str | None = None,
            usage: dict[str, int] | None = None,
        ) -> bytes:
            return encode_chunk(
                completion_chunk(completion_id, created, entry.model, delta, finish, usage)
            )

        yield frame({"role": "assistant", "content": ""})
        for words in batched(_WORD.findall(entry.text), WORDS_PER_CHUNK):
            if self._delay_s:
                await asyncio.sleep(self._delay_s)
            yield frame({"content": "".join(words)})
        yield frame({}, entry.finish_reason)
        if include_usage:
            yield frame(None, usage=_usage(entry))
        yield encode_comment(f"gateway-cost-usd={format_cost_usd(0)}")
        yield DONE
