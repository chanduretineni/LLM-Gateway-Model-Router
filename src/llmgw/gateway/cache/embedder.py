"""Embedding models for semantic cache: FastEmbed (ONNX) and deterministic MockEmbedder."""

from __future__ import annotations

import asyncio
import hashlib
import math
import os
import re
from collections.abc import Sequence
from typing import Any, Protocol

STOP_WORDS = frozenset(
    {
        "a",
        "about",
        "above",
        "after",
        "again",
        "against",
        "all",
        "am",
        "an",
        "and",
        "any",
        "are",
        "aren",
        "as",
        "at",
        "be",
        "because",
        "been",
        "before",
        "being",
        "below",
        "between",
        "both",
        "but",
        "by",
        "can",
        "could",
        "did",
        "do",
        "does",
        "doing",
        "down",
        "during",
        "each",
        "few",
        "for",
        "from",
        "further",
        "had",
        "has",
        "have",
        "having",
        "he",
        "her",
        "here",
        "hers",
        "herself",
        "him",
        "himself",
        "his",
        "how",
        "i",
        "if",
        "in",
        "into",
        "is",
        "isn",
        "it",
        "its",
        "itself",
        "just",
        "me",
        "more",
        "most",
        "my",
        "myself",
        "no",
        "nor",
        "not",
        "now",
        "of",
        "off",
        "on",
        "once",
        "only",
        "or",
        "other",
        "our",
        "ours",
        "ourselves",
        "out",
        "over",
        "own",
        "same",
        "she",
        "should",
        "so",
        "some",
        "such",
        "than",
        "that",
        "the",
        "their",
        "theirs",
        "them",
        "themselves",
        "then",
        "there",
        "these",
        "they",
        "this",
        "those",
        "through",
        "to",
        "too",
        "under",
        "until",
        "up",
        "very",
        "was",
        "wasn",
        "we",
        "were",
        "what",
        "when",
        "where",
        "which",
        "while",
        "who",
        "whom",
        "why",
        "with",
        "would",
        "you",
        "your",
        "yours",
        "yourself",
        "yourselves",
        "tell",
        "show",
        "give",
        "please",
        "explain",
        "describe",
        "list",
    }
)

_WORD_PATTERN = re.compile(r"\w+")
EMBED_DIM = 384
FASTEMBED_MODEL_NAME = "BAAI/bge-small-en-v1.5"


class Embedder(Protocol):
    """Embedder protocol for semantic cache."""

    async def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


class MockEmbedder:
    """Deterministic signed feature hashing into 384 dimensions with stop-word filtering."""

    def embed_sync(self, texts: Sequence[str]) -> list[list[float]]:
        results: list[list[float]] = []
        for text in texts:
            tokens = _WORD_PATTERN.findall(text.lower())
            filtered = [t for t in tokens if t not in STOP_WORDS]
            if not filtered and tokens:
                filtered = tokens
            vec = [0.0] * EMBED_DIM
            if not filtered:
                vec[0] = 1.0
                results.append(vec)
                continue
            for t in filtered:
                digest = hashlib.sha256(t.encode("utf-8")).digest()
                idx = int.from_bytes(digest[:4], "big") % EMBED_DIM
                sign = 1.0 if digest[4] % 2 == 0 else -1.0
                vec[idx] += sign
            norm = math.sqrt(sum(x * x for x in vec))
            if norm > 0:
                results.append([x / norm for x in vec])
            else:
                vec[0] = 1.0
                results.append(vec)
        return results

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return self.embed_sync(texts)


class FastEmbedEmbedder:
    """ONNX-based embedding with BAAI/bge-small-en-v1.5 (lazy singleton, async via to_thread)."""

    def __init__(self, cache_dir: str | None = None) -> None:
        self._cache_dir = cache_dir or os.getenv("FASTEMBED_CACHE_PATH", "/opt/fastembed")
        self._model: Any = None

    def _get_model(self) -> Any:
        if self._model is None:
            from fastembed import TextEmbedding

            self._model = TextEmbedding(
                model_name=FASTEMBED_MODEL_NAME,
                cache_dir=self._cache_dir,
            )
        return self._model

    def embed_sync(self, texts: Sequence[str]) -> list[list[float]]:
        model = self._get_model()
        return [list(vec) for vec in model.embed(texts)]

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return await asyncio.to_thread(self.embed_sync, texts)

    async def warm_up(self) -> None:
        """Warm up model in background thread."""
        await asyncio.to_thread(self._get_model)


def get_embedder(name: str, cache_dir: str | None = None) -> Embedder:
    if name == "fastembed":
        return FastEmbedEmbedder(cache_dir=cache_dir)
    if name == "mock":
        return MockEmbedder()
    raise ValueError(f"Unknown embedder: {name!r} (expected 'fastembed' or 'mock')")
