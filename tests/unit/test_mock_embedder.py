"""Tests for MockEmbedder deterministic hashing and cosine invariants (P2-T04)."""

from __future__ import annotations

import math

import pytest

from llmgw.gateway.cache.embedder import EMBED_DIM, MockEmbedder


def cosine(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


@pytest.fixture
def embedder() -> MockEmbedder:
    return MockEmbedder()


def test_embed_dimension_and_normalization(embedder: MockEmbedder) -> None:
    vecs = embedder.embed_sync(["Hello world", "What is the capital of France?"])
    assert len(vecs) == 2
    for vec in vecs:
        assert len(vec) == EMBED_DIM
        norm = math.sqrt(sum(x * x for x in vec))
        assert math.isclose(norm, 1.0, rel_tol=1e-5)


@pytest.mark.asyncio
async def test_async_embed_matches_sync(embedder: MockEmbedder) -> None:
    texts = ["Test query", "Another query"]
    sync_res = embedder.embed_sync(texts)
    async_res = await embedder.embed(texts)
    assert sync_res == async_res


@pytest.mark.parametrize(
    ("text_a", "text_b", "label"),
    [
        ("What is the capital of France?", "what is THE Capital of france?", "case"),
        ("Hello, world!", "Hello world", "punctuation"),
        ("fast cat", "cat fast", "word_order"),
        ("What is the capital of France?", "capital France", "stop_words"),
        (
            "The quick brown fox jumps over the lazy dog.",
            "quick brown fox jumps lazy dog",
            "stop_words_sentence",
        ),
    ],
)
def test_mock_embedder_invariants_high_similarity(
    embedder: MockEmbedder, text_a: str, text_b: str, label: str
) -> None:
    v_a, v_b = embedder.embed_sync([text_a, text_b])
    sim = cosine(v_a, v_b)
    assert sim >= 0.95, f"{label} similarity was {sim:.4f} < 0.95"


def test_mock_embedder_unrelated_low_similarity(embedder: MockEmbedder) -> None:
    text_a = "What is the capital of France?"
    text_b = "Quantum physics semiconductor fabrication lithography"
    v_a, v_b = embedder.embed_sync([text_a, text_b])
    sim = cosine(v_a, v_b)
    assert sim < 0.5, f"Unrelated similarity was {sim:.4f} >= 0.5"


def test_empty_and_all_stopword_handling(embedder: MockEmbedder) -> None:
    vecs = embedder.embed_sync(["", "   ", "the and or of"])
    assert len(vecs) == 3
    for vec in vecs:
        assert len(vec) == EMBED_DIM
        norm = math.sqrt(sum(x * x for x in vec))
        assert math.isclose(norm, 1.0, rel_tol=1e-5)
