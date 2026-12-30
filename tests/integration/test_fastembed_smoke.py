"""Smoke test for real FastEmbed ONNX embedding model (P2-T04)."""

from __future__ import annotations

import math
from pathlib import Path

import pytest

from llmgw.gateway.cache.embedder import FastEmbedEmbedder

pytestmark = [pytest.mark.integration, pytest.mark.slow]


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(x * x for x in b))
    return dot / (norm_a * norm_b)


@pytest.mark.asyncio
async def test_fastembed_real_model_similarity(tmp_path: Path) -> None:
    embedder = FastEmbedEmbedder(cache_dir=str(tmp_path / "fastembed"))
    await embedder.warm_up()

    text_base = "What is the capital of France?"
    text_near_duplicate = "What is the capital city of France?"
    text_paraphrase = "Which city serves as France's capital?"
    text_unrelated = "Quantum physics semiconductor fabrication and lithography"

    vecs = await embedder.embed([text_base, text_near_duplicate, text_paraphrase, text_unrelated])
    assert len(vecs) == 4
    for vec in vecs:
        assert len(vec) == 384

    sim_near_dup = cosine(vecs[0], vecs[1])
    sim_paraphrase = cosine(vecs[0], vecs[2])
    sim_unrelated = cosine(vecs[0], vecs[3])

    print(
        f"\nObserved BAAI/bge-small-en-v1.5 similarities:\n"
        f"  Base vs Near-duplicate: {sim_near_dup:.4f}\n"
        f"  Base vs Paraphrase:     {sim_paraphrase:.4f}\n"
        f"  Base vs Unrelated:      {sim_unrelated:.4f}\n"
    )

    assert sim_near_dup >= 0.94, f"Near duplicate similarity {sim_near_dup:.4f} < 0.94"
    assert sim_paraphrase >= 0.85, f"Paraphrase similarity {sim_paraphrase:.4f} < 0.85"
    assert sim_unrelated < 0.7, f"Unrelated similarity {sim_unrelated:.4f} >= 0.7"
