"""Latency gate for the complexity scorer (CI may set ``PERF_SLACK=3``)."""

from __future__ import annotations

import gc
import os
import statistics
import time

import pytest

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.routing.complexity import ComplexityScorer

pytestmark = pytest.mark.perf

ITERATIONS = 300


def test_p95_under_2ms_on_32kb_prompt() -> None:
    chunk = "Please analyze why this plan fails.\n```python\nfor i in range(3):\n    pass\n```\n"
    text = (chunk * (32_768 // len(chunk) + 1))[:32_768]
    request = ChatCompletionRequest(
        model="auto",
        messages=[
            {"role": "system", "content": "You are helpful."},
            {"role": "user", "content": text},
        ],
        tools=[{"type": "function", "function": {"name": "f"}}],
    )
    scorer = ComplexityScorer()
    for _ in range(20):  # warm-up
        scorer.score(request)
    samples = []
    gc.collect()
    gc.disable()  # keep collector pauses out of the latency samples
    try:
        for _ in range(ITERATIONS):
            start = time.perf_counter()
            scorer.score(request)
            samples.append(time.perf_counter() - start)
    finally:
        gc.enable()
    p95 = statistics.quantiles(samples, n=100)[94]
    assert p95 < 0.002 * float(os.getenv("PERF_SLACK", "1")), f"p95={p95 * 1000:.3f} ms"
