"""Tests for mandatory Qdrant payload filters and tenant isolation contracts (P2-T04)."""

from __future__ import annotations

import inspect
import time
import uuid

import pytest
from qdrant_client import AsyncQdrantClient, models

from llmgw.gateway.cache.embedder import MockEmbedder
from llmgw.gateway.cache.semantic import SemanticCache, build_filter


def test_build_filter_contains_all_four_mandatory_must_conditions() -> None:
    tid = uuid.uuid4()
    pol_hash = "0123456789abcdef"
    ctx_hash = "fedcba9876543210"
    now_ts = 1700000000

    flt = build_filter(tid, pol_hash, ctx_hash, now=now_ts)
    assert isinstance(flt, models.Filter)
    assert flt.must is not None
    assert len(flt.must) == 4

    keys_and_values: dict[str, object] = {}
    for condition in flt.must:
        assert isinstance(condition, models.FieldCondition)
        if condition.match is not None:
            keys_and_values[condition.key] = condition.match.value
        elif condition.range is not None:
            keys_and_values[condition.key] = condition.range.gt

    assert keys_and_values["tenant_id"] == str(tid)
    assert keys_and_values["policy_hash"] == pol_hash
    assert keys_and_values["context_hash"] == ctx_hash
    assert keys_and_values["expires_at"] == now_ts


def test_build_filter_defaults_to_current_time() -> None:
    tid = uuid.uuid4()
    before = int(time.time())
    flt = build_filter(tid, "p", "c")
    after = int(time.time())
    assert flt.must is not None
    exp_cond = next(
        c for c in flt.must if isinstance(c, models.FieldCondition) and c.key == "expires_at"
    )
    assert exp_cond.range is not None
    assert before <= exp_cond.range.gt <= after


def test_tenant_id_is_required_positional_arg_in_build_filter() -> None:
    sig = inspect.signature(build_filter)
    params = list(sig.parameters.values())
    assert params[0].name == "tenant_id"
    assert params[0].default is inspect.Parameter.empty

    with pytest.raises(TypeError):
        build_filter()  # type: ignore[call-arg]


def test_tenant_id_is_required_positional_arg_in_semantic_cache_lookup() -> None:
    sig = inspect.signature(SemanticCache.lookup)
    params = list(sig.parameters.values())
    # params[0] is self, params[1] must be tenant_id
    assert params[1].name == "tenant_id"
    assert params[1].default is inspect.Parameter.empty

    cache = SemanticCache(AsyncQdrantClient("http://localhost:6333"), MockEmbedder())
    with pytest.raises(TypeError):
        cache.lookup()  # type: ignore[call-arg]
