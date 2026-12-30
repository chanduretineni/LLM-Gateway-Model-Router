"""Semantic response cache backed by Qdrant with mandatory tenant isolation (ADR-5, §5)."""

from __future__ import annotations

import asyncio
import hashlib
import time
import uuid

from pydantic import ValidationError
from qdrant_client import AsyncQdrantClient, models

from llmgw.gateway.cache.embedder import Embedder
from llmgw.gateway.cache.exact import CacheEntryV1
from llmgw.gateway.metrics import CACHE_ERRORS, CACHE_LOOKUP_SECONDS
from llmgw.shared.logging import get_logger

logger = get_logger(__name__)

TIER = "semantic"
DEFAULT_COLLECTION = "semantic_cache"
DEFAULT_TIMEOUT_MS = 75
EMBED_DIM = 384


def build_filter(
    tenant_id: uuid.UUID,
    policy_hash: str,
    context_hash: str,
    now: int | None = None,
) -> models.Filter:
    """Build the mandatory 4-condition Qdrant query filter (§5).

    Every semantic lookup must scope by tenant_id, policy_hash, context_hash, and expires_at > now.
    """
    now_ts = int(time.time()) if now is None else now
    return models.Filter(
        must=[
            models.FieldCondition(
                key="tenant_id",
                match=models.MatchValue(value=str(tenant_id)),
            ),
            models.FieldCondition(
                key="policy_hash",
                match=models.MatchValue(value=policy_hash),
            ),
            models.FieldCondition(
                key="context_hash",
                match=models.MatchValue(value=context_hash),
            ),
            models.FieldCondition(
                key="expires_at",
                range=models.Range(gt=now_ts),
            ),
        ]
    )


async def ensure_collection(
    client: AsyncQdrantClient,
    collection_name: str = DEFAULT_COLLECTION,
) -> None:
    """Idempotently create the semantic cache collection with required payload indexes (§5)."""
    exists = await client.collection_exists(collection_name)
    if not exists:
        await client.create_collection(
            collection_name=collection_name,
            vectors_config=models.VectorParams(size=EMBED_DIM, distance=models.Distance.COSINE),
            hnsw_config=models.HnswConfigDiff(m=0, payload_m=16),
        )

    # Payload indexes (safe to call even if they exist or collection was just created)
    indexes: list[tuple[str, models.PayloadSchemaType | models.KeywordIndexParams]] = [
        (
            "tenant_id",
            models.KeywordIndexParams(type=models.KeywordIndexType.KEYWORD, is_tenant=True),
        ),
        ("policy_hash", models.PayloadSchemaType.KEYWORD),
        ("context_hash", models.PayloadSchemaType.KEYWORD),
        ("expires_at", models.PayloadSchemaType.INTEGER),
    ]
    for field_name, field_schema in indexes:
        try:
            await client.create_payload_index(
                collection_name=collection_name,
                field_name=field_name,
                field_schema=field_schema,
            )
        except Exception as exc:  # noqa: BLE001
            # Index may already exist or collection was created with it
            logger.debug(
                "qdrant_index_create_notice",
                field=field_name,
                collection=collection_name,
                error=type(exc).__name__,
            )


class SemanticCache:
    """Semantic vector cache over Qdrant with tenant payload isolation."""

    def __init__(
        self,
        client: AsyncQdrantClient,
        embedder: Embedder,
        *,
        collection_name: str = DEFAULT_COLLECTION,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
    ) -> None:
        self._client = client
        self._embedder = embedder
        self._collection_name = collection_name
        self._timeout_s = timeout_ms / 1000
        self.available: bool = False

    async def lookup(
        self,
        tenant_id: uuid.UUID,
        policy_hash: str,
        context_hash: str,
        text: str,
        threshold: float,
    ) -> CacheEntryV1 | None:
        """Lookup cached response for a paraphrased user query with identical context.

        ``tenant_id`` is strictly required as the first positional argument.
        """
        started = time.perf_counter()
        try:
            async with asyncio.timeout(self._timeout_s):
                vecs = await self._embedder.embed([text])
                if not vecs:
                    return None
                flt = build_filter(tenant_id, policy_hash, context_hash)
                results = await self._client.query_points(
                    collection_name=self._collection_name,
                    query=vecs[0],
                    query_filter=flt,
                    limit=1,
                    score_threshold=threshold,
                    with_payload=True,
                )
                if results.points:
                    payload = results.points[0].payload
                    if payload and "response_json" in payload:
                        raw = payload["response_json"]
                        return CacheEntryV1.model_validate_json(raw)
            return None
        except (TimeoutError, ValidationError, Exception) as exc:
            self._failed("lookup", exc)
            return None
        finally:
            CACHE_LOOKUP_SECONDS.labels(tier=TIER).observe(time.perf_counter() - started)

    async def store(
        self,
        tenant_id: uuid.UUID,
        policy_hash: str,
        context_hash: str,
        text: str,
        entry: CacheEntryV1,
        ttl_s: int,
    ) -> None:
        """Upsert a deterministic point with CacheEntryV1 payload and vector."""
        try:
            async with asyncio.timeout(self._timeout_s):
                vecs = await self._embedder.embed([text])
                if not vecs:
                    return
                last_user_sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
                point_id = str(
                    uuid.uuid5(
                        uuid.NAMESPACE_DNS,
                        f"{tenant_id}|{policy_hash}|{context_hash}|{last_user_sha}",
                    )
                )
                payload = {
                    "tenant_id": str(tenant_id),
                    "policy_hash": policy_hash,
                    "context_hash": context_hash,
                    "created_at": entry.created_at,
                    "expires_at": entry.created_at + ttl_s,
                    "response_json": entry.model_dump_json(),
                    "model": entry.model,
                    "prompt_tokens": entry.prompt_tokens,
                    "completion_tokens": entry.completion_tokens,
                }
                await self._client.upsert(
                    collection_name=self._collection_name,
                    points=[models.PointStruct(id=point_id, vector=vecs[0], payload=payload)],
                    wait=False,
                )
        except (TimeoutError, Exception) as exc:
            self._failed("write", exc)

    async def sweep_expired(self) -> None:
        """Delete all points where expires_at < now."""
        now_ts = int(time.time())
        flt = models.Filter(
            must=[
                models.FieldCondition(
                    key="expires_at",
                    range=models.Range(lt=now_ts),
                )
            ]
        )
        await self._client.delete(
            collection_name=self._collection_name,
            points_selector=flt,
            wait=False,
        )

    @staticmethod
    def _failed(op: str, exc: Exception) -> None:
        CACHE_ERRORS.labels(tier=TIER).inc()
        logger.warning("cache_error", tier=TIER, op=op, error=type(exc).__name__)
