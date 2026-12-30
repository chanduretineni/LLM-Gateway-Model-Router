"""``GET /v1/models``: gateway aliases plus enabled catalog models."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request

from llmgw.gateway.pipeline import ChatPipeline

router = APIRouter(prefix="/v1")


def _entry(model_id: str, owned_by: str) -> dict[str, Any]:
    return {"id": model_id, "object": "model", "created": 0, "owned_by": owned_by}


@router.get("/models")
async def list_models(request: Request) -> dict[str, Any]:
    pipeline: ChatPipeline = request.app.state.pipeline
    data = [_entry(alias, "gateway") for alias in pipeline.resolver.aliases()]
    seen: set[str] = set()
    for price in await pipeline.pricing.prices():
        if price.enabled and price.model not in seen:
            seen.add(price.model)
            data.append(_entry(price.model, price.provider))
    return {"object": "list", "data": data}
