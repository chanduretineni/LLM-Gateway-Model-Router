"""``GET /v1/models``: the tenant's visible aliases plus routable catalog models."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request

from llmgw.gateway.pipeline import ChatPipeline
from llmgw.gateway.tenancy import TenantContext

router = APIRouter(prefix="/v1")


@router.get("/models")
async def list_models(request: Request) -> dict[str, Any]:
    pipeline: ChatPipeline = request.app.state.pipeline
    tenant: TenantContext = request.scope["state"]["tenant"]
    data = [
        {"id": model_id, "object": "model", "created": 0, "owned_by": owned_by}
        for model_id, owned_by in await pipeline.router.visible_models(tenant)
    ]
    return {"object": "list", "data": data}
