"""``GET /v1/models`` — placeholder until P1-T07 lists aliases + enabled catalog models."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter

router = APIRouter(prefix="/v1")


@router.get("/models")
async def list_models() -> dict[str, Any]:
    return {"object": "list", "data": []}
