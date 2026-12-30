"""``POST /v1/chat/completions`` (OpenAI-compatible)."""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from llmgw.gateway.api.schemas import ChatCompletionRequest
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.pipeline import ChatContext, ChatPipeline, build_upstream_request
from llmgw.gateway.resilience.deadline import RequestDeadline, effective_budget_ms
from llmgw.gateway.tenancy import TenantContext

router = APIRouter(prefix="/v1")


def _timeout_header_ms(request: Request) -> int | None:
    raw = request.headers.get("x-request-timeout-ms")
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError:
        value = 0
    if value <= 0:
        raise GatewayHTTPError(
            400,
            "invalid_request",
            "X-Request-Timeout-Ms must be a positive integer.",
            param="X-Request-Timeout-Ms",
        )
    return value


@router.post("/chat/completions")
async def chat_completions(body: ChatCompletionRequest, request: Request) -> Response:
    if body.n not in (None, 1):
        raise GatewayHTTPError(400, "unsupported_parameter", "Only n=1 is supported.", param="n")
    state = request.scope["state"]
    tenant: TenantContext = state["tenant"]
    pipeline: ChatPipeline = request.app.state.pipeline
    ctx = ChatContext(
        request=body,
        tenant=tenant,
        request_id=state["request_id"],
        deadline=RequestDeadline(
            effective_budget_ms(_timeout_header_ms(request), tenant.policy.request_deadline_ms)
        ),
        upstream=build_upstream_request(body, tenant.policy.max_output_tokens_cap),
        headers=request.headers,
    )
    if body.stream:
        return await pipeline.run_stream(ctx)
    reply = await pipeline.run_sync(ctx)
    return JSONResponse(reply.body, headers=reply.headers)
