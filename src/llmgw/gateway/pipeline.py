"""``ChatPipeline``: the §1.1 request pipeline with explicit stage slots.

Stages run in a fixed order (a contract): ``guardrails -> route -> cache -> budget -> dispatch ->
finalize``. Only ``route`` and ``dispatch`` do real work in Phase 1; the others are no-op stubs
that Phase 2 fills in without touching the failover code (P2-T01..T06).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from llmgw.gateway.api.headers import build_gateway_headers, format_cost_usd
from llmgw.gateway.api.schemas import (
    ChatChoice,
    ChatChoiceMessage,
    ChatCompletionRequest,
    ChatCompletionResponse,
    Usage,
)
from llmgw.gateway.api.sse import (
    DONE,
    SSEResponse,
    completion_chunk,
    encode_chunk,
    encode_comment,
    encode_error,
)
from llmgw.gateway.asgi.errors import GatewayHTTPError
from llmgw.gateway.budget.pricing import PricingCatalog, UnknownModelError
from llmgw.gateway.cache.exact import CacheEntryV1, ExactCache
from llmgw.gateway.cache.keys import (
    canonical_request_hash,
    context_hash,
    exact_cache_key,
    last_user_message_text,
)
from llmgw.gateway.cache.replay import ReplayBuilder
from llmgw.gateway.cache.safety import BypassReason, decide
from llmgw.gateway.cache.semantic import SemanticCache
from llmgw.gateway.metrics import CACHE_REQUESTS, ROUTE_COMPLEXITY_SCORE
from llmgw.gateway.providers.base import UpstreamRequest, UpstreamResult
from llmgw.gateway.providers.base import Usage as UpstreamUsage
from llmgw.gateway.providers.errors import ProviderError
from llmgw.gateway.resilience.deadline import RequestDeadline
from llmgw.gateway.resilience.failover import (
    NOOP_BREAKER,
    BreakerPort,
    CommittedStream,
    FailoverOrchestrator,
    SyncOutcome,
)
from llmgw.gateway.routing.policy import RoutePlan
from llmgw.gateway.routing.router import Router
from llmgw.gateway.tasks import BackgroundTasks
from llmgw.gateway.tenancy import TenantContext
from llmgw.shared.logging import get_logger
from llmgw.shared.tokens import estimate_prompt_tokens, estimate_tokens

logger = get_logger(__name__)

STREAM_INTERRUPTED = "stream_interrupted"


@dataclass(slots=True)
class ChatContext:
    """Everything one request carries through the pipeline stages."""

    request: ChatCompletionRequest
    tenant: TenantContext
    request_id: str
    deadline: RequestDeadline
    upstream: UpstreamRequest
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    guardrail_flags: frozenset[str] = frozenset()  # set by the guardrails stage (P2-T06)
    started: float = field(default_factory=time.monotonic, repr=False)
    plan: RoutePlan | None = None
    cache_status: str = "MISS"  # §7.4: bypasses also report MISS on the wire
    cache_bypass_reason: BypassReason | None = None  # for metrics / the usage event
    cache_key: str | None = None  # set only when this request may read and write the cache
    finalized: bool = field(default=False, repr=False)


@dataclass(frozen=True, slots=True)
class FinalizeOutcome:
    """What ``finalize`` reconciles: budget (P2-T05), cache (P2-T03/T04), telemetry (P3-T01).

    ``status`` is the usage-event status: 200, 499 (client disconnect), 502 for a
    ``stream_interrupted`` stream (the wire status stayed 200), or the error status.
    """

    status: int
    prompt_tokens: int = 0
    completion_tokens: int = 0
    provider: str | None = None
    model: str | None = None
    error_code: str | None = None
    saved_micro_usd: int = 0  # cache hits: what the origin response cost
    cache_entry: CacheEntryV1 | None = None  # complete ``stop`` response of an eligible request


@dataclass(frozen=True, slots=True)
class SyncReply:
    body: dict[str, object]
    headers: dict[str, str]


def build_upstream_request(request: ChatCompletionRequest, max_tokens_cap: int) -> UpstreamRequest:
    """Normalize the client request; ``max_tokens`` is always set and never above the tenant cap."""
    requested = request.max_completion_tokens or request.max_tokens
    return UpstreamRequest(
        model=request.model,
        messages=[m.model_dump(exclude_unset=True) for m in request.messages],
        stream=request.stream,
        temperature=request.temperature,
        top_p=request.top_p,
        max_tokens=min(requested, max_tokens_cap) if requested else max_tokens_cap,
        stop=[request.stop] if isinstance(request.stop, str) else request.stop,
        seed=request.seed,
        response_format=request.response_format,
        tools=request.tools,
        tool_choice=request.tool_choice,
        user=request.user,
    )


class ChatPipeline:
    def __init__(
        self,
        *,
        router: Router,
        orchestrator: FailoverOrchestrator,
        pricing: PricingCatalog,
        breaker: BreakerPort = NOOP_BREAKER,
        tasks: BackgroundTasks | None = None,
        exact_cache: ExactCache | None = None,
        semantic_cache: SemanticCache | None = None,
        replay: ReplayBuilder | None = None,
    ) -> None:
        self.router = router
        self.orchestrator = orchestrator
        self.pricing = pricing
        self.breaker = breaker
        self.tasks = tasks or BackgroundTasks()
        self.exact_cache = exact_cache
        self.semantic_cache = semantic_cache
        self.replay = replay or ReplayBuilder()

    # ------------------------------------------------------------------ stage slots

    async def guardrails(self, ctx: ChatContext) -> None:
        """PII / prompt-injection checks (P2-T06). No-op in Phase 1."""

    async def route(self, ctx: ChatContext) -> None:
        """Tenant policy + requested model -> ``RoutePlan`` (tier, fallback chain, policy hash)."""
        ctx.plan = await self.router.resolve(
            ctx.tenant,
            ctx.request,
            est_prompt_tokens=estimate_prompt_tokens(ctx.upstream.messages),
            max_tokens=ctx.upstream.max_tokens or 0,
        )
        if ctx.plan.complexity is not None:
            ROUTE_COMPLEXITY_SCORE.observe(ctx.plan.complexity.score)

    async def cache_lookup(self, ctx: ChatContext) -> CacheEntryV1 | None:
        """Cache stage (exact -> semantic -> miss).

        Bypassed requests neither read nor write; a backend failure is just a miss.
        """
        if ctx.plan is None:
            return None

        # 1. Exact cache tier
        if self.exact_cache is not None:
            exact_dec = decide(
                ctx.request, ctx.headers, ctx.tenant.policy, ctx.plan, ctx.guardrail_flags
            )
            if exact_dec.bypass_reason is not None:
                ctx.cache_bypass_reason = exact_dec.bypass_reason
            elif exact_dec.read:
                ctx.cache_key = exact_cache_key(
                    ctx.tenant.id,
                    ctx.plan.policy_hash,
                    canonical_request_hash(ctx.upstream, ctx.plan.chain[0].model),
                )
                entry = await self.exact_cache.get(ctx.cache_key)
                if entry is not None:
                    ctx.cache_status = "EXACT_HIT"
                    CACHE_REQUESTS.labels(result="exact_hit").inc()
                    return entry

        # 2. Semantic cache tier
        if self.semantic_cache is not None:
            sem_dec = decide(
                ctx.request,
                ctx.headers,
                ctx.tenant.policy,
                ctx.plan,
                ctx.guardrail_flags,
                semantic=True,
            )
            if sem_dec.bypass_reason is not None and ctx.cache_bypass_reason is None:
                ctx.cache_bypass_reason = sem_dec.bypass_reason
            elif sem_dec.read:
                last_user_text = last_user_message_text(ctx.upstream.messages)
                if last_user_text is not None:
                    ctx_hash = context_hash(ctx.upstream, ctx.plan.chain[0].model)
                    entry = await self.semantic_cache.lookup(
                        ctx.tenant.id,
                        ctx.plan.policy_hash,
                        ctx_hash,
                        last_user_text,
                        ctx.tenant.policy.semantic_threshold,
                    )
                    if entry is not None:
                        ctx.cache_status = "SEMANTIC_HIT"
                        CACHE_REQUESTS.labels(result="semantic_hit").inc()
                        return entry

        # 3. Miss or Bypass
        if ctx.cache_bypass_reason is not None:
            CACHE_REQUESTS.labels(result="bypass").inc()
        else:
            CACHE_REQUESTS.labels(result="miss").inc()
        return None

    async def _hit_headers(self, ctx: ChatContext, entry: CacheEntryV1) -> dict[str, str]:
        return build_gateway_headers(
            provider="cache",
            model=entry.model,
            cache=ctx.cache_status,
            fallback_count=0,
            cost_micro_usd=0,
            ttft_ms=int((time.monotonic() - ctx.started) * 1000),
        )

    async def _saved_micro(self, entry: CacheEntryV1) -> int:
        """What the origin response cost: price(origin model) x cached tokens."""
        return await self.cost_micro(
            entry.provider,
            entry.model,
            UpstreamUsage(entry.prompt_tokens, entry.completion_tokens),
        )

    @staticmethod
    def _hit_outcome(
        entry: CacheEntryV1, saved_micro_usd: int, *, disconnected: bool = False
    ) -> FinalizeOutcome:
        """Event tokens stay 0 (only real upstream tokens count); the origin cost is the saving."""
        return FinalizeOutcome(
            status=499 if disconnected else 200,
            provider="cache",
            model=entry.model,
            error_code="client_disconnected" if disconnected else None,
            saved_micro_usd=0 if disconnected else saved_micro_usd,
        )

    @staticmethod
    def _cache_entry(
        ctx: ChatContext,
        *,
        text: str,
        finish_reason: str | None,
        usage: UpstreamUsage,
        provider: str,
        model: str,
    ) -> CacheEntryV1 | None:
        """Only complete ``stop`` responses of cache-eligible requests are stored."""
        if ctx.cache_key is None or finish_reason != "stop":
            return None
        return CacheEntryV1(
            text=text,
            finish_reason=finish_reason,
            prompt_tokens=usage.prompt_tokens,
            completion_tokens=usage.completion_tokens,
            provider=provider,
            model=model,
            created_at=int(time.time()),
        )

    async def replay_sync(self, ctx: ChatContext, entry: CacheEntryV1) -> SyncReply:
        body = self.replay.json_body(
            entry, f"chatcmpl-{ctx.request_id.removeprefix('req_')}", int(time.time())
        )
        reply = SyncReply(body=body, headers=await self._hit_headers(ctx, entry))
        await self.finalize(ctx, self._hit_outcome(entry, await self._saved_micro(entry)))
        return reply

    async def replay_stream(self, ctx: ChatContext, entry: CacheEntryV1) -> SSEResponse:
        headers = await self._hit_headers(ctx, entry)
        saved = await self._saved_micro(entry)

        async def body() -> AsyncIterator[bytes]:
            outcome = self._hit_outcome(entry, saved)
            try:
                async for chunk in self.replay.sse(
                    entry,
                    f"chatcmpl-{ctx.request_id.removeprefix('req_')}",
                    int(time.time()),
                    include_usage=ctx.request.include_usage,
                ):
                    yield chunk
            except (asyncio.CancelledError, GeneratorExit):
                outcome = self._hit_outcome(entry, saved, disconnected=True)
                raise
            finally:
                self.tasks.spawn(self.finalize(ctx, outcome))

        async def cleanup() -> None:  # a body that never started; no-op after the normal path
            self.tasks.spawn(self.finalize(ctx, self._hit_outcome(entry, saved, disconnected=True)))

        return SSEResponse(body(), headers, cleanup)

    async def budget_reserve(self, ctx: ChatContext) -> None:
        """RPM guard + atomic USD reservation (P2-T05). No-op in Phase 1."""

    async def dispatch_sync(self, ctx: ChatContext) -> SyncOutcome:
        assert ctx.plan is not None  # noqa: S101 - set by the route stage
        return await self.orchestrator.run_sync(
            ctx.plan.chain, ctx.upstream, ctx.deadline, self.breaker
        )

    async def dispatch_stream(self, ctx: ChatContext) -> CommittedStream:
        assert ctx.plan is not None  # noqa: S101 - set by the route stage
        return await self.orchestrator.open_stream_with_failover(
            ctx.plan.chain, ctx.upstream, ctx.deadline, self.breaker
        )

    async def finalize(self, ctx: ChatContext, outcome: FinalizeOutcome) -> None:
        """Reconcile budget (P2-T05), write the cache, emit telemetry (P3-T01 stub).

        Idempotent: exactly the first call per request has an effect. The cache write is a
        tracked background task, so it never sits on the response path.
        """
        if ctx.finalized:
            return
        ctx.finalized = True
        logger.info(
            "request_finalized",
            status=outcome.status,
            provider=outcome.provider,
            model=outcome.model,
            prompt_tokens=outcome.prompt_tokens,
            completion_tokens=outcome.completion_tokens,
            error_code=outcome.error_code,
            route=ctx.plan.reason if ctx.plan else None,
            cache=ctx.cache_status,
        )
        if outcome.status == 200 and outcome.cache_entry is not None and ctx.plan is not None:
            if ctx.cache_key is not None and self.exact_cache is not None:
                self.tasks.spawn(
                    self.exact_cache.set(
                        ctx.cache_key, outcome.cache_entry, ctx.tenant.policy.cache_ttl_s
                    )
                )
            if self.semantic_cache is not None:
                sem_dec = decide(
                    ctx.request,
                    ctx.headers,
                    ctx.tenant.policy,
                    ctx.plan,
                    ctx.guardrail_flags,
                    semantic=True,
                )
                if sem_dec.write:
                    last_user_text = last_user_message_text(ctx.upstream.messages)
                    if last_user_text is not None:
                        ctx_hash = context_hash(ctx.upstream, ctx.plan.chain[0].model)
                        self.tasks.spawn(
                            self.semantic_cache.store(
                                ctx.tenant.id,
                                ctx.plan.policy_hash,
                                ctx_hash,
                                last_user_text,
                                outcome.cache_entry,
                                ctx.tenant.policy.cache_ttl_s,
                            )
                        )

    @asynccontextmanager
    async def _finalize_on_failure(self, ctx: ChatContext) -> AsyncIterator[None]:
        """Pre-response failures still reconcile (error status; 499 if the client went away)."""
        try:
            yield
        except GatewayHTTPError as exc:
            await self.finalize(ctx, FinalizeOutcome(status=exc.status, error_code=exc.code))
            raise
        except asyncio.CancelledError:
            await asyncio.shield(self.finalize(ctx, FinalizeOutcome(status=499)))
            raise

    # ------------------------------------------------------------------------ sync

    async def run_sync(self, ctx: ChatContext) -> SyncReply:
        async with self._finalize_on_failure(ctx):
            await self.guardrails(ctx)
            await self.route(ctx)
            cached = await self.cache_lookup(ctx)
            if cached is None:
                await self.budget_reserve(ctx)
                outcome = await self.dispatch_sync(ctx)
        if cached is not None:
            return await self.replay_sync(ctx, cached)

        usage = self.usage_of(ctx, outcome.result)
        cost = await self.cost_micro(outcome.hop.provider, outcome.hop.model, usage)
        reply = self._sync_reply(ctx, outcome, usage, cost)
        await self.finalize(
            ctx,
            FinalizeOutcome(
                status=200,
                prompt_tokens=usage.prompt_tokens,
                completion_tokens=usage.completion_tokens,
                provider=outcome.hop.provider,
                model=outcome.hop.model,
                cache_entry=None
                if outcome.result.tool_calls
                else self._cache_entry(
                    ctx,
                    text=outcome.result.text,
                    finish_reason=outcome.result.finish_reason,
                    usage=usage,
                    provider=outcome.hop.provider,
                    model=outcome.hop.model,
                ),
            ),
        )
        return reply

    @staticmethod
    def usage_of(ctx: ChatContext, result: UpstreamResult) -> UpstreamUsage:
        """Provider usage if reported, else the shared ceil(len/4) estimate (§7.8)."""
        if result.usage is not None:
            return result.usage
        return UpstreamUsage(
            prompt_tokens=estimate_prompt_tokens(ctx.upstream.messages),
            completion_tokens=estimate_tokens(result.text),
        )

    async def cost_micro(self, provider: str, model: str, usage: UpstreamUsage) -> int:
        try:
            return await self.pricing.cost_micro(
                provider, model, usage.prompt_tokens, usage.completion_tokens
            )
        except UnknownModelError:
            logger.warning("pricing_missing", provider=provider, model=model)
            return 0

    @staticmethod
    def _sync_reply(
        ctx: ChatContext, outcome: SyncOutcome, usage: UpstreamUsage, cost_micro_usd: int
    ) -> SyncReply:
        result = outcome.result
        body = ChatCompletionResponse(
            id=f"chatcmpl-{ctx.request_id.removeprefix('req_')}",
            created=int(time.time()),
            model=result.raw_model,
            choices=[
                ChatChoice(
                    message=ChatChoiceMessage(
                        content=result.text, tool_calls=result.tool_calls or None
                    ),
                    finish_reason=result.finish_reason,
                )
            ],
            usage=Usage(
                prompt_tokens=usage.prompt_tokens,
                completion_tokens=usage.completion_tokens,
                total_tokens=usage.total_tokens,
            ),
        )
        headers = build_gateway_headers(
            provider=outcome.hop.provider,
            model=result.raw_model,
            cache=ctx.cache_status,
            fallback_count=outcome.fallback_count,
            cost_micro_usd=cost_micro_usd,
            ttft_ms=outcome.latency_ms,
        )
        return SyncReply(body=body.model_dump(mode="json", exclude_none=True), headers=headers)

    # ---------------------------------------------------------------------- stream

    async def run_stream(self, ctx: ChatContext) -> SSEResponse:
        """Run the stages up to the commit point; headers go out only after the first chunk."""
        async with self._finalize_on_failure(ctx):
            await self.guardrails(ctx)
            await self.route(ctx)
            cached = await self.cache_lookup(ctx)
            if cached is None:
                await self.budget_reserve(ctx)
                committed = await self.dispatch_stream(ctx)
        if cached is not None:
            return await self.replay_stream(ctx, cached)

        hop = committed.hop
        prompt_estimate = estimate_prompt_tokens(ctx.upstream.messages)
        # Reserved upper bound: the whole prompt plus every output token the request may use.
        reserved = await self.cost_micro(
            hop.provider,
            hop.model,
            UpstreamUsage(prompt_estimate, ctx.upstream.max_tokens or 0),
        )
        headers = build_gateway_headers(
            provider=hop.provider,
            model=hop.model,
            cache=ctx.cache_status,
            fallback_count=committed.fallback_count,
            cost_micro_usd=reserved,
            ttft_ms=committed.ttft_ms,
            cost_kind="reserved",
        )

        async def cleanup() -> None:
            # Backstop for a body that never started (e.g. client gone before the first send);
            # a no-op after the normal path because ``finalize`` is idempotent.
            await committed.aclose()
            self.tasks.spawn(
                self.finalize(
                    ctx,
                    FinalizeOutcome(
                        status=499,
                        prompt_tokens=prompt_estimate,
                        provider=hop.provider,
                        model=hop.model,
                        error_code="client_disconnected",
                    ),
                )
            )

        return SSEResponse(self._stream_body(ctx, committed, prompt_estimate), headers, cleanup)

    async def _stream_body(
        self, ctx: ChatContext, committed: CommittedStream, prompt_estimate: int
    ) -> AsyncIterator[bytes]:
        """Translate upstream events to SSE; always finalizes exactly once, even on cancel."""
        hop = committed.hop
        completion_id = f"chatcmpl-{ctx.request_id.removeprefix('req_')}"
        created = int(time.time())

        def frame(
            delta: dict[str, object] | None,
            finish: str | None = None,
            usage: dict[str, int] | None = None,
        ) -> bytes:
            return encode_chunk(
                completion_chunk(completion_id, created, hop.model, delta, finish, usage)
            )

        streamed: list[str] = []
        upstream_usage: UpstreamUsage | None = None
        finish_seen = False
        finish_reason: str | None = None
        failure: ProviderError | None = None
        status, error_code = 200, None
        try:
            yield frame({"role": "assistant", "content": ""})
            try:
                async for event in committed.events():
                    if event.usage is not None:
                        upstream_usage = event.usage
                    if event.delta or event.tool_calls:
                        delta: dict[str, object] = {}
                        if event.delta:
                            streamed.append(event.delta)
                            delta["content"] = event.delta
                        if event.tool_calls:
                            delta["tool_calls"] = event.tool_calls
                        yield frame(delta)
                    if event.finish_reason:
                        finish_seen = True
                        finish_reason = event.finish_reason
                        yield frame({}, event.finish_reason)
            except ProviderError as exc:
                # After the finish chunk the answer is complete; only the usage tail is lost.
                if not finish_seen:
                    failure = exc

            usage = upstream_usage or UpstreamUsage(
                prompt_estimate, estimate_tokens("".join(streamed))
            )
            if failure is not None:
                status, error_code = 502, STREAM_INTERRUPTED
                logger.warning(
                    "stream_interrupted",
                    provider=hop.provider,
                    model=hop.model,
                    error=type(failure).__name__,
                )
                await committed.record_interrupted()
                yield encode_error()
                yield DONE
            else:
                await committed.record_completed()
                if ctx.request.include_usage:
                    yield frame(
                        None,
                        usage={
                            "prompt_tokens": usage.prompt_tokens,
                            "completion_tokens": usage.completion_tokens,
                            "total_tokens": usage.total_tokens,
                        },
                    )
                actual = await self.cost_micro(hop.provider, hop.model, usage)
                yield encode_comment(f"gateway-cost-usd={format_cost_usd(actual)}")
                yield DONE
        except (asyncio.CancelledError, GeneratorExit):
            status, error_code = 499, "client_disconnected"
            raise
        except Exception:
            status, error_code = 500, "internal_error"
            raise
        finally:
            await committed.aclose()
            final_usage = upstream_usage or UpstreamUsage(
                prompt_estimate, estimate_tokens("".join(streamed))
            )
            self.tasks.spawn(
                self.finalize(
                    ctx,
                    FinalizeOutcome(
                        status=status,
                        prompt_tokens=final_usage.prompt_tokens,
                        completion_tokens=final_usage.completion_tokens,
                        provider=hop.provider,
                        model=hop.model,
                        error_code=error_code,
                        cache_entry=self._cache_entry(
                            ctx,
                            text="".join(streamed),
                            finish_reason=finish_reason,
                            usage=final_usage,
                            provider=hop.provider,
                            model=hop.model,
                        )
                        if status == 200 and failure is None
                        else None,
                    ),
                )
            )
