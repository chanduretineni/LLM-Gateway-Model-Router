# 03 — Phase 2: Smart Routing, Two-Tier Cache, Atomic USD Budgets & Inline Guardrails

> Contracts: [`01-architecture-and-schema.md`](01-architecture-and-schema.md) (§3 schema, §4 Redis/Lua, §5 Qdrant, §9 ADR-2/ADR-5). Phase 1 deliverables in [`02`](02-phase1-core-proxy-resilience-and-auth.md) must be complete.
> **Phase goal:** turn the resilient proxy into a cost-aware platform: deterministic routing (`auto`), tenant-isolated exact+semantic caching with safety bypass, reservation-based atomic USD budgets, and inline PII/injection guardrails — with concurrency and isolation *proven*.
> **Estimate:** ~30 focused hours (≈ 4 working days, week 2).

## Phase 2 exit criteria
- [ ] `model:"auto"` routes simple vs complex prompts deterministically in < 2 ms; `POST /admin/v1/route/dry-run` explains decisions without any LLM call or side effect.
- [ ] Exact + semantic hits replay for both JSON and simulated SSE; `X-Gateway-Cache` correct; cost on hits is `0.000000`.
- [ ] 60 concurrent requests across **2 gateway processes** against a `$0.05` tenant budget: accepted count equals `floor(cap / reservation)`; `spent + reserved` never exceeds the cap at any sampled instant.
- [ ] Tenant A/B identical prompts → B is a cache miss (exact and semantic); fuzz test finds zero cross-tenant hits.
- [ ] Canary PII never appears in logs, `/metrics`, event sink, cache values, or upstream payloads (redact/block modes).
- [ ] `make lint typecheck test-unit test-int test-chaos` green.

## Pipeline stage contract (frozen here; implemented incrementally)
```text
ChatPipeline.run(request, tenant_ctx):
  1. guardrails   (P2-T06)    → sanitized request + flags | 400 block
  2. route        (P2-T01/02) → RoutePlan(tier, chain[Candidate], reason, policy_hash)
  3. cache        (P2-T03/04) → exact → semantic ; hit ⇒ replay + FinalizeOutcome(cache_hit) ; miss ⇒ continue
  4. budget       (P2-T05)    → rpm check, reserve(estimated_max_cost) | 429 / 503
  5. dispatch     (P1-T07/08/09) → failover orchestrator (breakers, deadlines)
  6. finalize     → exactly once, in a tracked background task:
                    reconcile budget (always) · cache write (if eligible & complete & status 200)
                    · enqueue UsageEventV1 (P3-T01)
```
Stages 1–3 and the early part of 4 must be fast; budget/cache backends failing must degrade per §1 invariants (cache fail-open; budget fail-closed unless `budget_fail_open`).

## Dependency graph
```mermaid
flowchart LR
  T01[P2-T01 policy router + chains] --> T02[P2-T02 complexity + dry-run]
  T01 --> T03[P2-T03 exact cache + safety]
  T03 --> T04[P2-T04 semantic cache]
  T01 --> T05[P2-T05 Lua budgets]
  T01 --> T06[P2-T06 guardrails]
  T02 --> T07[P2-T07 concurrency + isolation + privacy tests]
  T04 --> T07
  T05 --> T07
  T06 --> T07
```
`T03`, `T05`, `T06` are independent after `T01` and can be done in any order.

---

## P2-T01 — Tenant policy-driven router, aliases & fallback chains
**Intent:** Replace the static chain resolver with a policy-aware `Router` that turns `(tenant, request)` into a `RoutePlan` (tier, ordered candidates, reason, `policy_hash`), including capability and context-window filtering.
**Expected outcomes**
- Resolution rules (documented in `routing/router.py` docstring + README):
  1. `model="tier-fast"|"tier-frontier"|<custom tier>` → tenant `tier_chains[tier]` else global default chain (`routing.default.yaml`).
  2. `model="<catalog model id>"` (e.g. `mock-fast`) → all **active** providers hosting that model, ordered by default-chain priority (same model, provider failover only — never silently downgrading to a different model).
  3. `model="<provider>:<model>"` pins one candidate (no fallback).
  4. `model="auto"` → delegated to the complexity scorer (P2-T02; until then `policy.default_model` tier).
- Filters, in order: `allowed_models` (non-empty list = allowlist → `404 model_not_found`), provider active, capability (`tools` ⇒ adapter `supports_tools`), context window (`est_prompt + max_tokens ≤ context_window` else drop; if none left → `400 context_length_exceeded`). Empty chain → `503 no_provider_available`. Chain truncated to **3 hops**.
- `RoutePlan.policy_hash` per §5; `RoutePlan.reason` strings: `alias:tier-fast`, `model:mock-fast`, `pinned:mock-a:mock-fast`, `auto:score=18<40->tier-fast`.
- Orchestrator and `GET /v1/models` consume `RoutePlan` (Phase 1 stub resolver deleted).

**Todo**
- [x] `src/llmgw/gateway/routing/policy.py` (`TenantPolicy` pydantic view of the §3 row, `RoutePlan`, `Candidate`), `routing/router.py` (`Router.resolve`), delete `routing/aliases.py` stub and adapt `chat.py` / `failover.py` call sites.
- [x] `src/llmgw/gateway/routing/catalog.py` (in-memory catalog snapshot from DB, 15 s TTL, stale-if-error).
- [x] `tests/unit/test_router.py` — table-driven: alias, concrete id with 1/2 hosts, pinned, allowlist denial, tenant chain override, inactive provider dropped, tools capability filter (Anthropic/Gemini removed), context window filter, 3-hop truncation, `policy_hash` stable and changes when `pii_mode` or `cache_epoch` changes.
- [x] `tests/integration/test_router_chat.py` (tenant with custom `tier_chains` is served by the expected provider via `X-Gateway-Provider`).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c
uv run pytest tests/unit/test_router.py tests/integration/test_router_chat.py -q
uv run pytest tests/integration/test_chat_sync.py tests/integration/test_stream_failover.py -q   # Phase 1 regressions
```
**Status:** `[x] done`
**Handoff notes**
- Provides: `Router`, `RoutePlan`, `Candidate(provider, model, in_rate, out_rate, context_window)`, `PolicyStore` returning typed `TenantPolicy`.
- Next tasks rely on: `plan.effective_tier`, `plan.policy_hash`, `plan.chain` (cache keys, budget estimation, dry-run).
- On completion (2026-12-30):
  - **New:** `routing/policy.py` (`TenantPolicy` — the old `tenancy.PolicySnapshot`, renamed and moved; `Candidate(provider, model, in_rate, out_rate, context_window)`; `RoutePlan(effective_tier, chain, reason, policy_hash)`; `compute_policy_hash(tier, pii_mode, cache_epoch)` = §5 hash with `CACHE_SCHEMA_VERSION = 1`), `routing/catalog.py` (`CatalogStore.snapshot()` → `CatalogSnapshot` of **enabled** rows; 15 s TTL, stale-if-error, failed reload retried after the next TTL), `routing/router.py` (`Router(tiers, providers, catalog)`; `await resolve(tenant, request, *, est_prompt_tokens, max_tokens) -> RoutePlan`; `await visible_models(tenant)`; rules/filters in the module docstring). **Deleted:** `routing/aliases.py` (`Hop`/`ChainResolver`).
  - **Wiring:** `ChatPipeline(router=...)` (`pipeline.router`, `route()` is now async and passes `estimate_prompt_tokens(upstream.messages)` + `upstream.max_tokens`); `FailoverOrchestrator`/`SyncOutcome`/`CommittedStream` use `Candidate` where they used `Hop` (`outcome.hop.provider/.model` unchanged); `main.py` builds `Router(tiers, registry, CatalogStore(db_price_loader(...)))`; `/v1/models` = `router.visible_models(tenant)` (aliases incl. tenant custom tiers, then catalog models of *active* providers, filtered by `allowed_models`).
  - **Decisions (documented in `router.py`):** order is alias → catalog model id → `provider:model` (so ids containing `:` such as `llama3:8b` stay model ids); `allowed_models` is matched against the *requested name* (an allowed alias authorizes its whole chain; `provider:model` is also allowed via its model part); unknown model and allowlist denial are both **`404 model_not_found`** (same status so the allowlist doesn't leak existence) — this changes the Phase 1 stub's `400`, so `tests/integration/test_chat_sync.py::test_invalid_requests` now asserts 404; tier-chain entries missing from / disabled in the catalog or malformed are dropped (warning log); no active/tool-capable provider → `503 no_provider_available`; `auto` → `policy.default_model` (or `fast_tier` if that is `auto`), reason `auto->alias:tier-fast`.
  - **For P2-T02:** replace the `AUTO_ALIAS` branch in `Router._select` with the scorer (reason `auto:score=…`). **For P2-T03/05/06:** use `ctx.plan.policy_hash`, `ctx.plan.effective_tier`, `ctx.plan.chain[i].in_rate/out_rate/context_window` (budget estimation can use the candidate rates instead of `PricingCatalog`).
  - **Not done / notes:** README routing section not written (README has no routing section yet; the rules live in the `router.py` docstring). `PricingCatalog` and `CatalogStore` are separate 15 s caches over the same `db_price_loader` (pricing cache has no stale-if-error; left untouched).

---

## P2-T02 — Deterministic complexity scorer (`model: "auto"`) & route dry-run endpoint
**Intent:** Provide an explainable, sub-2 ms, dependency-free complexity score that selects `tier-fast` vs `tier-frontier`, plus an admin endpoint that exposes the whole decision without calling an LLM.
**Expected outcomes**
- `score ∈ [0,100]` = capped sum of feature points (weights in `routing.default.yaml`, **all numbers editable**):

| Feature | Points (defaults) |
|---|---|
| Estimated prompt tokens (`len(chars)/4`) | `<200: 0`, `<1000: 10`, `<4000: 20`, `≥4000: 30` |
| Fenced code blocks / code-like lines | `15` first block, `+5` each extra (cap `25`) |
| JSON schema / `response_format` ∈ {`json_schema`,`json_object`} / "valid JSON" constraint | `15` |
| Conversation depth (non-system turns) | `>6: 10`, `>12: 15` |
| Reasoning keywords (distinct hits: *step by step, prove, derive, analyze, trade-offs, optimize, refactor, debug, architecture, compare and contrast, plan, why*) | `8` each, cap `24` |
| `tools` present | `15` (+5 if > 3 tools) |
| Requested `max_tokens` | `≥1000: 5`, `≥4000: 10` |

- Tenant policy: `auto_threshold` (default **40**), `fast_tier`, `frontier_tier`. `score >= threshold → frontier_tier`, else `fast_tier`. Router reason: `auto:score=18<40->tier-fast`.
- Performance: single precompiled alternation regex for keywords; scans at most the **last 8 000 chars** of user/system text plus structural counters; test asserts p95 < 2 ms on a 32 KB prompt (CI may set `PERF_SLACK=3`).
- `POST /admin/v1/route/dry-run` body `{"tenant_id": "...", "request": {<chat request>}}` → returns:
  `{"requested_model", "effective_tier", "routing_reason", "complexity": {"score", "threshold", "features": {name: points}}, "chain": [{"provider","model","breaker_state","input_usd_per_mtok","output_usd_per_mtok","capability_ok"}], "policy_hash"}`. **No** cache read/write, budget call, upstream call, or usage event. Breaker state via a read-only `peek()`.
- Histogram `gateway_route_complexity_score` recorded in the real path.

**Todo**
- [x] `src/llmgw/gateway/routing/complexity.py` (`ComplexityScorer`, `ComplexityResult`), weights loader in `config.py`; extend `router.py` for `auto`.
- [x] `src/llmgw/gateway/resilience/breaker.py` add `peek(provider)`; `api/admin.py` add dry-run route + DTOs.
- [x] `tests/unit/test_complexity.py` (golden prompts: "What's 2+2?" → fast; 3 turns + fenced Python + "refactor and explain trade-offs" → frontier; tools present bumps; determinism: same input 1000× same score; boundary at threshold; per-tenant threshold change flips tier), `tests/unit/test_complexity_perf.py` (`@pytest.mark.perf`), `tests/integration/test_dry_run.py` (admin auth required; asserts Redis `DBSIZE` unchanged and mock stats unchanged).

**Verify**
```bash
uv run pytest tests/unit/test_complexity.py tests/unit/test_complexity_perf.py tests/integration/test_dry_run.py -q
curl -s localhost:8000/admin/v1/route/dry-run -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' \
  -d '{"tenant_id":"'$TENANT_ID'","request":{"model":"auto","messages":[{"role":"user","content":"Refactor this module step by step and compare trade-offs"}]}}'
```
**Status:** `[x] done`
**Handoff notes**
- Provides: `ComplexityScorer.score(request) -> ComplexityResult`; dry-run response schema (extended later by T03 `cache_eligibility`, T05 `estimated_max_cost_usd` + `budget_remaining_usd`, T06 `guardrail_preview`).
- Next tasks rely on: dry-run is read-only — keep it that way (tested).
- On completion (2026-12-30):
  - _Weights tuned during goldens:_ **none** — all defaults are exactly the table above. The "3 turns + fenced Python + refactor/trade-offs" golden reaches frontier (score 41 = code 15 + keywords 16 + prompt tokens 10) because the snippet is a realistic ~25-line module (≥ 200 est. tokens → 10 pts); a tiny snippet would score 31 (< 40, fast), which is the intended behaviour of the default weights.
  - **New:** `routing/complexity.py` (`ComplexityScorer(weights).score(request) -> ComplexityResult(score, features)`; features keys `prompt_tokens, code, json, conversation_depth, keywords, tools, max_tokens`, always all present, points before the 0–100 cap). Weights are the pydantic `config.ComplexityWeights` (frozen, `extra=forbid`), loaded by `config.load_complexity_weights(routing_yaml)` from the new `complexity:` block of `config/routing.default.yaml` (every number + the keyword list editable; missing keys keep defaults; test asserts the YAML equals the built-in defaults). Cost control: token estimate sums string lengths of *all* messages (no scan); keyword/code/JSON text features scan only the last 8 000 chars of system/developer/user text; one precompiled keyword alternation (distinct hits, word-boundary checked per hit); code = fenced blocks (unclosed counts), or ≥ 3 code-like lines ⇒ 1 block when there is no fence; JSON = `response_format.type ∈ {json_schema, json_object}` or "valid json"/"json schema" in the scanned text; requested max tokens = `max_completion_tokens or max_tokens` (before the tenant cap).
  - **Router:** `Router(tiers, providers, catalog, scorer=None)` (`router.scorer` is public); `model="auto"` ignores `policy.default_model` and always scores: `score >= policy.auto_threshold` → `policy.frontier_tier`, else `fast_tier`, resolved by the normal tier rules; reason `auto:score=18<40->tier-fast` / `auto:score=48>=40->tier-frontier`; `RoutePlan.complexity: ComplexityResult | None` (only set for `auto`). `tests/unit/test_router.py` auto cases updated for the new reason strings. `main.py` builds the scorer from `routing.default.yaml`.
  - **Metric:** `gateway_route_complexity_score` (Histogram, buckets 10..100) is observed in `ChatPipeline.route()` only when `plan.complexity` is set (i.e. real `auto` requests; dry-run never touches it).
  - **Breaker:** `BreakerPort.peek(provider) -> str` (`CLOSED|OPEN|HALF_OPEN`) on `NoopBreaker`, `LocalBreaker` (no state creation, no lazy transition, no metrics) and `RedisBreaker` (single `HGET cb:{p:<provider>}:state state`; no Lua, no writes, no observer; Redis error ⇒ degrade to the local view). Stored state is returned as-is (an OPEN breaker whose cooldown elapsed still reads `OPEN` until the next real `acquire`). `tests/unit/fake_providers.FakeBreaker` got a `peek`.
  - **Dry-run:** `POST /admin/v1/route/dry-run` (`api/admin.py`; DTOs `DryRunRequest/Response/Hop/Complexity` in `api/schemas.py`). Reads the tenant policy via `policy_store` (so it may be ≤ 15 s stale, like the real path) + the Postgres catalog, calls `Router.resolve` with the same token estimates as the real path, then `breaker.peek` per hop. Unknown tenant ⇒ `404 tenant_not_found`; routing errors (`model_not_found`, `context_length_exceeded`, `no_provider_available`) propagate with their normal status. For non-`auto` models the `complexity` block is computed for information only (the router does not score them). `input/output_usd_per_mtok` are JSON numbers (float of the catalog `Decimal`); `capability_ok` is `supports_tools` when the request has tools, else `true` (the router already drops incapable hops, so it is `true` for every returned hop today).
  - **Notes for T03/T05/T06:** extend `DryRunResponse` (additive fields only); the dry-run handler already holds `plan`, `policy`, `chat`, `upstream` locals. Perf test disables GC while sampling to keep collector pauses out of the p95 (measured median ≈ 0.5 ms, p95 ≈ 1 ms on the 32 KB prompt at `PERF_SLACK=1`).

---

## P2-T03 — Exact response cache (Redis) with safety rules & replay
**Intent:** Add the first cache tier with correctness-first semantics: strict tenant/policy scoping, explicit bypass rules, and replay of cached responses as either JSON or simulated SSE.
**Expected outcomes**
- `cache/safety.py::decide(request, headers, policy, plan, guardrail_flags) -> CacheDecision(read, write, bypass_reason)`. Bypass (read **and** write) when: `temperature > 0.2` **or omitted** (OpenAI default is 1.0 = non-deterministic; callers opt in with explicit `temperature ≤ 0.2`), `tools` present, request header `Cache-Control: no-cache` (or `no-store`), `cache_enabled=false`, `n != 1`, injection-audit flagged, and (semantic tier only) plan tier in `semantic_bypass_tiers` / `semantic_cache_enabled=false`. Reasons are enum strings: `temperature`, `tools`, `client_no_cache`, `tenant_disabled`, `guardrail_flagged`, `sensitive_tier`.
- Key = `ec:{t:<tid>}:<policy_hash>:<sha256(canonical)>` per §5; canonicalisation tested for: key-order independence, `stream`/`user` excluded, `temperature`/`max_tokens`/`stop`/`response_format`/`seed` included, **redacted** messages used.
- `CacheEntryV1` stores normalised result (`text`, `finish_reason`, `prompt_tokens`, `completion_tokens`, `provider`, `model`, `created_at`); only `finish_reason == "stop"` and HTTP 200 are written; writes happen in the finalize background task (never on the response path). TTL = `cache_ttl_s`.
- Replay: JSON → new `id`/`created`, same content; SSE → simulated stream (chunk by 4 words, `CACHE_REPLAY_DELAY_MS` default 0, optional usage chunk, final `[DONE]`). Headers: `X-Gateway-Provider: cache`, `X-Gateway-Model: <origin model>`, `X-Gateway-Cache: EXACT_HIT`, `X-Gateway-Cost-Usd: 0.000000`, `X-Gateway-Fallback-Count: 0`, TTFT measured. The hit's `FinalizeOutcome` records `saved_usd = price(origin model) × cached tokens`, with event tokens = 0 so token-burn panels only count real upstream tokens.
- Redis error on lookup/write → fail open (`gateway_cache_errors_total{tier="exact"}`).
- Dry-run extended with `cache_eligibility: {read, write, bypass_reason}`.

**Todo**
- [x] `src/llmgw/gateway/cache/keys.py`, `safety.py`, `exact.py`, `replay.py`; pipeline stage 3 wiring; finalize cache-write hook; `gateway/metrics.py` (`gateway_cache_requests_total{result}`, `gateway_cache_lookup_seconds{tier}`, `gateway_cache_errors_total`).
- [x] `tests/unit/test_cache_keys.py`, `tests/unit/test_cache_safety.py` (truth table incl. omitted temperature, `0.2` allowed, `0.21` bypass), `tests/unit/test_replay.py` (SSE replay frames identical in shape to live stream; usage chunk when requested).
- [x] `tests/integration/test_exact_cache.py`: miss→hit (second call `EXACT_HIT`; mock stats show exactly 1 upstream call); JSON-stored entry replayed as stream and vice versa; TTL expiry (`cache_ttl_s=1`); bypass cases return `MISS` and call upstream every time; different tier/`cache_epoch` → miss; Redis unavailable (fixture swaps in dead URL) → 200 + `MISS`.

**Verify**
```bash
uv run pytest tests/unit/test_cache_keys.py tests/unit/test_cache_safety.py tests/unit/test_replay.py tests/integration/test_exact_cache.py -q
```
**Status:** `[x] done`
**Handoff notes**
- Provides: `ExactCache`, `CacheDecision`, `ReplayBuilder`, `CacheEntryV1` (reused by semantic tier — payload stores the same JSON).
- Next tasks rely on: `canonical_request_hash()` and `context_hash()` in `keys.py` (semantic cache needs both).
- On completion (2026-12-30):
  - **New `gateway/cache/` package.** `keys.py`: `canonical_request_hash(upstream, model_effective)` = sha256 of orjson (`OPT_SORT_KEYS`, compact) of `{model_effective, messages, temperature, top_p, max_tokens, stop, response_format, seed}` taken from the *post-guardrail* `ctx.upstream` (so `max_tokens` is the capped value and `stop` is the normalised list; `stream`/`user`/`stream_options` are excluded); `context_hash(upstream, model_effective)` = same payload minus the **last user message** (T04 may refine); `exact_cache_key(tenant_id, policy_hash, request_hash)` = `ec:{t:<tid>}:<policy_hash>:<sha>`. `model_effective` = `plan.chain[0].model` (the routed model; tier and `pii_mode`/`cache_epoch` are already in `policy_hash`).
  - `safety.py`: `decide(request, headers, policy, plan, guardrail_flags=()) -> CacheDecision(read, write, bypass_reason)`; precedence `tenant_disabled > client_no_cache (no-cache|no-store) > temperature (omitted or > 0.2; 0.2 allowed) > tools > n (reason `n`, defensive: chat.py already 400s n≠1) > guardrail_flagged`. `BypassReason` is a `StrEnum`; `sensitive_tier` is declared but unused until T04 (`plan` is accepted for it and ignored by the exact tier). `INJECTION_FLAG = "injection"` is the flag T06 must put in `ChatContext.guardrail_flags` (audit mode) to bypass; PII-redaction flags do not bypass.
  - `exact.py`: `CacheEntryV1(v, text, finish_reason, prompt_tokens, completion_tokens, provider, model, created_at)` + `ExactCache(redis, timeout_s=0.25).get/set`. Any `RedisError`/`OSError`/timeout/corrupt-JSON ⇒ `get` returns `None` / `set` is skipped, `gateway_cache_errors_total{tier="exact"}` +1, warning log. `set` uses `SET key json EX cache_ttl_s`.
  - `replay.py`: `ReplayBuilder(delay_ms)`: `json_body()` (fresh id/created, origin model, stored usage) and `sse()` (role chunk, content in 4-word groups that re-join to the exact text, finish chunk, usage chunk only with `stream_options.include_usage`, `: gateway-cost-usd=0.000000`, `[DONE]`). New setting `CACHE_REPLAY_DELAY_MS` (default 0; in `.env.example`).
  - **Pipeline:** `ChatContext` gained `headers`, `guardrail_flags`, `started`, `cache_bypass_reason`, `cache_key` (set only when the request may read *and* write). `cache_lookup()` now returns `CacheEntryV1 | None` (sets `cache_status="EXACT_HIT"`); bypass/backend failure ⇒ `MISS` on the wire, metric `gateway_cache_requests_total{result=bypass|miss|exact_hit}`. Both `run_sync` and `run_stream` run stage 3 and skip budget/dispatch on a hit (`replay_sync`/`replay_stream`; headers `X-Gateway-Provider: cache`, `X-Gateway-Model: <origin>`, `X-Gateway-Cache: EXACT_HIT`, cost `0.000000`, fallback 0, TTFT = ms since request start). `FinalizeOutcome` gained `saved_micro_usd` (= price(origin provider, model) × cached tokens; token fields stay 0 on hits) and `cache_entry`; `finalize()` spawns the Redis write on `BackgroundTasks` (never on the response path) only for status 200 + `finish_reason == "stop"` + no tool calls; for streams only when the stream completed without `stream_interrupted`/cancel. TTL = `policy.cache_ttl_s`. `ChatPipeline(..., exact_cache=None, replay=None)` — with no `exact_cache` the stage is a no-op (existing unit tests unaffected); `main.py` wires both.
  - **Dry-run:** additive `cache_eligibility: {read, write, bypass_reason}` (pure `decide()` call, no Redis; request headers are not modelled, so `Cache-Control` is not considered). `tests/integration/test_dry_run.py` key-set assertion updated accordingly.
  - **Notes for T04/T05/T06:** semantic lookup slots in after the exact miss inside `cache_lookup()` (return the same `CacheEntryV1`, set `cache_status="SEMANTIC_HIT"`; `replay_*`/`_hit_headers` hard-code nothing tier-specific except the status taken from `ctx.cache_status`). Budget reserve currently runs after the cache stage in both paths, so a hit never reserves. Guardrails must mutate `ctx.upstream.messages` (that is what is hashed) and set `ctx.guardrail_flags`. Tests rely on `gateway.app.state.tasks.pending == 0` to wait for the background cache write.

---

## P2-T04 — Semantic cache (Qdrant + fastembed ONNX) with strict tenant isolation
**Intent:** Add the second cache tier: embedding-similarity lookup scoped by mandatory payload filters (ADR-5), with a deterministic mock embedder so CI never downloads models.
**Expected outcomes**
- `Embedder` protocol; `FastEmbedEmbedder` (`BAAI/bge-small-en-v1.5`, 384-d, `asyncio.to_thread`, lazy singleton warmed in background at startup) and `MockEmbedder` (lowercase `\w+` tokens, small stop-word list, signed feature hashing into 384 dims, L2-normalised; invariant tests: case/punctuation/word-order/stop-word variants ≥ 0.95 cosine; unrelated < 0.5).
- `SemanticCache.lookup(tenant_id, policy_hash, context_hash, text, threshold)` — `tenant_id` is a **required positional argument**; the filter is built in exactly one function `build_filter()` (§5: `tenant_id`, `policy_hash`, `context_hash`, `expires_at > now`). `store()` upserts deterministic point ids (§5) with `wait=False`.
- Bootstrap `ensure_collection()` (idempotent; HNSW `m=0, payload_m=16`; payload indexes per §5; tenant index `is_tenant=True`) runs in lifespan background with retry so Qdrant being down at boot never blocks startup; the `available` flag is exposed to `/readyz` as `degraded`.
- Lookup budget: the whole semantic lookup (embed + query) ≤ **75 ms**, otherwise MISS; any Qdrant/embedder error → MISS (counted).
- Cache stage order: exact → (eligible?) semantic → miss. `X-Gateway-Cache: SEMANTIC_HIT`; replay identical to exact path. A semantic hit does **not** write to the exact cache.
- Background TTL sweeper (every 10 min, delete `expires_at < now`) + shutdown cancellation.
- Dockerfile: `ARG PRELOAD_EMBEDDING_MODEL=true` runs one `TextEmbedding(...)` init so the ONNX model is baked into the image (`FASTEMBED_CACHE_PATH=/opt/fastembed`); compose default `EMBEDDER=fastembed`, tests/CI `EMBEDDER=mock`.

**Todo**
- [x] `src/llmgw/gateway/cache/embedder.py`, `cache/semantic.py` (`build_filter`, `ensure_collection`, `sweeper`), wire stage + lifespan, `/readyz` degraded reporting, Dockerfile preload step, `.env.example` (`EMBEDDER`, `SEMANTIC_LOOKUP_TIMEOUT_MS=75`, `FASTEMBED_CACHE_PATH`).
- [x] `tests/unit/test_mock_embedder.py`, `tests/unit/test_semantic_filter.py` (every generated filter contains the four mandatory `must` conditions; calling `lookup` without tenant raises `TypeError`).
- [x] `tests/integration/test_semantic_cache.py` (collection name suffix `_test`): paraphrase-variant → `SEMANTIC_HIT` with 0 extra upstream calls; different system prompt (→ different `context_hash`) → miss; threshold 0.999 tenant → miss; TTL expiry via short `expires_at`; bypass rules identical to exact; Qdrant dead URL → 200 `MISS`; semantic hit replayed as SSE.
- [x] `tests/integration/test_fastembed_smoke.py` (`@pytest.mark.slow`; downloads model on first run; asserts near-duplicate ≥ 0.94, unrelated < 0.7). **Calibration note:** real paraphrase cosine often lands 0.85–0.95 — document per-tenant `semantic_threshold` tuning in README instead of silently weakening the default.

**Verify**
```bash
docker compose up -d --wait qdrant redis postgres
EMBEDDER=mock uv run pytest tests/unit/test_mock_embedder.py tests/unit/test_semantic_filter.py tests/integration/test_semantic_cache.py -q
uv run pytest tests/integration/test_fastembed_smoke.py -m slow -q       # optional locally; nightly in CI
uv run python -c "import importlib.util,sys; sys.exit(1 if importlib.util.find_spec('torch') else 0)"
```
**Status:** `[x] done`
**Handoff notes**
- Provides: `SemanticCache`, `Embedder` implementations, collection bootstrap, sweeper.
- Next tasks rely on: payload schema/ids exactly as §5; isolation tests (T07) import `build_filter`.
- On completion (2026-12-30):
  - **Embedder layer (`src/llmgw/gateway/cache/embedder.py`):** `Embedder` protocol (`embed(texts)`), `MockEmbedder` (lowercase tokenization, stop-word filtering, 384-d signed feature hashing with L2-normalization; case/punctuation/word-order/stop-word variants >= 0.95 cosine; unrelated < 0.5), `FastEmbedEmbedder` (`BAAI/bge-small-en-v1.5`, 384-d, `asyncio.to_thread`, lazy singleton with `warm_up()`). No `torch` dependency anywhere.
  - **Qdrant semantic cache & tenant isolation (`src/llmgw/gateway/cache/semantic.py`):** `ensure_collection()` creates vector collection (384-d, cosine, `m=0, payload_m=16`) and payload indexes (`tenant_id` with `is_tenant=True`, `policy_hash`, `context_hash`, `expires_at`). `build_filter(tenant_id, policy_hash, context_hash, now)` creates the mandatory 4-condition `must` filter. `SemanticCache.lookup(tenant_id, ...)` enforces `tenant_id` as a required positional arg and operates under a hard 75 ms timeout. `store()` upserts deterministic `uuid5` point IDs with `wait=False`. Background sweeper purges expired entries every 10 min and cancels cleanly on shutdown.
  - **Pipeline integration:** Cache stage runs exact -> semantic -> miss. Semantic hit sets `X-Gateway-Cache: SEMANTIC_HIT`, `X-Gateway-Cost-Usd: 0.000000`, TTFT, replays identically via JSON/SSE, and does not write to the exact cache.
  - **Real ONNX Model Calibration:** Observed `BAAI/bge-small-en-v1.5` cosine similarities:
    - Base vs Near-duplicate: `0.9625`
    - Base vs Paraphrase: `0.9046`
    - Base vs Unrelated: `0.3034`

---

## P2-T05 — Atomic USD budget reservation & reconciliation (Redis Lua)
**Intent:** Implement ADR-2: cap-safe concurrent spend with reserve-before/reconcile-after semantics, RPM guard, crash-safety sweep, and correct 429 behaviour.
**Expected outcomes**
- `budget/lua/reserve.lua`, `reconcile.lua`, `rpm.lua` exactly per §4.1–§4.3; `BudgetService` wraps them with `register_script`.
- `estimator.py`: `estimate_prompt_tokens(messages)` (shared `llmgw.shared.tokens` heuristic × 1.1 safety), `estimated_max_cost_micro(plan, request, policy)` = **max over chain candidates** of `ceil(prompt_est × in_rate + min(request.max_tokens or cap, cap) × out_rate)` where `cap = policy.max_output_tokens_cap`.
- Stage 4: RPM check (if `rpm_limit`) → reserve with `resv_ttl_s = deadline_s + 60`. Rejection → `429`, `Retry-After` = seconds to next UTC day/month boundary (budget) or next minute (rpm), body `code=budget_exceeded|rate_limit_exceeded`, `param=daily|monthly|rpm`; metric `gateway_budget_rejections_total{tenant,scope}`.
- Finalize: reconcile with actual micro-USD (success), `0` (failure before any upstream usage), partial usage on stream interrupt/disconnect. Cache hits never reserve (cache stage precedes budget). Exactly-once guard in `finalize()` plus the Lua done-marker (§4.2).
- Redis failure → `503 budget_unavailable` (fail-closed) unless `policy.budget_fail_open` → proceed + loud log + metric `gateway_budget_failopen_total`.
- `X-Gateway-Cost-Usd`: actual (sync) / reserved upper bound with `X-Gateway-Cost-Kind: reserved` (stream).
- Dry-run extended: `estimated_max_cost_usd`, `budget_remaining_usd` (read-only `HGET`s).
- Period keys: UTC calendar day/month. **Documented trade-off:** calendar windows rather than true sliding windows, chosen for O(1) atomic accounting; sliding windows listed as future work in README.

**Todo**
- [ ] `src/llmgw/gateway/budget/lua/{reserve,reconcile,rpm}.lua`, `ledger.py` (`BudgetService.reserve/reconcile/peek`), `estimator.py`, `src/llmgw/shared/tokens.py` (extend), wire stage 4 + finalize reconcile, 429 mapping, metrics (`gateway_cost_usd_total{tenant,model}`, `gateway_tokens_total`, `gateway_budget_overage_micro_usd_total`).
- [ ] `tests/unit/test_estimator.py` (max over chain, cap applied, missing `max_tokens`), `tests/unit/test_retry_after.py` (UTC boundaries incl. month end, leap day).
- [ ] `tests/integration/test_budget_lua.py`: reserve ok / daily reject / monthly reject / `-1` caps; idempotent re-reserve (`already`); reconcile refunds exact difference; overage increments `spent` beyond reservation; **double reconcile does not double-count**; sweep releases expired holds on the next reserve; day rollover uses a new key.
- [ ] `tests/integration/test_budget_flow.py`: 429 + `Retry-After` header; `spent` equals `X-Gateway-Cost-Usd` after sync call; failed upstream (all hops 500) → reservation released, spent unchanged; stream mid-drop → partial tokens billed; Redis unreachable → 503 (and `budget_fail_open=true` → 200 + metric).

**Verify**
```bash
docker compose up -d --wait redis postgres && docker compose up -d --wait mock-a mock-b mock-c
uv run pytest tests/unit/test_estimator.py tests/unit/test_retry_after.py tests/integration/test_budget_lua.py tests/integration/test_budget_flow.py -q
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `BudgetService`, `FinalizeOutcome.actual_cost_micro`, 429 contract; Redis is the source of truth for *live* spend.
- Next tasks rely on: key layout in §4 (usage API P3-T04 reads the `bud:{t:<tid>}:day:/mon:` hashes via `BudgetService.peek`).
- On completion (fill): …

---

## P2-T06 — Inline guardrails: PII redaction/blocking & prompt-injection screener
**Intent:** Add deterministic, pre-egress request sanitisation under a 10 ms P95 budget, with per-tenant modes and a hard privacy invariant.
**Expected outcomes**
- **PII detectors** (precompiled regex + validators): `EMAIL`, `SSN` (area ≠ `000/666/9xx`, group ≠ `00`, serial ≠ `0000`), `PHONE` (US formats incl. `+1`, parentheses, dots/dashes), `CREDIT_CARD` (13–19 digits with spaces/dashes **and Luhn**), `SECRET` (`sk-[A-Za-z0-9_-]{20,}`, `AKIA[0-9A-Z]{16}`, `ghp_[A-Za-z0-9]{36}`, JWT `eyJ…\.eyJ…\.…`). Overlap precedence `SECRET > CREDIT_CARD > SSN > PHONE > EMAIL`.
- Modes (`pii_mode`): `redact` → typed placeholders `[PII:EMAIL_1]` (numbered per type per request; identical values reuse the same placeholder); `block` → `400 pii_detected` (message lists **types and counts only**); `off`.
- Applies to string content and `text` parts of all roles; tool/function definitions are out of scope (documented). Redaction happens **before** routing/caching/egress, so caches and providers only ever see sanitised text. *Streaming-safe* means guardrails run entirely pre-flight and never buffer or mutate the response stream (response-side scanning is a non-goal).
- **Injection screener:** weighted rule categories — `override` ("ignore/disregard previous instructions"), `role_hijack` ("you are now", "DAN", "developer mode"), `prompt_leak` ("reveal/print your system prompt"), `delimiter` (`<|im_start|>`, `</s>`, `### system`, forged `<system>` tags), `cred_extraction` (verbs print/show/send near api key/password/env vars/secrets), `encoding` heuristic (base64-like blob > 200 chars). Score = noisy-OR `1 − Π(1 − wᵢ)`. Scans `user` and `tool` messages after redaction. `injection_action=block` and `score ≥ injection_block_threshold` → `400 prompt_injection_detected`; `audit` → proceed, add flag `injection_audit`, **skip cache read/write**; `off` skips.
- Input cap: scan first + last 64 KB of any message > 128 KB (flag `guardrail_truncated`).
- Flags for telemetry: `pii_redacted:email`, `pii_blocked:ssn`, `injection_audit`, `injection_blocked` (type names only).
- **Privacy invariant:** guardrail code never logs or raises with matched text; exceptions carry types/counts only; metric labels are type/action enums.
- Dry-run extended with `guardrail_preview` (types + counts + injection score, **not** matched text).
- Mock LLM gains `MOCK_CAPTURE=1` mode exposing `GET /__last_request` (in-memory, test-only) so tests can assert what reached the "provider".

**Todo**
- [ ] `src/llmgw/gateway/guardrails/pii.py`, `injection.py`, `pipeline.py` (`GuardrailResult(messages, flags, action, redactions)`); wire stage 1; metrics `gateway_guardrail_events_total{type,action}`, `gateway_guardrail_duration_seconds`.
- [ ] `src/llmgw/mock_llm/app.py` capture option; `tests/docker-compose.test.yml` override sets `MOCK_CAPTURE=1` on mocks.
- [ ] `tests/fixtures/injection_corpus.json` (≥ 40 attack, ≥ 40 benign incl. code/security-discussion lookalikes).
- [ ] `tests/unit/test_pii.py` (each type positive/negative; invalid Luhn untouched; invalid SSN ranges untouched; overlapping spans; placeholder numbering/reuse; unicode neighbours; very long input), `tests/unit/test_injection.py` (corpus: **recall ≥ 0.85, precision ≥ 0.95** at default threshold, asserted so the heuristic's limits are explicit), `tests/unit/test_guardrail_perf.py` (`perf`: p95 < 10 ms on an 8 KB prompt with 10 PII items, 500 iterations, `PERF_SLACK`).
- [ ] `tests/integration/test_guardrails_flow.py`: redact → mock `__last_request` shows placeholders only and response succeeds; block → 400, no upstream call, no budget reservation, no cache write; injection audit → 200 + flag in event stub + cache skipped; injection block → 400; `pii_mode=off` passes through.

**Verify**
```bash
uv run pytest tests/unit/test_pii.py tests/unit/test_injection.py tests/unit/test_guardrail_perf.py -q
docker compose -f docker-compose.yml -f tests/docker-compose.test.yml up -d --force-recreate --wait mock-a mock-b mock-c
uv run pytest tests/integration/test_guardrails_flow.py -q
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `GuardrailPipeline.run(request, policy) -> GuardrailResult`; flag vocabulary consumed by `UsageEventV1.guardrail_flags` and the Grafana guardrail panel (P3-T05).
- Next tasks rely on: flags are **bounded enums** (safe as metric labels); redacted messages are the only messages used for cache keys and upstream calls.
- On completion (fill): _precision/recall achieved; known false-positive patterns:_ …

---

## P2-T07 — Concurrency, tenant-isolation & privacy-invariant test suite
**Intent:** Convert Phase 2's claims (no overspend, no cross-tenant leakage, no PII leakage, correct stage order) into permanent regression tests that run in CI.
**Expected outcomes**
- **Budget race (multi-process):** fixture `gateway_processes(n=2)` launches two real `uvicorn` processes (ports 18000/18001, same Redis/Postgres). Tenant `daily_budget_micro_usd=50_000` (\$0.05); mock latency 300 ms so reservations overlap; reservation `R` computed with the same estimator. 60 concurrent requests split across both ports → assert `accepted == floor(50_000 / R)`; all rejections are `429` with `Retry-After`; a sampler polling Redis every 10 ms never observes `spent + reserved > 50_000`; at quiescence `reserved == 0` and `spent ≤ 50_000`.
- **Crash safety:** reserve via Lua with `resv_ttl_s=1`, never reconcile → next `reserve` sweeps → `reserved == 0`; a SIGKILLed gateway process mid-stream leaves a hold that expires and is released.
- **Tenant isolation:** Tenants A and B, identical prompt/params: A miss → A hit; B **miss** (exact and semantic); B stores its own; A still receives A's entry. Fuzz: 200 random (tenant, prompt, context) tuples, every hit's origin tenant equals the requester (cache entries carry a test-only origin marker). A direct Qdrant query *without* the tenant filter is allowed **in tests only** to prove data from both tenants coexists in one collection (so the filter, not separation, provides isolation).
- **Privacy invariant:** canary values (`canary+7f3a@example.com`, `123-45-6789`, `4111 1111 1111 1111`, `sk-CANARY0123456789abcdef0123`, `AKIAABCDEFGHIJKLMNOP`, `ghp_` + 36 chars, a JWT) sent in `redact` and `block` modes; assert **absent** from captured structlog output, `/metrics` text, the `emit()` event-sink stub (P3-T01 re-runs this against real Kafka), all Redis string values (`SCAN`), Qdrant payloads, and the mock's `__last_request`. In `off` mode assert it *does* reach upstream (proving the test can detect leaks) but still not logs/metrics/events.
- **Stage ordering:** blocked requests never touch cache, budget, or upstream; cache hits never reserve budget; budget rejection never calls upstream (asserted via Redis keys + mock stats).

**Todo**
- [ ] `tests/conftest.py` additions: `gateway_processes`, `redis_sampler`, `capture_logs`, `event_sink_stub`, `tenant_factory(policy_overrides)`.
- [ ] `tests/chaos/test_budget_race.py`, `tests/chaos/test_reservation_crash_sweep.py`, `tests/integration/test_tenant_isolation.py`, `tests/integration/test_privacy_invariant.py`, `tests/integration/test_stage_ordering.py`.
- [ ] `Makefile`: `test-chaos` runs `tests/chaos -m chaos`; add `test-phase2` aggregate.

**Verify**
```bash
make infra-up && docker compose -f docker-compose.yml -f tests/docker-compose.test.yml up -d --build --wait mock-a mock-b mock-c
uv run pytest tests/chaos/test_budget_race.py tests/chaos/test_reservation_crash_sweep.py -m chaos -q
uv run pytest tests/integration/test_tenant_isolation.py tests/integration/test_privacy_invariant.py tests/integration/test_stage_ordering.py -q
make lint typecheck test-unit
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: reusable fixtures (`gateway_processes`, `capture_logs`, `event_sink_stub`) used again in P3-T01/T03 chaos tests.
- Next tasks rely on: the `emit()` seam in `finalize()` (a no-op / `event_sink` hook) so P3-T01 swaps in the Kafka producer without touching pipeline code.
- On completion (fill): _measured reservation `R` and accepted count in the race test; any flake sources:_ …

---

## Phase 2 risks & mitigations
| Risk | Mitigation |
|---|---|
| Token estimate under-counts → overspend vs cap | × 1.1 safety factor, use the *max* output cap, overage metric; documented as the only overspend path |
| Semantic threshold too strict/lenient on real embeddings | Per-tenant threshold; slow smoke test records real numbers for README calibration |
| Guardrail regex ReDoS / latency spikes | Precompiled, bounded quantifiers, input size cap, perf test with p95 gate |
| Injection heuristic false positives | Default `audit`; corpus test pins precision ≥ 0.95; README documents limits (not a security boundary) |
| fastembed cold start on first request | Model baked into image; background warm-up; 75 ms lookup timeout fails open |
