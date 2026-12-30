# 02 — Phase 1: Core Proxy, Resilience & Auth

> Contracts referenced here (schema, Redis keys/Lua, headers, SSE format, mock-server API) live in [`01-architecture-and-schema.md`](01-architecture-and-schema.md) — section numbers like **§4.4** point there.
> **Phase goal:** a working, authenticated, OpenAI-compatible gateway in front of fault-injectable mock providers, with deadline budgets, fallback chains, correct pre/post-TTFT streaming failover, and a Redis-shared circuit breaker — all proven by automated chaos tests at **\$0 API cost**.
> **Estimate:** ~39 focused hours (≈ 5 working days, week 1).

## Phase 1 exit criteria (all must be true before starting Phase 2)
- [ ] `docker compose up -d --wait` brings up infra + `mock-a/b/c` + `gateway`; `curl localhost:8000/readyz` → 200.
- [ ] Official OpenAI-style request (curl) works for `stream:false` and `stream:true` with all `X-Gateway-*` headers (cache header is `MISS`; cost header is computed from the pricing catalog).
- [ ] 429-burst chaos test passes: **0 client errors**, breaker `CLOSED→OPEN→HALF_OPEN→CLOSED`, traffic shifts and recovers.
- [ ] Pre-first-token stream failure → transparent fallback; mid-stream failure → clean SSE error + `[DONE]` + breaker failure recorded.
- [ ] `make lint typecheck test-unit` green; `make test-int test-chaos` green against compose stack.

## Dependency graph
```mermaid
flowchart LR
  T01[P1-T01 scaffold] --> T02[P1-T02 compose] --> T03[P1-T03 schema]
  T03 --> T04[P1-T04 ASGI auth]
  T01 --> T05[P1-T05 adapters + mock]
  T05 --> T06[P1-T06 anthropic/gemini]
  T04 --> T07[P1-T07 sync proxy + deadline + chain]
  T05 --> T07
  T07 --> T08[P1-T08 SSE + failover]
  T08 --> T09[P1-T09 Redis breaker + chaos]
```
`P1-T05` and `P1-T03/T04` can be developed in parallel after `P1-T02`.

## Task template (applies to every task in all phases)
`Task ID` · `Intent` · `Expected outcomes` · `Todo` (concrete paths) · `Verify` (exact commands) · `Status` · `Handoff notes` (what the next task may rely on + a blank "On completion" block to fill).

## Conventions used by all Verify commands
- Python tooling via **uv** (`uv run …`). Shell examples work in bash and PowerShell unless noted.
- Integration/chaos tests read connection info from env defaults matching compose: `DATABASE_URL=postgresql+asyncpg://llmgw:llmgw@localhost:5432/llmgw`, `REDIS_URL=redis://localhost:6379/0`, `QDRANT_URL=http://localhost:6333`, `KAFKA_BOOTSTRAP_SERVERS=localhost:19092`, `MOCK_A_URL=http://localhost:9001/v1` (b → 9002, c → 9003).
- Test isolation: integration fixtures create a throw-away tenant + key per test, use Redis DB 15 (`flushdb` in fixture), and a separate Postgres DB `llmgw_test` (created by `conftest.py`, migrated via Alembic).

---

## P1-T01 — Repo scaffolding, tooling & shared primitives
**Intent:** Establish a reproducible Python 3.12 project with lint/type/test gates, typed settings, JSON logging with request context, and money primitives used everywhere.
**Expected outcomes**
- `uv sync` installs all runtime + dev dependencies; `uv.lock` committed; **no `torch`/CUDA** in the lock.
- `make lint` (ruff check + format --check), `make typecheck` (mypy strict), `make test-unit` work.
- `Settings` object exposes every env var from `.env.example`.
- `money.py` converts `Decimal` USD ↔ micro-USD with ceil rounding; `cost_micro(in_tok, out_tok, in_rate, out_rate)`.
- Logger emits JSON lines including `request_id`/`tenant_id` from `contextvars`, and a scrub processor that drops keys named `messages`, `prompt`, `content`, `authorization`.

**Todo**
- [x] `pyproject.toml` — project `llm-gateway-router`, `requires-python = ">=3.12,<3.13"`, runtime deps (§0: fastapi, uvicorn[standard], pydantic, pydantic-settings, httpx, sqlalchemy[asyncio], asyncpg, alembic, redis, qdrant-client, fastembed, aiokafka, prometheus-client, structlog, orjson, pyyaml); dev group (pytest, pytest-asyncio, respx, asgi-lifespan, ruff, mypy, types-PyYAML, locust, openai); `[tool.pytest.ini_options]` (`asyncio_mode="auto"`, markers `integration`, `chaos`, `perf`, `slow`); `[tool.ruff]` (§10.3); `[tool.mypy] strict = true` scoped to `src/llmgw`.
- [x] `Makefile` targets: `install`, `lint`, `format`, `typecheck`, `test-unit`, `test-int`, `test-chaos`, `infra-up`, `up`, `down`, `migrate`, `seed`, `demo`, `bench-1`, `bench-2`, `bench-3`, `bench-smoke` (later targets may be stubs echoing "implemented in P3-T0x").
- [x] `.gitignore`, `.dockerignore`, `.env.example` (all vars from §7.7 + `API_KEY_PEPPER`, `ADMIN_API_KEY`, `EMBEDDER`, `TELEMETRY_QUEUE_SIZE`, `LOG_LEVEL`, provider keys blank).
- [x] `src/llmgw/__init__.py`, `src/llmgw/config.py` (`Settings`, `load_providers_yaml()`, `${VAR:-default}` expansion).
- [x] `src/llmgw/shared/logging.py`, `src/llmgw/shared/money.py`.
- [x] `tests/unit/test_settings.py`, `tests/unit/test_money.py`, `tests/unit/test_logging.py` (asserts scrubbed keys + context fields).

**Verify**
```bash
uv sync --all-groups
make lint typecheck
uv run pytest tests/unit/test_settings.py tests/unit/test_money.py tests/unit/test_logging.py -q
uv run python -c "import importlib.util,sys; sys.exit(1 if importlib.util.find_spec('torch') else 0)"   # must exit 0 (torch absent)
```
**Status:** `[x] done`
**Handoff notes**
- Provides: `llmgw.config.Settings`, `llmgw.shared.money`, `llmgw.shared.logging.configure_logging()` + `bind_request_context()`.
- Next tasks rely on: env var names in `.env.example` being final (changing them later breaks compose).
- On completion: Locked dependencies matching §0 specs: Python 3.12 (CPython 3.12.14), `fastapi==0.170.3`, `uvicorn==0.58.0`, `pydantic==2.14.4`, `pydantic-settings==2.16.4`, `httpx==0.29.0`, `sqlalchemy==2.1.10`, `asyncpg==0.32.0`, `alembic==1.20.1`, `redis==8.2.1`, `qdrant-client==1.21.0`, `fastembed==0.10.0`, `aiokafka==0.15.0`, `prometheus-client==0.27.0`, `structlog==26.1.0`, `orjson==3.13.0`, `pyyaml==6.0.5`, `pytest==9.2.0`, `pytest-asyncio==1.5.0`, `respx==0.23.1`, `locust==2.49.0`, `openai==3.76.1`, `ruff==0.17.8`, `mypy==2.5.0`. Deviations: None. `torch`/CUDA confirmed absent.

---

## P1-T02 — Docker image & Compose stack (infra services)
**Intent:** One-command local infrastructure that matches production topology (Postgres, Redis, Qdrant, Redpanda) with health checks and pre-created topics.
**Expected outcomes**
- `docker compose up -d --wait postgres redis qdrant redpanda` succeeds; topics `llm.usage.events` (6 partitions) and `llm.usage.dlq` (3) exist.
- A single multi-stage `Dockerfile` (python:3.12-slim, `uv` for install, non-root user) is reusable by `gateway`, `telemetry-consumer`, `mock-*`, `migrate` via different `command`s. (App services are declared now but only become runnable in later tasks.)
- `observability` / `loadtest` profile placeholders are **not** added yet (P3).

**Todo**
- [x] `Dockerfile` (builder installs deps with `uv sync --frozen --no-dev`; runtime copies `.venv`; build arg `PRELOAD_EMBEDDING_MODEL=false`; `fastembed` model baked in later by P2-T04).
- [x] `docker-compose.yml` services:
  - `postgres:16-alpine` (healthcheck `pg_isready`, volume, db/user `llmgw`).
  - `redis:7-alpine` with `--appendonly yes` (healthcheck `redis-cli ping`).
  - `qdrant/qdrant:v1.21.0` (healthcheck via bash `/dev/tcp` or `GET /readyz` — *verify the image ships a usable tool; fall back to `depends_on: service_started` + client-side wait*).
  - `redpandadata/redpanda:v26.1.22` single node: `redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 --advertise-kafka-addr internal://redpanda:9092,external://localhost:19092` (*verify flags with `--help`*), healthcheck `rpk cluster health`.
  - `redpanda-init` (same image, entrypoint script creating topics, `restart: "no"`).
  - Declared-but-not-yet-runnable: `migrate`, `gateway`, `telemetry-consumer`, `mock-a`, `mock-b`, `mock-c` (use `profiles: ["app"]` temporarily; P1-T07 removes the profile for those that exist).
- [x] `infra/redpanda/create-topics.sh` (`rpk topic create llm.usage.events -p 6 -r 1`, `llm.usage.dlq -p 3 -r 1`, retention configs per §6; idempotent).
- [x] `scripts/wait_for_stack.py` (`--services` list; polls TCP/HTTP with timeout; exit 1 on failure).
- [x] `Makefile`: `infra-up` (`docker compose up -d --wait postgres redis qdrant redpanda && docker compose run --rm redpanda-init`), `down`.

**Verify**
```bash
docker compose config -q
make infra-up
docker compose exec redpanda rpk topic list          # shows llm.usage.events (6) and llm.usage.dlq (3)
docker compose exec redis redis-cli ping             # PONG
uv run python scripts/wait_for_stack.py --services postgres,redis,qdrant,redpanda
```
**Status:** `[x] done`
**Handoff notes**
- Provides: reachable infra on the default ports of Phase 1 conventions; host Kafka port **19092**.
- Next tasks rely on: DB name/user `llmgw`, Redis AOF on, topic names/partitions per §6.
- On completion:
  - _Redpanda:_ the planned flags work unchanged (`redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned --kafka-addr … --advertise-kafka-addr …`; `--mode/--kafka-addr/--advertise-kafka-addr` confirmed via `rpk redpanda start --help`, the rest are Seastar pass-through). Healthcheck is `rpk cluster health | grep -E 'Healthy:.+true'` (plain `rpk cluster health` may exit 0 while unhealthy). `redpanda-init` runs `infra/redpanda/create-topics.sh` via `/bin/bash` (mounted, LF endings enforced by `.gitattributes` `*.sh text eol=lf`); it checks existence, creates with `retention.ms`, and always re-applies retention (7 d = 604800000, 30 d = 2592000000 ms).
  - _Qdrant:_ image has `bash` but no `curl`/`wget`/`nc`; healthcheck uses bash `/dev/tcp` to `GET /readyz` (no `service_started` fallback needed).
  - _Host-port overrides:_ `POSTGRES_HOST_PORT` (default 5432) and `REDIS_HOST_PORT` (default 6379) remap host ports in `docker-compose.yml` when another stack holds them; `scripts/wait_for_stack.py` reads the same vars. If overridden, also point `DATABASE_URL`/`REDIS_URL` (tests, Alembic) at the new ports. Qdrant 6333 and Kafka 19092 are fixed.
  - _Dockerfile:_ `uv sync --frozen --no-dev --no-editable` (project installed into `.venv`; runtime copies only `/app/.venv`, user `app` uid 10001). `COPY` of `config/`, `migrations/`, `alembic.ini` must be added by P1-T03/P1-T07 when those exist. App service `command`s in compose (`llmgw.gateway.main:create_app --factory`, `llmgw.consumer.main`, `llmgw.mock_llm.app:app`, `alembic upgrade head`) are provisional until their tasks land.
  - _Verification env:_ this machine has an unrelated stack on 5432/6379, so verification ran with `POSTGRES_HOST_PORT=5434 REDIS_HOST_PORT=6381`.

---

## P1-T03 — PostgreSQL schema, Alembic migration & pricing catalog
**Intent:** Create the durable state model (§3) with async SQLAlchemy 2.0 models, a reversible Alembic migration, and a pricing catalog that computes costs in integer micro-USD.
**Expected outcomes**
- `alembic upgrade head` creates all tables/indexes from §3; `downgrade base` cleanly reverses.
- `model_catalog` seeded from `config/pricing.seed.yaml` (mock models + commented real-model entries marked `# VERIFY PRICE` — **never invent prices**; mock prices: `mock-fast` 0.10/0.40, `mock-frontier` 5.00/15.00 USD per Mtok).
- `PricingCatalog.cost_micro(provider, model, prompt_tokens, completion_tokens)` is exact (Decimal) and cached in-process with 15 s TTL.
- DB constraints enforced (`UNIQUE(request_id)`, CHECKs, FKs).

**Todo**
- [x] `src/llmgw/shared/db/base.py` (`DeclarativeBase`), `models.py` (`Tenant`, `ApiKey`, `TenantPolicy`, `ModelCatalog`, `UsageEvent`, `UsageRollupDaily` using `Mapped[]`), `session.py` (`create_engine(url)`, `async_sessionmaker`, pool sizes from settings).
- [x] `alembic.ini`, `migrations/env.py` (async engine, `target_metadata`), `migrations/versions/0001_initial.py` (hand-written to match §3 exactly, including partial indexes + BRIN).
- [x] `config/pricing.seed.yaml`; `src/llmgw/shared/db/seed.py` (`seed_catalog(session)` upsert by `(provider, model)`).
- [x] `src/llmgw/gateway/budget/pricing.py` (`PricingCatalog`, `ModelPrice` dataclass).
- [x] `tests/unit/test_pricing.py` (rounding edge cases: 1 token at \$0.15/Mtok → 1 micro; large counts; zero), `tests/integration/test_schema.py` (constraints: duplicate request_id raises `IntegrityError`; FK violation; CHECK on `pii_mode`).
- [x] `tests/conftest.py` (`test_database_url` session fixture creates/reuses `llmgw_test` and migrates it; `db_session` rollback-per-test fixture).

**Verify**
```bash
make infra-up
uv run alembic upgrade head && uv run alembic downgrade base && uv run alembic upgrade head
uv run pytest tests/unit/test_pricing.py tests/integration/test_schema.py -q
```
**Status:** `[x] done`
**Handoff notes**
- Provides: ORM models, `PricingCatalog`, seeded catalog; `usage_events` is **write-only for the consumer** (nothing else inserts).
- Next tasks rely on: column names exactly as §3 (consumer in P3-T02 and usage API in P3-T04).
- On completion:
  - _Migration revision id:_ `0001` (file `migrations/versions/0001_initial.py`, `down_revision = None`). `alembic upgrade head` → `downgrade base` → `upgrade head` verified; `alembic check` reports no model/migration drift.
  - _Column deviations:_ none in names/types/defaults/FKs/UNIQUEs/partial indexes/BRIN. Only addition: CHECK constraints are **explicitly named** (`ck_tenants_status`, `ck_tenant_policies_{auto_threshold,semantic_threshold,daily_budget,monthly_budget,pii_mode,injection_action}`, `ck_usage_events_cache_status`) instead of Postgres auto-names. `uq_usage_events_request_id` is named per §3. `downgrade` drops all tables but leaves the `pgcrypto` extension installed.
  - _Driver/DB notes:_ async-only (`postgresql+asyncpg`). `env.py` reads `Settings().database_url` (env > `.env` > default) unless `sqlalchemy.url` is set programmatically, so `DATABASE_URL` overrides (port 5434, `llmgw_test`) work with no hardcoded port. Tests run Alembic in a subprocess with `DATABASE_URL` pointed at `llmgw_test` (derived from `DATABASE_URL` by swapping the DB name; created via the `postgres` DB on the same server). `UsageEvent`/`TenantPolicy` etc. rely on server defaults (`gen_random_uuid()`, `now()`).
  - _Settings:_ added `DB_POOL_SIZE` (10) and `DB_MAX_OVERFLOW` (10) to `Settings` and `.env.example`. `create_engine(url, settings=None)` and `create_session_factory(engine)` live in `shared/db/session.py`.
  - _Pricing:_ `PricingCatalog(loader, ttl_s=15.0, clock=time.monotonic)` with `async get()` / `async cost_micro(provider, model, prompt_tokens, completion_tokens)` (delegates to `shared.money.cost_micro`); `db_price_loader(session_factory)` builds the DB loader; unknown model → `UnknownModelError`. Seed (`seed_catalog(session, path=None)`, also `python -m llmgw.shared.db.seed` / `make seed`) covers `mock-a/b/c` × `mock-fast` (0.10/0.40) and `mock-frontier` (5.00/15.00); real-model entries are commented out with `"VERIFY"` placeholder prices (`# VERIFY PRICE`) which fail loudly if uncommented unedited. The seed is **not** auto-run by the migration; call `make seed`.
  - _Dockerfile:_ runtime stage now copies `config/`, `migrations/`, `alembic.ini` (untested build; no image build was run in this task).

---

## P1-T04 — Pure ASGI middleware: request context, HMAC API-key auth, admin auth, tenant/key admin endpoints
**Intent:** Build the request boundary without `BaseHTTPMiddleware` so SSE is never buffered, and establish tenant identity + policy context for everything downstream.
**Expected outcomes**
- Middleware stack (outermost → innermost): `RequestContextMiddleware` (generates `req_<uuid4hex>`, sets `X-Request-Id`, echoes valid client id as `X-Client-Request-Id`, binds log context, measures duration) → `AuthMiddleware` → `AccessLogMiddleware` (method, path, status, duration, tenant — never bodies/headers).
- `AuthMiddleware`: public paths `/healthz`, `/readyz`, `/metrics`, `/docs`, `/openapi.json`; `/admin/*` requires `ADMIN_API_KEY` (`hmac.compare_digest`); `/v1/*` requires `Bearer llmgw_<key_id>_<secret>` verified per §3 with an in-process TTL cache (30 s positive / 5 s negative). Failure → OpenAI-shaped `401`. Suspended tenant → `403`.
- Auth sets `scope["state"]["tenant"] = TenantContext(id, slug, policy)`; `PolicyStore` loads `tenant_policies` with 15 s TTL and **stale-if-error**.
- Admin endpoints: `POST /admin/v1/tenants` (creates tenant + default policy), `POST /admin/v1/tenants/{id}/api-keys` (returns the plaintext key **once**), `PUT /admin/v1/tenants/{id}/policy`.
- `GET /healthz` (always 200), `GET /readyz` (Postgres + Redis required; Qdrant/Kafka optional → `degraded`).
- **Streaming-safety proof:** a unit test streams 5 chunks 50 ms apart through the full middleware stack and asserts arrival spacing ≥ 40 ms (no buffering).

**Todo**
- [ ] `src/llmgw/gateway/asgi/request_context.py`, `auth.py`, `access_log.py`, `errors.py` (OpenAI error envelope helper `send_error(send, status, code, message)`).
- [ ] `src/llmgw/gateway/main.py` (`create_app()`, lifespan: engine, redis pool, `httpx` clients placeholder, `PolicyStore`; registers routers; adds middleware by wrapping the ASGI app).
- [ ] `src/llmgw/gateway/api/health.py`, `api/admin.py`, `api/schemas.py` (error models, tenant/policy DTOs with pydantic validation of §3 CHECK ranges).
- [ ] `src/llmgw/shared/db/repositories.py` (`TenantRepo`, `ApiKeyRepo`, `PolicyRepo`), `src/llmgw/gateway/auth_keys.py` (`generate_key()`, `hash_key(pepper, key)`).
- [ ] `tests/unit/test_auth_middleware.py` (valid, malformed, wrong secret, revoked, suspended, admin routes with tenant key → 401/403, timing-safe compare used), `tests/unit/test_asgi_streaming_passthrough.py`, `tests/integration/test_admin_keys.py` (create tenant → key → authenticated call to `GET /v1/models` placeholder returns 200; plaintext key never retrievable again).

**Verify**
```bash
make infra-up && uv run alembic upgrade head
uv run pytest tests/unit/test_auth_middleware.py tests/unit/test_asgi_streaming_passthrough.py tests/integration/test_admin_keys.py -q
make lint typecheck
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `TenantContext`, `PolicyStore.get(tenant_id)`, error-envelope helper, app factory with lifespan resources on `app.state`.
- Next tasks rely on: `request.state.tenant`, `request.state.request_id`; log context vars set per request.
- On completion (fill): _key format deviations; cache TTLs actually used:_ …

---

## P1-T05 — Provider abstraction, OpenAI-compatible adapter & fault-injectable mock LLM
**Intent:** Define the normalized adapter contract and implement the OpenAI-compatible adapter (covers OpenAI, Ollama, vLLM, and mocks) plus a deterministic mock provider server with a fault-injection control plane (§7.8).
**Expected outcomes**
- Normalized types: `UpstreamRequest`, `UpstreamResult(text/choices, finish_reason, usage, raw_model)`, `StreamEvent(delta, finish_reason, usage)`, `HopTimeouts(connect, ttft, read_idle, total)`.
- Error taxonomy (§4.5 classification): `ConnectTimeoutError`, `TTFTTimeoutError`, `UpstreamStatusError(status, retry_after)`, `StreamInterruptedError`, `ClientRequestError` (400-class, neutral, non-fallback), `ProviderAuthError` (401/403: fallback allowed, breaker-neutral, error log). Each exposes `counts_toward_breaker: bool` and `fallback_allowed: bool`.
- `OpenAICompatAdapter` using a pooled `httpx.AsyncClient`, mapping httpx timeouts → taxonomy, handling `stream_options.include_usage`, and `[DONE]`.
- Mock server obeys §7.8: determinism (same prompt ⇒ same bytes), latency/TTFT/jitter, error rate with `Retry-After`, `fail_next_n`, hanging (timeout) responses, and abrupt mid-stream drop after N chunks (connection closed without terminating chunk).
- Three mock processes on 9001/9002/9003 via compose (`MOCK_NAME` env sets `x-mock-provider` header and stats).

**Todo**
- [ ] `src/llmgw/gateway/providers/base.py`, `errors.py`, `registry.py` (builds adapters from `config/providers.yaml`; skips providers whose key env is missing; owns httpx clients, closes on shutdown).
- [ ] `src/llmgw/gateway/providers/openai_compat.py`, `ollama.py` (thin: no auth header, `base_url` default).
- [ ] `src/llmgw/mock_llm/app.py`, `faults.py`, `content.py`; compose: `mock-a`, `mock-b`, `mock-c` (`command: uvicorn llmgw.mock_llm.app:app --host 0.0.0.0 --port 900x`), drop their `app` profile.
- [ ] `config/providers.yaml`, `config/routing.default.yaml` (§7.7).
- [ ] `tests/unit/test_mock_llm.py` (determinism, fault-rate determinism with seed, drop-after-N), `tests/unit/test_openai_compat_adapter.py` (respx: 200 JSON, 429 w/ Retry-After, 500, 401, 400, SSE happy path, truncated stream), `tests/integration/test_adapter_against_mock.py` (real HTTP to `mock-a`: streaming + `drop_after_chunks` → `StreamInterruptedError`; hang → `TTFTTimeoutError` when caller applies `asyncio.wait_for`).

**Verify**
```bash
docker compose up -d --build --wait mock-a mock-b mock-c
curl -s localhost:9001/v1/chat/completions -H 'content-type: application/json' \
  -d '{"model":"mock-fast","messages":[{"role":"user","content":"hello"}]}'   # deterministic JSON
uv run pytest tests/unit/test_mock_llm.py tests/unit/test_openai_compat_adapter.py tests/integration/test_adapter_against_mock.py -q
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `ProviderRegistry.get(name)`, `adapter.complete()` / `adapter.open_stream()` (returns after response headers; yields `StreamEvent`), error taxonomy flags, mock control plane used by every chaos test (`tests/conftest.py` gets a `mock_control(provider)` fixture here).
- Next tasks rely on: deterministic token counting `ceil(len(text)/4)` shared by mock and gateway estimator (single function in `llmgw.shared.tokens`, create it here).
- On completion (fill): …

---

## P1-T06 — Anthropic & Gemini adapters (normalization layer)
**Intent:** Prove the adapter abstraction by translating the OpenAI-shaped request/response/stream into Anthropic Messages and Gemini `generateContent` native APIs (text-only v1).
**Expected outcomes**
- `AnthropicAdapter`: `system` messages → top-level `system`; `max_tokens` mandatory (injected from tenant cap/default); headers `x-api-key`, `anthropic-version`; SSE events `message_start` (input tokens), `content_block_delta` (`text_delta`), `message_delta` (stop_reason + output tokens), `message_stop`; finish map `end_turn→stop`, `max_tokens→length`. *(verify against current Anthropic docs before coding)*
- `GeminiAdapter`: `POST /v1beta/models/{model}:generateContent` and `:streamGenerateContent?alt=sse`; roles `user`/`model`; `systemInstruction`; `generationConfig` (`temperature`, `topP`, `maxOutputTokens`, `stopSequences`); `usageMetadata` → usage; finish map `STOP→stop`, `MAX_TOKENS→length`, `SAFETY→content_filter`; auth header `x-goog-api-key`. *(verify)*
- Both raise the same error taxonomy as P1-T05; requests with `tools` raise `UnsupportedFeatureError` → `400 unsupported_feature`.
- Contract fixtures are **recorded-shape fixtures committed to the repo** (hand-authored from official docs; no live calls in CI). An optional manual script is allowed but never run in CI.

**Todo**
- [ ] `src/llmgw/gateway/providers/anthropic.py`, `gemini.py`; register types in `registry.py`.
- [ ] `tests/fixtures/anthropic/{message.json,stream.sse,error_429.json}`, `tests/fixtures/gemini/{generate.json,stream.sse,error_503.json}`.
- [ ] `tests/unit/test_anthropic_adapter.py`, `tests/unit/test_gemini_adapter.py` (request body mapping golden tests; stream → `StreamEvent` golden; usage mapping; unsupported tools; error mapping).

**Verify**
```bash
uv run pytest tests/unit/test_anthropic_adapter.py tests/unit/test_gemini_adapter.py -q
make lint typecheck
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: all five provider types behind one interface; capability flag `supports_tools` on each adapter (router filters on it in P2-T01).
- On completion (fill): _API details that differed from docs in §…:_ …

---

## P1-T07 — OpenAI-compatible sync proxy, deadline budgets & fallback chains
**Intent:** Ship `POST /v1/chat/completions` (non-streaming) and `GET /v1/models` with the full header contract, a request deadline budget across hops, and chain-based fallback (breaker plugged in later via a port).
**Expected outcomes**
- Pydantic v2 request models per §7.3 (tolerant of unknown fields; `n != 1` → 400).
- `RequestDeadline` computed from `min(X-Request-Timeout-Ms or policy.request_deadline_ms, policy cap)`; per-hop `HopTimeouts`: `connect = min(provider.connect, remaining)`, `ttft = min(provider.ttft, remaining)`, hop may consume at most **60 %** of remaining time while other candidates remain (guarantees later hops a share); a hop is **not started** if `remaining < 250 ms` → `504 deadline_exceeded`.
- `FailoverOrchestrator.run_sync(chain, request, deadline, breaker: BreakerPort)`; `NoopBreaker` is the default until P1-T09. Fallback triggers: `fallback_allowed` errors only; `ClientRequestError` returned to client unchanged (400) without fallback.
- Static `ChainResolver` (from `routing.default.yaml`: alias or concrete model → chain). **P2-T01 replaces it** (interface `resolve(tenant_ctx, request) -> RoutePlan`).
- Response carries all headers from §7.4 (`X-Gateway-Cache: MISS` for now; cost = `PricingCatalog.cost_micro` of provider usage).
- `GET /v1/models` lists aliases + enabled catalog models.
- Provider metrics hooks stubbed via `gateway/metrics.py` (just the registry object; metrics added in P1-T09/P3-T04).

**Todo**
- [ ] `src/llmgw/gateway/api/schemas.py` (extend: `ChatCompletionRequest`, `ChatCompletionResponse`, `Usage`), `api/chat.py` (sync branch), `api/models.py`.
- [ ] `src/llmgw/gateway/resilience/deadline.py`, `resilience/failover.py` (+ `BreakerPort`, `NoopBreaker`), `src/llmgw/gateway/routing/aliases.py` (static resolver stub), `src/llmgw/gateway/metrics.py` (registry stub).
- [ ] `src/llmgw/gateway/api/headers.py` (`build_gateway_headers(...)`).
- [ ] compose: enable `gateway` + `migrate` services (command `uvicorn llmgw.gateway.main:create_app --factory --host 0.0.0.0 --port 8000`).
- [ ] `tests/unit/test_deadline.py` (hop budget math, 60 % rule, skip rule, header override cap), `tests/unit/test_failover_sync.py` (fake adapters: primary 500 → secondary OK count=1; 400 not retried; all fail → 502; deadline → 504; 401 provider → fallback + neutral), `tests/integration/test_chat_sync.py` (headers present and well-formed; fallback via mock fault; `GET /v1/models`; invalid key 401).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c
uv run pytest tests/unit/test_deadline.py tests/unit/test_failover_sync.py tests/integration/test_chat_sync.py -q
docker compose up -d --build --wait gateway && curl -s localhost:8000/readyz
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `ChatPipeline` skeleton with explicit stage slots (guardrails → route → cache → budget → dispatch → finalize) as no-op/ stub stages that Phase 2 fills; `BreakerPort`, `ChainResolver`, `RoutePlan`.
- Next tasks rely on: `FailoverOrchestrator` signature; `finalize()` hook that later reconciles budget, writes cache, emits telemetry (stub now).
- On completion (fill): …

---

## P1-T08 — SSE streaming proxy with pre-TTFT failover & clean post-TTFT termination
**Intent:** Implement ADR-1 exactly: transparent failover before the first token, clean error termination after it, correct partial-usage accounting and cancellation handling.
**Expected outcomes**
- `stream:true` → `text/event-stream` via `StreamingResponse`; **headers sent only after the first upstream content chunk** (so `X-Gateway-Provider`, `X-Gateway-Fallback-Count`, `X-Gateway-TTFT-Ms`, reserved-cost header are accurate).
- Commit point: first chunk containing non-empty `delta.content` (or a `finish_reason`); role-only preamble chunks from upstream are held back and re-emitted with the first content chunk. Failures before commit → next hop within deadline; zero client-visible error.
- After commit: upstream error/idle-timeout/EOF-without-finish → emit SSE error event + `data: [DONE]`, close; breaker-failure recorded (via `BreakerPort`); partial usage computed (provider usage if present else `estimate_tokens(streamed_text)`).
- Final comment frame `: gateway-cost-usd=…` before `[DONE]`; usage chunk emitted only if client set `stream_options.include_usage` (gateway always asks upstream for usage).
- Client disconnect → cancel upstream request promptly (`aclose()`), finalize exactly once with `status_code=499`, using `asyncio.shield`/tracked background task so reconciliation survives cancellation.
- `finalize()` is idempotent (guarded by a per-request flag) and runs in a tracked background task set drained on shutdown.

**Todo**
- [ ] `src/llmgw/gateway/api/sse.py` (`encode_chunk`, `encode_error`, `encode_comment`, `DONE`), extend `api/chat.py` stream branch, extend `resilience/failover.py` with `open_stream_with_failover(...) -> CommittedStream`.
- [ ] `src/llmgw/gateway/tasks.py` (`BackgroundTasks` registry: `spawn(coro)`, `drain(timeout)`).
- [ ] `tests/unit/test_sse_encoder.py`, `tests/integration/test_chat_stream.py` (happy path: chunk order, usage chunk, headers, `[DONE]`; arrival-spacing test against mock `tokens_per_s=20` proves no buffering), `tests/integration/test_stream_failover.py` (mock-a `fail_next_n=1,status=500` → served by mock-b, `Fallback-Count: 1`, zero client error; mock-a `ttft_ms=5000` with `ttft_timeout=500ms` → fallback; `drop_after_chunks=3` → client gets 3 content chunks + error event + `[DONE]`, mock-b **not** called; client disconnect → mock-a stats show cancelled connection).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c
uv run pytest tests/unit/test_sse_encoder.py tests/integration/test_chat_stream.py tests/integration/test_stream_failover.py -q
curl -N localhost:8000/v1/chat/completions -H "Authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"model":"tier-fast","stream":true,"messages":[{"role":"user","content":"stream please"}]}'
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `CommittedStream` abstraction (headers info + async iterator + `finalize(outcome)`), streaming failover semantic frozen per ADR-1.
- Next tasks rely on: `FinalizeOutcome(status, prompt_tokens, completion_tokens, provider, model, error_code)` — consumed by budget reconcile (P2-T05), cache write (P2-T03/T04), telemetry (P3-T01).
- On completion (fill): _decisions on role-chunk holdback; edge cases found:_ …

---

## P1-T09 — Redis-backed shared circuit breaker + chaos/failover test suite
**Intent:** Implement ADR-3: atomic cross-replica breaker state machine with rolling window thresholds, single-probe `HALF_OPEN`, integrated into the orchestrator, then prove resilience with scripted chaos tests.
**Expected outcomes**
- `RedisBreaker` implementing `BreakerPort`: `acquire(provider) -> ALLOW|PROBE|DENY(retry_in_ms)`, `record(provider, ok, was_probe)`, using Lua scripts of §4.4/§4.5 loaded with `register_script` (EVALSHA with NOSCRIPT recovery by redis-py).
- Outcome mapping per §4.5 classification; neutral results recorded as "reachable" for probes only.
- Breaker config per provider from `providers.yaml` (defaults in §4.5); tests override with `window_ms=10000, min_calls=5, failure_count=5, cooldown_ms=2000`.
- Open breaker ⇒ hop skipped instantly (counts toward `X-Gateway-Fallback-Count`); all breakers open and no chain left → `503 upstream_unavailable` with `Retry-After`.
- Redis failure inside breaker calls → logged, `LocalBreaker` (in-process, same state machine) used; metric `gateway_breaker_redis_errors_total`.
- `GET /admin/v1/breakers` returns per-provider state; Prometheus gauge `gateway_breaker_state` + `gateway_breaker_transitions_total` registered now.
- **Chaos suite proves:**
  1. *429 burst*: mock-a `{mode:error,status:429,rate:1.0}` → N requests during burst all return 200 (served by mock-b), breaker for mock-a reaches `OPEN`, after cooldown a `HALF_OPEN` probe is the **only** call to mock-a, mock-a cleared → probe succeeds → `CLOSED` → traffic returns; client error rate = 0 throughout.
  2. *Single probe*: 50 concurrent requests arriving at cooldown expiry send exactly 1 request to mock-a.
  3. *Stream pre-first-token* failure → seamless fallback (re-asserted with breaker enabled); *mid-stream* failure → clean termination and breaker failure count increments.
  4. *Client errors don't trip*: 100 requests with provider-side 400 → breaker stays `CLOSED`.
  5. *Multi-replica*: two independent gateway app instances (separate `create_app()` calls, same Redis) — failures observed via instance A open the breaker for instance B.

**Todo**
- [ ] `src/llmgw/gateway/resilience/breaker.py` (`BreakerConfig`, `RedisBreaker`, `LocalBreaker`, `BreakerRegistry`), `resilience/lua/breaker_acquire.lua`, `resilience/lua/breaker_record.lua` (verbatim from §4.4/4.5 + inline comments).
- [ ] Wire into `failover.py` (sync + stream); `api/admin.py` (`GET /admin/v1/breakers`); `gateway/metrics.py` (breaker metrics).
- [ ] `tests/integration/test_breaker_lua.py` (transition table driven test; window expiry using short windows; concurrency of `acquire`), `tests/chaos/test_breaker_failover.py`, `tests/chaos/test_stream_failure_trips_breaker.py`, `tests/chaos/test_multi_replica_breaker.py`, `tests/chaos/test_client_errors_neutral.py`, `tests/conftest.py` additions (`two_gateways` fixture, `mock_control`, `wait_for_breaker_state(provider, state, timeout)`).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c
uv run pytest tests/integration/test_breaker_lua.py -q
uv run pytest tests/chaos -m chaos -q
make lint typecheck test-unit
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: complete Phase 1 resilience; `BreakerPort` wired; metrics registry in `gateway/metrics.py` with breaker metrics; fixtures for chaos tests reused in P2-T07 and P3-T03.
- Next tasks rely on: `FinalizeOutcome` still stubbed for budget/cache/telemetry — Phase 2 fills those stages without touching failover code.
- On completion (fill): _timing assumptions (cooldown/sleep) that made tests flaky or stable:_ …

---

## Phase 1 risks & mitigations
| Risk | Mitigation |
|---|---|
| SSE buffering sneaks in via middleware/proxy | Unit spacing test (P1-T04) + integration spacing test (P1-T08); `X-Accel-Buffering: no` |
| Chaos tests flaky on timing | Redis `TIME` in Lua + short, explicit cooldowns; `wait_for_breaker_state` polling helper, never bare `sleep` |
| Real provider API drift (Anthropic/Gemini) | Golden fixtures + *(verify)* markers; real-provider smoke is manual only |
| Compose health-check differences per image | Fallback to client-side `wait_for_stack.py` (P1-T02) |
