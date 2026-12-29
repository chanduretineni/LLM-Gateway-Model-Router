# 01 — Architecture, Schema & Contracts

> **Project:** Production LLM Gateway & Model Router
> **Audience roles:** AI Engineer · AI Platform Engineer · Forward Deployed Engineer · SDE-2 · Senior SWE
> **Budget:** 2–3 focused weeks, 3 phases, 24 tasks (P1 = 9, P2 = 7, P3 = 8)
> **Plan files:** this file (reference) → [`02`](02-phase1-core-proxy-resilience-and-auth.md) → [`03`](03-phase2-routing-cache-budgets-and-guardrails.md) → [`04`](04-phase3-kafka-observability-chaos-and-ci.md)

This file is the **single source of truth** for contracts (schema, keys, topics, headers). Phase files reference it by section number (e.g. "§5.2") instead of repeating it.

---

## 0. Verified dependency versions (checked against PyPI / Docker Hub on 2026-12-28)

| Component | Pin / range in plan | Notes |
|---|---|---|
| Python | `3.12` | `python:3.12-slim` base image |
| `fastapi` | `>=0.169,<1` | latest seen 0.169.1 |
| `uvicorn[standard]` | `>=0.58` | |
| `pydantic` / `pydantic-settings` | `>=2.14` / `>=2.16` | v2 only |
| `httpx` | `>=0.29` | pooled `AsyncClient`, streaming |
| `sqlalchemy[asyncio]` | `>=2.0,<2.2` | user requirement is 2.0 API (latest is 2.1.x; stay on 2.0-style `Mapped[]` / `AsyncSession`) |
| `asyncpg` | `>=0.32` | |
| `alembic` | `>=1.20` | |
| `redis` (redis-py) | `>=8.2` | `redis.asyncio`, `register_script` for Lua |
| `qdrant-client` | `>=1.21,<2` | matches server `v1.21.0`; use `query_points` (not deprecated `search`) |
| `fastembed` | `>=0.10` | CPU ONNX; **never** add `torch`/`sentence-transformers` |
| `aiokafka` | `>=0.15` | chosen over `confluent-kafka` (pure asyncio, no librdkafka build in CI) |
| `prometheus-client` | `>=0.27` | |
| `structlog` | `>=26.1` | JSON logs + contextvars |
| `orjson` | `>=3.13` | hot-path JSON |
| `pytest`, `pytest-asyncio` (`>=1.5`), `respx` (`>=0.23`) | dev group | |
| `locust` | `>=2.48` | |
| `openai` | `>=1.50` (resolve latest via `uv lock`) | used only by demo script + contract test |
| `ruff`, `mypy` | `>=0.17`, `>=2.5` | |
| Docker `redpandadata/redpanda` | `v26.1.22` | verify flags: `docker run --rm redpandadata/redpanda:v26.1.22 redpanda start --help` |
| Docker `qdrant/qdrant` | `v1.21.0` | |
| Docker `postgres` / `redis` | `postgres:16-alpine` / `redis:7-alpine` | |
| Docker `prom/prometheus` | `v3.17.0` | |
| Docker `grafana/grafana` | `13.4.1` | provisioning YAML + dashboard JSON schema must be re-verified on first boot (P3-T05) |

**Rule:** commit `uv.lock`; Docker tags are pinned (no `latest`). Anything marked *(verify)* in a task is an API detail that must be confirmed against the pinned version before coding.

---

## 1. System architecture

```mermaid
flowchart LR
    C[Client / OpenAI SDK] -->|HTTP + SSE| GW

    subgraph GW[gateway - FastAPI, pure ASGI middleware]
        direction TB
        MW[RequestContext -> Auth -> AccessLog<br/>pure ASGI] --> API[/v1/chat/completions<br/>/v1/models, /healthz, /readyz<br/>/admin/v1/*/]
        API --> GR[Guardrails<br/>PII + injection]
        GR --> RT[Router<br/>alias / auto complexity]
        RT --> CA[Cache<br/>exact -> semantic]
        CA --> BG[Budget reserve<br/>Lua]
        BG --> FO[Failover orchestrator<br/>deadline + breakers]
        FO --> AD[Provider adapters<br/>OpenAI / Anthropic / Gemini / Ollama-vLLM / Mock]
        API -.enqueue, non-blocking.-> TQ[(bounded async queue)]
        TQ --> PR[Background Kafka producer]
    end

    AD -->|httpx pooled / streaming| P1[(Providers: real or mock-llm)]
    GW <-->|exact cache, budgets, breaker state, rpm| R[(Redis 7)]
    GW <-->|tenants, keys, policies, pricing| PG[(PostgreSQL 16)]
    GW <-->|semantic cache, tenant-filtered| Q[(Qdrant)]
    PR -->|llm.usage.events key=tenant_id| K[[Redpanda / Kafka]]
    K --> TC[telemetry-consumer<br/>manual commit, idempotent]
    TC -->|INSERT ON CONFLICT DO NOTHING + rollup| PG
    TC -->|poison / exhausted retries| DLQ[[llm.usage.dlq]]
    GW -->|/metrics| PROM[Prometheus]
    TC -->|/metrics| PROM
    PROM --> GF[Grafana<br/>auto-provisioned dashboard]
```

### 1.1 Request pipeline (order is a contract)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant MW as ASGI middleware
    participant G as Guardrails
    participant R as Router
    participant X as Cache (exact→semantic)
    participant B as Budget (Redis Lua)
    participant F as Failover + Breakers
    participant P as Provider
    participant T as Telemetry queue

    C->>MW: POST /v1/chat/completions
    MW->>MW: request_id, auth (HMAC key → tenant), tenant policy
    MW->>G: parse body
    G->>G: PII redact/block, injection score (block/audit)
    G->>R: sanitized request
    R->>R: resolve alias or auto-score → tier → fallback chain
    R->>X: effective model + policy_hash
    alt cache eligible and hit
        X-->>C: replay (JSON or simulated SSE), cost 0, X-Gateway-Cache: *_HIT
    else miss / bypass
        X->>B: reserve estimated_max_cost (atomic)
        alt over budget
            B-->>C: 429 + Retry-After
        else reserved
            B->>F: proceed
            loop each hop within deadline budget
                F->>F: breaker.acquire(provider)
                F->>P: connect ≤ connect_timeout, first chunk ≤ ttft_timeout
                P-->>F: failure BEFORE first chunk → next hop (client sees nothing)
            end
            P-->>C: response / SSE stream (first chunk flushed ⇒ no more failover)
            F->>B: reconcile actual cost, refund remainder
            F->>X: store (if eligible & complete)
        end
    end
    MW->>T: put_nowait(UsageEventV1)  (drop + metric if full; never awaits Kafka)
```

**Invariants (tested):**
1. No Kafka/Qdrant failure may change the HTTP status of a chat request (Kafka down → 200; Qdrant down → semantic tier skipped, `X-Gateway-Cache: MISS`).
2. Redis down → breaker fails open (per-process fallback), budget **fails closed for paid providers** (`503 budget_unavailable`) unless tenant policy `budget_fail_open=true` (default `false`). Exact-cache errors fail open.
3. After the first byte of an SSE stream is flushed, the gateway never switches provider.
4. Raw prompt text / unredacted PII never appears in logs, Kafka, Prometheus labels, or exceptions' `str()`.

---

## 2. Repository directory tree (exact)

```text
llm-gateway-router/
├── .github/workflows/ci.yml
├── .env.example
├── .gitignore
├── .dockerignore
├── Dockerfile                      # multi-stage; one image, two entrypoints (gateway, telemetry-consumer, mock-llm)
├── Makefile
├── README.md
├── alembic.ini
├── docker-compose.yml              # core + `observability` profile
├── pyproject.toml                  # uv-managed; dependency groups: default, dev
├── uv.lock
├── plans/                          # these files
├── config/
│   ├── providers.yaml              # provider registry (name, type, base_url, api_key_env, timeouts)
│   ├── routing.default.yaml        # tiers → fallback chains; auto-router weights
│   └── pricing.seed.yaml           # model_catalog seed (mock + real model prices)
├── docs/
│   ├── architecture.md             # Mermaid + 5 ADRs (derived from §9 below)
│   ├── deployment-aws.md
│   └── benchmarks/                 # raw Locust CSV artifacts (generated, never hand-written)
├── infra/
│   ├── redpanda/create-topics.sh
│   ├── prometheus/prometheus.yml
│   └── grafana/
│       ├── provisioning/datasources/prometheus.yml
│       ├── provisioning/dashboards/dashboards.yml
│       └── dashboards/llm-gateway.json
├── migrations/
│   ├── env.py
│   └── versions/0001_initial.py
├── loadtests/
│   ├── locustfile.py
│   ├── scenarios/{overhead.py,cache.py,chaos.py}
│   └── README.md
├── scripts/
│   ├── seed_demo.py                # tenants, keys, policies, pricing, prints keys once
│   ├── demo_openai_sdk.py          # official openai SDK against base_url=/v1
│   ├── replay_dlq.py               # CLI: DLQ → llm.usage.events
│   ├── wait_for_stack.py           # used by CI/Make
│   └── run_benchmarks.sh
├── src/llmgw/
│   ├── __init__.py
│   ├── config.py                   # pydantic-settings Settings (env), YAML loaders
│   ├── shared/
│   │   ├── logging.py              # structlog JSON, contextvars, redaction processor
│   │   ├── events.py               # UsageEventV1 (pydantic), topic constants
│   │   ├── money.py                # micro-USD helpers, Decimal rounding
│   │   └── db/{base.py,models.py,session.py}
│   ├── gateway/
│   │   ├── main.py                 # app factory + lifespan (pools, clients, background tasks)
│   │   ├── asgi/{request_context.py,auth.py,access_log.py,errors.py}
│   │   ├── api/{chat.py,models.py,health.py,admin.py,schemas.py,sse.py}
│   │   ├── providers/{base.py,errors.py,registry.py,openai_compat.py,anthropic.py,gemini.py,ollama.py}
│   │   ├── resilience/{breaker.py,deadline.py,failover.py,lua/breaker_acquire.lua,lua/breaker_record.lua}
│   │   ├── routing/{aliases.py,complexity.py,router.py,policy.py}
│   │   ├── cache/{keys.py,safety.py,exact.py,semantic.py,embedder.py,replay.py}
│   │   ├── budget/{pricing.py,estimator.py,ledger.py,lua/reserve.lua,lua/reconcile.lua,lua/rpm.lua}
│   │   ├── guardrails/{pii.py,injection.py,pipeline.py}
│   │   ├── telemetry/{producer.py,emit.py}
│   │   └── metrics.py
│   ├── consumer/
│   │   ├── main.py                 # entrypoint: python -m llmgw.consumer.main
│   │   ├── processor.py            # batch upsert, idempotency, rollups
│   │   ├── retry.py                # backoff + error classification
│   │   ├── dlq.py                  # DLQ publisher + header contract
│   │   └── metrics.py
│   └── mock_llm/
│       ├── app.py                  # standalone OpenAI-compatible mock server (FastAPI)
│       ├── faults.py               # deterministic fault engine
│       └── content.py              # deterministic completion generator + token counter
└── tests/
    ├── conftest.py                 # fixtures: stack urls, uvicorn-in-thread gateway, mock control client
    ├── unit/                       # no network
    ├── integration/                # needs compose stack (postgres, redis, qdrant, redpanda, mock-*)
    └── chaos/                      # breaker/failover/budget race/kafka outage (marker: chaos)
```

**Process topology (compose services):** `gateway` (8000), `telemetry-consumer` (metrics 9101), `mock-a` (9001), `mock-b` (9002), `mock-c` (9003), `postgres` (5432), `redis` (6379), `qdrant` (6333), `redpanda` (9092 internal / 19092 host), `redpanda-init` (topics), `migrate` (one-shot Alembic). Profile `observability`: `prometheus` (9090), `grafana` (3000). Locust runs headless from the host/CI (`make bench-*`); there is no compose service for it.

---

## 3. PostgreSQL 16 schema

All money is stored as **micro-USD `BIGINT`** (1 USD = 1 000 000). Pricing rates are stored as `NUMERIC(14,6)` **USD per 1M tokens**, which numerically equals micro-USD *per token*, so `cost_micro = ceil(in_tok·in_rate + out_tok·out_rate)` computed in `Decimal`, never `float`.

```sql
-- 0001_initial.py (expressed as SQL; implement with SQLAlchemy 2.0 models + Alembic)
CREATE EXTENSION IF NOT EXISTS pgcrypto;  -- gen_random_uuid()

CREATE TABLE tenants (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  slug          TEXT NOT NULL UNIQUE,
  name          TEXT NOT NULL,
  status        TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','suspended')),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id     UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  key_id        TEXT NOT NULL UNIQUE,          -- public part: "llmgw_<key_id>_<secret>"
  key_hash      BYTEA NOT NULL,                -- HMAC-SHA256(server_pepper, full_key) (32 bytes)
  label         TEXT NOT NULL DEFAULT '',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_used_at  TIMESTAMPTZ,
  revoked_at    TIMESTAMPTZ
);
CREATE INDEX ix_api_keys_tenant ON api_keys (tenant_id) WHERE revoked_at IS NULL;

CREATE TABLE tenant_policies (                    -- 1:1 with tenants; typed columns + JSONB for chains
  tenant_id                 UUID PRIMARY KEY REFERENCES tenants(id) ON DELETE CASCADE,
  -- routing
  default_model             TEXT NOT NULL DEFAULT 'auto',
  auto_threshold            SMALLINT NOT NULL DEFAULT 40 CHECK (auto_threshold BETWEEN 0 AND 100),
  fast_tier                 TEXT NOT NULL DEFAULT 'tier-fast',
  frontier_tier             TEXT NOT NULL DEFAULT 'tier-frontier',
  tier_chains               JSONB NOT NULL DEFAULT '{}'::jsonb,   -- override: {"tier-fast":["mock-a:mock-fast","mock-b:mock-fast"]}
  allowed_models            TEXT[] NOT NULL DEFAULT '{}',          -- empty = all enabled in catalog
  -- timeouts
  request_deadline_ms       INT NOT NULL DEFAULT 30000,
  -- cache
  cache_enabled             BOOLEAN NOT NULL DEFAULT TRUE,
  semantic_cache_enabled    BOOLEAN NOT NULL DEFAULT TRUE,
  semantic_threshold        REAL NOT NULL DEFAULT 0.94 CHECK (semantic_threshold BETWEEN 0.5 AND 1.0),
  semantic_bypass_tiers     TEXT[] NOT NULL DEFAULT '{}',          -- "sensitive routes"
  cache_ttl_s               INT NOT NULL DEFAULT 3600,
  cache_epoch               INT NOT NULL DEFAULT 1,                -- bump to invalidate everything for tenant
  -- budgets (NULL = unlimited)
  daily_budget_micro_usd    BIGINT CHECK (daily_budget_micro_usd   IS NULL OR daily_budget_micro_usd   >= 0),
  monthly_budget_micro_usd  BIGINT CHECK (monthly_budget_micro_usd IS NULL OR monthly_budget_micro_usd >= 0),
  rpm_limit                 INT,
  max_output_tokens_cap     INT NOT NULL DEFAULT 4096,             -- caps max_tokens used for reservation
  budget_fail_open          BOOLEAN NOT NULL DEFAULT FALSE,
  -- guardrails
  pii_mode                  TEXT NOT NULL DEFAULT 'redact' CHECK (pii_mode IN ('redact','block','off')),
  injection_action          TEXT NOT NULL DEFAULT 'audit'  CHECK (injection_action IN ('block','audit','off')),
  injection_block_threshold REAL NOT NULL DEFAULT 0.80,
  updated_at                TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE model_catalog (                      -- pricing + tier membership
  id               SERIAL PRIMARY KEY,
  provider         TEXT NOT NULL,                 -- registry name from providers.yaml, e.g. "mock-a", "openai"
  model            TEXT NOT NULL,                 -- upstream model id
  tier             TEXT NOT NULL,                 -- 'tier-fast' | 'tier-frontier' | custom
  input_usd_per_mtok   NUMERIC(14,6) NOT NULL,
  output_usd_per_mtok  NUMERIC(14,6) NOT NULL,
  context_window   INT NOT NULL DEFAULT 8192,
  enabled          BOOLEAN NOT NULL DEFAULT TRUE,
  UNIQUE (provider, model)
);
CREATE INDEX ix_model_catalog_tier ON model_catalog (tier) WHERE enabled;

CREATE TABLE usage_events (                       -- append-only ledger, written ONLY by telemetry-consumer
  id                BIGSERIAL PRIMARY KEY,
  request_id        TEXT NOT NULL,
  tenant_id         UUID NOT NULL REFERENCES tenants(id),
  ts                TIMESTAMPTZ NOT NULL,         -- event time from gateway
  provider          TEXT NOT NULL,
  model             TEXT NOT NULL,
  routing_reason    TEXT NOT NULL,
  cache_status      TEXT NOT NULL CHECK (cache_status IN ('MISS','EXACT_HIT','SEMANTIC_HIT','BYPASS')),
  fallback_count    SMALLINT NOT NULL DEFAULT 0,
  guardrail_flags   TEXT[] NOT NULL DEFAULT '{}',
  prompt_tokens     INT NOT NULL DEFAULT 0,
  completion_tokens INT NOT NULL DEFAULT 0,
  cost_micro_usd    BIGINT NOT NULL DEFAULT 0,
  saved_micro_usd   BIGINT NOT NULL DEFAULT 0,    -- estimated savings on cache hits
  ttft_ms           INT,
  total_latency_ms  INT NOT NULL,
  status_code       SMALLINT NOT NULL,
  stream            BOOLEAN NOT NULL DEFAULT FALSE,
  schema_version    SMALLINT NOT NULL,
  ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_usage_events_request_id UNIQUE (request_id)          -- idempotency anchor
);
CREATE INDEX ix_usage_events_tenant_ts ON usage_events (tenant_id, ts DESC);
CREATE INDEX ix_usage_events_ts_brin   ON usage_events USING BRIN (ts);

CREATE TABLE usage_rollup_daily (                 -- aggregated billing view; updated in the SAME txn as inserts
  tenant_id         UUID NOT NULL REFERENCES tenants(id),
  day               DATE NOT NULL,                -- UTC
  provider          TEXT NOT NULL,
  model             TEXT NOT NULL,
  cache_status      TEXT NOT NULL,
  requests          BIGINT NOT NULL DEFAULT 0,
  errors            BIGINT NOT NULL DEFAULT 0,    -- status_code >= 400
  prompt_tokens     BIGINT NOT NULL DEFAULT 0,
  completion_tokens BIGINT NOT NULL DEFAULT 0,
  cost_micro_usd    BIGINT NOT NULL DEFAULT 0,
  saved_micro_usd   BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, day, provider, model, cache_status)
);
```

**Design notes**
- **Idempotent ledger:** the consumer does `INSERT ... ON CONFLICT (request_id) DO NOTHING RETURNING request_id/...` and updates `usage_rollup_daily` **only from rows actually returned**, in one transaction → replays never double-count (see ADR-4).
- **API key verification:** parse `llmgw_<key_id>_<secret>` → select by `key_id` → `hmac.compare_digest(HMAC_SHA256(PEPPER, full_key), key_hash)`. Pepper from env `API_KEY_PEPPER`. Verified keys cached in-process 30 s (positive) / 5 s (negative); revocation latency ≤ 30 s (documented).
- **No table partitioning** (explicit scope trim; mention as scaling note for >100M rows/month).
- Queries needing `tenant_id` always use `ix_usage_events_tenant_ts`.

---

## 4. Redis 7 key & script specs

Run Redis with `--appendonly yes` in compose (budget counters are live state). **All per-tenant keys share the hash tag `{t:<tenant_id>}`; per-provider keys use `{p:<provider>}`** so multi-key Lua stays valid if ever moved to a cluster with a single slot per tenant/provider.

| Purpose | Key | Type | TTL |
|---|---|---|---|
| Exact cache | `ec:{t:<tid>}:<policy_hash>:<req_sha256>` | STRING (JSON, `CacheEntryV1`) | `cache_ttl_s` |
| Daily budget | `bud:{t:<tid>}:day:<YYYYMMDD>` | HASH `spent`, `reserved` (micro-USD ints) | 2 days |
| Monthly budget | `bud:{t:<tid>}:mon:<YYYYMM>` | HASH `spent`, `reserved` | 35 days |
| Reservations | `bud:{t:<tid>}:resv` | HASH `request_id → "amount\|dayKey\|monKey"` | none (swept) |
| Reservation expiry index | `bud:{t:<tid>}:resq` | ZSET score = expiry epoch s | none |
| Reconcile idempotency marker | `bud:{t:<tid>}:done:<request_id>` | STRING | 1 h |
| RPM window | `rpm:{t:<tid>}:<epoch_minute>` | STRING counter | 120 s |
| Breaker state | `cb:{p:<provider>}:state` | HASH `state`, `opened_at_ms`, `probe_until_ms` | none |
| Breaker window (all) | `cb:{p:<provider>}:win` | ZSET score = ts_ms, member `<ts>:<nonce>` | 2×window |
| Breaker window (fails) | `cb:{p:<provider>}:winf` | ZSET same | 2×window |

### 4.1 Budget reserve — `budget/lua/reserve.lua`

Semantics: *atomically* (a) sweep expired reservations (crash safety net), (b) idempotently check request already reserved, (c) check daily + monthly `spent + reserved + amount ≤ cap`, (d) record reservation. Numbers are integer micro-USD. `-1` means "no cap".

```lua
-- KEYS[1]=day hash  KEYS[2]=month hash  KEYS[3]=resv hash  KEYS[4]=resq zset
-- ARGV[1]=request_id ARGV[2]=amount ARGV[3]=day_cap ARGV[4]=mon_cap ARGV[5]=resv_ttl_s
--      ARGV[6]=day_ttl_s ARGV[7]=mon_ttl_s ARGV[8]=day_retry_after_s ARGV[9]=mon_retry_after_s
local now = tonumber(redis.call('TIME')[1])
local rid, amount = ARGV[1], tonumber(ARGV[2])

-- (a) sweep up to 100 expired reservations; release their `reserved` hold
local expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, 100)
for _, erid in ipairs(expired) do
  local v = redis.call('HGET', KEYS[3], erid)
  if v then
    local amt, dk, mk = string.match(v, '^(%d+)|([^|]*)|(.*)$')
    amt = tonumber(amt)
    if redis.call('EXISTS', dk) == 1 then redis.call('HINCRBY', dk, 'reserved', -amt) end
    if redis.call('EXISTS', mk) == 1 then redis.call('HINCRBY', mk, 'reserved', -amt) end
    redis.call('HDEL', KEYS[3], erid)
  end
  redis.call('ZREM', KEYS[4], erid)
end

-- (b) idempotent re-reserve (client retry)
if redis.call('HEXISTS', KEYS[3], rid) == 1 then return {1, 'already'} end

-- (c) cap checks
local function h(key, f) return tonumber(redis.call('HGET', key, f) or '0') end
local day_cap, mon_cap = tonumber(ARGV[3]), tonumber(ARGV[4])
if day_cap >= 0 and h(KEYS[1],'spent') + h(KEYS[1],'reserved') + amount > day_cap then
  return {0, 'daily', tonumber(ARGV[8]), h(KEYS[1],'spent') + h(KEYS[1],'reserved')}
end
if mon_cap >= 0 and h(KEYS[2],'spent') + h(KEYS[2],'reserved') + amount > mon_cap then
  return {0, 'monthly', tonumber(ARGV[9]), h(KEYS[2],'spent') + h(KEYS[2],'reserved')}
end

-- (d) record
redis.call('HINCRBY', KEYS[1], 'reserved', amount)
redis.call('HINCRBY', KEYS[2], 'reserved', amount)
redis.call('HSET', KEYS[3], rid, amount .. '|' .. KEYS[1] .. '|' .. KEYS[2])
redis.call('ZADD', KEYS[4], now + tonumber(ARGV[5]), rid)
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[6]))
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[7]))
return {1, 'ok'}
```

Returns `{1,'ok'|'already'}` or `{0, 'daily'|'monthly', retry_after_s, used_micro}`. Gateway maps rejection to `429` + `Retry-After` + OpenAI error `code="budget_exceeded"`.
`resv_ttl_s` = request deadline + 60 s (so a live request never loses its hold).

### 4.2 Budget reconcile — `budget/lua/reconcile.lua`

```lua
-- KEYS[1..4] identical to reserve (client passes the SAME period keys it reserved with)
-- KEYS[5] = bud:{t:<tid>}:done:<request_id>   (idempotency marker)
-- ARGV[1]=request_id ARGV[2]=actual_micro
local rid, actual = ARGV[1], tonumber(ARGV[2])
if redis.call('SET', KEYS[5], '1', 'NX', 'EX', 3600) == false then return {1, 'duplicate', 0} end  -- never double-count spend
local v = redis.call('HGET', KEYS[3], rid)
if not v then
  -- reservation already swept (crashed/slow request): hold was released; still record true spend
  redis.call('HINCRBY', KEYS[1], 'spent', actual)
  redis.call('HINCRBY', KEYS[2], 'spent', actual)
  return {1, 'expired', 0}
end
local amt = tonumber(string.match(v, '^(%d+)|'))
redis.call('HINCRBY', KEYS[1], 'reserved', -amt)
redis.call('HINCRBY', KEYS[2], 'reserved', -amt)
redis.call('HINCRBY', KEYS[1], 'spent', actual)
redis.call('HINCRBY', KEYS[2], 'spent', actual)
redis.call('HDEL', KEYS[3], rid)
redis.call('ZREM', KEYS[4], rid)
return {1, 'ok', amt - actual}     -- refund (negative = overage vs estimate)
```
`actual = 0` for failures before any upstream cost / cache hits that already reserved; partial streams use tokens streamed so far (estimated if provider gave no usage). Overage (`actual > amt`) increments `gateway_budget_overage_micro_usd_total`.

### 4.3 RPM guard — `budget/lua/rpm.lua`
`INCR rpm:{t:tid}:<minute>`; on first increment `EXPIRE 120`; return `{allowed, retry_after_s}`; rejects with `429 rate_limit_exceeded` when `count > rpm_limit`. Skipped when `rpm_limit IS NULL`.

### 4.4 Circuit breaker — `resilience/lua/breaker_acquire.lua`

```lua
-- KEYS[1]=state hash
-- ARGV[1]=cooldown_ms ARGV[2]=probe_lease_ms
local t = redis.call('TIME'); local now = t[1]*1000 + math.floor(t[2]/1000)
local st = redis.call('HGET', KEYS[1], 'state') or 'CLOSED'
if st == 'CLOSED' then return {'ALLOW','CLOSED',0} end
local cooldown, lease = tonumber(ARGV[1]), tonumber(ARGV[2])
if st == 'OPEN' then
  local opened = tonumber(redis.call('HGET', KEYS[1], 'opened_at_ms') or '0')
  if now - opened < cooldown then return {'DENY','OPEN', cooldown-(now-opened)} end
  redis.call('HSET', KEYS[1], 'state','HALF_OPEN','probe_until_ms', now+lease)
  return {'PROBE','HALF_OPEN',0}                 -- caller owns the single probe
end
-- HALF_OPEN: exactly one in-flight probe; stale lease may be re-taken
local pu = tonumber(redis.call('HGET', KEYS[1], 'probe_until_ms') or '0')
if now >= pu then redis.call('HSET', KEYS[1],'probe_until_ms', now+lease); return {'PROBE','HALF_OPEN',0} end
return {'DENY','HALF_OPEN', pu-now}
```

### 4.5 Circuit breaker — `resilience/lua/breaker_record.lua`

```lua
-- KEYS[1]=state KEYS[2]=win KEYS[3]=winf
-- ARGV[1]=ok(1|0) ARGV[2]=was_probe(1|0) ARGV[3]=window_ms ARGV[4]=min_calls
--      ARGV[5]=rate_threshold(0..1) ARGV[6]=count_threshold ARGV[7]=nonce
local t = redis.call('TIME'); local now = t[1]*1000 + math.floor(t[2]/1000)
local ok, probe = ARGV[1]=='1', ARGV[2]=='1'
if probe then
  if ok then
    redis.call('HSET', KEYS[1], 'state','CLOSED'); redis.call('HDEL', KEYS[1],'opened_at_ms','probe_until_ms')
    redis.call('DEL', KEYS[2], KEYS[3]); return 'CLOSED'
  end
  redis.call('HSET', KEYS[1], 'state','OPEN','opened_at_ms', now); redis.call('HDEL', KEYS[1],'probe_until_ms')
  return 'OPEN'
end
local st = redis.call('HGET', KEYS[1],'state') or 'CLOSED'
if st ~= 'CLOSED' then return st end             -- stray late result while open: ignore
local window = tonumber(ARGV[3]); local member = now .. ':' .. ARGV[7]
redis.call('ZADD', KEYS[2], now, member)
if not ok then redis.call('ZADD', KEYS[3], now, member) end
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now-window)
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now-window)
redis.call('PEXPIRE', KEYS[2], window*2); redis.call('PEXPIRE', KEYS[3], window*2)
local total, fails = redis.call('ZCARD', KEYS[2]), redis.call('ZCARD', KEYS[3])
if fails >= tonumber(ARGV[6]) or (total >= tonumber(ARGV[4]) and fails/total >= tonumber(ARGV[5])) then
  redis.call('HSET', KEYS[1], 'state','OPEN','opened_at_ms', now); return 'OPEN'
end
return 'CLOSED'
```

**Breaker defaults** (`providers.yaml`, overridable per provider): `window_ms=30000`, `min_calls=10`, `failure_rate=0.5`, `failure_count=5`, `cooldown_ms=15000`, `probe_lease_ms=10000`.
**Failure classification:** counts → `429`, `500/502/503/504`, connect timeout, TTFT timeout, mid-stream disconnect, network errors. **Neutral (not recorded, not failure):** `400/401/403/404/422` (client/config errors). A neutral result from a probe counts as "provider reachable" → closes the breaker.

---

## 5. Qdrant collection & payload filter design

Collection `semantic_cache` (single collection, **multitenancy by payload**, per Qdrant's recommended pattern):

```python
# created idempotently in lifespan / scripts (qdrant-client >= 1.21; verify exact model names)
client.create_collection(
    "semantic_cache",
    vectors_config=VectorParams(size=EMBED_DIM, distance=Distance.COSINE),   # EMBED_DIM=384 (bge-small-en-v1.5)
    hnsw_config=HnswConfigDiff(m=0, payload_m=16),        # per-tenant HNSW graphs; requires tenant index
)
client.create_payload_index("semantic_cache", "tenant_id",   KeywordIndexParams(type="keyword", is_tenant=True))
client.create_payload_index("semantic_cache", "policy_hash", PayloadSchemaType.KEYWORD)
client.create_payload_index("semantic_cache", "context_hash",PayloadSchemaType.KEYWORD)
client.create_payload_index("semantic_cache", "expires_at",  PayloadSchemaType.INTEGER)
```

**Point:** `id = uuid5(NS, f"{tenant_id}|{policy_hash}|{context_hash}|{last_user_sha}")` (upsert dedupes), `vector = embed(last_user_message_text_post_redaction)`, `payload = {tenant_id, policy_hash, context_hash, created_at, expires_at, response_json (CacheEntryV1 string), model, prompt_tokens, completion_tokens}`.

- `context_hash` = sha256 of everything **except** the final user message (system prompt + prior turns + generation params). A semantic hit therefore requires identical context and only a *paraphrased last message*.
- **Mandatory filter on every query (`must`)**: `tenant_id == X` AND `policy_hash == Y` AND `context_hash == Z` AND `expires_at > now`. A search without a `tenant_id` condition is a programming error: `SemanticCache.lookup()` takes `tenant_id` as a required positional arg and unit tests assert the generated `Filter` contains it.
- Query: `client.query_points(collection, query=vec, query_filter=flt, limit=1, score_threshold=policy.semantic_threshold, with_payload=True)`.
- **TTL:** query-time `expires_at` filter is authoritative; a background task every 10 min does `delete` by `expires_at < now` filter.
- **Embedder interface:** `Embedder.embed(texts) -> list[list[float]]`, impls: `FastEmbedEmbedder` (ONNX, `BAAI/bge-small-en-v1.5`, model baked into Docker image at build; sync call run via `asyncio.to_thread`) and `MockEmbedder` (hashed bag-of-words, L2-normalised, 384-d, deterministic). Selected by `EMBEDDER=fastembed|mock`.
- **Budget:** semantic lookup has a hard 75 ms timeout; any error/timeout → treated as MISS (invariant 1).

**Exact-cache key** = `sha256(canonical_json({model_effective, messages, temperature, top_p, max_tokens, stop, response_format, seed}))` where `messages` are the **post-guardrail (redacted)** messages, canonicalised with sorted keys, no whitespace. `stream` and `user` are **excluded** (same entry serves both).
**`policy_hash`** = first 16 hex of `sha256(f"{tier}|{pii_mode}|{cache_epoch}|{CACHE_SCHEMA_VERSION}")`.

---

## 6. Kafka / Redpanda contract

| Topic | Partitions (dev) | RF | Key | Retention | Purpose |
|---|---|---|---|---|---|
| `llm.usage.events` | 6 | 1 (dev) / 3 (prod) | `tenant_id` (UTF-8) → per-tenant ordering | 7 d | `UsageEventV1` JSON |
| `llm.usage.dlq` | 3 | 1 / 3 | original key (or `request_id` if unparseable) | 30 d | poison / exhausted retries |

Created by `redpanda-init` (`infra/redpanda/create-topics.sh`, `rpk topic create ... --if-not-exists` semantics via `|| true`).

**Producer settings (aiokafka):** `acks=1` (dev) / `all` (prod), `linger_ms=20`, `compression_type="gzip"`, `max_batch_size=64KiB`, `request_timeout_ms=5000`, `enable_idempotence=True` where supported. Value = `orjson` bytes. Header `schema_version: b"1"`.

### 6.1 `UsageEventV1` (pydantic v2, `extra="forbid"` on produce, `extra="ignore"` on consume)

```json
{
  "schema_version": 1,
  "request_id": "req_3f9c1e0a5b7d4c2e8a1b6d9f0c3e5a72",
  "tenant_id": "6f1c...-uuid",
  "timestamp": "2026-12-28T10:15:30.123Z",
  "provider": "mock-a",
  "model": "mock-fast",
  "routing_reason": "auto:score=18<40->tier-fast",
  "cache_status": "MISS",
  "fallback_count": 1,
  "guardrail_flags": ["pii_redacted:email", "injection_audit"],
  "prompt_tokens": 42,
  "completion_tokens": 128,
  "cost_usd": "0.000210",
  "saved_usd": "0.000000",
  "ttft_ms": 180,
  "total_latency_ms": 940,
  "status_code": 200,
  "stream": true
}
```
`cost_usd`/`saved_usd` are **decimal strings** (no float). The consumer converts to micro-USD ints. **Forbidden fields:** any message content, raw headers, API keys.

### 6.2 DLQ message contract
Value = original bytes unchanged. Headers (all UTF-8 bytes): `x-dlq-reason` (`unparseable|schema_invalid|unknown_schema_version|poison_after_retries|db_data_error`), `x-dlq-error-class`, `x-dlq-error-message` (truncated 512 B, scrubbed), `x-dlq-original-topic`, `x-dlq-original-partition`, `x-dlq-original-offset`, `x-dlq-attempts`, `x-dlq-failed-at` (ISO), `x-dlq-consumer-group`. Replay adds `x-replay-count`.

### 6.3 Consumer semantics
`enable_auto_commit=False`; poll batch (≤200 msgs / 1 s) → one DB transaction → **commit offsets after COMMIT only** (`consumer.commit({tp: offset+1})`). At-least-once delivery + unique `request_id` ⇒ effectively-once ledger.

---

## 7. API contract

### 7.1 Public (tenant API key: `Authorization: Bearer llmgw_<key_id>_<secret>`)
| Method & path | Notes |
|---|---|
| `POST /v1/chat/completions` | OpenAI-compatible; `stream` true/false |
| `GET /v1/models` | tenant-visible aliases (`auto`, `tier-fast`, `tier-frontier`) + concrete catalog models |
| `GET /healthz` | liveness, no deps, no auth |
| `GET /readyz` | no auth; **fails (503)** if Postgres or Redis down; Qdrant/Kafka reported as `degraded` but still 200 |
| `GET /metrics` | no auth, bound to internal network in prod; Prometheus text |

### 7.2 Admin (`Authorization: Bearer <ADMIN_API_KEY>`, constant-time compare)
| Method & path | Notes |
|---|---|
| `POST /admin/v1/route/dry-run` | body = chat request + optional `tenant_id`; returns decision, no LLM call, no budget/cache side effects |
| `GET /admin/v1/tenants/{tenant_id}/usage?from=&to=&group_by=model\|provider\|day` | Postgres rollups + live Redis budget (`daily/monthly: cap, spent, reserved, remaining`) |
| `GET /admin/v1/breakers` | current breaker state per provider (debug / chaos tests) |

### 7.3 `POST /v1/chat/completions` — supported request subset
`model` (alias | `provider-agnostic model id` | `auto`), `messages[]` (`system|user|assistant|tool`; string content or text parts), `stream`, `stream_options.include_usage`, `temperature`, `top_p`, `max_tokens` / `max_completion_tokens`, `stop`, `seed`, `response_format`, `tools`, `tool_choice`, `user`. `n != 1` → `400 unsupported_parameter`. `tools` routed to Anthropic/Gemini adapters → `400 unsupported_feature` in v1 (tools supported on OpenAI-compatible/mock providers only; declared scope trim). Optional request header `X-Request-Timeout-Ms` (capped by `request_deadline_ms`).

### 7.4 Response headers (every response including errors where known)
| Header | Value |
|---|---|
| `X-Request-Id` | **always server-generated** `req_<uuid4 hex>` (it is the ledger idempotency key, so a client must never choose it). A valid inbound `X-Request-Id` (≤64 chars `[A-Za-z0-9_-]`) is echoed as `X-Client-Request-Id` and logged as `client_request_id` |
| `X-Gateway-Provider` | provider that served (or `cache`) |
| `X-Gateway-Model` | upstream model id that served |
| `X-Gateway-Cache` | exactly `MISS` \| `EXACT_HIT` \| `SEMANTIC_HIT`. A safety bypass (temperature, tools, no-cache, tenant opt-out) reports `MISS` on the wire; the usage event / metrics record `BYPASS` + reason |
| `X-Gateway-Fallback-Count` | integer hops skipped/failed before success |
| `X-Gateway-Cost-Usd` | 6-decimal string. Non-stream: **actual**. Stream: **reserved upper bound**, flagged by `X-Gateway-Cost-Kind: reserved` (actual cost is on the usage event and as final SSE comment `: gateway-cost-usd=0.000123`) |
| `X-Gateway-TTFT-Ms` | integer; for streams known at header time because headers are withheld until first upstream chunk |

### 7.5 SSE wire format
```
HTTP/1.1 200
Content-Type: text/event-stream; charset=utf-8
Cache-Control: no-cache
X-Accel-Buffering: no
...X-Gateway-* headers...

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1766916930,"model":"mock-fast","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk",...,"choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}

data: {...,"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: {...,"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":34,"total_tokens":46}}   # only if stream_options.include_usage

: gateway-cost-usd=0.000123

data: [DONE]

```
**Mid-stream failure (post-first-chunk):**
```
data: {"error":{"message":"upstream provider failed mid-stream","type":"upstream_error","code":"stream_interrupted","param":null}}

data: [DONE]

```
then close. HTTP status stays 200 (already sent). The usage event records `status_code=502` and `routing_reason` gets the suffix `;stream_interrupted`.
Client disconnect (`http.disconnect`) → cancel upstream task, reconcile partial usage, emit event with `status_code=499`.

### 7.6 Error body (OpenAI-shaped)
```json
{"error":{"message":"...","type":"invalid_request_error|authentication_error|rate_limit_error|upstream_error|server_error","code":"budget_exceeded","param":null}}
```
| Condition | Status | `code` |
|---|---|---|
| Missing/invalid key | 401 | `invalid_api_key` |
| Suspended tenant | 403 | `tenant_suspended` |
| Budget exceeded | 429 + `Retry-After` | `budget_exceeded` |
| RPM exceeded | 429 + `Retry-After` | `rate_limit_exceeded` |
| PII/injection block | 400 | `pii_detected` / `prompt_injection_detected` |
| All hops exhausted | 502 | `upstream_unavailable` |
| Deadline exceeded | 504 | `deadline_exceeded` |
| Redis budget unavailable (fail-closed) | 503 | `budget_unavailable` |

### 7.7 Provider registry (`config/providers.yaml`)
```yaml
providers:
  mock-a:  {type: openai_compat, base_url: "${MOCK_A_URL:-http://mock-a:9001/v1}", api_key_env: null, enabled: true}
  mock-b:  {type: openai_compat, base_url: "${MOCK_B_URL:-http://mock-b:9002/v1}", enabled: true}
  mock-c:  {type: openai_compat, base_url: "${MOCK_C_URL:-http://mock-c:9003/v1}", enabled: true}
  openai:    {type: openai_compat, base_url: "https://api.openai.com/v1", api_key_env: OPENAI_API_KEY}
  anthropic: {type: anthropic,     base_url: "https://api.anthropic.com", api_key_env: ANTHROPIC_API_KEY}
  gemini:    {type: gemini,        base_url: "https://generativelanguage.googleapis.com", api_key_env: GEMINI_API_KEY}
  ollama:    {type: openai_compat, base_url: "${OLLAMA_BASE_URL:-http://host.docker.internal:11434/v1}"}   # vLLM identical shape
```
A provider is **active iff** `enabled` and (no `api_key_env` or env var present). Default routing (`routing.default.yaml`): `tier-fast: [mock-a:mock-fast, mock-b:mock-fast]`, `tier-frontier: [mock-a:mock-frontier, mock-b:mock-frontier, mock-c:mock-frontier]`. Setting real keys + editing chains (or tenant `tier_chains`) switches to real providers with **no code change**.

### 7.8 Mock LLM server (`mock_llm`) contract
OpenAI-compatible `POST /v1/chat/completions` (+ SSE), `GET /v1/models`, `GET /healthz`, plus control plane (never exposed by gateway):
- `PUT /__faults` body: `{"mode": "none|error|latency|timeout|stream_drop", "rate": 0.0-1.0, "status": 429|500|503, "retry_after_s": 1, "latency_ms": 0, "jitter_ms": 0, "ttft_ms": 0, "tokens_per_s": 200, "drop_after_chunks": 3, "fixed_completion_tokens": null, "seed": 1, "fail_next_n": 0}`; `GET /__faults`; `POST /__faults/reset`; `GET /__stats` (request counts).
- **Determinism:** completion text = function of `sha256(last_user_message)` over a fixed vocabulary; token count = `ceil(len(text)/4)` both for prompt (all message text) and completion; fault decision for request *i* = `(sha256(f"{seed}:{i}") % 10_000) < rate*10_000`. Same inputs ⇒ same bytes and same faults in CI.

---

## 8. Observability contract (names are fixed; used by dashboard + tests)

**Gateway (`/metrics`):**
`gateway_requests_total{provider,model,status,cache_status,stream}`, `gateway_request_duration_seconds{provider,stream}` (histogram), `gateway_ttft_seconds{provider}` (histogram), `gateway_overhead_seconds` (histogram; total latency minus summed upstream hop time), `gateway_cache_errors_total{tier}`, `gateway_budget_failopen_total`, `gateway_breaker_redis_errors_total`, `gateway_fallbacks_total{from_provider,reason}`, `gateway_breaker_state{provider}` (gauge 0=CLOSED 1=HALF_OPEN 2=OPEN), `gateway_breaker_transitions_total{provider,to}`, `gateway_cache_requests_total{result}` (`exact_hit|semantic_hit|miss|bypass`), `gateway_cache_lookup_seconds{tier}`, `gateway_cost_usd_total{tenant,model}`, `gateway_tokens_total{tenant,model,kind}`, `gateway_budget_rejections_total{tenant,scope}`, `gateway_budget_overage_micro_usd_total`, `gateway_guardrail_events_total{type,action}`, `gateway_guardrail_duration_seconds` (histogram), `gateway_telemetry_queue_depth`, `gateway_telemetry_dropped_total{reason}`, `gateway_telemetry_sent_total`, `gateway_route_complexity_score` (histogram).
**Consumer (`:9101/metrics`):** `consumer_messages_total{outcome}` (`inserted|duplicate|dlq|retry`), `consumer_batch_duration_seconds`, `consumer_lag{topic,partition}`, `consumer_dlq_total{reason}`, `consumer_commit_total`, `consumer_db_errors_total{class}`, `consumer_event_age_seconds` (histogram).
**Label rules:** `tenant` label = tenant slug (bounded set; cardinality note in README). Never labels from user content. Logs: structlog JSON with `request_id`, `tenant_id`, `event`, `provider`, `status`; **no message bodies**; a log-scrubber test injects canary PII and asserts absence.

---

## 9. Architecture Decision Records

### ADR-1 — Pre-TTFT vs Post-TTFT streaming failover semantics
- **Context:** SSE responses commit a 200 status and bytes to the client at first flush. Failing over after that would duplicate or corrupt tokens; failing over before that is free.
- **Decision:** Withhold `http.response.start` until the first upstream chunk arrives (or `ttft_timeout`). Any failure before it (connect error, 429/5xx, TTFT timeout, empty stream) → next hop in the chain within the remaining deadline; the client sees nothing. After the first chunk is flushed: **no failover**; emit an SSE `error` event + `[DONE]`, close, record breaker failure, reconcile **partial** token usage (provider usage if given, else estimated from streamed chars).
- **Alternatives:** (a) buffer whole stream — kills TTFT value; (b) mid-stream "stitching" via re-prompting with partial output — non-deterministic, double-billing risk; (c) pre-flight health probe only — doesn't cover the race.
- **Consequences:** Client-visible TTFT = true TTFT + failed-hop latency (bounded by `ttft_timeout`); headers carry `X-Gateway-Fallback-Count`; mid-stream failures are rare but explicit and observable (`stream_interrupted`).
- **Interview line:** "Failover is only safe while no byte has crossed the trust boundary; I made that boundary explicit in code and tests."

### ADR-2 — Two-phase atomic USD reservation vs post-hoc accounting
- **Context:** N concurrent requests across M gateway workers can all pass a "read spend → compare → call" check and overshoot a cap (TOCTOU).
- **Decision:** Reserve `estimated_max_cost` (prompt tokens est. + `min(max_tokens, tenant cap)` × worst-case price **across the fallback chain**) in one Redis Lua call that also checks caps; reconcile with actual cost and refund the rest afterwards. Reservation hash+ZSET sweep releases holds from crashed requests. Money in integer micro-USD.
- **Alternatives:** post-hoc counters (overspend unbounded under concurrency); distributed lock per tenant (serialises hot path, lock-expiry hazards); Postgres `SELECT FOR UPDATE` (latency, contention).
- **Consequences:** Slight under-utilisation while holds are outstanding (conservative); cap can only be exceeded by *estimation error* (input tokens under-counted) — tracked via overage metric. Redis is source of truth for *live* spend; Postgres ledger is the eventually-consistent audit trail (Redis loss ⇒ counters reset; AOF mitigates; rehydrate-from-ledger is a documented non-goal).
- **Interview line:** "Atomicity lives in one Lua script; I prove it with 50 concurrent requests across 2 worker processes against a \$0.05 cap."

### ADR-3 — Redis-backed shared circuit breaker vs in-process breakers
- **Context:** Gateway scales horizontally; per-process breakers each need N failures to open, multiplying blast radius and producing N simultaneous half-open probes against a recovering provider.
- **Decision:** Breaker state + rolling windows in Redis, mutated by two Lua scripts (atomic transitions, server-side `TIME` to avoid clock skew). Exactly one probe lease in `HALF_OPEN`. Redis outage ⇒ **fail open** to a per-process breaker (availability over coordination) and increment a metric.
- **Alternatives:** in-process only (simple, but inconsistent); service-mesh outlier detection (outside Compose scope); Redis counters without Lua (race on transitions).
- **Consequences:** +1 Redis round trip (~0.3 ms local) per hop; shared state makes chaos tests deterministic.
- **Interview line:** "A breaker is a distributed state machine; its transitions must be atomic and its failure mode must be chosen deliberately."

### ADR-4 — Hot-path isolation & idempotent Kafka consumer + DLQ
- **Context:** Telemetry is valuable but must never reduce availability; Kafka delivery is at-least-once so naive consumers double-bill.
- **Decision:** Request path only calls `queue.put_nowait()` on a bounded `asyncio.Queue` (default 10 000); a background task batches and sends. Full queue or send failure ⇒ drop + `gateway_telemetry_dropped_total{reason}`. Consumer uses manual commits after a durable Postgres transaction that does `INSERT … ON CONFLICT (request_id) DO NOTHING` and rolls up **only newly inserted rows**. Transient errors (DB down) ⇒ pause + exponential backoff, no DLQ; poison messages ⇒ DLQ with failure headers; a replay CLI republishes safely because of idempotency.
- **Alternatives:** synchronous produce (couples availability), outbox table (stronger delivery, heavier — documented as the prod upgrade path), exactly-once Kafka transactions (broker-bound, doesn't cover the DB sink).
- **Consequences:** Events can be lost if the gateway dies with a non-empty queue or Kafka is down longer than the queue absorbs — accepted and *measured*; billing-grade Redis counters are independent of Kafka.
- **Interview line:** "Telemetry is best-effort on the producer side and exactly-once-effective on the consumer side."

### ADR-5 — Tenant-isolated semantic caching & safety bypass rules
- **Context:** Semantic caches leak data across tenants and return wrong answers for non-deterministic, tool-using, or context-different requests.
- **Decision:** Single Qdrant collection, mandatory `tenant_id` + `policy_hash` + `context_hash` + `expires_at` filter on every query (tenant keyword index with `is_tenant`). Embed only the **redacted** last user message; require identical `context_hash`. Bypass (read & write) when `temperature > 0.2`, `tools` present, `Cache-Control: no-cache`, tenant `semantic_cache_enabled=false` or tier in `semantic_bypass_tiers`; never store failed/partial streams. Threshold default 0.94, per tenant.
- **Alternatives:** collection per tenant (collection sprawl, ops cost), post-filter results in app (leaks via top-k starvation and timing), caching everything (incorrect answers).
- **Consequences:** Lower hit rate than naive caching (deliberate); +embedding latency (~ms on CPU) on misses, bounded by a 75 ms lookup timeout that fails open.
- **Interview line:** "The cache's correctness is defined by what it refuses to cache and whom it refuses to serve."

---

## 10. Cross-cutting engineering rules
1. **Pure ASGI middleware only** (`__call__(scope, receive, send)`); no `BaseHTTPMiddleware`. Add a unit test that streams 5 chunks 50 ms apart through the full app and asserts arrival spacing (guards against accidental buffering).
2. One shared `httpx.AsyncClient` per provider (`limits=Limits(max_connections=200, max_keepalive_connections=50)`, `http2=False`), created in lifespan.
3. Typing: `mypy --strict` on `src/llmgw` (tests excluded). Ruff rules: `E,F,I,UP,B,ASYNC,S` (S ignored in tests).
4. No float for money; no `print`; no blocking calls in async paths (`fastembed` via `to_thread`).
5. Config precedence: env > `.env` > YAML defaults. `.env.example` documents every variable (no secrets).
6. Testing markers: `unit` (default CI job, no network), `integration` (compose services), `chaos` (compose + may stop containers). A test needing Docker control uses `subprocess.run(["docker","compose",...])`.
7. **Never fabricate benchmark numbers**; README tables hold `TBD — run make bench` placeholders until real CSVs exist in `docs/benchmarks/`.

## 11. Explicit non-goals (restated)
No frontend; no PyTorch/sentence-transformers; no RAG/ingestion/LangGraph; no OAuth/OIDC; no Kubernetes/Helm; no outbound (response-side) PII scanning; no Anthropic/Gemini tool-call translation in v1; no Postgres partitioning; no Redis-cluster support (single node/Sentinel assumed); no Redis-from-ledger rehydration.
