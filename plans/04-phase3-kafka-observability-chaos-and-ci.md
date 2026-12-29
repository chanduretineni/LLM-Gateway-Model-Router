# 04 — Phase 3: Kafka Telemetry, Observability, Chaos Benchmarks & CI

> Contracts: [`01-architecture-and-schema.md`](01-architecture-and-schema.md) (§6 Kafka, §8 metrics names, §9 ADR-4). Phases 1–2 ([`02`](02-phase1-core-proxy-resilience-and-auth.md), [`03`](03-phase2-routing-cache-budgets-and-guardrails.md)) must be complete.
> **Phase goal:** make the system observable and auditable (Kafka → idempotent consumer → Postgres ledger, Prometheus/Grafana), prove it under failure (Redpanda outage, DLQ replay, Locust chaos), and package it (SDK demo, CI, docs, AWS checklist).
> **Estimate:** ~36 focused hours (≈ 4.5 working days, week 3).

## Phase 3 exit criteria (= project Definition of Done)
- [ ] Stopping Redpanda mid-load never produces a non-2xx chat response; after restart, ledger rows + dropped-event counter account for **every** request (`ledger + dropped == sent`).
- [ ] Consumer restarts/rebalances/replays never change ledger totals (idempotency proven); poison messages land in `llm.usage.dlq` with headers and are replayable via `scripts/replay_dlq.py`.
- [ ] `docker compose --profile observability up -d` → Prometheus targets `UP`; Grafana shows the provisioned **LLM Gateway** dashboard with data after `make bench-smoke`.
- [ ] `scripts/demo_openai_sdk.py` passes using the official `openai` SDK against `http://localhost:8000/v1`.
- [ ] `loadtests/locustfile.py` runs all 3 benchmarks; real results live in `docs/benchmarks/` (README tables stay `TBD` until then — never hand-typed numbers).
- [ ] GitHub Actions green: lint/type, unit, integration, chaos, bench-smoke, docker-build.
- [ ] `README.md`, `docs/architecture.md` (Mermaid + 5 ADRs), `docs/deployment-aws.md` complete.

## Dependency graph
```mermaid
flowchart LR
  T01[P3-T01 UsageEventV1 + non-blocking producer] --> T02[P3-T02 idempotent consumer + DLQ]
  T02 --> T03[P3-T03 replay CLI + Redpanda outage chaos]
  T01 --> T04[P3-T04 metrics + usage API]
  T02 --> T04
  T04 --> T05[P3-T05 Prometheus + Grafana dashboard]
  T03 --> T06[P3-T06 seed + OpenAI SDK demo]
  T04 --> T06
  T06 --> T07[P3-T07 Locust benchmarks]
  T05 --> T07
  T07 --> T08[P3-T08 CI + README + docs + AWS]
  T03 --> T08
```

---

## P3-T01 — `UsageEventV1`, non-blocking Kafka producer & hot-path isolation
**Intent:** Emit telemetry off the request critical path (ADR-4): a Kafka outage must never fail, slow, or block a chat request.
**Expected outcomes**
- `UsageEventV1` (§6.1) in `llmgw/shared/events.py`: pydantic v2, `extra="forbid"` for production, `extra="ignore"` parser for consumers; decimal-string money; JSON via `orjson`; **no field can hold message content** (explicit allow-list test).
- `TelemetryProducer`: `emit(event) -> bool` is **synchronous and O(1)** (`queue.put_nowait`); worker task batches (`linger 20 ms`, ≤ 200 events) and sends to topic `llm.usage.events`, key = `tenant_id`, header `schema_version=1`. Full queue → drop + `gateway_telemetry_dropped_total{reason="queue_full"}`; send failure after 3 attempts → drop `reason="send_failed"`; producer start/reconnect runs in the background with exponential backoff (max 30 s) and recreates the `AIOKafkaProducer` when it enters a failed state. `stop()` flushes with a ≤ 3 s timeout.
- Gateway **starts and serves with Kafka unreachable**; `/readyz` reports `kafka: degraded` (still 200).
- `finalize()` builds one event for **every authenticated `/v1/chat/completions` request**, including 400/429/502/504 rejections (cost 0) and streams (`status_code`: 200 normal, 502 + `;stream_interrupted` suffix, 499 on client disconnect); cache hits carry `tokens=0`, `saved_usd`, `provider="cache"`.
- `ttft_ms` is client-perceived (request received → first byte flushed); `total_latency_ms` request received → finalize.

**Todo**
- [ ] `src/llmgw/shared/events.py`, `src/llmgw/gateway/telemetry/producer.py`, `telemetry/emit.py` (`build_usage_event(outcome, ctx)`), lifespan wiring (start non-blocking, stop flush), `/readyz` degraded detail, metrics (`gateway_telemetry_queue_depth`, `_dropped_total`, `_sent_total`).
- [ ] `tests/unit/test_usage_event.py` (schema, forbid extras, decimal strings round-trip, field allow-list), `tests/unit/test_telemetry_producer.py` (fake sender that hangs forever → `emit()` p99 < 1 ms over 10 000 calls; queue full drops and counts; recovery after sender heals; `stop()` bounded; no exception ever escapes `emit()`).
- [ ] `tests/integration/test_kafka_emit.py` (real Redpanda, per-test topic via `KAFKA_TOPIC_EVENTS` override): event arrives with key=`tenant_id`; same tenant → same partition; per-tenant ordering preserved across 100 sequential requests; rejection (429/400) events present.
- [ ] `tests/integration/test_gateway_kafka_down.py` (bootstrap `localhost:1`): gateway starts, 20 chat requests all 200, `dropped/queue` metric increments, `/readyz` 200 with `kafka: degraded`.
- [ ] `tests/integration/test_privacy_invariant_kafka.py` (re-runs P2-T07 canary test, consuming the **real** topic and asserting canaries absent from every event byte).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c
uv run pytest tests/unit/test_usage_event.py tests/unit/test_telemetry_producer.py -q
uv run pytest tests/integration/test_kafka_emit.py tests/integration/test_gateway_kafka_down.py tests/integration/test_privacy_invariant_kafka.py -q
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `TelemetryProducer`, `UsageEventV1` (shared with the consumer), settings `KAFKA_TOPIC_EVENTS`, `KAFKA_TOPIC_DLQ`, `TELEMETRY_QUEUE_SIZE`.
- Next tasks rely on: event field names/types exactly per §6.1 (consumer parses them) and per-test topic override for isolation.
- On completion (fill): _aiokafka reconnect behaviour observed after broker restart:_ …

---

## P3-T02 — Idempotent `telemetry-consumer`: manual commits, bounded retries, DLQ
**Intent:** Deliver a standalone consumer-group service that turns at-least-once Kafka delivery into an exactly-once-effective Postgres ledger (ADR-4).
**Expected outcomes**
- Entry `python -m llmgw.consumer.main`; group `telemetry-consumer`; `enable_auto_commit=False`, `auto_offset_reset="earliest"`, `getmany(timeout_ms=1000, max_records=200)`.
- **Per batch:** parse + validate each record → one DB transaction: `INSERT … ON CONFLICT (request_id) DO NOTHING RETURNING id` per record (each inside a SAVEPOINT so one bad row cannot poison the batch); roll up (`usage_rollup_daily` upsert with additive `DO UPDATE`) **only for rows actually inserted**, aggregated per `(tenant, day, provider, model, cache_status)` within the batch; `COMMIT`; **then** publish any DLQ records (awaited with `acks=all`); **then** `consumer.commit({tp: last_offset + 1})`. If DLQ publish fails → do not commit, seek back, retry.
- **Error handling matrix**
  | Failure | Action |
  |---|---|
  | invalid JSON / schema invalid / unknown `schema_version` | DLQ immediately (`unparseable` / `schema_invalid` / `unknown_schema_version`), no retries |
  | FK violation (unknown tenant) / CHECK / data error | DLQ immediately (`db_data_error`) |
  | DB connectivity / deadlock / serialization failure | **infrastructure retry**: pause, exponential backoff (0.5 s → 30 s cap, jitter), do **not** DLQ, do not commit, `consumer_db_errors_total` + readiness flips unhealthy after 5 min |
  | any other unexpected error on a single record | retry that record up to **5 attempts** (200 ms ×2, jitter, cap 5 s); then DLQ `poison_after_retries` |
- DLQ header contract per §6.2. Consumer sets `x-dlq-consumer-group`; scrubs error messages (no payload echo).
- Rebalance listener: on partitions revoked, commit processed offsets (no in-flight work exists between batches); SIGTERM → finish current batch, commit, close producer/consumer.
- Metrics server on `:9101/metrics` via `prometheus_client.start_http_server`: `consumer_messages_total{outcome}`, `consumer_batch_duration_seconds`, `consumer_lag{topic,partition}` (end offset − position, refreshed every 5 s), `consumer_dlq_total{reason}`, `consumer_commit_total`, `consumer_db_errors_total{class}`, plus `consumer_event_age_seconds` (now − event.timestamp).
- Compose service `telemetry-consumer` enabled (healthcheck: GET `/metrics`).

**Todo**
- [ ] `src/llmgw/consumer/main.py` (`ConsumerApp`, signal handling), `processor.py` (batch logic + SQL via SQLAlchemy Core `insert().on_conflict_do_nothing()`), `retry.py` (`RetryPolicy`, `classify(exc) -> Transient|Permanent|Unknown`), `dlq.py` (`DlqPublisher.publish(record, reason, error, attempts)`), `metrics.py`, extend `config.py` (consumer settings, topic overrides).
- [ ] `docker-compose.yml`: enable `telemetry-consumer` with `command: python -m llmgw.consumer.main`, `depends_on` postgres/redpanda healthy.
- [ ] `tests/unit/test_retry_policy.py` (backoff bounds & monotonicity with injected RNG, classification table), `tests/unit/test_dlq_headers.py`.
- [ ] `tests/integration/test_consumer_idempotency.py`: (a) same `request_id` twice in one batch and across batches → 1 ledger row, rollup counted once; (b) new consumer group with `earliest` replays the entire topic → ledger/rollup totals unchanged; (c) two consumers in one group during rebalance → totals exact.
- [ ] `tests/integration/test_consumer_commit_semantics.py`: crash after DB commit but before Kafka commit (fault-inject hook) → restart reprocesses duplicates → no double count; DB outage (patched session raising `OperationalError`) → offsets not committed, no DLQ, resumes and ingests once DB returns; DLQ publish failure → no commit.
- [ ] `tests/integration/test_consumer_dlq.py`: garbage bytes, wrong schema, unknown tenant, `schema_version=99` → each in DLQ with full header set; valid neighbours in the same batch still ingested; committed offset advances past poison.

**Verify**
```bash
make infra-up && uv run alembic upgrade head
uv run pytest tests/unit/test_retry_policy.py tests/unit/test_dlq_headers.py -q
uv run pytest tests/integration/test_consumer_idempotency.py tests/integration/test_consumer_commit_semantics.py tests/integration/test_consumer_dlq.py -q
docker compose up -d --build --wait telemetry-consumer && curl -s localhost:9101/metrics | head
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `ConsumerApp` (importable and runnable in-process for tests with unique group/topics), DLQ contract, metrics names per §8.
- Next tasks rely on: DLQ headers (`x-dlq-reason`, original topic/partition/offset) consumed by the replay CLI; `usage_events`/rollup rows are the only source for the usage API.
- On completion (fill): _batch sizes/latency observed; any deviation from §6.3:_ …

---

## P3-T03 — DLQ replay CLI & Redpanda-outage chaos test
**Intent:** Prove the end-to-end promise: gateway availability is independent of Kafka, and the pipeline self-heals idempotently, with a safe operational tool to reprocess DLQ messages.
**Expected outcomes**
- `scripts/replay_dlq.py` (argparse CLI): `--bootstrap`, `--dlq-topic` (default `llm.usage.dlq`), `--target-topic` (default `llm.usage.events`), `--reason <r>` (repeatable filter), `--limit N`, `--since ISO8601`, `--dry-run`, `--yes`. Reads a **snapshot** (assign all partitions, seek to beginning, stop at captured end offsets; no group commits), republishes original key/value with headers `x-replayed-from-dlq=<partition:offset>` and `x-replay-count+1`, prints a JSON summary (`scanned`, `matched`, `republished`, `by_reason`). Never deletes from DLQ (retention handles it). Refuses to run without `--yes` unless `--dry-run`.
- **Chaos test `tests/chaos/test_redpanda_outage.py`** (uses `docker compose stop/start redpanda` via subprocess; consumer and gateway run in-process against compose services):
  1. Baseline: 20 requests → 20 ledger rows (poll ≤ 15 s); record baseline p95 latency.
  2. `docker compose stop redpanda`; send 60 chat requests (JSON and SSE) over ~15 s → **all 200**; max latency never exceeds baseline p95 + 250 ms (no Kafka stalls on the hot path); producer queue depth / dropped counter observed.
  3. `docker compose start redpanda`, wait healthy; producer reconnects (≤ 60 s) and flushes queued events.
  4. **Accounting identity:** `ledger_rows_after − baseline_rows + gateway_telemetry_dropped_total == requests_sent_during_outage` (no silent loss, no duplicates), and `usage_rollup_daily` totals equal the sum of ledger rows.
  5. Poison injection: publish garbage + an event for a not-yet-existing tenant UUID → both appear in DLQ with headers; insert the tenant row directly in Postgres; run `replay_dlq.py --reason db_data_error --yes` → ledger gains exactly one row; run it **again** → ledger unchanged (idempotent).
- Tests are marked `chaos`; runtime budget ≤ 3 min.

**Todo**
- [ ] `scripts/replay_dlq.py`; `tests/unit/test_replay_cli.py` (arg validation, `--dry-run` publishes nothing via fake client, filter logic, header mutation).
- [ ] `tests/chaos/test_redpanda_outage.py`, `tests/chaos/helpers.py` (`docker_compose(*args)`, `wait_for_redpanda()`, `ledger_count(tenant)`, `scrape(metric)`).
- [ ] `Makefile`: `replay-dlq` helper target (`make replay-dlq ARGS="--dry-run"`).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c telemetry-consumer
uv run pytest tests/unit/test_replay_cli.py -q
uv run pytest tests/chaos/test_redpanda_outage.py -m chaos -q -s
uv run python scripts/replay_dlq.py --dry-run
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: operational runbook content for README ("DLQ triage": inspect → fix cause → replay with reason filter → verify via ledger).
- Next tasks rely on: `tests/chaos/helpers.py` reused by benchmark scripts for compose control.
- On completion (fill): _observed reconnect time; events dropped vs buffered in outage (informs ADR-4 'Consequences' numbers):_ …

---

## P3-T04 — Prometheus metrics (gateway + consumer) & tenant usage API
**Intent:** Finish the metric contract of §8 with bounded cardinality, expose `/metrics`, and implement the usage reporting endpoint joining the Postgres ledger with live Redis budget.
**Expected outcomes**
- All gateway metrics from §8 registered in `gateway/metrics.py` (single module, one `CollectorRegistry`), plus `gateway_overhead_seconds` (total latency minus summed upstream hop time, used by Benchmark 1). Buckets: latency `[.005,.01,.025,.05,.1,.25,.5,1,2.5,5,10,30]`; TTFT `[.01,.025,.05,.1,.25,.5,1,2,5,10]`; guardrail `[.0005,.001,.0025,.005,.01,.025,.05]`.
- `/metrics` served by a pure ASGI handler (unauthenticated; README + AWS checklist require blocking it at the public load balancer). Single-process exposition (no multiprocess mode); horizontal scale = one scrape target per replica.
- Label hygiene: `tenant` label = slug, capped at `METRICS_TENANT_LABEL_MAX` (default 100 distinct; overflow → `other`); labels only from enums/config — never from request content (unit-tested).
- Breaker gauge refreshed by a 5 s background task (`peek` for all providers) so `gateway_breaker_state` is correct on idle replicas.
- `GET /admin/v1/tenants/{tenant_id}/usage?from=&to=&group_by=day|model|provider`:
  ```json
  {"tenant_id":"…","period":{"from":"2026-12-21","to":"2026-12-28"},
   "totals":{"requests":123,"errors":4,"prompt_tokens":0,"completion_tokens":0,"cost_usd":"0.012345","saved_usd":"0.004000"},
   "groups":[{"key":"2026-12-28","requests":…,"cost_usd":"…","saved_usd":"…","cache":{"EXACT_HIT":…,"SEMANTIC_HIT":…,"MISS":…}}],
   "budget":{"daily":{"cap_usd":"5.000000","spent_usd":"…","reserved_usd":"…","remaining_usd":"…","resets_at":"2026-12-29T00:00:00Z"},
             "monthly":{…},"rpm_limit":600},
   "ledger_freshness":{"last_ingested_at":"…"}}
  ```
  Money as decimal strings; unknown tenant → 404; Redis failure → `"budget": null, "budget_error": "unavailable"` (still 200).

**Todo**
- [ ] `src/llmgw/gateway/metrics.py` (final), `api/metrics.py` (`/metrics`), `api/admin.py` usage route + SQL in `shared/db/repositories.py::UsageRepo`, background breaker-gauge task in lifespan.
- [ ] `tests/unit/test_metrics_labels.py` (tenant cap → `other`; label values never derived from prompt text), `tests/unit/test_metric_names.py` (every §8 name present in the registry — also imported by the Grafana asset test).
- [ ] `tests/integration/test_metrics_endpoint.py` (traffic incl. hit/miss/fallback/guardrail/429 → scrape contains each metric with expected labels; consumer `:9101` too), `tests/integration/test_usage_api.py` (gateway → Kafka → consumer → Postgres → API: 10 requests; `totals.cost_usd` **exactly equals** the decimal sum of `X-Gateway-Cost-Usd` headers; `budget.daily.remaining_usd == cap − spent − reserved`; poll ≤ 15 s for ledger freshness).

**Verify**
```bash
make infra-up && docker compose up -d --build --wait mock-a mock-b mock-c gateway telemetry-consumer
uv run pytest tests/unit/test_metrics_labels.py tests/unit/test_metric_names.py tests/integration/test_metrics_endpoint.py tests/integration/test_usage_api.py -q
curl -s localhost:8000/metrics | grep -E '^gateway_(requests_total|breaker_state|cost_usd_total)' | head
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: stable metric names (dashboard contract), usage API response schema (used by README + demo script).
- Next tasks rely on: metric registry importable as `llmgw.gateway.metrics.ALL_METRIC_NAMES` (+ consumer equivalent) for dashboard drift tests.
- On completion (fill): …

---

## P3-T05 — Prometheus + auto-provisioned Grafana dashboard (`observability` profile)
**Intent:** One command brings up dashboards pre-wired to live data, with the dashboard JSON versioned in git and protected from metric-name drift.
**Expected outcomes**
- `docker compose --profile observability up -d` starts `prom/prometheus:v3.17.0` (`infra/prometheus/prometheus.yml`: 5 s scrape of `gateway:8000`, `telemetry-consumer:9101`) and `grafana/grafana:13.4.1` (anonymous Viewer enabled for demos; admin password from env; datasource + dashboard provisioned from files; no manual clicks).
- Datasource uid `prometheus` (default, read-only). Dashboard `uid: llm-gateway`, title **LLM Gateway**, refresh 5 s, default range 15 m.
- Panels (rows → PromQL; all expressions use only §8 metric names):
  | Row | Panel | Expression (abridged) |
  |---|---|---|
  | Traffic | Requests/sec by provider & status | `sum by (provider,status) (rate(gateway_requests_total[1m]))` |
  | Latency | Total latency P50/P95/P99 | `histogram_quantile(q, sum by (le) (rate(gateway_request_duration_seconds_bucket[5m])))` |
  | Latency | TTFT P50/P95/P99 | same on `gateway_ttft_seconds_bucket` |
  | Latency | Gateway overhead P95 | `gateway_overhead_seconds_bucket` |
  | Cost | USD spend / min by tenant & by model; cumulative spend stat | `sum by (tenant) (increase(gateway_cost_usd_total[1m]))` |
  | Cost | Token burn by tenant/model/kind | `sum by (tenant,model,kind) (rate(gateway_tokens_total[1m]))` |
  | Cost | Budget rejections | `sum by (tenant,scope) (increase(gateway_budget_rejections_total[5m]))` |
  | Cache | Exact vs semantic hit rate; overall hit ratio stat | `sum by (result) (rate(gateway_cache_requests_total[5m]))` ; ratio `…{result=~"exact_hit\|semantic_hit"} / …` |
  | Resilience | Circuit breaker state timeline (0/1/2 mapped CLOSED/HALF_OPEN/OPEN, green/yellow/red) | `gateway_breaker_state` |
  | Resilience | Fallback rate by provider/reason | `sum by (from_provider,reason) (rate(gateway_fallbacks_total[1m]))` |
  | Guardrails | Redactions/blocks/audits by type | `sum by (type,action) (rate(gateway_guardrail_events_total[5m]))` |
  | Pipeline | Kafka consumer lag by partition, DLQ total, telemetry queue depth & dropped, consumer outcomes | `sum by (partition)(consumer_lag)`, `sum(consumer_dlq_total)`, `gateway_telemetry_queue_depth`, `increase(gateway_telemetry_dropped_total[5m])` |
- Dashboard generated from readable Python (`scripts/build_dashboard.py` → writes `infra/grafana/dashboards/llm-gateway.json`; both committed; unit test asserts committed JSON == regenerated output so they cannot drift).
- *(verify)* Grafana 13 dashboard schema and provisioning options against the pinned version on first boot; fix generator constants, not hand-edited JSON.

**Todo**
- [ ] `docker-compose.yml` profile `observability` (prometheus, grafana with volume mounts, healthchecks), `infra/prometheus/prometheus.yml`, `infra/grafana/provisioning/datasources/prometheus.yml`, `infra/grafana/provisioning/dashboards/dashboards.yml`.
- [ ] `scripts/build_dashboard.py`, `infra/grafana/dashboards/llm-gateway.json` (generated).
- [ ] `tests/unit/test_grafana_assets.py`: JSON parses; uid/title/panel count ≥ 14; every datasource ref is `prometheus`; every metric identifier found in any `expr` (strip `_bucket/_sum/_count`) is in `ALL_METRIC_NAMES`; provisioning YAML parses; JSON equals regenerated output.
- [ ] `Makefile`: `up-obs` (`docker compose --profile observability up -d --wait`).

**Verify**
```bash
uv run pytest tests/unit/test_grafana_assets.py -q
make up && make up-obs
curl -s localhost:9090/api/v1/targets | python -c "import sys,json;d=json.load(sys.stdin);print({t['labels']['job']:t['health'] for t in d['data']['activeTargets']})"   # all 'up'
curl -s -u "admin:${GRAFANA_ADMIN_PASSWORD}" "localhost:3000/api/search?query=LLM%20Gateway"                                   # returns the provisioned dashboard
make bench-smoke    # then open http://localhost:3000/d/llm-gateway and confirm panels populate
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: working dashboard; after the first real benchmark run, capture a real screenshot manually → `docs/img/dashboard.png` (README references it only if the file exists).
- Next tasks rely on: dashboard URL `http://localhost:3000/d/llm-gateway`.
- On completion (fill): _Grafana schema/provisioning fixes needed for v13:_ …

---

## P3-T06 — Demo seeder & official OpenAI SDK verification
**Intent:** Prove drop-in compatibility with the real `openai` Python SDK and give reviewers a 2-minute guided demo of every layer.
**Expected outcomes**
- `scripts/seed_demo.py` (idempotent, via Admin API + catalog already seeded by the `migrate` service): tenants
  | Slug | Purpose / policy highlights |
  |---|---|
  | `acme` | balanced: `pii_mode=redact`, `injection_action=audit`, daily \$5, semantic on |
  | `globex` | strict: `pii_mode=block`, `injection_action=block`, semantic bypass on `tier-frontier` |
  | `tiny-budget` | daily `$0.05` — demonstrates 429 + `Retry-After` |
  | `bench-cache` / `bench-nocache` | Locust Benchmark 2 (cache on vs `cache_enabled=false`), large budgets, `rpm_limit=NULL` |
  Prints API keys **once** and writes `.demo-keys.json` (git-ignored, file mode 600 where supported).
- `scripts/demo_openai_sdk.py` (`openai>=1.x` SDK, `base_url=f"{BASE}/v1"`): (1) `models.list()`; (2) non-stream completion with `with_raw_response` printing all `X-Gateway-*` headers; (3) streaming completion printing tokens + client-measured TTFT vs `X-Gateway-TTFT-Ms`; (4) exact hit then near-duplicate → `SEMANTIC_HIT`; (5) `model="auto"` simple vs complex prompt → different tiers; (6) PII: `acme` redacts (success), `globex` blocks (`BadRequestError`, code `pii_detected`); (7) `tiny-budget` loop until `RateLimitError`, prints `Retry-After`; (8) optional `--chaos`: flips `mock-a` to 100 % 429 via control plane, shows `Fallback-Count: 1` and zero errors, then resets. Each step asserts expectations and exits non-zero on failure (usable as a smoke test).
- `tests/integration/test_openai_sdk_compat.py` runs the same step functions against a real uvicorn gateway fixture (real socket, official `OpenAI`/`AsyncOpenAI` clients, sync + async + streaming, `stream_options={"include_usage": True}`, error classes map to SDK exceptions).

**Todo**
- [ ] `scripts/seed_demo.py`, `scripts/demo_openai_sdk.py` (steps as importable functions in `scripts/_demo_steps.py`), `.gitignore` (`.demo-keys.json`), `Makefile` (`seed`, `demo`, `demo-chaos`).
- [ ] `docker-compose.yml`: `migrate` command → `sh -c "alembic upgrade head && python -m llmgw.shared.db.seed"`.
- [ ] `tests/integration/test_openai_sdk_compat.py`.

**Verify**
```bash
make up                       # core stack incl. gateway, consumer, mocks
make seed
uv run python scripts/demo_openai_sdk.py --base-url http://localhost:8000 --keys-file .demo-keys.json
uv run python scripts/demo_openai_sdk.py --base-url http://localhost:8000 --keys-file .demo-keys.json --chaos
uv run pytest tests/integration/test_openai_sdk_compat.py -q
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: seeded tenants/keys used by Locust (`bench-*`) and README quickstart.
- Next tasks rely on: `.demo-keys.json` schema `{slug: {tenant_id, api_key}}` consumed by `loadtests/locustfile.py`.
- On completion (fill): …

---

## P3-T07 — Locust load & chaos benchmark suite
**Intent:** Produce three honest, reproducible benchmarks with machine-readable output; numbers appear in docs only if they came from these runs.
**Expected outcomes**
- `loadtests/locustfile.py` selects scenario by `--tags`/env `SCENARIO=overhead|cache|chaos` and reads keys from `.demo-keys.json`; headless via Makefile.
- **Benchmark 1 — proxy overhead** (`make bench-1`): mock-a configured `{latency_ms:0, ttft_ms:0, fixed_completion_tokens:16}`; tenant `bench-nocache`; model `mock-a:mock-fast` (pinned, no fallback). Two runs with identical load (e.g. 50 users, 10/s spawn, 60 s): **direct-to-mock baseline** and **via gateway**. Reports P50/P95/P99 + RPS for both and **overhead = gateway − direct**; cross-checked with `gateway_overhead_seconds` scraped from `/metrics`.
- **Benchmark 2 — cache speedup & savings** (`make bench-2`): mock latency 400 ms, prompt pool of 50 prompts + 50 near-duplicate variants, `temperature=0`. Run A `bench-nocache` vs run B `bench-cache` (same traffic). Reports per-`X-Gateway-Cache` latency P50/P95 (`MISS`/`EXACT_HIT`/`SEMANTIC_HIT`), hit ratios, and **cost delta** = Σ`X-Gateway-Cost-Usd` (A) − (B) with % savings.
- **Benchmark 3 — chaos failover** (`make bench-3`): 120 s load on `tier-fast` (chain mock-a → mock-b). A `ChaosController` greenlet at t=40 s sets mock-a to `{mode:error, rate:0.5, status:500/429 alternating}`, clears at t=80 s, and polls `/admin/v1/breakers` each second to `docs/benchmarks/chaos_timeline.csv`. Reports client success rate (target 100 % — **report actual**), latency P50/P95/P99 split by `X-Gateway-Fallback-Count == 0` vs `> 0`, time-to-breaker-open, time-to-recover after clearing.
- `loadtests/summarize.py` converts Locust CSV (+ custom event CSV) into Markdown tables → `docs/benchmarks/RESULTS.md` with header: git SHA, date, CPU model/cores, Python/uvicorn workers, mock config, compose resource limits. **Generated only; README links to it and keeps `TBD` placeholders until the file exists.**
- `make bench-smoke`: 15 s, 5 users, Benchmark-1 shape; exits non-zero if failure ratio > 0 or P95 > 500 ms (loose CI guard, not a performance claim).

**Todo**
- [ ] `loadtests/locustfile.py`, `loadtests/scenarios/{overhead.py,cache.py,chaos.py}`, `loadtests/summarize.py`, `loadtests/README.md` (how to run, what each number means, caveats: single-process uvicorn, laptop noise), `scripts/run_benchmarks.sh`.
- [ ] `Makefile`: `bench-1`, `bench-2`, `bench-3`, `bench-all`, `bench-smoke`; `docs/benchmarks/.gitkeep`.
- [ ] `tests/unit/test_loadtest_summarize.py` (fixture CSVs → expected Markdown; refuses to write when input is empty), `tests/unit/test_locustfile_imports.py` (module imports, scenarios discoverable, no network at import).

**Verify**
```bash
uv run pytest tests/unit/test_loadtest_summarize.py tests/unit/test_locustfile_imports.py -q
make up seed
make bench-smoke
make bench-1 && make bench-2 && make bench-3 && uv run python loadtests/summarize.py   # produces docs/benchmarks/RESULTS.md
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: `docs/benchmarks/*.csv` + `RESULTS.md` (source for README table once real).
- Next tasks rely on: `make bench-smoke` runtime ≤ 60 s including stack readiness for CI.
- On completion (fill): _hardware used; headline numbers (copy from RESULTS.md only):_ …

---

## P3-T08 — GitHub Actions CI, README, architecture docs/ADRs & AWS deployment checklist
**Intent:** Make the project reviewable in 5 minutes by a hiring manager and trustworthy to a staff engineer.
**Expected outcomes**
- `.github/workflows/ci.yml` (*verify current major versions of `actions/checkout`, `astral-sh/setup-uv`, `actions/cache`, `actions/upload-artifact`*):
  | Job | Steps |
  |---|---|
  | `lint-type` | uv sync → `make lint typecheck` |
  | `unit` | `make test-unit` (`-m "not slow"`), `EMBEDDER=mock`, `PERF_SLACK=3` |
  | `integration` | `docker compose up -d --build --wait` (infra + mocks + gateway + consumer) → `migrate` → `make test-int`; always upload `docker compose logs` on failure |
  | `chaos` | same stack → `make test-chaos` (includes Redpanda stop/start, budget race, breaker suite); timeout 20 min |
  | `bench-smoke` | stack up → `make seed bench-smoke`; upload CSV artifacts |
  | `docker-build` | build image; assert no `torch` (`docker run --rm <img> python -c "import importlib.util,sys;sys.exit(1 if importlib.util.find_spec('torch') else 0)"`) |
  | `nightly` (cron) | slow tests with real `fastembed` (cache model dir), observability-profile smoke (Prometheus targets `up`, Grafana dashboard search returns 1) |
  Concurrency group cancels superseded runs; Python deps cached by `uv.lock`.
- `README.md` sections: tagline + why this exists · architecture diagram · 5-command quickstart (`cp .env.example .env`, `make up`, `make seed`, `make demo`, `make up-obs`) · feature matrix mapped to the 5 layers · header/endpoint reference · resilience behaviour table (failure → client sees → system does) · config reference (env + per-tenant policy) · switching to real providers (OpenAI/Gemini/Anthropic/Ollama/vLLM via env vars + `routing.default.yaml`) · testing & chaos guide · benchmarks (**placeholder tables with `TBD`**, link to `docs/benchmarks/RESULTS.md`) · DLQ triage runbook · known limitations/non-goals (calendar-window budgets, heuristic injection detection, tools not translated for Anthropic/Gemini, metrics endpoint unauthenticated) · links to ADRs.
- `docs/architecture.md`: Mermaid diagrams — system context, request pipeline sequence, circuit-breaker `stateDiagram-v2`, pre/post-TTFT streaming failover sequence, Kafka telemetry + DLQ flow, ER diagram of the Postgres schema — plus the **5 ADRs copied verbatim from §9 of plan 01 (after this copy, `docs/architecture.md` is the maintained source)**.
- `docs/deployment-aws.md` checklist:
  - **Topology:** ECS Fargate services `gateway` (≥ 2 tasks, autoscale on CPU + active connections), `telemetry-consumer` (1–N ≤ partitions), one-off task for Alembic `migrate`; RDS PostgreSQL 16 (Multi-AZ, SG-restricted); ElastiCache Redis 7 (AOF/`appendonly` equivalent via Multi-AZ replica + persistence note; **non-cluster mode** to match Lua key usage); Qdrant on EC2 (EBS gp3) or Qdrant Cloud; Kafka via MSK **or** Redpanda on EC2 (RF=3, `acks=all`); Prometheus/Grafana via AMP + Amazon Managed Grafana or self-hosted on EC2. Cheapest demo path: single EC2 `t3.large` running this Compose file.
  - **Edge:** ALB idle timeout ≥ request deadline (set 120 s), no response buffering for SSE, HTTP/1.1 keep-alive; WAF/listener rules block `/metrics` and `/admin/*` from the internet (internal listener / VPN only).
  - **Secrets:** AWS Secrets Manager for `API_KEY_PEPPER` (rotation = re-issue keys; document), `ADMIN_API_KEY`, provider keys, DB password; never in task definition plaintext.
  - **Config:** `LOG_LEVEL=info`, `TELEMETRY_QUEUE_SIZE`, `acks=all`, topic RF=3, `min.insync.replicas=2`, connection-pool sizes ≤ RDS `max_connections / tasks`.
  - **Ops:** health checks `/healthz` (liveness) vs `/readyz` (readiness), graceful shutdown ≥ stop-timeout 30 s (drain SSE + finalizers), CloudWatch alarms on 5xx rate, breaker-OPEN duration, consumer lag, DLQ > 0, budget-rejection spikes; backups (RDS snapshots), Redis loss runbook (budgets reset → note rehydrate non-goal), cost notes.
  - **Security:** TLS at ALB, SGs least-privilege, tenant key rotation procedure, PII posture (no raw prompts stored anywhere).
- `tests/unit/test_docs.py`: `architecture.md` contains exactly 5 ADR headings and ≥ 5 Mermaid blocks; README benchmark section contains `TBD` unless `docs/benchmarks/RESULTS.md` exists; README links resolve to existing files.

**Todo**
- [ ] `.github/workflows/ci.yml`, `README.md`, `docs/architecture.md`, `docs/deployment-aws.md`, `docs/img/` (screenshots only after real runs), `tests/unit/test_docs.py`, `Makefile` (`ci-local` aggregate: lint typecheck test-unit test-int test-chaos bench-smoke).
- [ ] Push to GitHub; confirm all CI jobs green; add status badge to README.
- [ ] Final self-review checklist: no secrets in repo (`git grep -nE 'sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}'` clean apart from test canaries/fixtures), `.env` ignored, `uv.lock` committed, no fabricated numbers.

**Verify**
```bash
uv run pytest tests/unit/test_docs.py -q
make ci-local
gh run list --limit 5    # or view the Actions tab: all jobs green on main
```
**Status:** `[ ] pending`
**Handoff notes**
- Provides: the finished portfolio artifact. Interview story map: **ADR-1** (streaming failover), **ADR-2** (atomic budgets, race test), **ADR-3** (shared breaker, chaos test), **ADR-4** (hot-path isolation, Redpanda outage test + accounting identity), **ADR-5** (tenant isolation, fuzz test), plus benchmarks and the Grafana dashboard as evidence.
- On completion (fill): _final README benchmark table source commit SHA; known issues:_ …

---

## Phase 3 risks & mitigations
| Risk | Mitigation |
|---|---|
| aiokafka reconnect semantics after broker restart | Producer wrapper recreates the client after persistent failure; chaos test asserts recovery; fall back to `confluent-kafka` only if unfixable (interface isolated behind `TelemetryProducer`) |
| Chaos test compose control flaky on CI runners | Explicit health waits, generous timeouts, always-run `docker compose start redpanda` in `finally`, separate `chaos` job |
| Grafana provisioning/schema drift across versions | Dashboard generated from code + drift test; pinned image tag; `verify` step on first boot |
| Benchmarks noisy on shared hardware | Record environment in `RESULTS.md`; smoke job only guards against regressions, makes no performance claim |
| Scope creep in docs | README capped to sections above; ADRs already drafted in plan 01 |
