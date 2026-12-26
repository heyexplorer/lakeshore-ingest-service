# lakeshore-ingest-service

Tenant-isolated, idempotent member ingest-and-merge API (**FastAPI + PostgreSQL**). Normalizes Lumenfield member exports and recent claims into golden member records with strict compliance guards, opaque UUIDs, and zero-PHI structured logging.

## Architecture

```mermaid
flowchart LR
    Client["API Client / Exports"] -->|"X-API-Key / Bearer"| Auth["Tenant Auth & Zero-PHI Logger"]
    Auth --> Ingest["POST /ingest"]
    Auth --> Read["Read APIs (/members, /prioritized, /admin/status, /metrics)"]
    Ingest --> Adapter["Lumenfield Adapter (normalize & validate)"]
    Adapter -->|"Bad rows"| Quarantine[("quarantine")]
    Adapter --> Merge["Merge Engine (event-time, sticky DNC, 2026 claims)"]
    Merge --> DB[("PostgreSQL: tenants, ingest_batches, golden_members, member_crosswalk, claims")]
    Read --> DB
```

## Run Locally

```bash
cp .env.example .env
uv sync
docker compose up -d db          # or local Homebrew postgresql@16
uv run uvicorn app.main:app --reload
uv run pytest -v
```

Dev API keys (used only when `APP_ENV != production` and `TENANT_API_KEYS_JSON` is unset): `dev-lakeshore-key` (`lakeshore`), `dev-tenant-b-key` (`tenant_b`). In production, auth fails closed (`401`) unless `TENANT_API_KEYS_JSON` is configured.

```bash
# Ingest from gitignored data/ (run twice to verify replay idempotency)
curl -X POST http://localhost:8000/ingest -H "X-API-Key: dev-lakeshore-key"
curl http://localhost:8000/healthz
curl http://localhost:8000/readyz
curl "http://localhost:8000/care-managers/Dube%20N./prioritized" -H "X-API-Key: dev-lakeshore-key"
curl http://localhost:8000/admin/status -H "X-API-Key: dev-lakeshore-key"
```

## Endpoints

| Route | Auth | Summary |
|---|---|---|
| `GET /healthz`, `/health` | None | Liveness probe |
| `GET /readyz` | None | Readiness probe (`SELECT 1`; `503` if DB down) |
| `POST /ingest` | Tenant key | Idempotent ingest for member pages/claims (single, bundle, or `data/`) |
| `GET /members/{opaque_id}` | Tenant key | Golden record by UUID with `lineage` and `claims` |
| `GET /members` | Tenant key | List/search (`care_manager`, `q`); hides DNC/deceased unless `include_suppressed=true` |
| `GET /care-managers/{cm}/prioritized` | Tenant key | Ranked outreach excluding DNC, deceased, and 0-gap members |
| `GET /exports/lumenfield/sms` | Tenant key | Nightly en/es SMS export (`?format=json\|csv`); per-export opaque token, generic template code, zero measure names/risk scores |
| `GET /exports/lumenfield/sms/suppressions` | Tenant key | Next-night suppression tokens (7-day window) when exported members opt out, die, or close gaps |
| `GET /admin` | Public summary + optional key | Minimal bare-HTML admin status view (zero PHI; optional key inspects another tenant) |
| `GET /admin/summary` | None (zero PHI) | Aggregate Lakeshore ingest counts, quarantine reasons, and recent batches only |
| `GET /admin/status` | Tenant key | Authenticated tenant-scoped ingest counts, quarantine reasons, and recent batches |
| `GET /metrics` | Tenant key | Prometheus-style tenant counters (stretch) |

## Key Assumptions

- **Tenant isolation**: Every table keys on `tenant_id` (composite PKs/FKs); auth resolves API key SHA-256 hash (`hmac.compare_digest`) → `tenant_id`, and every query filters on `tenant_id`.
- **Identity & merge**: Crosswalk first, then `normalized(last_name) + birth_year + normalized_10_digit_phone` (partial unique index). Newer `last_contact_at` wins; nulls never overwrite non-nulls; ties prefer the fuller `first_name` and log conflicts in `conflict_flags`.
- **Compliance & zero PHI**: `do_not_contact` and `deceased_date` are sticky/most-restrictive. External IDs are opaque UUIDs; JSON logs strip forbidden fields and log route templates only.
- **Priority score** (ref date `2026-12-14`): `risk_score × 10` + `15/open gap` + `20` if never contacted + `10` (`no_answer`/`voicemail`) + `5` (`wrong_number`) − `15` (`reached` ≤30 days).

## Defects Found & Handled

1. **No `dob`/`zip` in export**: Only `birth_year` and `phone` exist; matching adapts to `last_name_norm + birth_year + phone_norm`.
2. **3 cross-page nickname duplicates (`115 → 112` golden members)**: `Guadalupe/Lupe Abernathy`, `Paco/Francisco Gutierrez` (CM conflict: `Chandra P.`/`Alvarez R.`), `Lola/Dolores Cordova` (CM conflict: `Dube N.`/`Jackson D.`; `2026-12-10` `CBP` claim closes gap on the merged record). Four `(last_name, birth_year)` collisions with different phones stay separate.
3. **5 malformed phones** (`000-000-0000`, `5550100`, `""`, `"(612) 555-01"`, `"N/A"`): Normalized to `NULL`, flagged `phone_invalid=true`, never used as match keys.
4. **Contradictory `contact_prefs` on `9` DNC rows** (`3` have `sms: true`, `2` have `phone: true, sms: true`): Coerced to `phone=false, sms=false`, flagged, and excluded from outreach.
5. **Claims (`8` rows)**: `4` informational (`FLU`, `A1C-LAB`, `AWV`×2) stored without closing gaps; `4` `2026` `closes_gap` claims (`CBP`×3, `BCS-E`×1) close gaps. Pre-2026 claims are blocked by year filter.
6. **`28` never-contacted, `15` `wrong_number`, `0` `deceased_date`**: Handled cleanly; sticky `deceased_date` logic covered by tests.
7. **Unicode CM (`Engström K.`), multilingual values, & sex/name mismatches**: UTF-8 preserved; demographics are never inferred from names.

## Cut List

- Async queue/worker inside this prototype (synchronous transactional `POST /ingest` is enough for this volume).
- Admin/worklist HTML UI (JSON `/admin/status` + `/metrics` only).
- Postgres RLS policies (next hardening layer on top of mandatory `tenant_id` scoping).
- External `POST /v1/outcomes` & rate-limited HTTP pull client.

## Architecture Note: 5M Records per Tenant

At 5M members per tenant, synchronous HTTP ingestion and row-by-row upserts would time out and exhaust PostgreSQL connections. I would decouple ingestion behind a thin edge API that validates auth, lands raw JSON in object storage (S3/GCS), logs an `ingest_batches` row, and publishes chunk jobs (500–2,000 rows) to a durable queue (SQS/Kafka/PubSub) keyed by `(tenant_id, partition_key)`. Bounded-concurrency workers micro-batch merges via `COPY` into staging tables followed by set-based `INSERT ... ON CONFLICT` SQL. Backpressure relies on capped prefetch, queue-depth scaling, pausing consumers when p95 commit latency spikes, exponential backoff on transient errors, and a DLQ after max retries.

I would partition `golden_members`, `member_crosswalk`, and `claims` by `tenant_id` (plus range partitioning on `claims.service_date`), add PostgreSQL RLS, and precompute `priority_score` behind a partial index on `(tenant_id, care_manager, priority_score DESC) WHERE NOT do_not_contact AND deceased_date IS NULL`.

**Store trade-offs**: PostgreSQL gives ACID transactions, relational FKs, and deterministic merges, at the cost of write amplification under heavy churn, harder horizontal write sharding than Cassandra/DynamoDB, and weaker fuzzy matching than Elasticsearch.

**Profiling a slow Postgres path**: Start with `pg_stat_statements` to rank total-time/buffer-heavy queries, then run `EXPLAIN (ANALYZE, BUFFERS)` at realistic cardinality to catch sequential scans, skew, or temp spills. Inspect `pg_stat_user_tables` bloat (tuning `autovacuum`), `pg_locks` contention, and add targeted partial/covering indexes before partitioning or replicas.

## AI-Usage Note

I used **Antigravity / Gemini** strictly for implementation-heavy execution—scaffolding FastAPI/Docker boilerplate, coding adapter/merge handlers, generating pytest cases, and drafting documentation.

I drove the architecture and key decisions: choosing FastAPI + PostgreSQL with `tenant_id`-scoped composite keys; locking the Stage 1 contract (nickname-safe matching, event-time merge with null preservation, sticky `do_not_contact`/`deceased_date`, 2026-only gap closure, opaque UUIDs, zero-PHI logging); setting up and wiring Render with managed Postgres; keeping synthetic data and DB credentials out of Git; and validating every defect and brief requirement end-to-end.

**One AI bug caught and fixed**: The assistant wrote `COUNT(*)` alongside `LEFT JOIN LATERAL UNNEST(mc.raw_gaps)` in `_recompute_member_gaps_and_lineage`, silently inflating `source_count` from `2` to `4` when a merged member had multiple gaps. Our out-of-order merge test caught it immediately; I replaced it with `COUNT(DISTINCT (mc.source_system, mc.source_member_key))`.
