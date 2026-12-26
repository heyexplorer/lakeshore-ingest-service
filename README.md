# lakeshore-ingest-service

Idempotent, tenant-isolated member ingest-and-merge service built with **FastAPI** and **PostgreSQL**. Normalizes Lumenfield member exports and recent claims into golden member records with strict compliance guards, zero-PHI structured logging, and replay-safe upserts.

## Run Locally

```bash
cp .env.example .env
uv sync
docker compose up -d db          # or use local Homebrew postgresql@16
uv run uvicorn app.main:app --reload
```

Default development API keys (when `APP_ENV != production` and `TENANT_API_KEYS_JSON` is unset):
- Tenant `lakeshore`: `dev-lakeshore-key`
- Tenant `tenant_b`: `dev-tenant-b-key`

In production (`APP_ENV=production`), auth **fails closed** unless `TENANT_API_KEYS_JSON` is set (e.g. `{"lakeshore":"<secret>","tenant_b":"<secret>"}`).

### Ingest & Smoke-Test

Place `members_page_1.json`–`members_page_5.json` and `recent_claims.json` in `data/` (gitignored), or POST them in the request body:

```bash
# Ingest from local data/ (run twice to verify replay idempotency)
curl -X POST http://localhost:8000/ingest -H "X-API-Key: dev-lakeshore-key"

# Liveness & readiness (unauthenticated)
curl http://localhost:8000/healthz
curl http://localhost:8000/readyz

# Member list (DNC/deceased excluded by default) & Unicode care-manager prioritized list
curl "http://localhost:8000/members?care_manager=Engstr%C3%B6m%20K." -H "X-API-Key: dev-lakeshore-key"
curl "http://localhost:8000/care-managers/Dube%20N./prioritized" -H "X-API-Key: dev-lakeshore-key"

# Admin status & Prometheus-style metrics (aggregate counts only, zero PHI)
curl http://localhost:8000/admin/status -H "X-API-Key: dev-lakeshore-key"
curl http://localhost:8000/metrics -H "X-API-Key: dev-lakeshore-key"
```

### Run Tests

```bash
uv run pytest -v
```

## API Endpoints

| Method & Path | Auth | Purpose |
|---|---|---|
| `GET /healthz`, `GET /health` | None | Liveness probe |
| `GET /readyz` | None | Readiness probe (`SELECT 1` against Postgres; `503` if down) |
| `POST /ingest` | Tenant API key | Idempotently ingests member pages and/or claims (single payload, bundle, or local `data/`) |
| `GET /members/{opaque_id}` | Tenant API key | Golden record lookup by internal UUID, including `lineage` and `claims` |
| `GET /members` | Tenant API key | Search/list (`care_manager`, `q`, `limit`, `offset`); excludes DNC/deceased unless `include_suppressed=true` |
| `GET /care-managers/{cm}/prioritized` | Tenant API key | Ranked outreach list excluding DNC, deceased, and 0-gap members |
| `GET /admin/status` | Tenant API key | Last ingest timestamp, golden/merged/DNC/claim/quarantine counts, reject reasons |
| `GET /metrics` | Tenant API key | Minimal Prometheus-format tenant counters (stretch) |

## Design & Assumptions

- **Framework & store choice**: FastAPI + `psycopg 3` + PostgreSQL gives strict ACID transactions, partial unique indexes, composite `(tenant_id, ...)` foreign keys, and row-level locking (`FOR UPDATE`) for safe concurrent merges.
- **Tenant isolation**: Every table carries `tenant_id` in its primary key and foreign keys. `resolve_tenant` maps API key SHA-256 hashes (via constant-time `hmac.compare_digest`) directly to `tenant_id`, and every query filters by `tenant_id`. A second tenant (`tenant_b`) cannot read, match, or infer existence of `lakeshore` records (`404`).
- **Opaque IDs & zero-PHI logging**: External APIs serve internal UUIDs (`golden_members.id`), not `SYN-M-*`. Structured JSON logs strip forbidden fields (`first_name`, `last_name`, `birth_year`, `phone`, `open_gaps`, `care_manager`, `member_key`, `raw_payload`) and record route templates (`/members/{member_id}`), never raw paths.
- **Event-time merge & null preservation**: Newer `last_contact_at` wins for outcome, care manager, sex, and language; incoming `NULL` never overwrites an existing non-null value. When event times tie, the longer canonical `first_name` is kept over a nickname and conflicts are recorded in `conflict_flags`.
- **Priority formula** (higher = contact sooner, reference date `2026-12-14`):
  - `risk_score * 10`
  - `+ 15` per remaining open 2026 care gap
  - `+ 20` if never contacted (`last_contact_at IS NULL`)
  - `+ 10` if last outcome is `no_answer` or `voicemail`; `+ 5` if `wrong_number`
  - `- 15` if `reached` within the last 30 days
  - Ties break by: never-contacted first, oldest `last_contact_at`, higher `risk_score`, UUID.

## Defects Found in Lakeshore Exports & Handling

1. **Missing `dob` and `zip` fields**: Exports only supply integer `birth_year` (1942–1980) and `phone`. Matching adapts to `normalized(last_name) + birth_year + normalized_10_digit_phone` (with partial unique index `WHERE match_key IS NOT NULL`).
2. **3 cross-page nickname duplicate pairs (`115` raw rows → `112` golden members)**:
   - `Guadalupe` (`SYN-M-803900`, p1) ↔ `Lupe` (`SYN-M-760037`, p5) — `Abernathy`, 1947, `(612) 555-0119`
   - `Paco` (`SYN-M-821628`, p2) ↔ `Francisco` (`SYN-M-986014`, p3) — `Gutierrez`, 1980, `(612) 555-0155` (conflicting care managers: `Chandra P.` vs `Alvarez R.`)
   - `Lola` (`SYN-M-393516`, p3) ↔ `Dolores` (`SYN-M-266670`, p5) — `Cordova`, 1945, `(612) 555-0199` (conflicting care managers: `Dube N.` vs `Jackson D.`). Merging ensures the `2026-12-10` `CBP` `closes_gap` claim on `SYN-M-393516` closes `CBP` on the shared golden record (`0` open gaps).
   - **False-positive avoidance**: Four `(last_name, birth_year)` collisions (`mayfield/1949`, `lindgren/1974`, `dunmore/1971`, `yarbrough/1978`) have distinct phones and remain separate golden records.
3. **5 malformed/placeholder phone numbers**: `000-000-0000` (`SYN-M-629122`), `5550100` (`SYN-M-558354`), `""` (`SYN-M-823724`), `"(612) 555-01"` (`SYN-M-518037`), and `"N/A"` (`SYN-M-634615`). Normalized to `NULL`, flagged `phone_invalid=true`, and excluded from phone matching so unrelated members never collide.
4. **Contradictory `contact_prefs` on `9` `do_not_contact: true` rows**: `3` rows keep `sms: true` and `2` keep both `phone: true, sms: true` despite `do_not_contact: true`. Most-restrictive wins: `do_not_contact` is sticky, forces `phone=false, sms=false`, logs `dnc_overrides_channel_pref` in `conflict_flags`, and excludes the member from normal and prioritized lists.
5. **Informational vs gap-closing claims (`recent_claims.json`)**: `4` claims (`FLU`, `A1C-LAB`, `AWV`×2) are informational and stored without closing gaps; `4` `2026` `closes_gap` claims (`CBP`×3, `BCS-E`×1) close matching gaps. Pre-2026 claims are gated out in SQL so only `2026` claims close `BCS-E`, `CBP`, or `EED`.
6. **`28` never-contacted records** (`last_contact_at: null`, `last_contact_outcome: null`) and **`15` `wrong_number` outcomes**: Preserved without error and surfaced in priority scoring/flags.
7. **Synthetic demographic mismatches** (e.g., `sex` vs gendered first names, `BCS-E` present across sexes): Preserved as-is without inferring demographics from names.
8. **Unicode care manager name (`Engström K.`) & multilingual values (`en`, `es`, `zh`, `vi`, `ht`)**: Handled UTF-8 end-to-end; name normalization strips diacritics only for match keys, preserving display strings.
9. **`deceased_date` absent in snapshot (`0` rows)**: Fully implemented (sticky earliest non-null, excluded from normal/prioritized lists) and verified via `pytest`.

## Cut List

- **No async worker / broker**: Synchronous transactional ingest inside `POST /ingest` is fast and sufficient for hundreds of rows.
- **No HTML worklist or admin dashboard UI**: `/admin/status` returns structured JSON (plus `/metrics` plain text) with zero PHI.
- **No Postgres Row-Level Security (RLS) policies yet**: Tenant isolation is enforced via mandatory `tenant_id` in keys, foreign keys, auth dependency, and every SQL predicate; RLS is the next hardening step for multi-team database access.
- **No external outcome persistence (`POST /v1/outcomes`) or rate-limited HTTP pull client**: Export files are ingested directly as JSON.
- **No `httpx2` migration**: Ignored Starlette's minor `TestClient` deprecation warning.

## Architecture Note: Scaling to 5M Records per Tenant

At 5M members per tenant, synchronous HTTP ingestion and row-by-row upserts will exhaust request timeouts and saturate PostgreSQL connections. I would decouple ingestion behind an authenticated edge API that validates payloads, writes raw JSON to object storage (S3/GCS), records an `ingest_batches` row, and enqueues small chunk jobs (e.g., 500–2,000 rows) onto a durable queue (SQS/Kafka/PubSub) keyed by `(tenant_id, partition_key)`. Workers consume chunks with bounded concurrency, micro-batching writes using `COPY` into a temp staging table followed by set-based `INSERT ... ON CONFLICT` merges. Backpressure comes from queue depth and DB pool saturation: cap worker prefetch, pause pulls when p95 DB commit latency rises, apply exponential backoff on retryable errors, and route poison rows to a dead-letter queue after max attempts.

Partition `golden_members`, `member_crosswalk`, and `claims` by hash or list on `tenant_id` (plus range partitioning on `claims.service_date`) so indexes stay hot in RAM and autovacuum stays scoped. Enforce PostgreSQL RLS on top of composite `(tenant_id, id)` keys, and serve read-heavy prioritized lists from materialized/precomputed priority columns indexed by `(tenant_id, care_manager, priority_score DESC) WHERE NOT do_not_contact AND deceased_date IS NULL`.

**Store trade-offs**: PostgreSQL gives ACID transactions, relational foreign keys, and deterministic conflict resolution, at the cost of write amplification under heavy update churn, harder horizontal write sharding than Cassandra/DynamoDB, and weaker full-text/fuzzy matching than Elasticsearch.

**Profiling a slow Postgres path**: Start with `pg_stat_statements` to isolate high total-time or high-buffer-hit queries, then run `EXPLAIN (ANALYZE, BUFFERS)` with realistic tenant cardinality to spot sequential scans, bad row estimates, or temp disk spills. Check `pg_stat_user_tables` for dead tuples/bloat (tuning `autovacuum` fillfactor/scale), `pg_locks` for merge contention, and add targeted partial/covering indexes before considering read replicas or partitioning.

## AI-Usage Note

I used an AI coding assistant (**Antigravity / Gemini**) to accelerate boilerplate scaffolding, schema drafting, adapter/merge implementation, pytest test generation, and README drafting, as well as checking data anomalies across the five member pages and claims file.

**One AI output caught and fixed**: The assistant's initial SQL query in `_recompute_member_gaps_and_lineage` combined `COUNT(*)` with `LEFT JOIN LATERAL UNNEST(mc.raw_gaps)`, silently inflating `source_count` whenever a member had multiple care gaps (e.g., returning `4` instead of `2` for a merged pair with 2 gaps each). The out-of-order merge pytest test caught the mismatch immediately; I replaced it with `COUNT(DISTINCT (mc.source_system, mc.source_member_key))`.

**What I owned**: Choosing the FastAPI + PostgreSQL architecture, confirming the deployed Render web service and managed Postgres wiring, deciding repo visibility and security boundaries (keeping synthetic data and DB credentials out of Git), verifying edge cases and requirements against the brief, and reviewing the final submission.
