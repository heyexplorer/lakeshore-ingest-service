from __future__ import annotations

import asyncio
import json
import time
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import date
from pathlib import Path
from typing import Any, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from app.adapter import AdapterError
from app.auth import resolve_tenant
from app.config import settings
from app.db import check_db_ready, db_dependency, get_connection, run_migrations
from app.logging_utils import log_event
from app.merge import ingest_claims_payload, ingest_members_payload
from app.priority import prioritize_members, suppression_reasons
from app.sms_export import (
    build_sms_export,
    build_sms_suppressions,
    prune_expired_sms_tokens,
    render_sms_csv,
    render_suppressions_csv,
)

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


async def _token_reaper_loop() -> None:
    """Independently purge expired SMS export tokens every hour (does not depend on vendor pulls)."""
    interval = max(60, settings.token_prune_interval_seconds)
    while True:
        try:
            with get_connection() as conn:
                await asyncio.to_thread(prune_expired_sms_tokens, conn)
        except Exception as exc:
            log_event("sms_token_reaper_error", error=type(exc).__name__)
        await asyncio.sleep(interval)


@asynccontextmanager
async def lifespan(_: FastAPI):
    reaper_task: asyncio.Task[None] | None = None
    if settings.auto_migrate:
        try:
            run_migrations()
            log_event("migrations_applied")
        except Exception as exc:
            # Allow app to boot so /readyz reports 503 cleanly instead of crash-looping.
            log_event("migrations_deferred", error=type(exc).__name__)
    if settings.token_prune_interval_seconds > 0:
        reaper_task = asyncio.create_task(_token_reaper_loop())
    try:
        yield
    finally:
        if reaper_task is not None:
            reaper_task.cancel()
            with suppress(asyncio.CancelledError):
                await reaper_task


app = FastAPI(title="Lakeshore Ingest Service", version="0.2.0", lifespan=lifespan)


@app.middleware("http")
async def structured_request_logger(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
    route = request.scope.get("route")
    # Log the route TEMPLATE (e.g. /members/{member_id}), never raw paths with IDs or names.
    route_template = getattr(route, "path", "unmatched")
    log_event(
        "http_request",
        request_id=request_id,
        method=request.method,
        route=route_template,
        status_code=response.status_code,
        duration_ms=duration_ms,
    )
    response.headers["X-Request-ID"] = request_id
    return response


def _serialize_member(row: dict[str, Any], *, include_lineage: bool = False) -> dict[str, Any]:
    reasons = suppression_reasons(row)
    doc: dict[str, Any] = {
        "id": str(row["id"]),
        "first_name": row["first_name"],
        "last_name": row["last_name"],
        "sex": row["sex"],
        "birth_year": row["birth_year"],
        "preferred_language": row["preferred_language"],
        "phone": row["phone_raw"],
        "phone_normalized": row["phone_norm"],
        "phone_invalid": row["phone_invalid"],
        "care_manager": row["care_manager"],
        "risk_score": row["risk_score"],
        "initial_gaps": row["initial_gaps"] or [],
        "open_gaps": row["open_gaps"] or [],
        "closed_gaps": row["closed_gaps"] or [],
        "last_contact_at": row["last_contact_at"].isoformat() if row["last_contact_at"] else None,
        "last_contact_outcome": row["last_contact_outcome"],
        "contact_prefs": {
            "phone": row["pref_phone"],
            "sms": row["pref_sms"],
            "do_not_contact": row["do_not_contact"],
        },
        "deceased_date": row["deceased_date"].isoformat() if row["deceased_date"] else None,
        "suppressed": bool(reasons),
        "suppression_reasons": reasons,
        "source_count": row["source_count"],
        "conflict_flags": row["conflict_flags"] or [],
    }
    if include_lineage:
        doc["lineage"] = row.get("_lineage", [])
        doc["claims"] = row.get("_claims", [])
    return doc


def _reference_date() -> date:
    return date.fromisoformat(settings.reference_date)


# ---------------------------------------------------------------------------
# Health & readiness (unauthenticated)
# ---------------------------------------------------------------------------


@app.get("/health")
@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok", "env": settings.app_env}


@app.get("/readyz")
def readyz() -> JSONResponse:
    if check_db_ready():
        return JSONResponse(status_code=200, content={"status": "ready", "db": "ok"})
    return JSONResponse(status_code=503, content={"status": "not_ready", "db": "unavailable"})


# ---------------------------------------------------------------------------
# Ingest
# ---------------------------------------------------------------------------


class IngestBatchItem(BaseModel):
    source_name: str
    payload: dict[str, Any]


class IngestRequest(BaseModel):
    source_name: str | None = None
    type: Literal["members", "claims"] | None = None
    payload: dict[str, Any] | None = None
    members_pages: list[IngestBatchItem] = Field(default_factory=list)
    claims: IngestBatchItem | None = None


@app.post("/ingest")
def ingest(
    body: IngestRequest | None = None,
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    try:
        # Mode 1: Single typed payload
        if body and body.type and body.payload is not None:
            src_name = body.source_name or f"{body.type}_upload"
            if body.type == "members":
                results.append(
                    ingest_members_payload(conn, tenant_id=tenant_id, source_name=src_name, payload=body.payload)
                )
            else:
                results.append(
                    ingest_claims_payload(conn, tenant_id=tenant_id, source_name=src_name, payload=body.payload)
                )
        # Mode 2: Multi-file bundle (members pages + optional claims)
        elif body and (body.members_pages or body.claims):
            for page in body.members_pages:
                results.append(
                    ingest_members_payload(
                        conn,
                        tenant_id=tenant_id,
                        source_name=page.source_name,
                        payload=page.payload,
                    )
                )
            if body.claims:
                results.append(
                    ingest_claims_payload(
                        conn,
                        tenant_id=tenant_id,
                        source_name=body.claims.source_name,
                        payload=body.claims.payload,
                    )
                )
        # Mode 3: Default local data/ directory (members_page_*.json + recent_claims.json)
        else:
            page_files = sorted(DATA_DIR.glob("members_page_*.json"))
            claims_file = DATA_DIR / "recent_claims.json"
            if not page_files and not claims_file.exists():
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="No payload provided and no export files found in data/",
                )
            for pf in page_files:
                payload = json.loads(pf.read_text(encoding="utf-8"))
                results.append(
                    ingest_members_payload(conn, tenant_id=tenant_id, source_name=pf.name, payload=payload)
                )
            if claims_file.exists():
                payload = json.loads(claims_file.read_text(encoding="utf-8"))
                results.append(
                    ingest_claims_payload(conn, tenant_id=tenant_id, source_name=claims_file.name, payload=payload)
                )
    except AdapterError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=exc.detail) from exc

    return {
        "tenant_id": tenant_id,
        "batches_processed": len(results),
        "replays_skipped": sum(1 for r in results if r.get("duplicate_replay")),
        "results": results,
    }


# ---------------------------------------------------------------------------
# Read endpoints (strictly tenant-isolated)
# ---------------------------------------------------------------------------


@app.get("/members/{member_id}")
def get_member(
    member_id: uuid.UUID,
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT * FROM golden_members WHERE tenant_id = %s AND id = %s",
            (tenant_id, member_id),
        )
        row = cur.fetchone()
        if row is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Member not found")

        cur.execute(
            """
            SELECT source_system, source_member_key, match_rule,
                   source_first_name, source_care_manager, raw_last_contact_at, raw_gaps
            FROM member_crosswalk
            WHERE tenant_id = %s AND golden_member_id = %s
            ORDER BY created_at ASC, source_member_key ASC
            """,
            (tenant_id, member_id),
        )
        lineage = [
            {
                "source_system": r["source_system"],
                "source_member_key": r["source_member_key"],
                "match_rule": r["match_rule"],
                "source_first_name": r["source_first_name"],
                "source_care_manager": r["source_care_manager"],
                "raw_last_contact_at": r["raw_last_contact_at"].isoformat() if r["raw_last_contact_at"] else None,
                "raw_gaps": r["raw_gaps"] or [],
            }
            for r in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT code, service_date, received_date, note, closes_gap_applied
            FROM claims
            WHERE tenant_id = %s AND golden_member_id = %s
            ORDER BY service_date DESC, code ASC
            """,
            (tenant_id, member_id),
        )
        claims = [
            {
                "code": r["code"],
                "service_date": r["service_date"].isoformat(),
                "received_date": r["received_date"].isoformat() if r["received_date"] else None,
                "note": r["note"],
                "closes_gap_applied": r["closes_gap_applied"],
            }
            for r in cur.fetchall()
        ]

    row["_lineage"] = lineage
    row["_claims"] = claims
    return _serialize_member(row, include_lineage=True)


@app.get("/members")
def list_members(
    care_manager: str | None = Query(default=None),
    q: str | None = Query(default=None, description="Case-insensitive search on first or last name"),
    include_suppressed: bool = Query(default=False, description="Include do-not-contact and deceased members (clearly flagged)"),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> dict[str, Any]:
    clauses = ["tenant_id = %s"]
    params: list[Any] = [tenant_id]

    if not include_suppressed:
        clauses.append("do_not_contact = FALSE AND deceased_date IS NULL")
    if care_manager:
        clauses.append("care_manager = %s")
        params.append(care_manager)
    if q:
        like = f"%{q.strip()}%"
        clauses.append("(first_name ILIKE %s OR last_name ILIKE %s)")
        params.extend([like, like])

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS cnt FROM golden_members WHERE {where_sql}", params)
        total = int(cur.fetchone()["cnt"])
        cur.execute(
            f"""
            SELECT * FROM golden_members
            WHERE {where_sql}
            ORDER BY last_name ASC NULLS LAST, first_name ASC NULLS LAST, id ASC
            LIMIT %s OFFSET %s
            """,
            [*params, limit, offset],
        )
        rows = cur.fetchall()

    return {
        "tenant_id": tenant_id,
        "total": total,
        "limit": limit,
        "offset": offset,
        "include_suppressed": include_suppressed,
        "items": [_serialize_member(r) for r in rows],
    }


@app.get("/care-managers/{care_manager}/prioritized")
def care_manager_prioritized(
    care_manager: str,
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT * FROM golden_members
            WHERE tenant_id = %s AND care_manager = %s
            """,
            (tenant_id, care_manager),
        )
        all_rows = cur.fetchall()

    suppressed_count = sum(1 for r in all_rows if suppression_reasons(r))
    gap_free_count = sum(1 for r in all_rows if not suppression_reasons(r) and not (r["open_gaps"] or []))
    ranked = prioritize_members(all_rows, _reference_date())

    items = []
    for item in ranked:
        doc = _serialize_member(item)
        doc["priority_score"] = item["priority_score"]
        doc["priority_reasons"] = item["priority_reasons"]
        items.append(doc)

    return {
        "tenant_id": tenant_id,
        "care_manager": care_manager,
        "reference_date": settings.reference_date,
        "eligible_count": len(items),
        "suppressed_excluded_count": suppressed_count,
        "gap_free_excluded_count": gap_free_count,
        "items": items,
    }


# ---------------------------------------------------------------------------
# Lumenfield SMS outreach export & next-night suppressions (feature-flagged)
# ---------------------------------------------------------------------------


def _require_sms_export_enabled() -> None:
    if not settings.sms_export_enabled:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SMS export is temporarily disabled",
        )


@app.get("/exports/lumenfield/sms")
def export_lumenfield_sms(
    format: Literal["json", "csv"] = Query(default="json"),
    languages: str = Query(default="en,es", description="Comma-separated allowed preferred_language codes"),
    exclude_wrong_number: bool = Query(default=True),
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
):
    _require_sms_export_enabled()
    lang_list = [part.strip().lower() for part in languages.split(",") if part.strip()]
    result = build_sms_export(
        conn,
        tenant_id=tenant_id,
        export_format=format,
        languages=lang_list,
        exclude_wrong_number=exclude_wrong_number,
    )
    headers = {
        "ETag": f'"{result["etag"]}"',
        "Cache-Control": "no-store",
        "X-Export-Id": result["export_id"],
        "X-Export-As-Of": result["as_of"],
    }
    if format == "csv":
        csv_body = render_sms_csv(result["items"])
        headers["Content-Disposition"] = 'attachment; filename="lumenfield_sms_export.csv"'
        return PlainTextResponse(content=csv_body, media_type="text/csv; charset=utf-8", headers=headers)
    return JSONResponse(content=result, headers=headers)


@app.get("/exports/lumenfield/sms/suppressions")
def export_lumenfield_sms_suppressions(
    format: Literal["json", "csv"] = Query(default="json"),
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
):
    _require_sms_export_enabled()
    result = build_sms_suppressions(conn, tenant_id=tenant_id, export_format=format)
    headers = {
        "ETag": f'"{result["etag"]}"',
        "Cache-Control": "no-store",
        "X-Export-As-Of": result["as_of"],
    }
    if format == "csv":
        csv_body = render_suppressions_csv(result["items"])
        headers["Content-Disposition"] = 'attachment; filename="lumenfield_sms_suppressions.csv"'
        return PlainTextResponse(content=csv_body, media_type="text/csv; charset=utf-8", headers=headers)
    return JSONResponse(content=result, headers=headers)


# ---------------------------------------------------------------------------
# Minimal admin/status view & metrics (zero PHI)
# ---------------------------------------------------------------------------


_ADMIN_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Lakeshore Ingest — Admin Status</title>
  <style>
    :root { color-scheme: light dark; font-family: system-ui, -apple-system, sans-serif; }
    body { max-width: 920px; margin: 2rem auto; padding: 0 1rem; line-height: 1.45; }
    header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; gap: 0.5rem; border-bottom: 1px solid #8884; padding-bottom: 0.75rem; margin-bottom: 1.25rem; }
    h1 { font-size: 1.25rem; margin: 0; }
    .muted { opacity: 0.72; font-size: 0.85rem; }
    form { display: flex; flex-wrap: wrap; gap: 0.5rem; margin-bottom: 1.25rem; }
    input { flex: 1; min-width: 220px; padding: 0.5rem 0.65rem; border: 1px solid #8886; border-radius: 6px; font-family: ui-monospace, monospace; }
    button { padding: 0.5rem 1rem; border: 0; border-radius: 6px; background: #2563eb; color: #fff; font-weight: 600; cursor: pointer; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 0.75rem; margin: 1rem 0 1.5rem; }
    .card { border: 1px solid #8884; border-radius: 8px; padding: 0.75rem 0.9rem; }
    .label { font-size: 0.75rem; opacity: 0.72; }
    .value { font-size: 1.4rem; font-weight: 700; margin-top: 0.2rem; font-variant-numeric: tabular-nums; }
    table { width: 100%; border-collapse: collapse; font-size: 0.82rem; }
    th, td { text-align: left; padding: 0.45rem 0.5rem; border-bottom: 1px solid #8883; }
    .err { color: #dc2626; font-size: 0.88rem; margin-bottom: 0.75rem; }
    .hidden { display: none; }
    .scroll { overflow-x: auto; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Lakeshore Ingest — Admin Status</h1>
      <div class="muted">Aggregate ingest metrics only • Zero member PHI • No worklist UI</div>
    </div>
    <a class="muted" href="/docs">OpenAPI /docs</a>
  </header>

  <form id="auth-form">
    <select id="tenant-select" style="padding:0.5rem 0.65rem;border:1px solid #8886;border-radius:6px;background:Canvas;color:CanvasText;">
      <option value="lakeshore">Tenant: lakeshore</option>
      <option value="tenant_b">Tenant: tenant_b (isolated)</option>
    </select>
    <button type="button" id="btn-public" style="background:#4b5563;">View Summary</button>
    <input id="api-key" type="password" placeholder="Or paste X-API-Key for authenticated /admin/status" autocomplete="off" />
    <button type="submit">Load Auth View</button>
  </form>
  <div id="error" class="err hidden"></div>

  <div id="content" class="hidden">
    <div class="muted" id="meta"></div>
    <div class="muted" style="font-size:0.78rem;margin-top:0.2rem;">All member/PHI routes (<code>/members</code>, <code>/care-managers/{cm}/prioritized</code>, <code>/ingest</code>) remain strictly authenticated (401).</div>
    <div class="grid" id="cards"></div>
    <h2 style="font-size:0.95rem;margin:1rem 0 0.4rem;">Quarantine Reasons</h2>
    <div id="quarantine" class="muted"></div>
    <h2 style="font-size:0.95rem;margin:1.25rem 0 0.4rem;">Recent Ingest Batches</h2>
    <div class="scroll">
      <table>
        <thead>
          <tr><th>Source</th><th>Status</th><th>Recv</th><th>Ins</th><th>Mrg</th><th>Upd</th><th>Quar</th><th>Claims+</th><th>Completed (UTC)</th></tr>
        </thead>
        <tbody id="batches"></tbody>
      </table>
    </div>
  </div>

  <script>
    function esc(v) {
      return String(v ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
    }
    function renderStatus(d, modeLabel) {
      const c = d.counts;
      document.getElementById("meta").textContent = modeLabel + " • Tenant: " + d.tenant_id + " • Last ingest: " + (d.last_ingest_at || "none");
      const tiles = [
        ["Golden Members", c.golden_members],
        ["Crosswalk Rows", c.source_records_in_crosswalk],
        ["Duplicates Collapsed", c.duplicates_collapsed],
        ["Do Not Contact", c.do_not_contact_count],
        ["Invalid Phones", c.invalid_phone_count],
        ["Claims (Applied)", c.total_claims + " (" + c.gap_closing_claims_applied + ")"],
        ["Quarantined", c.quarantined_total],
      ];
      document.getElementById("cards").innerHTML = tiles.map(([k, v]) =>
        `<div class="card"><div class="label">${esc(k)}</div><div class="value">${esc(v)}</div></div>`
      ).join("");
      const qr = Object.entries(d.quarantine_reasons || {});
      document.getElementById("quarantine").textContent = qr.length ? qr.map(([k, v]) => `${k}: ${v}`).join(" • ") : "None (0 rejected rows)";
      document.getElementById("batches").innerHTML = (d.recent_batches || []).map(b =>
        `<tr><td>${esc(b.source_name)}</td><td>${esc(b.status)}</td><td>${esc(b.received_count)}</td><td>${esc(b.inserted_count)}</td><td>${esc(b.merged_count)}</td><td>${esc(b.updated_count)}</td><td>${esc(b.quarantined_count)}</td><td>${esc(b.claims_applied)}</td><td>${esc((b.completed_at || "").slice(0, 19).replace("T", " "))}</td></tr>`
      ).join("") || `<tr><td colspan="9" class="muted">No batches ingested yet.</td></tr>`;
      document.getElementById("content").classList.remove("hidden");
    }
    async function loadPublicSummary() {
      const err = document.getElementById("error");
      const content = document.getElementById("content");
      const tenant = document.getElementById("tenant-select").value;
      err.classList.add("hidden");
      try {
        const res = await fetch("/admin/summary?tenant=" + encodeURIComponent(tenant));
        if (!res.ok) throw new Error("Summary unavailable (" + res.status + ")");
        renderStatus(await res.json(), "Public Aggregate Summary (zero PHI)");
      } catch (ex) {
        content.classList.add("hidden");
        err.textContent = ex.message;
        err.classList.remove("hidden");
      }
    }
    document.getElementById("tenant-select").addEventListener("change", loadPublicSummary);
    document.getElementById("btn-public").addEventListener("click", loadPublicSummary);
    document.getElementById("auth-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const key = document.getElementById("api-key").value.trim();
      const err = document.getElementById("error");
      const content = document.getElementById("content");
      err.classList.add("hidden");
      try {
        const res = await fetch("/admin/status", { headers: { "X-API-Key": key } });
        if (!res.ok) throw new Error(res.status === 401 ? "Invalid API key (401)" : "Request failed (" + res.status + ")");
        renderStatus(await res.json(), "Authenticated Tenant View");
      } catch (ex) {
        content.classList.add("hidden");
        err.textContent = ex.message;
        err.classList.remove("hidden");
      }
    });
    loadPublicSummary();
  </script>
</body>
</html>
"""


@app.get("/admin", response_class=HTMLResponse)
def admin_ui() -> str:
    """Minimal zero-PHI admin status page (auto-loads public aggregate summary; optional API key switches tenant)."""
    return _ADMIN_HTML


_PUBLIC_SUMMARY_TENANTS = frozenset({"lakeshore", "tenant_b"})


@app.get("/admin/summary")
def admin_summary(
    tenant: str = Query(default="lakeshore", description="Allowlisted demo tenant for zero-PHI aggregate counts"),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> dict[str, Any]:
    """Read-only, zero-PHI aggregate ingest metrics for allowlisted demo tenants.

    Contains only integer counts, batch filenames, and timestamps—never member data or secrets.
    All member/PHI routes and /admin/status remain strictly authenticated.
    """
    if tenant not in _PUBLIC_SUMMARY_TENANTS:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found")
    return admin_status(tenant_id=tenant, conn=conn)


@app.get("/admin/status")
def admin_status(
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) AS golden_members,
                COUNT(*) FILTER (WHERE source_count > 1) AS merged_golden_records,
                COUNT(*) FILTER (WHERE do_not_contact) AS do_not_contact_count,
                COUNT(*) FILTER (WHERE deceased_date IS NOT NULL) AS deceased_count,
                COUNT(*) FILTER (WHERE phone_invalid) AS invalid_phone_count,
                COUNT(*) FILTER (WHERE cardinality(closed_gaps) > 0) AS members_with_closed_gaps,
                COUNT(*) FILTER (WHERE do_not_contact = FALSE AND deceased_date IS NULL AND cardinality(open_gaps) > 0) AS contactable_with_open_gaps
            FROM golden_members
            WHERE tenant_id = %s
            """,
            (tenant_id,),
        )
        member_stats = cur.fetchone()

        cur.execute(
            "SELECT COUNT(*) AS cnt FROM member_crosswalk WHERE tenant_id = %s",
            (tenant_id,),
        )
        source_records_count = int(cur.fetchone()["cnt"])

        cur.execute(
            """
            SELECT
                COUNT(*) AS total_claims,
                COUNT(*) FILTER (WHERE closes_gap_applied) AS gap_closing_claims_applied,
                COUNT(*) FILTER (WHERE golden_member_id IS NULL) AS unmatched_claims
            FROM claims
            WHERE tenant_id = %s
            """,
            (tenant_id,),
        )
        claim_stats = cur.fetchone()

        cur.execute(
            """
            SELECT reason, COUNT(*) AS cnt
            FROM quarantine
            WHERE tenant_id = %s
            GROUP BY reason
            ORDER BY cnt DESC, reason ASC
            """,
            (tenant_id,),
        )
        quarantine_reasons = {r["reason"]: int(r["cnt"]) for r in cur.fetchall()}

        cur.execute(
            """
            SELECT batch_id, source_system, source_name, snapshot_date, status,
                   received_count, inserted_count, merged_count, updated_count,
                   quarantined_count, claims_received, claims_applied, claims_skipped,
                   started_at, completed_at
            FROM ingest_batches
            WHERE tenant_id = %s
            ORDER BY started_at DESC
            LIMIT 10
            """,
            (tenant_id,),
        )
        recent_batches = [
            {
                **r,
                "batch_id": str(r["batch_id"]),
                "snapshot_date": r["snapshot_date"].isoformat() if r["snapshot_date"] else None,
                "started_at": r["started_at"].isoformat() if r["started_at"] else None,
                "completed_at": r["completed_at"].isoformat() if r["completed_at"] else None,
            }
            for r in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT export_id, target_vendor, export_format, languages,
                   exported_count, excluded_dnc, excluded_deceased,
                   excluded_sms_opt_out, excluded_invalid_phone,
                   excluded_wrong_number, excluded_no_open_gaps,
                   excluded_language, shared_phone_flagged, as_of, created_at
            FROM export_audit_log
            WHERE tenant_id = %s
            ORDER BY created_at DESC
            LIMIT 10
            """,
            (tenant_id,),
        )
        recent_exports = [
            {
                **r,
                "export_id": str(r["export_id"]),
                "as_of": r["as_of"].isoformat() if r["as_of"] else None,
                "created_at": r["created_at"].isoformat() if r["created_at"] else None,
            }
            for r in cur.fetchall()
        ]

    return {
        "tenant_id": tenant_id,
        "sms_export_enabled": settings.sms_export_enabled,
        "last_ingest_at": recent_batches[0]["completed_at"] if recent_batches else None,
        "counts": {
            **{k: int(v) for k, v in member_stats.items()},
            "source_records_in_crosswalk": source_records_count,
            "duplicates_collapsed": max(0, source_records_count - int(member_stats["golden_members"])),
            **{k: int(v) for k, v in claim_stats.items()},
            "quarantined_total": sum(quarantine_reasons.values()),
            "sms_exports_total": len(recent_exports),
        },
        "quarantine_reasons": quarantine_reasons,
        "recent_batches": recent_batches,
        "recent_exports": recent_exports,
    }


@app.get("/metrics", response_class=PlainTextResponse)
def metrics(
    tenant_id: str = Depends(resolve_tenant),
    conn: psycopg.Connection[dict[str, Any]] = Depends(db_dependency),
) -> str:
    status_data = admin_status(tenant_id=tenant_id, conn=conn)
    c = status_data["counts"]
    lines = [
        f'lakeshore_golden_members{{tenant="{tenant_id}"}} {c["golden_members"]}',
        f'lakeshore_source_records{{tenant="{tenant_id}"}} {c["source_records_in_crosswalk"]}',
        f'lakeshore_duplicates_collapsed{{tenant="{tenant_id}"}} {c["duplicates_collapsed"]}',
        f'lakeshore_do_not_contact{{tenant="{tenant_id}"}} {c["do_not_contact_count"]}',
        f'lakeshore_claims_total{{tenant="{tenant_id}"}} {c["total_claims"]}',
        f'lakeshore_claims_gap_closing_applied{{tenant="{tenant_id}"}} {c["gap_closing_claims_applied"]}',
        f'lakeshore_quarantined_total{{tenant="{tenant_id}"}} {c["quarantined_total"]}',
    ]
    return "\n".join(lines) + "\n"
