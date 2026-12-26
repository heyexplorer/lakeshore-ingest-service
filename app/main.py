from __future__ import annotations

import json
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Any, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from app.adapter import AdapterError
from app.auth import resolve_tenant
from app.config import settings
from app.db import check_db_ready, db_dependency, run_migrations
from app.logging_utils import log_event
from app.merge import ingest_claims_payload, ingest_members_payload
from app.priority import prioritize_members, suppression_reasons

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


@asynccontextmanager
async def lifespan(_: FastAPI):
    if settings.auto_migrate:
        try:
            run_migrations()
            log_event("migrations_applied")
        except Exception as exc:
            # Allow app to boot so /readyz reports 503 cleanly instead of crash-looping.
            log_event("migrations_deferred", error=type(exc).__name__)
    yield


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
# Minimal admin/status view & metrics (zero PHI)
# ---------------------------------------------------------------------------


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

    return {
        "tenant_id": tenant_id,
        "last_ingest_at": recent_batches[0]["completed_at"] if recent_batches else None,
        "counts": {
            **{k: int(v) for k, v in member_stats.items()},
            "source_records_in_crosswalk": source_records_count,
            "duplicates_collapsed": max(0, source_records_count - int(member_stats["golden_members"])),
            **{k: int(v) for k, v in claim_stats.items()},
            "quarantined_total": sum(quarantine_reasons.values()),
        },
        "quarantine_reasons": quarantine_reasons,
        "recent_batches": recent_batches,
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
