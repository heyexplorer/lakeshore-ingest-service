from __future__ import annotations

import csv
import hashlib
import io
import json
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg

from app.logging_utils import log_event

# Lumenfield retains exported files for 7 days.
RETENTION_DAYS = 7

# Generic template codes — zero clinical measure names (no BCS-E, CBP, EED).
TEMPLATE_CODES = {
    "en": "GAP_REMINDER_EN",
    "es": "GAP_REMINDER_ES",
}


def _to_e164_us(phone_norm: str) -> str:
    return f"+1{phone_norm}"


def _suppression_reason_for_sms(row: dict[str, Any]) -> str | None:
    if row["do_not_contact"]:
        return "do_not_contact"
    if row["deceased_date"] is not None:
        return "deceased"
    if not row["pref_sms"]:
        return "sms_opt_out"
    if row["phone_invalid"] or not row["phone_norm"]:
        return "invalid_phone"
    if row["last_contact_outcome"] == "wrong_number":
        return "wrong_number"
    if not (row["open_gaps"] or []):
        return "no_open_gaps"
    return None


def build_sms_export(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    tenant_id: str,
    export_format: str = "json",
    languages: list[str] | None = None,
    exclude_wrong_number: bool = True,
) -> dict[str, Any]:
    """Query live golden_members and generate a minimum-necessary SMS outreach feed.

    Vendor fields ONLY (no member_key, no stable golden UUID, no measure names, no risk scores, no notes):
    - export_token: opaque per-export UUID4 mapped back internally via sms_export_tokens (7-day TTL)
    - first_name
    - phone_e164
    - preferred_language ('en' or 'es')
    - template_code (generic 'GAP_REMINDER_EN' / 'GAP_REMINDER_ES')
    """
    allowed_langs = sorted({lang.strip().lower() for lang in (languages or ["en", "es"]) if lang.strip()})
    allowed_set = set(allowed_langs)
    as_of = datetime.now(timezone.utc)
    expires_at = as_of + timedelta(days=RETENTION_DAYS)
    export_id = uuid.uuid4()

    with conn.cursor() as cur:
        # Live query ensures merges, opt-outs, deaths, and 2026 gap closures reflect immediately.
        cur.execute(
            """
            SELECT id, first_name, phone_norm, phone_invalid, preferred_language,
                   open_gaps, last_contact_outcome, pref_sms,
                   do_not_contact, deceased_date
            FROM golden_members
            WHERE tenant_id = %s
            ORDER BY id ASC
            """,
            (tenant_id,),
        )
        rows = cur.fetchall()

    excluded = {
        "dnc": 0,
        "deceased": 0,
        "sms_opt_out": 0,
        "invalid_phone": 0,
        "wrong_number": 0,
        "no_open_gaps": 0,
        "language": 0,
    }

    candidates: list[dict[str, Any]] = []
    for row in rows:
        if row["do_not_contact"]:
            excluded["dnc"] += 1
            continue
        if row["deceased_date"] is not None:
            excluded["deceased"] += 1
            continue
        if not row["pref_sms"]:
            excluded["sms_opt_out"] += 1
            continue
        if row["phone_invalid"] or not row["phone_norm"]:
            excluded["invalid_phone"] += 1
            continue
        if exclude_wrong_number and row["last_contact_outcome"] == "wrong_number":
            excluded["wrong_number"] += 1
            continue
        if not (row["open_gaps"] or []):
            excluded["no_open_gaps"] += 1
            continue
        lang = (row["preferred_language"] or "").strip().lower()
        if allowed_set and lang not in allowed_set:
            excluded["language"] += 1
            continue
        candidates.append(
            {
                "golden_member_id": row["id"],
                "first_name": row["first_name"] or "",
                "phone_e164": _to_e164_us(row["phone_norm"]),
                "preferred_language": lang,
                "template_code": TEMPLATE_CODES.get(lang, f"GAP_REMINDER_{lang.upper()}"),
            }
        )

    phone_counts = Counter(c["phone_e164"] for c in candidates)
    shared_phone_flagged = sum(1 for c in candidates if phone_counts[c["phone_e164"]] > 1)

    items: list[dict[str, Any]] = []
    token_rows: list[tuple[Any, ...]] = []
    etag_payload: list[dict[str, Any]] = []

    for c in candidates:
        export_token = uuid.uuid4()
        items.append(
            {
                "export_token": str(export_token),
                "first_name": c["first_name"],
                "phone_e164": c["phone_e164"],
                "preferred_language": c["preferred_language"],
                "template_code": c["template_code"],
            }
        )
        # ETag reflects underlying eligible member content, not random per-export tokens.
        etag_payload.append(
            {
                "g": str(c["golden_member_id"]),
                "p": c["phone_e164"],
                "l": c["preferred_language"],
                "f": c["first_name"],
            }
        )
        token_rows.append(
            (tenant_id, export_token, export_id, c["golden_member_id"], as_of, expires_at)
        )

    canonical_bytes = json.dumps(etag_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    etag = hashlib.sha256(canonical_bytes).hexdigest()

    with conn.cursor() as cur:
        # BAA 7-day cap: purge expired tokens automatically on every export run.
        cur.execute(
            """
            DELETE FROM sms_export_tokens
            WHERE tenant_id = %s AND expires_at < %s
            """,
            (tenant_id, as_of),
        )
        expired_tokens_pruned = cur.rowcount

        cur.execute(
            """
            INSERT INTO export_audit_log (
                tenant_id, export_id, target_vendor, export_format,
                languages, exclude_wrong_number,
                exported_count, excluded_dnc, excluded_deceased, excluded_sms_opt_out,
                excluded_invalid_phone, excluded_wrong_number, excluded_no_open_gaps,
                excluded_language, shared_phone_flagged, etag, as_of
            )
            VALUES (
                %s, %s, 'lumenfield_sms', %s,
                %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s, %s
            )
            """,
            (
                tenant_id,
                export_id,
                export_format,
                allowed_langs,
                exclude_wrong_number,
                len(items),
                excluded["dnc"],
                excluded["deceased"],
                excluded["sms_opt_out"],
                excluded["invalid_phone"],
                excluded["wrong_number"],
                excluded["no_open_gaps"],
                excluded["language"],
                shared_phone_flagged,
                etag,
                as_of,
            ),
        )
        if token_rows:
            cur.executemany(
                """
                INSERT INTO sms_export_tokens (
                    tenant_id, export_token, export_id, golden_member_id, exported_at, expires_at
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                token_rows,
            )
    conn.commit()

    summary = {
        "export_id": str(export_id),
        "tenant_id": tenant_id,
        "format": export_format,
        "languages": allowed_langs,
        "as_of": as_of.isoformat(),
        "expires_at": expires_at.isoformat(),
        "etag": etag,
        "exported_count": len(items),
        "excluded": excluded,
        "shared_phone_flagged": shared_phone_flagged,
    }
    log_event(
        "sms_export_completed",
        tenant_id=tenant_id,
        export_id=str(export_id),
        export_format=export_format,
        exported_count=len(items),
        excluded_dnc=excluded["dnc"],
        excluded_deceased=excluded["deceased"],
        excluded_sms_opt_out=excluded["sms_opt_out"],
        excluded_invalid_phone=excluded["invalid_phone"],
        excluded_wrong_number=excluded["wrong_number"],
        excluded_no_open_gaps=excluded["no_open_gaps"],
        excluded_language=excluded["language"],
        shared_phone_flagged=shared_phone_flagged,
        expired_tokens_pruned=expired_tokens_pruned,
    )
    return {
        **summary,
        "expired_tokens_pruned": expired_tokens_pruned,
        "items": items,
    }


def build_sms_suppressions(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    tenant_id: str,
    export_format: str = "json",
) -> dict[str, Any]:
    """Return opaque export_tokens issued in the last 7 days that must now be suppressed.

    Contains NO names, phones, member_keys, or measure names — only token + reason + timestamp.
    """
    as_of = datetime.now(timezone.utc)
    with conn.cursor() as cur:
        # BAA 7-day cap: purge expired tokens automatically on every suppression pull.
        cur.execute(
            """
            DELETE FROM sms_export_tokens
            WHERE tenant_id = %s AND expires_at < %s
            """,
            (tenant_id, as_of),
        )
        expired_tokens_pruned = cur.rowcount

        cur.execute(
            """
            SELECT t.export_token, t.exported_at, t.expires_at,
                   g.do_not_contact, g.deceased_date, g.pref_sms,
                   g.phone_invalid, g.phone_norm, g.last_contact_outcome,
                   g.open_gaps, g.updated_at
            FROM sms_export_tokens t
            JOIN golden_members g
              ON g.tenant_id = t.tenant_id AND g.id = t.golden_member_id
            WHERE t.tenant_id = %s
              AND t.expires_at >= %s
            ORDER BY t.exported_at DESC, t.export_token ASC
            """,
            (tenant_id, as_of),
        )
        rows = cur.fetchall()
    conn.commit()

    items: list[dict[str, Any]] = []
    for row in rows:
        reason = _suppression_reason_for_sms(row)
        if reason is not None:
            items.append(
                {
                    "export_token": str(row["export_token"]),
                    "reason": reason,
                    "suppressed_at": row["updated_at"].isoformat() if row["updated_at"] else as_of.isoformat(),
                }
            )

    canonical_bytes = json.dumps(items, sort_keys=True, separators=(",", ":")).encode("utf-8")
    etag = hashlib.sha256(canonical_bytes).hexdigest()

    log_event(
        "sms_suppression_export_completed",
        tenant_id=tenant_id,
        export_format=export_format,
        suppressed_count=len(items),
        expired_tokens_pruned=expired_tokens_pruned,
    )
    return {
        "tenant_id": tenant_id,
        "format": export_format,
        "as_of": as_of.isoformat(),
        "etag": etag,
        "suppressed_count": len(items),
        "expired_tokens_pruned": expired_tokens_pruned,
        "items": items,
    }


def render_sms_csv(items: list[dict[str, Any]]) -> str:
    fieldnames = ["export_token", "first_name", "phone_e164", "preferred_language", "template_code"]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    for item in items:
        writer.writerow({k: item.get(k, "") for k in fieldnames})
    return buf.getvalue()


def prune_expired_sms_tokens(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    tenant_id: str | None = None,
) -> int:
    """Delete expired SMS export tokens (>7-day BAA cap), independent of vendor pulls."""
    now = datetime.now(timezone.utc)
    with conn.cursor() as cur:
        if tenant_id is None:
            cur.execute("DELETE FROM sms_export_tokens WHERE expires_at < %s", (now,))
        else:
            cur.execute(
                "DELETE FROM sms_export_tokens WHERE tenant_id = %s AND expires_at < %s",
                (tenant_id, now),
            )
        deleted = cur.rowcount
    conn.commit()
    log_event(
        "sms_tokens_pruned",
        tenant_id=tenant_id or "all",
        expired_tokens_pruned=deleted,
    )
    return deleted


def render_suppressions_csv(items: list[dict[str, Any]]) -> str:
    fieldnames = ["export_token", "reason", "suppressed_at"]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    for item in items:
        writer.writerow({k: item.get(k, "") for k in fieldnames})
    return buf.getvalue()


if __name__ == "__main__":
    from app.db import get_connection

    with get_connection() as _conn:
        count = prune_expired_sms_tokens(_conn)
        print(f"pruned={count}")
