from __future__ import annotations

import json
import uuid
from datetime import date, datetime, timezone
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from app.adapter import (
    CLOSABLE_MEASURES_2026,
    MEASURE_YEAR,
    SOURCE_SYSTEM_LUMENFIELD,
    AdapterError,
    CanonicalClaim,
    CanonicalMember,
    normalize_lumenfield_claim,
    normalize_lumenfield_member,
    stable_sha256,
)
from app.logging_utils import log_event


def _pick_newer_or_non_null(
    existing_val: Any,
    incoming_val: Any,
    existing_ts: datetime | None,
    incoming_ts: datetime | None,
) -> Any:
    """Event-time precedence with null preservation: nulls never overwrite non-nulls."""
    if incoming_val is None:
        return existing_val
    if existing_val is None:
        return incoming_val
    if incoming_ts is not None and existing_ts is not None:
        if incoming_ts > existing_ts:
            return incoming_val
        if incoming_ts < existing_ts:
            return existing_val
    elif incoming_ts is not None and existing_ts is None:
        return incoming_val
    elif existing_ts is not None and incoming_ts is None:
        return existing_val
    return existing_val


def _pick_canonical_first_name(existing: str | None, incoming: str | None) -> str | None:
    if incoming is None:
        return existing
    if existing is None:
        return incoming
    # Prefer fuller legal name over nickname (e.g. Francisco > Paco, Dolores > Lola, Guadalupe > Lupe).
    if len(incoming) > len(existing):
        return incoming
    if len(existing) > len(incoming):
        return existing
    return min(existing, incoming)


def _merge_conflict_flags(existing: list[dict[str, Any]], new_flags: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen = {stable_sha256(f) for f in existing}
    merged = list(existing)
    for flag in new_flags:
        digest = stable_sha256(flag)
        if digest not in seen:
            merged.append(flag)
            seen.add(digest)
    return merged


def _build_record_flags(member: CanonicalMember) -> list[dict[str, Any]]:
    flags: list[dict[str, Any]] = []
    if member.phone_invalid:
        flags.append({"type": "phone_invalid"})
    if member.contact_prefs.do_not_contact and (member.contact_prefs.phone or member.contact_prefs.sms):
        flags.append(
            {
                "type": "dnc_overrides_channel_pref",
                "raw_phone_pref": member.contact_prefs.phone,
                "raw_sms_pref": member.contact_prefs.sms,
            }
        )
    if member.last_contact_outcome == "wrong_number":
        flags.append({"type": "wrong_number_last_outcome"})
    return flags


def _recompute_member_gaps_and_lineage(
    cur: psycopg.Cursor[dict[str, Any]],
    tenant_id: str,
    golden_id: uuid.UUID,
) -> None:
    """Recompute source_count, initial_gaps, closed_gaps, and open_gaps from truth tables.

    Fully replay-safe and order-independent (works whether claims arrive before or after members).
    """
    cur.execute(
        """
        SELECT COUNT(DISTINCT (mc.source_system, mc.source_member_key)) AS cnt,
               COALESCE(ARRAY_AGG(DISTINCT g) FILTER (WHERE g IS NOT NULL), '{}') AS all_gaps
        FROM member_crosswalk mc
        LEFT JOIN LATERAL UNNEST(mc.raw_gaps) AS g ON TRUE
        WHERE mc.tenant_id = %s AND mc.golden_member_id = %s
        """,
        (tenant_id, golden_id),
    )
    row = cur.fetchone()
    source_count = int(row["cnt"]) if row else 1
    initial_gaps = sorted(set(row["all_gaps"] or []))

    # Only 2026 closes_gap claims close BCS-E, CBP, or EED.
    cur.execute(
        """
        SELECT DISTINCT code
        FROM claims
        WHERE tenant_id = %s
          AND golden_member_id = %s
          AND note = 'closes_gap'
          AND EXTRACT(YEAR FROM service_date) = %s
          AND code = ANY(%s)
        """,
        (tenant_id, golden_id, MEASURE_YEAR, list(CLOSABLE_MEASURES_2026)),
    )
    eligible_closed = {r["code"] for r in cur.fetchall()}
    closed_gaps = sorted(g for g in initial_gaps if g in eligible_closed)
    open_gaps = sorted(g for g in initial_gaps if g not in eligible_closed)

    cur.execute(
        """
        UPDATE golden_members
        SET source_count = %s,
            initial_gaps = %s,
            closed_gaps = %s,
            open_gaps = %s,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (source_count, initial_gaps, closed_gaps, open_gaps, tenant_id, golden_id),
    )

    cur.execute(
        """
        UPDATE claims
        SET closes_gap_applied = (
            note = 'closes_gap'
            AND EXTRACT(YEAR FROM service_date) = %s
            AND code = ANY(%s)
            AND code = ANY(%s)
        )
        WHERE tenant_id = %s AND golden_member_id = %s
        """,
        (MEASURE_YEAR, list(CLOSABLE_MEASURES_2026), initial_gaps, tenant_id, golden_id),
    )


def _insert_quarantine(
    cur: psycopg.Cursor[dict[str, Any]],
    *,
    tenant_id: str,
    batch_id: uuid.UUID,
    source_system: str,
    source_name: str,
    record_index: int,
    reason: str,
    detail: str,
    raw_payload: Any,
) -> None:
    cur.execute(
        """
        INSERT INTO quarantine (
            tenant_id, id, batch_id, source_system, source_name,
            record_index, reason, detail, payload_sha256, raw_payload
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            tenant_id,
            uuid.uuid4(),
            batch_id,
            source_system,
            source_name,
            record_index,
            reason,
            detail[:500],
            stable_sha256(raw_payload),
            Jsonb(raw_payload if isinstance(raw_payload, (dict, list)) else {"value": raw_payload}),
        ),
    )


def _parse_snapshot_date(raw_snapshot: Any) -> date | None:
    if isinstance(raw_snapshot, str) and raw_snapshot.strip():
        try:
            return date.fromisoformat(raw_snapshot.strip()[:10])
        except ValueError:
            return None
    return None


def _check_replay(
    cur: psycopg.Cursor[dict[str, Any]],
    tenant_id: str,
    source_system: str,
    source_name: str,
    payload_sha256: str,
) -> dict[str, Any] | None:
    cur.execute(
        """
        SELECT batch_id, source_system, source_name, snapshot_date, status,
               received_count, inserted_count, merged_count, updated_count,
               quarantined_count, claims_received, claims_applied, claims_skipped,
               started_at, completed_at
        FROM ingest_batches
        WHERE tenant_id = %s
          AND source_system = %s
          AND source_name = %s
          AND payload_sha256 = %s
        """,
        (tenant_id, source_system, source_name, payload_sha256),
    )
    row = cur.fetchone()
    if row is None:
        return None
    return {
        **row,
        "batch_id": str(row["batch_id"]),
        "duplicate_replay": True,
    }


def _merge_single_member(
    conn: psycopg.Connection[dict[str, Any]],
    cur: psycopg.Cursor[dict[str, Any]],
    *,
    tenant_id: str,
    batch_id: uuid.UUID,
    member: CanonicalMember,
) -> str:
    """Upsert one canonical member into golden_members + member_crosswalk.

    Returns one of: 'inserted', 'merged', 'updated'.
    """
    # Step 1: Resolve via crosswalk first (same tenant + source_system + source_member_key).
    cur.execute(
        """
        SELECT golden_member_id, raw_payload_sha256
        FROM member_crosswalk
        WHERE tenant_id = %s AND source_system = %s AND source_member_key = %s
        """,
        (tenant_id, member.source_system, member.source_member_key),
    )
    cw_row = cur.fetchone()
    match_rule = "new"
    golden_id: uuid.UUID | None = cw_row["golden_member_id"] if cw_row else None

    if golden_id is not None:
        match_rule = "crosswalk"
    elif member.match_key is not None:
        # Step 2: Nickname-safe match within the SAME tenant on (last_name_norm + birth_year + phone_norm).
        cur.execute(
            """
            SELECT id
            FROM golden_members
            WHERE tenant_id = %s AND match_key = %s
            """,
            (tenant_id, member.match_key),
        )
        matches = cur.fetchall()
        if len(matches) > 1:
            raise AdapterError("ambiguous_match", f"multiple golden records matched key")
        if len(matches) == 1:
            golden_id = matches[0]["id"]
            match_rule = "last_name_birth_year_phone"

    new_flags = _build_record_flags(member)

    if golden_id is None:
        golden_id = uuid.uuid4()
        cur.execute(
            """
            INSERT INTO golden_members (
                tenant_id, id, first_name, last_name, last_name_norm, sex,
                birth_year, preferred_language, phone_raw, phone_norm, phone_invalid,
                care_manager, risk_score, initial_gaps, open_gaps, closed_gaps,
                last_contact_at, last_contact_outcome, pref_phone, pref_sms,
                do_not_contact, deceased_date, match_key, source_count, conflict_flags
            )
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, '{}',
                %s, %s, %s, %s,
                %s, %s, %s, 1, %s
            )
            """,
            (
                tenant_id,
                golden_id,
                member.first_name,
                member.last_name,
                member.last_name_norm,
                member.sex,
                member.birth_year,
                member.preferred_language,
                member.phone_raw,
                member.phone_norm,
                member.phone_invalid,
                member.care_manager,
                member.risk_score,
                member.open_gaps,
                member.open_gaps,
                member.last_contact_at,
                member.last_contact_outcome,
                False if member.contact_prefs.do_not_contact else member.contact_prefs.phone,
                False if member.contact_prefs.do_not_contact else member.contact_prefs.sms,
                member.contact_prefs.do_not_contact,
                member.deceased_date,
                member.match_key,
                Jsonb(new_flags),
            ),
        )
        cur.execute(
            """
            INSERT INTO member_crosswalk (
                tenant_id, source_system, source_member_key, golden_member_id,
                match_rule, source_first_name, source_care_manager,
                raw_last_contact_at, raw_gaps, raw_payload_sha256,
                first_seen_batch_id, last_seen_batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                tenant_id,
                member.source_system,
                member.source_member_key,
                golden_id,
                match_rule,
                member.first_name,
                member.care_manager,
                member.last_contact_at,
                member.open_gaps,
                member.payload_sha256,
                batch_id,
                batch_id,
            ),
        )
        # Attach any previously arrived orphan claims for this source_member_key.
        cur.execute(
            """
            UPDATE claims
            SET golden_member_id = %s
            WHERE tenant_id = %s AND source_system = %s AND source_member_key = %s
              AND golden_member_id IS NULL
            """,
            (golden_id, tenant_id, member.source_system, member.source_member_key),
        )
        _recompute_member_gaps_and_lineage(cur, tenant_id, golden_id)
        return "inserted"

    # Existing golden record: lock row and merge deterministically.
    cur.execute(
        """
        SELECT *
        FROM golden_members
        WHERE tenant_id = %s AND id = %s
        FOR UPDATE
        """,
        (tenant_id, golden_id),
    )
    existing = cur.fetchone()
    assert existing is not None

    ex_ts: datetime | None = existing["last_contact_at"]
    in_ts: datetime | None = member.last_contact_at

    # Track conflicts (never silently discard divergent attributes).
    conflict_flags = list(existing["conflict_flags"] or [])
    conflict_flags = _merge_conflict_flags(conflict_flags, new_flags)
    if (
        member.care_manager
        and existing["care_manager"]
        and member.care_manager != existing["care_manager"]
    ):
        existing_cms = sorted({existing["care_manager"], member.care_manager})
        conflict_flags = _merge_conflict_flags(
            conflict_flags,
            [{"type": "care_manager_conflict", "values": existing_cms}],
        )
    if (
        member.first_name
        and existing["first_name"]
        and member.first_name.lower() != existing["first_name"].lower()
    ):
        conflict_flags = _merge_conflict_flags(
            conflict_flags,
            [{"type": "first_name_variant", "values": sorted({existing["first_name"], member.first_name})}],
        )

    # Event-time precedence + null preservation.
    merged_last_contact_at = _pick_newer_or_non_null(ex_ts, in_ts, ex_ts, in_ts)
    merged_outcome = _pick_newer_or_non_null(
        existing["last_contact_outcome"], member.last_contact_outcome, ex_ts, in_ts
    )
    merged_care_manager = _pick_newer_or_non_null(
        existing["care_manager"], member.care_manager, ex_ts, in_ts
    )
    merged_language = _pick_newer_or_non_null(
        existing["preferred_language"], member.preferred_language, ex_ts, in_ts
    )
    merged_sex = _pick_newer_or_non_null(existing["sex"], member.sex, ex_ts, in_ts)

    # Risk score: prefer newer event time, else max non-null (conservative outreach).
    if in_ts is not None and (ex_ts is None or in_ts > ex_ts) and member.risk_score is not None:
        merged_risk = member.risk_score
    elif member.risk_score is None:
        merged_risk = existing["risk_score"]
    elif existing["risk_score"] is None:
        merged_risk = member.risk_score
    else:
        merged_risk = max(float(existing["risk_score"]), float(member.risk_score))

    merged_first_name = _pick_canonical_first_name(existing["first_name"], member.first_name)
    merged_phone_raw = existing["phone_raw"] if existing["phone_norm"] else (member.phone_raw or existing["phone_raw"])
    merged_phone_norm = existing["phone_norm"] or member.phone_norm
    merged_phone_invalid = False if merged_phone_norm else (existing["phone_invalid"] or member.phone_invalid)
    merged_match_key = existing["match_key"] or member.match_key

    # Most-restrictive compliance ALWAYS wins (sticky opt-out & sticky deceased).
    merged_dnc = bool(existing["do_not_contact"]) or bool(member.contact_prefs.do_not_contact)
    if merged_dnc:
        merged_pref_phone = False
        merged_pref_sms = False
    else:
        merged_pref_phone = bool(
            _pick_newer_or_non_null(existing["pref_phone"], member.contact_prefs.phone, ex_ts, in_ts)
        )
        merged_pref_sms = bool(
            _pick_newer_or_non_null(existing["pref_sms"], member.contact_prefs.sms, ex_ts, in_ts)
        )

    ex_dec: date | None = existing["deceased_date"]
    in_dec: date | None = member.deceased_date
    if ex_dec is not None and in_dec is not None:
        merged_deceased = min(ex_dec, in_dec)
    else:
        merged_deceased = ex_dec or in_dec

    cur.execute(
        """
        UPDATE golden_members
        SET first_name = %s,
            last_name = COALESCE(last_name, %s),
            last_name_norm = COALESCE(last_name_norm, %s),
            sex = %s,
            birth_year = COALESCE(birth_year, %s),
            preferred_language = %s,
            phone_raw = %s,
            phone_norm = %s,
            phone_invalid = %s,
            care_manager = %s,
            risk_score = %s,
            last_contact_at = %s,
            last_contact_outcome = %s,
            pref_phone = %s,
            pref_sms = %s,
            do_not_contact = %s,
            deceased_date = %s,
            match_key = %s,
            conflict_flags = %s,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (
            merged_first_name,
            member.last_name,
            member.last_name_norm,
            merged_sex,
            member.birth_year,
            merged_language,
            merged_phone_raw,
            merged_phone_norm,
            merged_phone_invalid,
            merged_care_manager,
            merged_risk,
            merged_last_contact_at,
            merged_outcome,
            merged_pref_phone,
            merged_pref_sms,
            merged_dnc,
            merged_deceased,
            merged_match_key,
            Jsonb(conflict_flags),
            tenant_id,
            golden_id,
        ),
    )

    if cw_row is None:
        cur.execute(
            """
            INSERT INTO member_crosswalk (
                tenant_id, source_system, source_member_key, golden_member_id,
                match_rule, source_first_name, source_care_manager,
                raw_last_contact_at, raw_gaps, raw_payload_sha256,
                first_seen_batch_id, last_seen_batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                tenant_id,
                member.source_system,
                member.source_member_key,
                golden_id,
                match_rule,
                member.first_name,
                member.care_manager,
                member.last_contact_at,
                member.open_gaps,
                member.payload_sha256,
                batch_id,
                batch_id,
            ),
        )
        outcome_label = "merged"
    else:
        cur.execute(
            """
            UPDATE member_crosswalk
            SET source_first_name = COALESCE(%s, source_first_name),
                source_care_manager = COALESCE(%s, source_care_manager),
                raw_last_contact_at = COALESCE(%s, raw_last_contact_at),
                raw_gaps = %s,
                raw_payload_sha256 = %s,
                last_seen_batch_id = %s,
                updated_at = now()
            WHERE tenant_id = %s AND source_system = %s AND source_member_key = %s
            """,
            (
                member.first_name,
                member.care_manager,
                member.last_contact_at,
                member.open_gaps,
                member.payload_sha256,
                batch_id,
                tenant_id,
                member.source_system,
                member.source_member_key,
            ),
        )
        outcome_label = "updated"

    # Link any orphan claims matching this source_member_key.
    cur.execute(
        """
        UPDATE claims
        SET golden_member_id = %s
        WHERE tenant_id = %s AND source_system = %s AND source_member_key = %s
          AND golden_member_id IS NULL
        """,
        (golden_id, tenant_id, member.source_system, member.source_member_key),
    )
    _recompute_member_gaps_and_lineage(cur, tenant_id, golden_id)
    return outcome_label


def ingest_members_payload(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    tenant_id: str,
    source_name: str,
    payload: dict[str, Any],
    source_system: str = SOURCE_SYSTEM_LUMENFIELD,
) -> dict[str, Any]:
    payload_sha = stable_sha256(payload)
    snapshot_date = _parse_snapshot_date(payload.get("snapshot_date"))
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise AdapterError("invalid_payload", "expected JSON object with a 'data' array")

    with conn.cursor() as cur:
        replay = _check_replay(cur, tenant_id, source_system, source_name, payload_sha)
        if replay is not None:
            log_event(
                "ingest_members_replay_skipped",
                tenant_id=tenant_id,
                source_name=source_name,
                batch_id=replay["batch_id"],
            )
            return replay

        batch_id = uuid.uuid4()
        cur.execute(
            """
            INSERT INTO ingest_batches (
                tenant_id, batch_id, source_system, source_name,
                payload_sha256, snapshot_date, status, received_count
            )
            VALUES (%s, %s, %s, %s, %s, %s, 'running', %s)
            """,
            (tenant_id, batch_id, source_system, source_name, payload_sha, snapshot_date, len(rows)),
        )

        inserted = 0
        merged = 0
        updated = 0
        quarantined = 0

        for idx, raw in enumerate(rows):
            try:
                member = normalize_lumenfield_member(raw)
                with conn.transaction():
                    result = _merge_single_member(
                        conn,
                        cur,
                        tenant_id=tenant_id,
                        batch_id=batch_id,
                        member=member,
                    )
                if result == "inserted":
                    inserted += 1
                elif result == "merged":
                    merged += 1
                else:
                    updated += 1
            except AdapterError as exc:
                _insert_quarantine(
                    cur,
                    tenant_id=tenant_id,
                    batch_id=batch_id,
                    source_system=source_system,
                    source_name=source_name,
                    record_index=idx,
                    reason=exc.reason,
                    detail=exc.detail,
                    raw_payload=raw,
                )
                quarantined += 1
            except Exception as exc:
                _insert_quarantine(
                    cur,
                    tenant_id=tenant_id,
                    batch_id=batch_id,
                    source_system=source_system,
                    source_name=source_name,
                    record_index=idx,
                    reason="unexpected_error",
                    detail=type(exc).__name__,
                    raw_payload=raw,
                )
                quarantined += 1

        now = datetime.now(timezone.utc)
        cur.execute(
            """
            UPDATE ingest_batches
            SET status = 'completed',
                inserted_count = %s,
                merged_count = %s,
                updated_count = %s,
                quarantined_count = %s,
                completed_at = %s
            WHERE tenant_id = %s AND batch_id = %s
            """,
            (inserted, merged, updated, quarantined, now, tenant_id, batch_id),
        )
    conn.commit()

    summary = {
        "batch_id": str(batch_id),
        "source_system": source_system,
        "source_name": source_name,
        "snapshot_date": snapshot_date.isoformat() if snapshot_date else None,
        "status": "completed",
        "duplicate_replay": False,
        "received_count": len(rows),
        "inserted_count": inserted,
        "merged_count": merged,
        "updated_count": updated,
        "quarantined_count": quarantined,
    }
    log_event("ingest_members_completed", tenant_id=tenant_id, **summary)
    return summary


def ingest_claims_payload(
    conn: psycopg.Connection[dict[str, Any]],
    *,
    tenant_id: str,
    source_name: str,
    payload: dict[str, Any],
    source_system: str = SOURCE_SYSTEM_LUMENFIELD,
) -> dict[str, Any]:
    payload_sha = stable_sha256(payload)
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise AdapterError("invalid_payload", "expected JSON object with a 'data' array")

    with conn.cursor() as cur:
        replay = _check_replay(cur, tenant_id, source_system, source_name, payload_sha)
        if replay is not None:
            log_event(
                "ingest_claims_replay_skipped",
                tenant_id=tenant_id,
                source_name=source_name,
                batch_id=replay["batch_id"],
            )
            return replay

        batch_id = uuid.uuid4()
        cur.execute(
            """
            INSERT INTO ingest_batches (
                tenant_id, batch_id, source_system, source_name,
                payload_sha256, status, received_count, claims_received
            )
            VALUES (%s, %s, %s, %s, %s, 'running', %s, %s)
            """,
            (tenant_id, batch_id, source_system, source_name, payload_sha, len(rows), len(rows)),
        )

        applied = 0
        skipped = 0
        quarantined = 0
        touched_golden_ids: set[uuid.UUID] = set()

        for idx, raw in enumerate(rows):
            try:
                claim = normalize_lumenfield_claim(raw)
                with conn.transaction():
                    cur.execute(
                        """
                        SELECT golden_member_id
                        FROM member_crosswalk
                        WHERE tenant_id = %s AND source_system = %s AND source_member_key = %s
                        """,
                        (tenant_id, claim.source_system, claim.source_member_key),
                    )
                    cw = cur.fetchone()
                    golden_id: uuid.UUID | None = cw["golden_member_id"] if cw else None

                    cur.execute(
                        """
                        INSERT INTO claims (
                            tenant_id, id, source_system, source_member_key,
                            golden_member_id, code, service_date, received_date,
                            note, batch_id
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (tenant_id, source_system, source_member_key, code, service_date)
                        DO UPDATE SET
                            golden_member_id = COALESCE(claims.golden_member_id, EXCLUDED.golden_member_id),
                            received_date = COALESCE(EXCLUDED.received_date, claims.received_date),
                            note = COALESCE(EXCLUDED.note, claims.note)
                        RETURNING (xmax = 0) AS was_inserted
                        """,
                        (
                            tenant_id,
                            uuid.uuid4(),
                            claim.source_system,
                            claim.source_member_key,
                            golden_id,
                            claim.code,
                            claim.service_date,
                            claim.received_date,
                            claim.note,
                            batch_id,
                        ),
                    )
                    ins = cur.fetchone()
                    if golden_id is not None:
                        touched_golden_ids.add(golden_id)
                    if ins and ins["was_inserted"]:
                        applied += 1
                    else:
                        skipped += 1
            except AdapterError as exc:
                _insert_quarantine(
                    cur,
                    tenant_id=tenant_id,
                    batch_id=batch_id,
                    source_system=source_system,
                    source_name=source_name,
                    record_index=idx,
                    reason=exc.reason,
                    detail=exc.detail,
                    raw_payload=raw,
                )
                quarantined += 1
            except Exception as exc:
                _insert_quarantine(
                    cur,
                    tenant_id=tenant_id,
                    batch_id=batch_id,
                    source_system=source_system,
                    source_name=source_name,
                    record_index=idx,
                    reason="unexpected_error",
                    detail=type(exc).__name__,
                    raw_payload=raw,
                )
                quarantined += 1

        for gid in touched_golden_ids:
            _recompute_member_gaps_and_lineage(cur, tenant_id, gid)

        now = datetime.now(timezone.utc)
        cur.execute(
            """
            UPDATE ingest_batches
            SET status = 'completed',
                claims_applied = %s,
                claims_skipped = %s,
                quarantined_count = %s,
                completed_at = %s
            WHERE tenant_id = %s AND batch_id = %s
            """,
            (applied, skipped, quarantined, now, tenant_id, batch_id),
        )
    conn.commit()

    summary = {
        "batch_id": str(batch_id),
        "source_system": source_system,
        "source_name": source_name,
        "status": "completed",
        "duplicate_replay": False,
        "claims_received": len(rows),
        "claims_applied": applied,
        "claims_skipped": skipped,
        "quarantined_count": quarantined,
    }
    log_event("ingest_claims_completed", tenant_id=tenant_id, **summary)
    return summary
