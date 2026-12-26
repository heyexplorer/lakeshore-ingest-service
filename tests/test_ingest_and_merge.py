from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Iterator

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.config import settings
from app.db import run_migrations
from app.logging_utils import JsonLogFormatter
from app.main import app

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
LAKESHORE_HEADERS = {"X-API-Key": "dev-lakeshore-key"}
TENANT_B_HEADERS = {"X-API-Key": "dev-tenant-b-key"}


def _reset_tables() -> None:
    with psycopg.connect(settings.database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE TABLE quarantine, claims, member_crosswalk, golden_members, ingest_batches CASCADE"
            )
        conn.commit()


@pytest.fixture(autouse=True)
def clean_db() -> Iterator[None]:
    run_migrations()
    _reset_tables()
    yield


@pytest.fixture()
def client() -> TestClient:
    return TestClient(app)


def _sample_member(**overrides):
    base = {
        "member_key": "SYN-T-1",
        "first_name": "Robert",
        "last_name": "Example",
        "sex": "M",
        "birth_year": 1965,
        "preferred_language": "en",
        "phone": "(612) 555-0190",
        "care_manager": "Alvarez R.",
        "risk_score": 2.5,
        "open_gaps": ["CBP", "EED"],
        "last_contact_at": "2026-10-01T12:00:00Z",
        "last_contact_outcome": "voicemail",
        "contact_prefs": {"phone": True, "sms": False, "do_not_contact": False},
        "deceased_date": None,
    }
    base.update(overrides)
    return base


def test_readyz_and_auth_required(client: TestClient) -> None:
    assert client.get("/healthz").status_code == 200
    assert client.get("/readyz").status_code == 200
    admin_html = client.get("/admin")
    assert admin_html.status_code == 200
    assert "text/html" in admin_html.headers["content-type"]
    assert "Zero member PHI" in admin_html.text
    summary = client.get("/admin/summary")
    assert summary.status_code == 200
    assert "counts" in summary.json()
    assert "items" not in summary.json()
    summary_b = client.get("/admin/summary", params={"tenant": "tenant_b"})
    assert summary_b.status_code == 200
    assert summary_b.json()["counts"]["golden_members"] == 0
    assert client.get("/admin/summary", params={"tenant": "unknown"}).status_code == 404
    assert client.get("/members").status_code == 401
    assert client.get("/members", headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get("/admin/status").status_code == 401


def test_full_export_merge_and_replay_idempotency(client: TestClient) -> None:
    if not (DATA_DIR / "members_page_1.json").exists():
        pytest.skip("Local data/ export files not present")

    # First run: ingest all 5 member pages + recent claims
    res1 = client.post("/ingest", headers=LAKESHORE_HEADERS)
    assert res1.status_code == 200
    body1 = res1.json()
    assert body1["batches_processed"] == 6
    assert body1["replays_skipped"] == 0

    status1 = client.get("/admin/status", headers=LAKESHORE_HEADERS).json()
    c1 = status1["counts"]
    assert c1["source_records_in_crosswalk"] == 115
    assert c1["golden_members"] == 112
    assert c1["duplicates_collapsed"] == 3
    assert c1["do_not_contact_count"] == 9
    assert c1["invalid_phone_count"] == 5
    assert c1["total_claims"] == 8
    assert c1["gap_closing_claims_applied"] == 4
    assert c1["quarantined_total"] == 0

    # Verify Lola / Dolores Cordova merged and CBP claim closed her gap.
    cordovas = client.get("/members", params={"q": "Cordova"}, headers=LAKESHORE_HEADERS).json()["items"]
    dolores = [m for m in cordovas if m["birth_year"] == 1945 and m["phone_normalized"] == "6125550199"]
    assert len(dolores) == 1
    assert dolores[0]["first_name"] == "Dolores"
    assert dolores[0]["source_count"] == 2
    assert dolores[0]["open_gaps"] == []
    assert dolores[0]["closed_gaps"] == ["CBP"]

    # Replay #1 (exact same source names -> batch replay guard)
    res2 = client.post("/ingest", headers=LAKESHORE_HEADERS)
    assert res2.status_code == 200
    assert res2.json()["replays_skipped"] == 6
    status2 = client.get("/admin/status", headers=LAKESHORE_HEADERS).json()
    assert status2["counts"] == c1

    # Replay #2 (different source_name -> row-level idempotency guard)
    p1 = json.loads((DATA_DIR / "members_page_1.json").read_text(encoding="utf-8"))
    rc = json.loads((DATA_DIR / "recent_claims.json").read_text(encoding="utf-8"))
    r3 = client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "members_page_1_copy.json", "type": "members", "payload": p1},
    )
    r4 = client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "recent_claims_copy.json", "type": "claims", "payload": rc},
    )
    assert r3.status_code == 200 and r4.status_code == 200
    status3 = client.get("/admin/status", headers=LAKESHORE_HEADERS).json()
    assert status3["counts"]["golden_members"] == 112
    assert status3["counts"]["source_records_in_crosswalk"] == 115
    assert status3["counts"]["total_claims"] == 8
    assert status3["counts"]["gap_closing_claims_applied"] == 4


def test_nickname_match_event_time_and_null_preservation(client: TestClient) -> None:
    newer = _sample_member(
        member_key="SYN-T-NEW",
        first_name="Bob",
        last_contact_at="2026-11-20T10:00:00Z",
        last_contact_outcome="reached",
        care_manager="Engström K.",
        preferred_language=None,  # incoming null must NOT clear existing non-null
    )
    older = _sample_member(
        member_key="SYN-T-OLD",
        first_name="Robert",
        last_contact_at="2026-10-01T10:00:00Z",
        last_contact_outcome="voicemail",
        care_manager="Alvarez R.",
        preferred_language="es",
    )
    # Ingest newer FIRST, older SECOND (out-of-order replay)
    r1 = client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "batch_a", "type": "members", "payload": {"data": [newer]}},
    )
    r2 = client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "batch_b", "type": "members", "payload": {"data": [older]}},
    )
    assert r1.status_code == 200 and r2.status_code == 200

    items = client.get("/members", headers=LAKESHORE_HEADERS).json()["items"]
    assert len(items) == 1
    m = items[0]
    assert m["first_name"] == "Robert"  # fuller canonical name preserved over nickname
    assert m["last_contact_outcome"] == "reached"  # newer event time kept
    assert m["care_manager"] == "Engström K."  # newer event time kept
    assert m["preferred_language"] == "es"  # non-null preserved when newer record had null
    assert m["source_count"] == 2
    assert any(f["type"] == "care_manager_conflict" for f in m["conflict_flags"])


def test_quarantine_bad_rows_without_aborting_batch(client: TestClient) -> None:
    payload = {
        "data": [
            {"first_name": "NoKey", "last_name": "Bad"},  # missing member_key
            _sample_member(member_key="SYN-BAD-YEAR", birth_year="not-an-int"),
            _sample_member(member_key="SYN-BAD-TS", last_contact_at="yesterday"),
            _sample_member(member_key="SYN-GOOD-1"),
        ]
    }
    res = client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "mixed_batch", "type": "members", "payload": payload},
    )
    assert res.status_code == 200
    batch = res.json()["results"][0]
    assert batch["status"] == "completed"
    assert batch["inserted_count"] == 1
    assert batch["quarantined_count"] == 3

    status = client.get("/admin/status", headers=LAKESHORE_HEADERS).json()
    assert status["counts"]["golden_members"] == 1
    assert status["counts"]["quarantined_total"] == 3
    assert set(status["quarantine_reasons"].keys()) == {
        "missing_member_key",
        "invalid_birth_year",
        "invalid_timestamp",
    }


def test_sticky_compliance_dnc_and_deceased(client: TestClient) -> None:
    dnc_old = _sample_member(
        member_key="SYN-DNC-1",
        contact_prefs={"phone": True, "sms": True, "do_not_contact": True},
        last_contact_at="2026-09-01T10:00:00Z",
    )
    dnc_new_false = _sample_member(
        member_key="SYN-DNC-2",
        contact_prefs={"phone": True, "sms": True, "do_not_contact": False},
        last_contact_at="2026-12-01T10:00:00Z",
    )
    dec_old = _sample_member(
        member_key="SYN-DEC-1",
        last_name="DeceasedCase",
        phone="(612) 555-0191",
        deceased_date="2026-08-10",
        last_contact_at="2026-08-10T10:00:00Z",
    )
    dec_new_null = _sample_member(
        member_key="SYN-DEC-2",
        last_name="DeceasedCase",
        phone="(612) 555-0191",
        deceased_date=None,
        last_contact_at="2026-11-01T10:00:00Z",
    )
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "comp_1", "type": "members", "payload": {"data": [dnc_old, dec_old]}},
    )
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "comp_2", "type": "members", "payload": {"data": [dnc_new_false, dec_new_null]}},
    )

    # Normal list and prioritized list exclude both DNC and deceased
    assert client.get("/members", headers=LAKESHORE_HEADERS).json()["total"] == 0
    prio = client.get("/care-managers/Alvarez R./prioritized", headers=LAKESHORE_HEADERS).json()
    assert prio["eligible_count"] == 0
    assert prio["suppressed_excluded_count"] == 2

    # Explicitly including suppressed clearly flags both
    all_items = client.get(
        "/members", params={"include_suppressed": True}, headers=LAKESHORE_HEADERS
    ).json()["items"]
    assert len(all_items) == 2
    by_ln = {m["last_name"]: m for m in all_items}
    assert by_ln["Example"]["contact_prefs"] == {"phone": False, "sms": False, "do_not_contact": True}
    assert by_ln["Example"]["suppressed"] is True
    assert "do_not_contact" in by_ln["Example"]["suppression_reasons"]
    assert by_ln["DeceasedCase"]["deceased_date"] == "2026-08-10"
    assert by_ln["DeceasedCase"]["suppressed"] is True
    assert "deceased" in by_ln["DeceasedCase"]["suppression_reasons"]


def test_only_2026_claims_close_gaps_and_out_of_order_claims(client: TestClient) -> None:
    # Claim arrives BEFORE member!
    claims_payload = {
        "data": [
            {"member_key": "SYN-G1", "code": "CBP", "service_date": "2025-12-31", "note": "closes_gap"},
            {"member_key": "SYN-G1", "code": "EED", "service_date": "2026-03-15", "note": "closes_gap"},
            {"member_key": "SYN-G1", "code": "BCS-E", "service_date": "2026-06-01", "note": "informational"},
        ]
    }
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "claims_early", "type": "claims", "payload": claims_payload},
    )
    member = _sample_member(member_key="SYN-G1", open_gaps=["CBP", "EED", "BCS-E"])
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "member_late", "type": "members", "payload": {"data": [member]}},
    )

    items = client.get("/members", headers=LAKESHORE_HEADERS).json()["items"]
    assert len(items) == 1
    assert items[0]["closed_gaps"] == ["EED"]  # only 2026 closes_gap
    assert items[0]["open_gaps"] == ["BCS-E", "CBP"]  # 2025 CBP & informational BCS-E stay open


def test_tenant_isolation(client: TestClient) -> None:
    member = _sample_member(member_key="SYN-SHARED-KEY")
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "t1", "type": "members", "payload": {"data": [member]}},
    )
    tenant_a_items = client.get("/members", headers=LAKESHORE_HEADERS).json()["items"]
    assert len(tenant_a_items) == 1
    tenant_a_id = tenant_a_items[0]["id"]

    # Tenant B cannot see Tenant A's member in list, lookup, prioritized, or admin status
    assert client.get("/members", headers=TENANT_B_HEADERS).json()["total"] == 0
    assert client.get(f"/members/{tenant_a_id}", headers=TENANT_B_HEADERS).status_code == 404
    assert (
        client.get("/care-managers/Alvarez R./prioritized", headers=TENANT_B_HEADERS).json()["eligible_count"]
        == 0
    )
    assert client.get("/admin/status", headers=TENANT_B_HEADERS).json()["counts"]["golden_members"] == 0

    # Tenant B ingesting same member_key/match_key creates an isolated record with a different UUID
    client.post(
        "/ingest",
        headers=TENANT_B_HEADERS,
        json={"source_name": "t2", "type": "members", "payload": {"data": [member]}},
    )
    tenant_b_items = client.get("/members", headers=TENANT_B_HEADERS).json()["items"]
    assert len(tenant_b_items) == 1
    assert tenant_b_items[0]["id"] != tenant_a_id


def test_priority_sorting_order(client: TestClient) -> None:
    high_never = _sample_member(
        member_key="SYN-P1",
        last_name="HighNever",
        phone="(612) 555-0101",
        risk_score=4.0,
        open_gaps=["CBP", "EED", "BCS-E"],
        last_contact_at=None,
        last_contact_outcome=None,
    )
    mid_vm = _sample_member(
        member_key="SYN-P2",
        last_name="MidVoicemail",
        phone="(612) 555-0102",
        risk_score=2.5,
        open_gaps=["CBP"],
        last_contact_at="2026-10-01T10:00:00Z",
        last_contact_outcome="voicemail",
    )
    low_reached = _sample_member(
        member_key="SYN-P3",
        last_name="LowReached",
        phone="(612) 555-0103",
        risk_score=1.0,
        open_gaps=["CBP"],
        last_contact_at="2026-12-10T10:00:00Z",
        last_contact_outcome="reached",
    )
    dnc_high = _sample_member(
        member_key="SYN-P4",
        last_name="DncHigh",
        phone="(612) 555-0104",
        risk_score=9.9,
        open_gaps=["CBP", "EED", "BCS-E"],
        last_contact_at=None,
        contact_prefs={"phone": True, "sms": True, "do_not_contact": True},
    )
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={
            "source_name": "prio",
            "type": "members",
            "payload": {"data": [low_reached, dnc_high, mid_vm, high_never]},
        },
    )

    prio = client.get("/care-managers/Alvarez R./prioritized", headers=LAKESHORE_HEADERS).json()
    assert [i["last_name"] for i in prio["items"]] == ["HighNever", "MidVoicemail", "LowReached"]
    assert prio["suppressed_excluded_count"] == 1
    assert prio["items"][0]["priority_score"] > prio["items"][1]["priority_score"] > prio["items"][2]["priority_score"]


def test_structured_logs_strip_phi() -> None:
    formatter = JsonLogFormatter()
    record = logging.LogRecord(
        name="lakeshore",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="test_event",
        args=(),
        exc_info=None,
    )
    record.fields = {
        "event": "ingest_done",
        "tenant_id": "lakeshore",
        "inserted_count": 5,
        "first_name": "Rosa",
        "phone": "(612) 555-0171",
        "open_gaps": ["CBP"],
        "care_manager": "Engström K.",
        "member_key": "SYN-M-524573",
        "birth_year": 1951,
    }
    parsed = json.loads(formatter.format(record))
    assert parsed["tenant_id"] == "lakeshore"
    assert parsed["inserted_count"] == 5
    for forbidden in ("first_name", "phone", "open_gaps", "care_manager", "member_key", "birth_year"):
        assert forbidden not in parsed
