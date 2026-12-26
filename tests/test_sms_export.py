from __future__ import annotations

import csv
import io
from pathlib import Path
from typing import Iterator

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.config import settings
from app.db import run_migrations
from app.main import app

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
LAKESHORE_HEADERS = {"X-API-Key": "dev-lakeshore-key"}
TENANT_B_HEADERS = {"X-API-Key": "dev-tenant-b-key"}

EXPECTED_KEYS = {"export_token", "first_name", "phone_e164", "preferred_language", "template_code"}
FORBIDDEN_KEYS = {
    "member_key",
    "id",
    "golden_member_id",
    "last_name",
    "birth_year",
    "sex",
    "risk_score",
    "care_manager",
    "open_gaps",
    "closed_gaps",
    "last_contact_outcome",
    "deceased_date",
    "do_not_contact",
}


def _reset_tables() -> None:
    with psycopg.connect(settings.database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE TABLE sms_export_tokens, export_audit_log, quarantine, claims, member_crosswalk, golden_members, ingest_batches CASCADE"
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


def _member(**overrides):
    base = {
        "member_key": "SYN-SMS-1",
        "first_name": "Elena",
        "last_name": "Rivera",
        "sex": "F",
        "birth_year": 1968,
        "preferred_language": "es",
        "phone": "(612) 555-0192",
        "care_manager": "Alvarez R.",
        "risk_score": 3.4,
        "open_gaps": ["CBP"],
        "last_contact_at": "2026-10-15T12:00:00Z",
        "last_contact_outcome": "voicemail",
        "contact_prefs": {"phone": True, "sms": True, "do_not_contact": False},
        "deceased_date": None,
    }
    base.update(overrides)
    return base


def test_sms_export_requires_auth_and_tenant_isolation(client: TestClient) -> None:
    assert client.get("/exports/lumenfield/sms").status_code == 401
    assert client.get("/exports/lumenfield/sms/suppressions").status_code == 401

    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "t1_sms", "type": "members", "payload": {"data": [_member()]}},
    )
    assert client.get("/exports/lumenfield/sms", headers=TENANT_B_HEADERS).json()["exported_count"] == 0
    assert client.get("/exports/lumenfield/sms", headers=LAKESHORE_HEADERS).json()["exported_count"] == 1


def test_sms_export_full_dataset_minimum_necessary_and_exclusions(client: TestClient) -> None:
    if not (DATA_DIR / "members_page_1.json").exists():
        pytest.skip("Local data/ export files not present")

    client.post("/ingest", headers=LAKESHORE_HEADERS)

    res_json = client.get("/exports/lumenfield/sms", headers=LAKESHORE_HEADERS)
    assert res_json.status_code == 200
    assert res_json.headers["cache-control"] == "no-store"
    assert res_json.headers.get("etag")
    body = res_json.json()

    assert body["exported_count"] == 33  # 29 en + 4 es after all exclusions
    assert body["excluded"]["dnc"] == 9
    assert body["excluded"]["sms_opt_out"] == 60
    assert body["excluded"]["invalid_phone"] == 1
    assert body["excluded"]["wrong_number"] == 5
    assert body["excluded"]["language"] == 4  # zh(2), ht(1), vi(1)

    for item in body["items"]:
        assert set(item.keys()) == EXPECTED_KEYS
        assert FORBIDDEN_KEYS.isdisjoint(item.keys())
        assert item["phone_e164"].startswith("+1")
        assert item["preferred_language"] in {"en", "es"}
        assert item["template_code"] in {"GAP_REMINDER_EN", "GAP_REMINDER_ES"}
        # Never expose raw SYN-M-* or measure codes
        assert "SYN-M-" not in str(item)
        assert not any(code in str(item) for code in ("BCS-E", "CBP", "EED"))

    # CSV parity check
    res_csv = client.get("/exports/lumenfield/sms", params={"format": "csv"}, headers=LAKESHORE_HEADERS)
    assert res_csv.status_code == 200
    assert res_csv.headers["content-type"].startswith("text/csv")
    reader = list(csv.DictReader(io.StringIO(res_csv.text)))
    assert len(reader) == 33
    assert set(reader[0].keys()) == EXPECTED_KEYS

    # Second export issues fresh opaque per-export tokens (never reuses same token)
    tokens_run1 = {i["export_token"] for i in body["items"]}
    tokens_run2 = {r["export_token"] for r in reader}
    assert tokens_run1.isdisjoint(tokens_run2)

    # Zero-PHI audit log recorded in /admin/status
    admin = client.get("/admin/status", headers=LAKESHORE_HEADERS).json()
    assert admin["counts"]["sms_exports_total"] == 2
    audit_row = admin["recent_exports"][0]
    assert audit_row["exported_count"] == 33
    assert "first_name" not in audit_row and "phone_e164" not in audit_row


def test_sms_export_freshness_and_next_night_suppressions(client: TestClient) -> None:
    # Day 1: 3 eligible members
    m_optout = _member(member_key="SYN-S1", first_name="OptOutCase", phone="(612) 555-0111")
    m_dead = _member(member_key="SYN-S2", first_name="DeceasedCase", phone="(612) 555-0112")
    m_gap = _member(member_key="SYN-S3", first_name="GapClosedCase", phone="(612) 555-0113", open_gaps=["CBP"])
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "day1", "type": "members", "payload": {"data": [m_optout, m_dead, m_gap]}},
    )

    day1_export = client.get("/exports/lumenfield/sms", headers=LAKESHORE_HEADERS).json()
    assert day1_export["exported_count"] == 3
    tok_by_name = {i["first_name"]: i["export_token"] for i in day1_export["items"]}

    # Before any changes, suppression list is empty
    assert client.get("/exports/lumenfield/sms/suppressions", headers=LAKESHORE_HEADERS).json()["suppressed_count"] == 0

    # Between Night 1 and Night 2: opt-out, death, and 2026 claim closing last gap
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={
            "source_name": "day2_members",
            "type": "members",
            "payload": {
                "data": [
                    _member(
                        member_key="SYN-S1",
                        first_name="OptOutCase",
                        phone="(612) 555-0111",
                        last_contact_at="2026-12-10T12:00:00Z",
                        contact_prefs={"phone": True, "sms": True, "do_not_contact": True},
                    ),
                    _member(
                        member_key="SYN-S2",
                        first_name="DeceasedCase",
                        phone="(612) 555-0112",
                        last_contact_at="2026-12-10T12:00:00Z",
                        deceased_date="2026-12-09",
                    ),
                ]
            },
        },
    )
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={
            "source_name": "day2_claims",
            "type": "claims",
            "payload": {
                "data": [{"member_key": "SYN-S3", "code": "CBP", "service_date": "2026-12-11", "note": "closes_gap"}]
            },
        },
    )

    # Night 2 export contains zero stale rows
    day2_export = client.get("/exports/lumenfield/sms", headers=LAKESHORE_HEADERS).json()
    assert day2_export["exported_count"] == 0

    # Next-night suppression list returns all 3 Day-1 opaque tokens (no names/phones/measures)
    supp = client.get("/exports/lumenfield/sms/suppressions", headers=LAKESHORE_HEADERS).json()
    assert supp["suppressed_count"] == 3
    reasons = {i["export_token"]: i["reason"] for i in supp["items"]}
    assert reasons[tok_by_name["OptOutCase"]] == "do_not_contact"
    assert reasons[tok_by_name["DeceasedCase"]] == "deceased"
    assert reasons[tok_by_name["GapClosedCase"]] == "no_open_gaps"
    for item in supp["items"]:
        assert set(item.keys()) == {"export_token", "reason", "suppressed_at"}

    # CSV suppression parity
    supp_csv = client.get("/exports/lumenfield/sms/suppressions", params={"format": "csv"}, headers=LAKESHORE_HEADERS)
    assert supp_csv.status_code == 200
    assert len(list(csv.DictReader(io.StringIO(supp_csv.text)))) == 3

    # Expired (>7-day) tokens are automatically purged on the next export/suppression call (BAA retention cap)
    with psycopg.connect(settings.database_url) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE sms_export_tokens SET expires_at = now() - interval '1 hour'")
        conn.commit()
    supp_after_ttl = client.get("/exports/lumenfield/sms/suppressions", headers=LAKESHORE_HEADERS).json()
    assert supp_after_ttl["suppressed_count"] == 0
    assert supp_after_ttl["expired_tokens_pruned"] == 3


def test_sms_export_feature_flag_kill_switch(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "sms_export_enabled", False)
    assert client.get("/exports/lumenfield/sms", headers=LAKESHORE_HEADERS).status_code == 503
    assert client.get("/exports/lumenfield/sms/suppressions", headers=LAKESHORE_HEADERS).status_code == 503


def test_independent_cross_tenant_token_pruning(client: TestClient) -> None:
    from app.db import get_connection
    from app.sms_export import prune_expired_sms_tokens

    # Seed both tenants and export tokens on both
    client.post(
        "/ingest",
        headers=LAKESHORE_HEADERS,
        json={"source_name": "p_a", "type": "members", "payload": {"data": [_member(member_key="SYN-PA")]}},
    )
    client.post(
        "/ingest",
        headers=TENANT_B_HEADERS,
        json={"source_name": "p_b", "type": "members", "payload": {"data": [_member(member_key="SYN-PB")]}},
    )
    assert client.get("/exports/lumenfield/sms", headers=LAKESHORE_HEADERS).json()["exported_count"] == 1
    assert client.get("/exports/lumenfield/sms", headers=TENANT_B_HEADERS).json()["exported_count"] == 1

    # Expire both tenants' tokens past day 7 and verify independent prune clears both with zero vendor pulls
    with psycopg.connect(settings.database_url) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE sms_export_tokens SET expires_at = now() - interval '1 hour'")
        conn.commit()

    with get_connection() as conn:
        assert prune_expired_sms_tokens(conn) == 2
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM sms_export_tokens")
            assert cur.fetchone()["cnt"] == 0
