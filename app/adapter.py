from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from datetime import date, datetime, timezone
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

SOURCE_SYSTEM_LUMENFIELD = "lumenfield"
CLOSABLE_MEASURES_2026 = frozenset({"BCS-E", "CBP", "EED"})
MEASURE_YEAR = 2026
VALID_OUTCOMES = frozenset({"reached", "voicemail", "no_answer", "wrong_number"})


class CanonicalContactPrefs(BaseModel):
    phone: bool = False
    sms: bool = False
    do_not_contact: bool = False


class CanonicalMember(BaseModel):
    model_config = ConfigDict(extra="ignore")

    source_system: str = SOURCE_SYSTEM_LUMENFIELD
    source_member_key: str
    first_name: str | None = None
    last_name: str | None = None
    last_name_norm: str | None = None
    sex: str | None = None
    birth_year: int | None = None
    preferred_language: str | None = None
    phone_raw: str | None = None
    phone_norm: str | None = None
    phone_invalid: bool = False
    care_manager: str | None = None
    risk_score: float | None = None
    open_gaps: list[str] = Field(default_factory=list)
    last_contact_at: datetime | None = None
    last_contact_outcome: str | None = None
    contact_prefs: CanonicalContactPrefs = Field(default_factory=CanonicalContactPrefs)
    deceased_date: date | None = None
    payload_sha256: str = ""

    @property
    def match_key(self) -> str | None:
        """Nickname-safe match key using normalized last name + birth_year + valid phone.

        Note: Actual Lakeshore exports do not contain full DOB or ZIP, only birth_year and phone.
        Invalid/placeholder phone numbers yield phone_norm=None so unrelated records never collide.
        """
        if self.last_name_norm and self.birth_year is not None and self.phone_norm:
            return f"{self.last_name_norm}|{self.birth_year}|{self.phone_norm}"
        return None


class CanonicalClaim(BaseModel):
    model_config = ConfigDict(extra="ignore")

    source_system: str = SOURCE_SYSTEM_LUMENFIELD
    source_member_key: str
    code: str
    service_date: date
    received_date: date | None = None
    note: str | None = None
    payload_sha256: str = ""


class AdapterError(ValueError):
    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


def stable_sha256(obj: Any) -> str:
    encoded = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def normalize_name(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = " ".join(value.strip().split())
    if not cleaned:
        return None
    nfkd = unicodedata.normalize("NFKD", cleaned)
    ascii_ish = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    return re.sub(r"[^a-z0-9]", "", ascii_ish.lower()) or None


def normalize_phone(raw: str | None) -> tuple[str | None, bool]:
    """Return (normalized_10_digits_or_none, phone_invalid_flag).

    Rejects empty strings, 'N/A', truncated strings, and repeated-digit placeholders like '000-000-0000'.
    """
    if raw is None:
        return None, False
    if not isinstance(raw, str):
        return None, True
    stripped = raw.strip()
    if not stripped or stripped.upper() in {"N/A", "NA", "NONE", "NULL", "UNKNOWN", "-"}:
        return None, True
    digits = re.sub(r"\D", "", stripped)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10:
        return None, True
    if len(set(digits)) == 1:
        return None, True
    return digits, False


def _parse_iso_datetime(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise AdapterError("invalid_timestamp", "last_contact_at must be an ISO-8601 string")
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise AdapterError("invalid_timestamp", "last_contact_at is not valid ISO-8601") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_date(value: Any, field_name: str) -> date | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise AdapterError("invalid_date", f"{field_name} must be an ISO date string")
    try:
        return date.fromisoformat(value.strip()[:10])
    except ValueError as exc:
        raise AdapterError("invalid_date", f"{field_name} is not valid YYYY-MM-DD") from exc


def normalize_lumenfield_member(raw: Any) -> CanonicalMember:
    if not isinstance(raw, dict):
        raise AdapterError("invalid_record_type", "member record must be a JSON object")

    member_key = raw.get("member_key")
    if not isinstance(member_key, str) or not member_key.strip():
        raise AdapterError("missing_member_key", "member_key is required and must be non-empty")
    member_key = member_key.strip()

    first_name = raw.get("first_name")
    last_name = raw.get("last_name")
    if first_name is not None:
        if not isinstance(first_name, str):
            raise AdapterError("invalid_field_type", "first_name must be a string")
        first_name = " ".join(first_name.strip().split()) or None
    if last_name is not None:
        if not isinstance(last_name, str):
            raise AdapterError("invalid_field_type", "last_name must be a string")
        last_name = " ".join(last_name.strip().split()) or None

    if not last_name:
        raise AdapterError("missing_last_name", "last_name is required for identity resolution")

    birth_year_raw = raw.get("birth_year")
    birth_year: int | None = None
    if birth_year_raw is not None:
        if isinstance(birth_year_raw, bool) or not isinstance(birth_year_raw, int):
            raise AdapterError("invalid_birth_year", "birth_year must be an integer")
        if not (1900 <= birth_year_raw <= 2026):
            raise AdapterError("invalid_birth_year", "birth_year out of plausible range")
        birth_year = birth_year_raw

    sex = raw.get("sex")
    if isinstance(sex, str):
        sex = sex.strip().upper() or None
    elif sex is not None:
        raise AdapterError("invalid_field_type", "sex must be a string")

    preferred_language = raw.get("preferred_language")
    if isinstance(preferred_language, str):
        preferred_language = preferred_language.strip().lower() or None
    elif preferred_language is not None:
        raise AdapterError("invalid_field_type", "preferred_language must be a string")

    phone_raw_val = raw.get("phone")
    phone_raw_str = phone_raw_val if isinstance(phone_raw_val, str) else (str(phone_raw_val) if phone_raw_val is not None else None)
    phone_norm, phone_invalid = normalize_phone(phone_raw_val)

    care_manager = raw.get("care_manager")
    if isinstance(care_manager, str):
        care_manager = " ".join(care_manager.strip().split()) or None
    elif care_manager is not None:
        raise AdapterError("invalid_field_type", "care_manager must be a string")

    risk_score_raw = raw.get("risk_score")
    risk_score: float | None = None
    if risk_score_raw is not None:
        if isinstance(risk_score_raw, bool) or not isinstance(risk_score_raw, (int, float)):
            raise AdapterError("invalid_risk_score", "risk_score must be numeric")
        risk_score = float(risk_score_raw)
        if risk_score < 0:
            raise AdapterError("invalid_risk_score", "risk_score cannot be negative")

    open_gaps_raw = raw.get("open_gaps")
    open_gaps: list[str] = []
    if open_gaps_raw is not None:
        if not isinstance(open_gaps_raw, list) or not all(isinstance(g, str) for g in open_gaps_raw):
            raise AdapterError("invalid_open_gaps", "open_gaps must be a list of strings")
        # Deduplicate while preserving deterministic uppercase order
        open_gaps = sorted({g.strip().upper() for g in open_gaps_raw if g.strip()})

    last_contact_at = _parse_iso_datetime(raw.get("last_contact_at"))

    outcome = raw.get("last_contact_outcome")
    if isinstance(outcome, str):
        outcome = outcome.strip().lower() or None
        if outcome is not None and outcome not in VALID_OUTCOMES:
            raise AdapterError("invalid_outcome", f"unsupported last_contact_outcome: {outcome}")
    elif outcome is not None:
        raise AdapterError("invalid_field_type", "last_contact_outcome must be a string")

    prefs_raw = raw.get("contact_prefs")
    if prefs_raw is None:
        prefs = CanonicalContactPrefs()
    elif isinstance(prefs_raw, dict):
        try:
            prefs = CanonicalContactPrefs(
                phone=bool(prefs_raw.get("phone", False)),
                sms=bool(prefs_raw.get("sms", False)),
                do_not_contact=bool(prefs_raw.get("do_not_contact", False)),
            )
        except ValidationError as exc:
            raise AdapterError("invalid_contact_prefs", str(exc)) from exc
    else:
        raise AdapterError("invalid_contact_prefs", "contact_prefs must be an object")

    deceased_date = _parse_date(raw.get("deceased_date"), "deceased_date")

    return CanonicalMember(
        source_system=SOURCE_SYSTEM_LUMENFIELD,
        source_member_key=member_key,
        first_name=first_name,
        last_name=last_name,
        last_name_norm=normalize_name(last_name),
        sex=sex,
        birth_year=birth_year,
        preferred_language=preferred_language,
        phone_raw=phone_raw_str,
        phone_norm=phone_norm,
        phone_invalid=phone_invalid,
        care_manager=care_manager,
        risk_score=risk_score,
        open_gaps=open_gaps,
        last_contact_at=last_contact_at,
        last_contact_outcome=outcome,
        contact_prefs=prefs,
        deceased_date=deceased_date,
        payload_sha256=stable_sha256(raw),
    )


def normalize_lumenfield_claim(raw: Any) -> CanonicalClaim:
    if not isinstance(raw, dict):
        raise AdapterError("invalid_record_type", "claim record must be a JSON object")

    member_key = raw.get("member_key")
    if not isinstance(member_key, str) or not member_key.strip():
        raise AdapterError("missing_member_key", "claim member_key is required")

    code = raw.get("code")
    if not isinstance(code, str) or not code.strip():
        raise AdapterError("missing_claim_code", "claim code is required")

    svc_date = _parse_date(raw.get("service_date"), "service_date")
    if svc_date is None:
        raise AdapterError("missing_service_date", "claim service_date is required")

    rcv_date = _parse_date(raw.get("received_date"), "received_date")
    note = raw.get("note")
    if isinstance(note, str):
        note = note.strip().lower() or None
    elif note is not None:
        raise AdapterError("invalid_field_type", "claim note must be a string")

    return CanonicalClaim(
        source_system=SOURCE_SYSTEM_LUMENFIELD,
        source_member_key=member_key.strip(),
        code=code.strip().upper(),
        service_date=svc_date,
        received_date=rcv_date,
        note=note,
        payload_sha256=stable_sha256(raw),
    )
