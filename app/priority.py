from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any


def suppression_reasons(member: dict[str, Any]) -> list[str]:
    reasons: list[str] = []
    if member.get("do_not_contact"):
        reasons.append("do_not_contact")
    if member.get("deceased_date") is not None:
        reasons.append("deceased")
    return reasons


def compute_priority(member: dict[str, Any], reference_date: date) -> tuple[float, list[str]]:
    """Compute explainable outreach priority score (higher = call sooner).

    Weights:
    - risk_score * 10 (base clinical risk)
    - +15 per open 2026 care gap
    - +20 if never contacted (last_contact_at is None)
    - +10 if last outcome was no_answer or voicemail
    - +5 if last outcome was wrong_number (needs alternate contact channel)
    - -15 if reached within the last 30 days (avoid duplicate outreach)
    """
    score = float(member.get("risk_score") or 0.0) * 10.0
    reasons: list[str] = []

    open_gaps = member.get("open_gaps") or []
    if open_gaps:
        score += len(open_gaps) * 15.0
        reasons.append(f"{len(open_gaps)}_open_gap(s)")

    last_contact: datetime | None = member.get("last_contact_at")
    outcome: str | None = member.get("last_contact_outcome")

    if last_contact is None:
        score += 20.0
        reasons.append("never_contacted")
    else:
        if last_contact.tzinfo is None:
            last_contact = last_contact.replace(tzinfo=timezone.utc)
        days_since = (reference_date - last_contact.date()).days
        if outcome in {"no_answer", "voicemail"}:
            score += 10.0
            reasons.append(f"follow_up_{outcome}")
        elif outcome == "wrong_number":
            score += 5.0
            reasons.append("needs_valid_contact")
        elif outcome == "reached" and days_since <= 30:
            score -= 15.0
            reasons.append("recently_reached")

    return round(score, 2), reasons


def prioritize_members(members: list[dict[str, Any]], reference_date: date) -> list[dict[str, Any]]:
    """Filter out suppressed (DNC/deceased) and gap-free members, then sort deterministically."""
    ranked: list[dict[str, Any]] = []
    for member in members:
        if suppression_reasons(member):
            continue
        open_gaps = member.get("open_gaps") or []
        if not open_gaps:
            continue
        priority_score, priority_reasons = compute_priority(member, reference_date)
        ranked.append(
            {
                **member,
                "priority_score": priority_score,
                "priority_reasons": priority_reasons,
            }
        )

    def sort_key(item: dict[str, Any]) -> tuple:
        last_contact: datetime | None = item.get("last_contact_at")
        # Never contacted comes before oldest contact on priority ties.
        contact_ord = (0, 0.0) if last_contact is None else (1, last_contact.timestamp())
        return (
            -item["priority_score"],
            contact_ord,
            -float(item.get("risk_score") or 0.0),
            str(item["id"]),
        )

    ranked.sort(key=sort_key)
    return ranked
