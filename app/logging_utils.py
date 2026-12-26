import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any


# Fields that must NEVER appear in structured log output (zero-PHI guard).
_FORBIDDEN_LOG_KEYS = frozenset(
    {
        "first_name",
        "last_name",
        "name",
        "dob",
        "birth_year",
        "phone",
        "phone_raw",
        "phone_norm",
        "email",
        "ssn",
        "address",
        "zip",
        "open_gaps",
        "closed_gaps",
        "member_key",
        "source_member_key",
        "raw_payload",
        "care_manager",
        "deceased_date",
    }
)


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "fields", None)
        if isinstance(extra, dict):
            for key, value in extra.items():
                if key.lower() not in _FORBIDDEN_LOG_KEYS:
                    payload[key] = value
        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_logging(level: str = "INFO") -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root = logging.getLogger("lakeshore")
    root.setLevel(level.upper())
    root.handlers.clear()
    root.addHandler(handler)
    root.propagate = False
    return root


logger = configure_logging()


def log_event(event: str, level: int = logging.INFO, **fields: Any) -> None:
    logger.log(level, event, extra={"fields": {"event": event, **fields}})
