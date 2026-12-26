import hashlib
import hmac
import json
from typing import Annotated

from fastapi import Header, HTTPException, status

from app.config import settings


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _tenant_key_map() -> dict[str, str]:
    """Return mapping of sha256(api_key) -> tenant_id.

    Configured via TENANT_API_KEYS_JSON env var (e.g. '{"lakeshore":"...","tenant_b":"..."}').
    Falls back to development-only keys when APP_ENV != 'production'.
    """
    if settings.tenant_api_keys_json:
        parsed = json.loads(settings.tenant_api_keys_json)
        return {_sha256(key): tenant_id for tenant_id, key in parsed.items() if key}
    if settings.app_env.lower() == "production":
        return {}
    return {
        _sha256("dev-lakeshore-key"): "lakeshore",
        _sha256("dev-tenant-b-key"): "tenant_b",
    }


def resolve_tenant(
    authorization: Annotated[str | None, Header()] = None,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> str:
    """Resolve authenticated tenant_id from Bearer token or X-API-Key header.

    Every data endpoint depends on this so cross-tenant reads and writes are impossible by construction.
    """
    token: str | None = None
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    elif x_api_key:
        token = x_api_key.strip()

    key_map = _tenant_key_map()
    if not token or not key_map:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid API key",
            headers={"WWW-Authenticate": "Bearer"},
        )

    token_hash = _sha256(token)
    for expected_hash, tenant_id in key_map.items():
        if hmac.compare_digest(token_hash, expected_hash):
            return tenant_id

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Missing or invalid API key",
        headers={"WWW-Authenticate": "Bearer"},
    )
