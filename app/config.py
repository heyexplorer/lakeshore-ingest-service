from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "development"
    database_url: str = "postgresql://lakeshore:lakeshore@localhost:5432/lakeshore"
    port: int = 8000
    # JSON mapping of tenant_id -> api_key, e.g. '{"lakeshore":"...","tenant_b":"..."}'
    tenant_api_keys_json: str = ""
    auto_migrate: bool = True
    # Reference date for recency scoring (matches export snapshot_date unless overridden)
    reference_date: str = "2026-12-14"
    # Feature flag / kill switch for the Lumenfield SMS outreach export endpoint.
    sms_export_enabled: bool = True
    # Background TTL reaper interval (independent of vendor pulls; BAA 7-day cap).
    token_prune_interval_seconds: int = 3600


settings = Settings()
