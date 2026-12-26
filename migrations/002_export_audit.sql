-- Stage 3: Zero-PHI export audit log + internal per-export opaque token mapping.
-- Compatible with PostgreSQL 16 (local) and PostgreSQL 18 (Render).

CREATE TABLE IF NOT EXISTS export_audit_log (
    tenant_id               TEXT NOT NULL REFERENCES tenants(tenant_id),
    export_id               UUID NOT NULL,
    target_vendor           TEXT NOT NULL,
    export_format           TEXT NOT NULL CHECK (export_format IN ('json', 'csv')),
    languages               TEXT[] NOT NULL,
    exclude_wrong_number    BOOLEAN NOT NULL DEFAULT TRUE,
    exported_count          INT NOT NULL,
    excluded_dnc            INT NOT NULL,
    excluded_deceased       INT NOT NULL,
    excluded_sms_opt_out    INT NOT NULL,
    excluded_invalid_phone  INT NOT NULL,
    excluded_wrong_number   INT NOT NULL,
    excluded_no_open_gaps   INT NOT NULL,
    excluded_language       INT NOT NULL,
    shared_phone_flagged    INT NOT NULL DEFAULT 0,
    etag                    TEXT NOT NULL,
    as_of                   TIMESTAMPTZ NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, export_id)
);

CREATE INDEX IF NOT EXISTS idx_export_audit_created
    ON export_audit_log (tenant_id, created_at DESC);

-- Internal mapping for opaque per-export tokens sent to Lumenfield (7-day retention).
-- Prevents exposing member_key or stable internal golden_member_id to the vendor,
-- and powers the next-night suppression feed when a member opts out or closes gaps.
CREATE TABLE IF NOT EXISTS sms_export_tokens (
    tenant_id               TEXT NOT NULL REFERENCES tenants(tenant_id),
    export_token            UUID NOT NULL,
    export_id               UUID NOT NULL,
    golden_member_id        UUID NOT NULL,
    exported_at             TIMESTAMPTZ NOT NULL,
    expires_at              TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, export_token),
    FOREIGN KEY (tenant_id, export_id) REFERENCES export_audit_log(tenant_id, export_id) ON DELETE CASCADE,
    FOREIGN KEY (tenant_id, golden_member_id) REFERENCES golden_members(tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_sms_tokens_active
    ON sms_export_tokens (tenant_id, expires_at DESC, golden_member_id);
