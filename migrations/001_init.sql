-- Tenant-isolated PostgreSQL schema for Lakeshore Ingest & Merge Service.
-- Compatible with PostgreSQL 16 (local) and PostgreSQL 18 (Render).

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id       TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ingest_batches (
    tenant_id            TEXT NOT NULL REFERENCES tenants(tenant_id),
    batch_id             UUID NOT NULL,
    source_system        TEXT NOT NULL,
    source_name          TEXT NOT NULL,
    payload_sha256       TEXT NOT NULL,
    snapshot_date        DATE,
    status               TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed')),
    duplicate_replay     BOOLEAN NOT NULL DEFAULT FALSE,
    received_count       INT NOT NULL DEFAULT 0,
    inserted_count       INT NOT NULL DEFAULT 0,
    merged_count         INT NOT NULL DEFAULT 0,
    updated_count        INT NOT NULL DEFAULT 0,
    quarantined_count    INT NOT NULL DEFAULT 0,
    claims_received      INT NOT NULL DEFAULT 0,
    claims_applied       INT NOT NULL DEFAULT 0,
    claims_skipped       INT NOT NULL DEFAULT 0,
    started_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at         TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, batch_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_ingest_batches_replay
    ON ingest_batches (tenant_id, source_system, source_name, payload_sha256);

CREATE TABLE IF NOT EXISTS golden_members (
    tenant_id            TEXT NOT NULL REFERENCES tenants(tenant_id),
    id                   UUID NOT NULL,
    first_name           TEXT,
    last_name            TEXT,
    last_name_norm       TEXT,
    sex                  TEXT,
    birth_year           INT,
    preferred_language   TEXT,
    phone_raw            TEXT,
    phone_norm           TEXT,
    phone_invalid        BOOLEAN NOT NULL DEFAULT FALSE,
    care_manager         TEXT,
    risk_score           DOUBLE PRECISION,
    initial_gaps         TEXT[] NOT NULL DEFAULT '{}',
    open_gaps            TEXT[] NOT NULL DEFAULT '{}',
    closed_gaps          TEXT[] NOT NULL DEFAULT '{}',
    last_contact_at      TIMESTAMPTZ,
    last_contact_outcome TEXT,
    pref_phone           BOOLEAN NOT NULL DEFAULT FALSE,
    pref_sms             BOOLEAN NOT NULL DEFAULT FALSE,
    do_not_contact       BOOLEAN NOT NULL DEFAULT FALSE,
    deceased_date        DATE,
    match_key            TEXT,
    source_count         INT NOT NULL DEFAULT 1,
    conflict_flags       JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_golden_members_match_key
    ON golden_members (tenant_id, match_key)
    WHERE match_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_golden_members_care_manager
    ON golden_members (tenant_id, care_manager);

CREATE INDEX IF NOT EXISTS idx_golden_members_compliance
    ON golden_members (tenant_id, do_not_contact, deceased_date);

CREATE TABLE IF NOT EXISTS member_crosswalk (
    tenant_id             TEXT NOT NULL REFERENCES tenants(tenant_id),
    source_system         TEXT NOT NULL,
    source_member_key     TEXT NOT NULL,
    golden_member_id      UUID NOT NULL,
    match_rule            TEXT NOT NULL,
    source_first_name     TEXT,
    source_care_manager   TEXT,
    raw_last_contact_at   TIMESTAMPTZ,
    raw_gaps              TEXT[] NOT NULL DEFAULT '{}',
    raw_payload_sha256    TEXT NOT NULL,
    first_seen_batch_id   UUID NOT NULL,
    last_seen_batch_id    UUID NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, source_system, source_member_key),
    FOREIGN KEY (tenant_id, golden_member_id) REFERENCES golden_members(tenant_id, id) ON DELETE CASCADE,
    FOREIGN KEY (tenant_id, first_seen_batch_id) REFERENCES ingest_batches(tenant_id, batch_id),
    FOREIGN KEY (tenant_id, last_seen_batch_id) REFERENCES ingest_batches(tenant_id, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_crosswalk_golden
    ON member_crosswalk (tenant_id, golden_member_id);

CREATE TABLE IF NOT EXISTS claims (
    tenant_id            TEXT NOT NULL REFERENCES tenants(tenant_id),
    id                   UUID NOT NULL,
    source_system        TEXT NOT NULL,
    source_member_key    TEXT NOT NULL,
    golden_member_id     UUID,
    code                 TEXT NOT NULL,
    service_date         DATE NOT NULL,
    received_date        DATE,
    note                 TEXT,
    closes_gap_applied   BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id             UUID NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, source_system, source_member_key, code, service_date),
    FOREIGN KEY (tenant_id, golden_member_id) REFERENCES golden_members(tenant_id, id) ON DELETE SET NULL,
    FOREIGN KEY (tenant_id, batch_id) REFERENCES ingest_batches(tenant_id, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_claims_golden
    ON claims (tenant_id, golden_member_id);

CREATE TABLE IF NOT EXISTS quarantine (
    tenant_id            TEXT NOT NULL REFERENCES tenants(tenant_id),
    id                   UUID NOT NULL,
    batch_id             UUID NOT NULL,
    source_system        TEXT NOT NULL,
    source_name          TEXT NOT NULL,
    record_index         INT NOT NULL,
    reason               TEXT NOT NULL,
    detail               TEXT,
    payload_sha256       TEXT NOT NULL,
    raw_payload          JSONB NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, batch_id) REFERENCES ingest_batches(tenant_id, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_quarantine_batch
    ON quarantine (tenant_id, batch_id);
