-- Initialize raw and quarantine tables for SMARD ELT ingestion
CREATE TABLE IF NOT EXISTS raw.ingestion_runs (
    run_id UUID PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL,
    series_requested INTEGER NOT NULL,
    records_extracted INTEGER NOT NULL DEFAULT 0,
    records_valid INTEGER NOT NULL DEFAULT 0,
    records_quarantined INTEGER NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS raw.smard_measurements (
    timestamp_utc TIMESTAMPTZ NOT NULL,
    filter_id INTEGER NOT NULL,
    series_name TEXT NOT NULL,
    category TEXT NOT NULL,
    region TEXT NOT NULL,
    resolution TEXT NOT NULL,
    unit TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    run_id UUID NOT NULL REFERENCES raw.ingestion_runs(run_id),
    PRIMARY KEY (timestamp_utc, filter_id, region, resolution)
);

CREATE INDEX IF NOT EXISTS idx_smard_measurements_filter_ts
    ON raw.smard_measurements (filter_id, timestamp_utc DESC);

CREATE INDEX IF NOT EXISTS idx_smard_measurements_ingested_at
    ON raw.smard_measurements (ingested_at DESC);

CREATE TABLE IF NOT EXISTS quarantine.smard_rejected_records (
    id BIGSERIAL PRIMARY KEY,
    record_hash TEXT NOT NULL UNIQUE,
    run_id UUID NOT NULL REFERENCES raw.ingestion_runs(run_id),
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    filter_id INTEGER,
    series_name TEXT,
    region TEXT,
    resolution TEXT,
    raw_timestamp_ms BIGINT,
    raw_value DOUBLE PRECISION,
    failure_reason TEXT NOT NULL,
    raw_payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_quarantine_run_id
    ON quarantine.smard_rejected_records (run_id);

CREATE INDEX IF NOT EXISTS idx_quarantine_at
    ON quarantine.smard_rejected_records (quarantined_at DESC);

GRANT USAGE ON SCHEMA raw, quarantine TO smard_ro;
GRANT SELECT ON raw.ingestion_runs, raw.smard_measurements, quarantine.smard_rejected_records TO smard_ro;
