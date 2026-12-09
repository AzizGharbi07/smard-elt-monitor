SELECT
    run_id,
    started_at,
    finished_at,
    (started_at AT TIME ZONE 'UTC')::date AS run_date_utc,
    EXTRACT(EPOCH FROM (finished_at - started_at))::double precision AS duration_seconds,
    status,
    series_requested,
    records_extracted,
    records_valid,
    records_quarantined,
    CASE
        WHEN records_extracted > 0
            THEN ROUND((records_quarantined::numeric / records_extracted) * 100, 2)
        ELSE 0::numeric
    END AS quarantine_rate_pct,
    error_message
FROM {{ source('raw', 'ingestion_runs') }}
