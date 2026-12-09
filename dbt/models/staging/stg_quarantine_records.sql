SELECT
    id AS quarantine_id,
    record_hash,
    run_id,
    quarantined_at,
    (quarantined_at AT TIME ZONE 'UTC')::date AS quarantine_date_utc,
    filter_id,
    series_name,
    region,
    resolution,
    raw_timestamp_ms,
    raw_value,
    failure_reason,
    CASE
        WHEN failure_reason ILIKE '%not_nullable%' THEN 'null_value'
        WHEN failure_reason ILIKE '%is_finite%' THEN 'non_finite'
        WHEN failure_reason ILIKE '%in_range%'
            OR failure_reason ILIKE '%greater_than%'
            OR failure_reason ILIKE '%less_than%'
            THEN 'out_of_range'
        WHEN failure_reason ILIKE '%isin%' THEN 'invalid_metadata'
        ELSE 'other'
    END AS failure_type,
    raw_payload
FROM {{ source('quarantine', 'smard_rejected_records') }}
