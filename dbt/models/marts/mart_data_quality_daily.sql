WITH daily_runs AS (
    SELECT
        run_date_utc,
        COUNT(*)::integer AS total_runs,
        SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END)::integer AS successful_runs,
        SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END)::integer AS failed_runs,
        COALESCE(SUM(records_extracted), 0)::bigint AS records_extracted,
        COALESCE(SUM(records_valid), 0)::bigint AS records_valid,
        COALESCE(SUM(records_quarantined), 0)::bigint AS records_quarantined,
        ROUND(AVG(duration_seconds)::numeric, 2) AS avg_run_duration_seconds
    FROM {{ ref('stg_ingestion_runs') }}
    GROUP BY run_date_utc
),

daily_quarantine AS (
    SELECT
        quarantine_date_utc,
        SUM(CASE WHEN failure_type = 'null_value' THEN 1 ELSE 0 END)::integer
            AS null_value_errors,
        SUM(CASE WHEN failure_type = 'out_of_range' THEN 1 ELSE 0 END)::integer
            AS out_of_range_errors,
        SUM(
            CASE WHEN failure_type NOT IN ('null_value', 'out_of_range') THEN 1 ELSE 0 END
        )::integer AS other_errors
    FROM {{ ref('stg_quarantine_records') }}
    GROUP BY quarantine_date_utc
)

SELECT
    r.run_date_utc,
    r.total_runs,
    r.successful_runs,
    r.failed_runs,
    r.records_extracted,
    r.records_valid,
    r.records_quarantined,
    CASE
        WHEN r.records_extracted > 0
            THEN ROUND((r.records_quarantined::numeric / r.records_extracted) * 100, 2)
        ELSE 0::numeric
    END AS quarantine_rate_pct,
    r.avg_run_duration_seconds,
    COALESCE(q.null_value_errors, 0) AS null_value_errors,
    COALESCE(q.out_of_range_errors, 0) AS out_of_range_errors,
    COALESCE(q.other_errors, 0) AS other_errors
FROM daily_runs AS r
LEFT JOIN daily_quarantine AS q
    ON r.run_date_utc = q.quarantine_date_utc
