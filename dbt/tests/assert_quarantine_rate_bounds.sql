SELECT
    run_date_utc,
    quarantine_rate_pct
FROM {{ ref('mart_data_quality_daily') }}
WHERE quarantine_rate_pct < 0 OR quarantine_rate_pct > 100
