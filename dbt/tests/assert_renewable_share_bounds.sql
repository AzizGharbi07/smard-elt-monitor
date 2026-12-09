SELECT
    'mart_hourly_energy_mix' AS model_name,
    timestamp_utc::text AS key_value,
    renewable_share_pct
FROM {{ ref('mart_hourly_energy_mix') }}
WHERE renewable_share_pct < 0 OR renewable_share_pct > 100

UNION ALL

SELECT
    'mart_daily_energy_summary' AS model_name,
    date_utc::text AS key_value,
    renewable_share_pct
FROM {{ ref('mart_daily_energy_summary') }}
WHERE renewable_share_pct < 0 OR renewable_share_pct > 100
