SELECT
    md5(
        timestamp_utc::text
        || '|' || filter_id::text
        || '|' || region
        || '|' || resolution
    ) AS measurement_key,
    timestamp_utc,
    timestamp_utc AT TIME ZONE 'Europe/Berlin' AS timestamp_berlin,
    (timestamp_utc AT TIME ZONE 'UTC')::date AS date_utc,
    EXTRACT(HOUR FROM (timestamp_utc AT TIME ZONE 'UTC'))::integer AS hour_utc,
    filter_id,
    series_name,
    category,
    CASE
        WHEN series_name IN ('biomass', 'hydropower', 'wind_offshore', 'wind_onshore', 'photovoltaics')
            THEN 'renewable'
        WHEN series_name IN ('brown_coal', 'hard_coal', 'natural_gas')
            THEN 'conventional'
        WHEN series_name = 'total_grid_load'
            THEN 'load'
        WHEN series_name = 'day_ahead_price'
            THEN 'market'
        ELSE 'other'
    END AS energy_group,
    (
        series_name IN ('biomass', 'hydropower', 'wind_offshore', 'wind_onshore', 'photovoltaics')
    ) AS is_renewable,
    region,
    resolution,
    unit,
    value,
    ingested_at,
    run_id
FROM {{ source('raw', 'smard_measurements') }}
