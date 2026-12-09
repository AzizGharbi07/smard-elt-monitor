WITH hourly_base AS (
    SELECT
        timestamp_utc,
        timestamp_berlin,
        date_utc,
        hour_utc,
        series_name,
        value
    FROM {{ ref('stg_smard_measurements') }}
    WHERE resolution = 'hour'
),

pivoted AS (
    SELECT
        timestamp_utc,
        MIN(timestamp_berlin) AS timestamp_berlin,
        MIN(date_utc) AS date_utc,
        MIN(hour_utc) AS hour_utc,
        COALESCE(SUM(CASE WHEN series_name = 'biomass' THEN value END), 0.0) AS biomass_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'hydropower' THEN value END), 0.0) AS hydropower_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'wind_offshore' THEN value END), 0.0)
            AS wind_offshore_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'wind_onshore' THEN value END), 0.0)
            AS wind_onshore_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'photovoltaics' THEN value END), 0.0)
            AS photovoltaics_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'brown_coal' THEN value END), 0.0) AS brown_coal_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'hard_coal' THEN value END), 0.0) AS hard_coal_mwh,
        COALESCE(SUM(CASE WHEN series_name = 'natural_gas' THEN value END), 0.0)
            AS natural_gas_mwh,
        MAX(CASE WHEN series_name = 'total_grid_load' THEN value END) AS total_grid_load_mwh,
        MAX(CASE WHEN series_name = 'day_ahead_price' THEN value END) AS day_ahead_price_eur_mwh
    FROM hourly_base
    GROUP BY timestamp_utc
),

enriched AS (
    SELECT
        *,
        (
            biomass_mwh
            + hydropower_mwh
            + wind_offshore_mwh
            + wind_onshore_mwh
            + photovoltaics_mwh
        ) AS total_renewable_mwh,
        (brown_coal_mwh + hard_coal_mwh + natural_gas_mwh) AS total_conventional_mwh,
        (
            biomass_mwh
            + hydropower_mwh
            + wind_offshore_mwh
            + wind_onshore_mwh
            + photovoltaics_mwh
            + brown_coal_mwh
            + hard_coal_mwh
            + natural_gas_mwh
        ) AS total_generation_mwh
    FROM pivoted
),

metrics AS (
    SELECT
        timestamp_utc,
        timestamp_berlin,
        date_utc,
        hour_utc,
        biomass_mwh,
        hydropower_mwh,
        wind_offshore_mwh,
        wind_onshore_mwh,
        photovoltaics_mwh,
        brown_coal_mwh,
        hard_coal_mwh,
        natural_gas_mwh,
        total_renewable_mwh,
        total_conventional_mwh,
        total_generation_mwh,
        total_grid_load_mwh,
        day_ahead_price_eur_mwh,
        COALESCE(
            ROUND((total_renewable_mwh / NULLIF(total_generation_mwh, 0))::numeric * 100, 2),
            0::numeric
        ) AS renewable_share_pct,
        (total_generation_mwh - total_grid_load_mwh) AS net_generation_balance_mwh,
        COALESCE(day_ahead_price_eur_mwh < 0, FALSE) AS is_negative_price
    FROM enriched
)

SELECT
    *,
    ROUND(
        AVG(day_ahead_price_eur_mwh) OVER (
            ORDER BY timestamp_utc
            ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
        )::numeric,
        2
    ) AS rolling_24h_avg_price_eur_mwh,
    ROUND(
        AVG(renewable_share_pct) OVER (
            ORDER BY timestamp_utc
            ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
        )::numeric,
        2
    ) AS rolling_24h_renewable_share_pct,
    ROUND(
        (
            day_ahead_price_eur_mwh
            - LAG(day_ahead_price_eur_mwh) OVER (ORDER BY timestamp_utc)
        )::numeric,
        2
    ) AS price_change_1h_eur_mwh
FROM metrics
