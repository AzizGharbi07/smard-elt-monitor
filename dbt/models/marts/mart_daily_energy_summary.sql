WITH daily_agg AS (
    SELECT
        date_utc,
        COUNT(*)::integer AS hours_observed,
        ROUND(SUM(total_generation_mwh)::numeric, 2) AS total_generation_mwh,
        ROUND(SUM(total_renewable_mwh)::numeric, 2) AS total_renewable_mwh,
        ROUND(SUM(total_conventional_mwh)::numeric, 2) AS total_conventional_mwh,
        ROUND(SUM(wind_offshore_mwh + wind_onshore_mwh)::numeric, 2) AS wind_total_mwh,
        ROUND(SUM(photovoltaics_mwh)::numeric, 2) AS solar_total_mwh,
        ROUND(SUM(total_grid_load_mwh)::numeric, 2) AS total_grid_load_mwh,
        COALESCE(
            ROUND(
                (SUM(total_renewable_mwh) / NULLIF(SUM(total_generation_mwh), 0))::numeric * 100,
                2
            ),
            0::numeric
        ) AS renewable_share_pct,
        ROUND(AVG(day_ahead_price_eur_mwh)::numeric, 2) AS avg_price_eur_mwh,
        ROUND(MIN(day_ahead_price_eur_mwh)::numeric, 2) AS min_price_eur_mwh,
        ROUND(MAX(day_ahead_price_eur_mwh)::numeric, 2) AS max_price_eur_mwh,
        SUM(CASE WHEN is_negative_price THEN 1 ELSE 0 END)::integer AS negative_price_hours
    FROM {{ ref('mart_hourly_energy_mix') }}
    GROUP BY date_utc
)

SELECT
    *,
    ROUND(
        AVG(renewable_share_pct) OVER (
            ORDER BY date_utc
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::numeric,
        2
    ) AS rolling_7d_renewable_share_pct,
    ROUND(
        (
            avg_price_eur_mwh
            - LAG(avg_price_eur_mwh, 7) OVER (ORDER BY date_utc)
        )::numeric,
        2
    ) AS wow_price_delta_eur_mwh
FROM daily_agg
