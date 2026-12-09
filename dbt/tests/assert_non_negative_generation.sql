SELECT
    timestamp_utc,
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
    total_generation_mwh
FROM {{ ref('mart_hourly_energy_mix') }}
WHERE biomass_mwh < 0
   OR hydropower_mwh < 0
   OR wind_offshore_mwh < 0
   OR wind_onshore_mwh < 0
   OR photovoltaics_mwh < 0
   OR brown_coal_mwh < 0
   OR hard_coal_mwh < 0
   OR natural_gas_mwh < 0
   OR total_renewable_mwh < 0
   OR total_conventional_mwh < 0
   OR total_generation_mwh < 0
