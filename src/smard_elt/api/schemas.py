from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class HealthResponse(BaseModel):
    """Service liveness response."""

    status: str
    version: str


class DbHealthResponse(BaseModel):
    """Database connectivity readiness response."""

    status: str
    database: str


class OverviewKPIsResponse(BaseModel):
    """Top-level energy and pipeline health KPIs."""

    latest_timestamp_utc: datetime | None = None
    latest_renewable_share_pct: float | None = None
    latest_price_eur_mwh: float | None = None
    avg_24h_renewable_share_pct: float | None = None
    avg_24h_price_eur_mwh: float | None = None
    negative_price_hours_24h: int = 0
    latest_run_status: str | None = None
    latest_run_at: datetime | None = None
    quarantined_records_7d: int = 0


class HourlyEnergyMixItem(BaseModel):
    """Single hourly row from marts.mart_hourly_energy_mix."""

    model_config = ConfigDict(from_attributes=True)

    timestamp_utc: datetime
    timestamp_berlin: datetime | None = None
    date_utc: date
    hour_utc: int
    biomass_mwh: float
    hydropower_mwh: float
    wind_offshore_mwh: float
    wind_onshore_mwh: float
    photovoltaics_mwh: float
    brown_coal_mwh: float
    hard_coal_mwh: float
    natural_gas_mwh: float
    total_renewable_mwh: float
    total_conventional_mwh: float
    total_generation_mwh: float
    total_grid_load_mwh: float | None = None
    day_ahead_price_eur_mwh: float | None = None
    renewable_share_pct: float
    net_generation_balance_mwh: float | None = None
    is_negative_price: bool
    rolling_24h_avg_price_eur_mwh: float | None = None
    rolling_24h_renewable_share_pct: float | None = None
    price_change_1h_eur_mwh: float | None = None


class DailyEnergySummaryItem(BaseModel):
    """Single daily row from marts.mart_daily_energy_summary."""

    model_config = ConfigDict(from_attributes=True)

    date_utc: date
    hours_observed: int
    total_generation_mwh: float
    total_renewable_mwh: float
    total_conventional_mwh: float
    wind_total_mwh: float
    solar_total_mwh: float
    total_grid_load_mwh: float | None = None
    renewable_share_pct: float
    avg_price_eur_mwh: float | None = None
    min_price_eur_mwh: float | None = None
    max_price_eur_mwh: float | None = None
    negative_price_hours: int
    rolling_7d_renewable_share_pct: float | None = None
    wow_price_delta_eur_mwh: float | None = None


class DataQualityDailyItem(BaseModel):
    """Single daily row from marts.mart_data_quality_daily."""

    model_config = ConfigDict(from_attributes=True)

    run_date_utc: date
    total_runs: int
    successful_runs: int
    failed_runs: int
    records_extracted: int
    records_valid: int
    records_quarantined: int
    quarantine_rate_pct: float
    avg_run_duration_seconds: float | None = None
    null_value_errors: int
    out_of_range_errors: int
    other_errors: int


class IngestionRunItem(BaseModel):
    """Single run audit record from staging.stg_ingestion_runs."""

    model_config = ConfigDict(from_attributes=True)

    run_id: str
    started_at: datetime
    finished_at: datetime | None = None
    duration_seconds: float | None = None
    status: str
    series_requested: int
    records_extracted: int
    records_valid: int
    records_quarantined: int
    quarantine_rate_pct: float
    error_message: str | None = None


class QuarantineRecordItem(BaseModel):
    """Single rejected record from staging.stg_quarantine_records."""

    model_config = ConfigDict(from_attributes=True)

    quarantine_id: int
    record_hash: str
    run_id: str
    quarantined_at: datetime
    filter_id: int | None = None
    series_name: str | None = None
    region: str | None = None
    resolution: str | None = None
    raw_timestamp_ms: int | None = None
    raw_value: float | None = None
    failure_reason: str
    failure_type: str
