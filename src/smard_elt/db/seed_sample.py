import math
from datetime import UTC, datetime, timedelta

import polars as pl
from sqlalchemy.engine import Engine

from smard_elt.db.schema import ensure_tables, get_engine
from smard_elt.ingestion import loader
from smard_elt.ingestion.catalog import DEFAULT_SERIES
from smard_elt.ingestion.client import RAW_EXTRACT_SCHEMA
from smard_elt.ingestion.pipeline import PipelineSummary
from smard_elt.ingestion.quality import validate_measurements
from smard_elt.logging import configure_logging, get_logger

logger = get_logger(__name__)

DEFAULT_SEED_START = datetime(2025, 6, 14, 0, 0, tzinfo=UTC)

_BASE_LOAD_MW: dict[str, float] = {
    "biomass": 4_200.0,
    "hydropower": 2_100.0,
    "wind_offshore": 4_500.0,
    "wind_onshore": 14_000.0,
    "photovoltaics": 12_000.0,
    "brown_coal": 6_500.0,
    "hard_coal": 3_800.0,
    "natural_gas": 5_900.0,
    "total_grid_load": 53_000.0,
}


def build_sample_dataframe(
    start_utc: datetime = DEFAULT_SEED_START,
    hours: int = 48,
) -> pl.DataFrame:
    """Build deterministic sample SMARD rows (480 valid + 2 dirty) matching RAW_EXTRACT_SCHEMA."""
    rows: list[dict[str, object]] = []

    for offset in range(hours):
        ts = start_utc + timedelta(hours=offset)
        ts_ms = int(ts.timestamp() * 1000)
        hour_of_day = ts.hour

        for spec in DEFAULT_SERIES:
            if spec.series_name == "day_ahead_price":
                # Simulate negative midday spot prices during peak solar generation
                value = -15.5 if hour_of_day in (12, 13) else 45.0 + 20.0 * math.sin(hour_of_day)
            elif spec.series_name == "photovoltaics":
                solar_factor = max(0.0, math.sin((hour_of_day - 6) * math.pi / 12))
                value = round(_BASE_LOAD_MW["photovoltaics"] * solar_factor + 100.0, 2)
            else:
                base = _BASE_LOAD_MW[spec.series_name]
                wave = 1.0 + 0.15 * math.sin((offset + spec.filter_id) / 6.0)
                value = round(base * wave, 2)

            rows.append(
                {
                    "raw_timestamp_ms": ts_ms,
                    "timestamp_utc": ts,
                    "filter_id": spec.filter_id,
                    "series_name": spec.series_name,
                    "category": spec.category,
                    "region": spec.region,
                    "resolution": "hour",
                    "unit": spec.unit,
                    "value": float(value),
                }
            )

    # Add 2 intentionally malformed records for quarantine pipeline verification
    dirty_ts = start_utc + timedelta(hours=hours)
    dirty_ts_ms = int(dirty_ts.timestamp() * 1000)
    rows.append(
        {
            "raw_timestamp_ms": dirty_ts_ms,
            "timestamp_utc": dirty_ts,
            "filter_id": 4068,
            "series_name": "photovoltaics",
            "category": "generation",
            "region": "DE",
            "resolution": "hour",
            "unit": "MWh",
            "value": None,
        }
    )
    rows.append(
        {
            "raw_timestamp_ms": dirty_ts_ms,
            "timestamp_utc": dirty_ts,
            "filter_id": 4067,
            "series_name": "wind_onshore",
            "category": "generation",
            "region": "DE",
            "resolution": "hour",
            "unit": "MWh",
            "value": -50.0,
        }
    )

    return pl.DataFrame(rows, schema=RAW_EXTRACT_SCHEMA)


def seed_sample_data(engine: Engine | None = None) -> PipelineSummary:
    """Validate and idempotently load deterministic sample SMARD data into PostgreSQL."""
    db_engine = engine or get_engine()
    ensure_tables(db_engine)

    sample_df = build_sample_dataframe()
    validation = validate_measurements(sample_df)

    with db_engine.begin() as conn:
        run_id = loader.start_run(conn, series_requested=len(DEFAULT_SERIES))
        records_valid = loader.upsert_measurements(conn, validation.valid_df, run_id)
        records_quarantined = loader.upsert_quarantine(conn, validation.quarantine_df, run_id)
        loader.finish_run(
            conn,
            run_id=run_id,
            status="success",
            records_extracted=sample_df.height,
            records_valid=records_valid,
            records_quarantined=records_quarantined,
        )

    summary = PipelineSummary(
        run_id=run_id,
        status="success",
        series_requested=len(DEFAULT_SERIES),
        records_extracted=sample_df.height,
        records_valid=records_valid,
        records_quarantined=records_quarantined,
    )
    logger.info(
        "sample_data_seeded",
        run_id=str(summary.run_id),
        records_extracted=summary.records_extracted,
        records_valid=summary.records_valid,
        records_quarantined=summary.records_quarantined,
    )
    return summary


def main() -> None:
    """CLI entry point for seeding sample data into PostgreSQL."""
    configure_logging()
    seed_sample_data()


if __name__ == "__main__":
    main()
