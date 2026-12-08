import json
from datetime import UTC, datetime, timedelta

import polars as pl

from smard_elt.ingestion.client import RAW_EXTRACT_SCHEMA, empty_extract_df
from smard_elt.ingestion.quality import validate_measurements

REF_TIME = datetime(2025, 6, 15, 12, 0, tzinfo=UTC)


def _make_row(
    *,
    ts: datetime | None = datetime(2025, 6, 15, 10, 0, tzinfo=UTC),
    raw_ts_ms: int | None = 1749981600000,
    filter_id: int = 4068,
    series_name: str = "photovoltaics",
    category: str = "generation",
    region: str = "DE",
    resolution: str = "hour",
    unit: str = "MWh",
    value: float | None = 1234.5,
) -> dict[str, object]:
    return {
        "raw_timestamp_ms": raw_ts_ms,
        "timestamp_utc": ts,
        "filter_id": filter_id,
        "series_name": series_name,
        "category": category,
        "region": region,
        "resolution": resolution,
        "unit": unit,
        "value": value,
    }


def test_validate_accepts_valid_generation_consumption_and_negative_price() -> None:
    rows = [
        _make_row(value=15000.0),
        _make_row(
            ts=datetime(2025, 6, 15, 11, 0, tzinfo=UTC),
            raw_ts_ms=1749985200000,
            filter_id=410,
            series_name="total_grid_load",
            category="consumption",
            region="DE",
            unit="MWh",
            value=54321.0,
        ),
        _make_row(
            ts=datetime(2025, 6, 15, 11, 0, tzinfo=UTC),
            raw_ts_ms=1749985200000,
            filter_id=4169,
            series_name="day_ahead_price",
            category="price",
            region="DE-LU",
            unit="EUR/MWh",
            value=-45.5,
        ),
    ]
    df = pl.DataFrame(rows, schema=RAW_EXTRACT_SCHEMA)

    result = validate_measurements(df, reference_time=REF_TIME)

    assert result.total_rows == 3
    assert result.valid_rows == 3
    assert result.quarantined_rows == 0
    assert result.valid_df.height == 3
    assert result.quarantine_df.height == 0


def test_validate_quarantines_dirty_records_and_keeps_valid_ones() -> None:
    future_ts = REF_TIME + timedelta(hours=72)
    rows = [
        # Valid row
        _make_row(value=500.0),
        # Null value
        _make_row(
            ts=datetime(2025, 6, 15, 11, 0, tzinfo=UTC),
            raw_ts_ms=1749985200000,
            value=None,
        ),
        # Null timestamp
        _make_row(ts=None, raw_ts_ms=None, value=100.0),
        # Negative generation
        _make_row(
            ts=datetime(2025, 6, 15, 12, 0, tzinfo=UTC),
            raw_ts_ms=1749988800000,
            value=-10.0,
        ),
        # Price below -500
        _make_row(
            ts=datetime(2025, 6, 15, 12, 0, tzinfo=UTC),
            raw_ts_ms=1749988800000,
            filter_id=4169,
            series_name="day_ahead_price",
            category="price",
            region="DE-LU",
            unit="EUR/MWh",
            value=-999.0,
        ),
        # Price above 4000
        _make_row(
            ts=datetime(2025, 6, 15, 13, 0, tzinfo=UTC),
            raw_ts_ms=1749992400000,
            filter_id=4169,
            series_name="day_ahead_price",
            category="price",
            region="DE-LU",
            unit="EUR/MWh",
            value=5000.0,
        ),
        # Unknown filter_id
        _make_row(
            ts=datetime(2025, 6, 15, 14, 0, tzinfo=UTC),
            raw_ts_ms=1749996000000,
            filter_id=9999,
            value=50.0,
        ),
        # NaN value
        _make_row(
            ts=datetime(2025, 6, 15, 15, 0, tzinfo=UTC),
            raw_ts_ms=1749999600000,
            value=float("nan"),
        ),
        # Inf value
        _make_row(
            ts=datetime(2025, 6, 15, 16, 0, tzinfo=UTC),
            raw_ts_ms=1750003200000,
            value=float("inf"),
        ),
        # Future timestamp > reference_time + 48h
        _make_row(
            ts=future_ts,
            raw_ts_ms=int(future_ts.timestamp() * 1000),
            value=200.0,
        ),
    ]
    df = pl.DataFrame(rows, schema=RAW_EXTRACT_SCHEMA)

    result = validate_measurements(df, reference_time=REF_TIME)
    second_run = validate_measurements(df, reference_time=REF_TIME)

    assert result.total_rows == 10
    assert result.valid_rows == 1
    assert result.quarantined_rows == 9
    assert (
        result.quarantine_df["record_hash"].to_list()
        == second_run.quarantine_df["record_hash"].to_list()
    )

    reasons = result.quarantine_df["failure_reason"].to_list()
    assert any("not_nullable" in r for r in reasons)
    assert any("in_range(0.0, 200000.0)" in r for r in reasons)
    assert any("in_range(-500.0, 4000.0)" in r for r in reasons)
    assert any("isin(" in r for r in reasons)
    assert any("is_finite" in r for r in reasons)
    assert any("less_than_or_equal_to" in r for r in reasons)

    for raw_json in result.quarantine_df["raw_payload"].to_list():
        parsed = json.loads(raw_json)
        assert isinstance(parsed, dict)


def test_validate_deduplicates_within_batch_keeping_last() -> None:
    rows = [
        _make_row(value=100.0),
        _make_row(value=250.0),
    ]
    df = pl.DataFrame(rows, schema=RAW_EXTRACT_SCHEMA)

    result = validate_measurements(df, reference_time=REF_TIME)

    assert result.total_rows == 2
    assert result.valid_rows == 1
    assert result.quarantined_rows == 0
    assert result.valid_df["value"].to_list() == [250.0]


def test_validate_handles_empty_dataframe() -> None:
    result = validate_measurements(empty_extract_df(), reference_time=REF_TIME)

    assert result.total_rows == 0
    assert result.valid_rows == 0
    assert result.quarantined_rows == 0
    assert result.valid_df.height == 0
    assert result.quarantine_df.height == 0
