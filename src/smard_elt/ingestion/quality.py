import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pandera.polars as pa
import polars as pl

from smard_elt.ingestion.catalog import (
    VALID_CATEGORIES,
    VALID_FILTER_IDS,
    VALID_REGIONS,
    VALID_SERIES_NAMES,
    VALID_UNITS,
)
from smard_elt.logging import get_logger

logger = get_logger(__name__)

MIN_SMARD_TIMESTAMP = datetime(2015, 1, 1, tzinfo=UTC)
MAX_FUTURE_OFFSET = timedelta(hours=48)
VALID_RESOLUTIONS: frozenset[str] = frozenset({"hour", "quarterhour", "day"})

MEASUREMENT_COLUMNS: tuple[str, ...] = (
    "timestamp_utc",
    "filter_id",
    "series_name",
    "category",
    "region",
    "resolution",
    "unit",
    "value",
)

QUARANTINE_SCHEMA: dict[str, pl.DataType] = {
    "record_hash": pl.String(),
    "filter_id": pl.Int64(),
    "series_name": pl.String(),
    "region": pl.String(),
    "resolution": pl.String(),
    "raw_timestamp_ms": pl.Int64(),
    "raw_value": pl.Float64(),
    "failure_reason": pl.String(),
    "raw_payload": pl.String(),
}

CATEGORY_VALUE_BOUNDS: dict[str, tuple[float, float]] = {
    "generation": (0.0, 200_000.0),
    "consumption": (0.0, 200_000.0),
    "price": (-500.0, 4_000.0),
}


@dataclass(frozen=True)
class ValidationResult:
    """Output of the Pandera data quality gate."""

    valid_df: pl.DataFrame
    quarantine_df: pl.DataFrame
    total_rows: int
    valid_rows: int
    quarantined_rows: int


def _is_finite(data: pa.PolarsData) -> pl.LazyFrame:
    """Pandera Polars check verifying float values are neither NaN nor infinite."""
    return data.lazyframe.select(~(pl.col(data.key).is_nan() | pl.col(data.key).is_infinite()))


def _build_base_schema(reference_time: datetime) -> pa.DataFrameSchema:
    max_ts = reference_time + MAX_FUTURE_OFFSET
    return pa.DataFrameSchema(
        {
            "timestamp_utc": pa.Column(
                pl.Datetime("ms", "UTC"),
                checks=[pa.Check.ge(MIN_SMARD_TIMESTAMP), pa.Check.le(max_ts)],
                nullable=False,
            ),
            "filter_id": pa.Column(
                pl.Int64,
                checks=[pa.Check.isin(sorted(VALID_FILTER_IDS))],
                nullable=False,
            ),
            "series_name": pa.Column(
                pl.String,
                checks=[pa.Check.isin(sorted(VALID_SERIES_NAMES))],
                nullable=False,
            ),
            "category": pa.Column(
                pl.String,
                checks=[pa.Check.isin(sorted(VALID_CATEGORIES))],
                nullable=False,
            ),
            "region": pa.Column(
                pl.String,
                checks=[pa.Check.isin(sorted(VALID_REGIONS))],
                nullable=False,
            ),
            "resolution": pa.Column(
                pl.String,
                checks=[pa.Check.isin(sorted(VALID_RESOLUTIONS))],
                nullable=False,
            ),
            "unit": pa.Column(
                pl.String,
                checks=[pa.Check.isin(sorted(VALID_UNITS))],
                nullable=False,
            ),
            "value": pa.Column(
                pl.Float64,
                checks=[pa.Check(_is_finite, name="is_finite")],
                nullable=False,
            ),
        },
        strict=False,
    )


def _build_category_value_schema(low: float, high: float) -> pa.DataFrameSchema:
    return pa.DataFrameSchema(
        {
            "value": pa.Column(
                pl.Float64,
                checks=[pa.Check.between(low, high)],
                nullable=False,
            )
        }
    )


def _empty_valid_df() -> pl.DataFrame:
    return pl.DataFrame(
        schema={
            "timestamp_utc": pl.Datetime("ms", "UTC"),
            "filter_id": pl.Int64(),
            "series_name": pl.String(),
            "category": pl.String(),
            "region": pl.String(),
            "resolution": pl.String(),
            "unit": pl.String(),
            "value": pl.Float64(),
        }
    )


def _empty_quarantine_df() -> pl.DataFrame:
    return pl.DataFrame(schema=QUARANTINE_SCHEMA)


def _format_failure_reason(row: dict[str, Any]) -> str:
    col = row.get("column") or "schema"
    check = row.get("check") or "validation_error"
    case = row.get("failure_case")
    return f"{col}: {check} (got {case})"


def _collect_schema_errors(
    exc: pa.errors.SchemaErrors,
    index_map: dict[int, int] | None,
    total_rows: int,
    failures_by_row: dict[int, set[str]],
) -> bool:
    """Populate failures_by_row from SchemaErrors; return True if a schema-level error occurred."""
    schema_level_error = False
    for err_row in exc.failure_cases.to_dicts():
        reason = _format_failure_reason(err_row)
        raw_idx = err_row.get("index")
        if raw_idx is None:
            schema_level_error = True
            for row_idx in range(total_rows):
                failures_by_row.setdefault(row_idx, set()).add(reason)
        else:
            orig_idx = index_map[int(raw_idx)] if index_map is not None else int(raw_idx)
            failures_by_row.setdefault(orig_idx, set()).add(reason)
    return schema_level_error


def _json_safe_row(row: dict[str, Any]) -> str:
    """Serialize a raw extracted row into RFC 8259 compliant JSON for Postgres JSONB."""
    safe: dict[str, Any] = {}
    for key, val in row.items():
        if key == "_row_idx":
            continue
        if isinstance(val, datetime):
            safe[key] = val.isoformat()
        elif isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
            safe[key] = str(val)
        else:
            safe[key] = val
    return json.dumps(safe, sort_keys=True, allow_nan=False)


def _compute_record_hash(
    filter_id: int | None,
    region: str | None,
    resolution: str | None,
    raw_timestamp_ms: int | None,
    failure_reason: str,
) -> str:
    payload = f"{filter_id}|{region}|{resolution}|{raw_timestamp_ms}|{failure_reason}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def validate_measurements(
    df: pl.DataFrame,
    reference_time: datetime | None = None,
) -> ValidationResult:
    """Validate extracted SMARD records via Pandera and route invalid rows to quarantine."""
    if df.height == 0:
        return ValidationResult(
            valid_df=_empty_valid_df(),
            quarantine_df=_empty_quarantine_df(),
            total_rows=0,
            valid_rows=0,
            quarantined_rows=0,
        )

    ref_time = reference_time or datetime.now(UTC)
    if ref_time.tzinfo is None:
        ref_time = ref_time.replace(tzinfo=UTC)

    indexed_df = df.with_row_index("_row_idx")
    failures_by_row: dict[int, set[str]] = {}
    schema_level_error = False

    base_schema = _build_base_schema(ref_time)
    try:
        base_schema.validate(indexed_df.select(list(MEASUREMENT_COLUMNS)), lazy=True)
    except pa.errors.SchemaErrors as exc:
        schema_level_error = _collect_schema_errors(
            exc,
            index_map=None,
            total_rows=indexed_df.height,
            failures_by_row=failures_by_row,
        )

    if not schema_level_error:
        for category, (low, high) in CATEGORY_VALUE_BOUNDS.items():
            sub_df = indexed_df.filter(
                (pl.col("category") == category)
                & (~pl.col("_row_idx").is_in(list(failures_by_row.keys())))
            )
            if sub_df.height == 0:
                continue

            index_map = {pos: int(orig_idx) for pos, orig_idx in enumerate(sub_df["_row_idx"])}
            cat_schema = _build_category_value_schema(low, high)
            try:
                cat_schema.validate(sub_df.select(["value"]), lazy=True)
            except pa.errors.SchemaErrors as exc:
                _collect_schema_errors(
                    exc,
                    index_map=index_map,
                    total_rows=indexed_df.height,
                    failures_by_row=failures_by_row,
                )

    failed_indices = sorted(failures_by_row.keys())
    valid_raw_df = (
        indexed_df.filter(~pl.col("_row_idx").is_in(failed_indices))
        .select(list(MEASUREMENT_COLUMNS))
        .unique(
            subset=["timestamp_utc", "filter_id", "region", "resolution"],
            keep="last",
            maintain_order=True,
        )
    )

    quarantine_rows: list[dict[str, Any]] = []
    if failed_indices:
        failed_df = indexed_df.filter(pl.col("_row_idx").is_in(failed_indices))
        for row in failed_df.to_dicts():
            row_idx = int(row["_row_idx"])
            reason = "; ".join(sorted(failures_by_row[row_idx]))
            filter_id = row.get("filter_id")
            region = row.get("region")
            resolution = row.get("resolution")
            raw_timestamp_ms = row.get("raw_timestamp_ms")
            quarantine_rows.append(
                {
                    "record_hash": _compute_record_hash(
                        filter_id,
                        region,
                        resolution,
                        raw_timestamp_ms,
                        reason,
                    ),
                    "filter_id": filter_id,
                    "series_name": row.get("series_name"),
                    "region": region,
                    "resolution": resolution,
                    "raw_timestamp_ms": raw_timestamp_ms,
                    "raw_value": row.get("value"),
                    "failure_reason": reason,
                    "raw_payload": _json_safe_row(row),
                }
            )

    quarantine_df = (
        pl.DataFrame(quarantine_rows, schema=QUARANTINE_SCHEMA).unique(
            subset=["record_hash"],
            keep="last",
            maintain_order=True,
        )
        if quarantine_rows
        else _empty_quarantine_df()
    )

    result = ValidationResult(
        valid_df=valid_raw_df,
        quarantine_df=quarantine_df,
        total_rows=df.height,
        valid_rows=valid_raw_df.height,
        quarantined_rows=quarantine_df.height,
    )
    logger.info(
        "quality_gate_evaluated",
        total_rows=result.total_rows,
        valid_rows=result.valid_rows,
        quarantined_rows=result.quarantined_rows,
    )
    return result
