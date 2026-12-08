import json
import uuid
from typing import Any

import polars as pl
from sqlalchemy import Connection, func, update
from sqlalchemy.dialects.postgresql import Insert, insert

from smard_elt.db.schema import (
    quarantine_smard_rejected_records,
    raw_ingestion_runs,
    raw_smard_measurements,
)


def start_run(conn: Connection, series_requested: int) -> uuid.UUID:
    """Insert a new running ingestion_runs record and return its run_id."""
    run_id = uuid.uuid4()
    conn.execute(
        insert(raw_ingestion_runs).values(
            run_id=run_id,
            status="running",
            series_requested=series_requested,
        )
    )
    return run_id


def finish_run(
    conn: Connection,
    run_id: uuid.UUID,
    status: str,
    records_extracted: int,
    records_valid: int,
    records_quarantined: int,
    error_message: str | None = None,
) -> None:
    """Finalize an ingestion_runs record with status and row counts."""
    conn.execute(
        update(raw_ingestion_runs)
        .where(raw_ingestion_runs.c.run_id == run_id)
        .values(
            finished_at=func.now(),
            status=status,
            records_extracted=records_extracted,
            records_valid=records_valid,
            records_quarantined=records_quarantined,
            error_message=error_message,
        )
    )


def build_measurements_upsert_stmt(rows: list[dict[str, Any]]) -> Insert:
    """Build an idempotent PostgreSQL INSERT ... ON CONFLICT DO UPDATE for raw measurements."""
    stmt = insert(raw_smard_measurements).values(rows)
    return stmt.on_conflict_do_update(
        index_elements=["timestamp_utc", "filter_id", "region", "resolution"],
        set_={
            "series_name": stmt.excluded.series_name,
            "category": stmt.excluded.category,
            "unit": stmt.excluded.unit,
            "value": stmt.excluded.value,
            "run_id": stmt.excluded.run_id,
            "ingested_at": func.now(),
        },
    )


def build_quarantine_upsert_stmt(rows: list[dict[str, Any]]) -> Insert:
    """Build an idempotent PostgreSQL INSERT ... ON CONFLICT DO UPDATE for quarantined rows."""
    stmt = insert(quarantine_smard_rejected_records).values(rows)
    return stmt.on_conflict_do_update(
        index_elements=["record_hash"],
        set_={
            "run_id": stmt.excluded.run_id,
            "raw_value": stmt.excluded.raw_value,
            "raw_payload": stmt.excluded.raw_payload,
            "quarantined_at": func.now(),
        },
    )


def upsert_measurements(
    conn: Connection,
    valid_df: pl.DataFrame,
    run_id: uuid.UUID,
    batch_size: int = 1000,
) -> int:
    """Upsert validated measurements into raw.smard_measurements in batches."""
    if valid_df.height == 0:
        return 0

    rows = valid_df.with_columns(pl.lit(run_id).alias("run_id")).to_dicts()
    for start in range(0, len(rows), batch_size):
        batch = rows[start : start + batch_size]
        conn.execute(build_measurements_upsert_stmt(batch))
    return len(rows)


def upsert_quarantine(
    conn: Connection,
    quarantine_df: pl.DataFrame,
    run_id: uuid.UUID,
    batch_size: int = 1000,
) -> int:
    """Upsert rejected records into quarantine.smard_rejected_records in batches."""
    if quarantine_df.height == 0:
        return 0

    rows = quarantine_df.to_dicts()
    for row in rows:
        row["run_id"] = run_id
        payload = row["raw_payload"]
        if isinstance(payload, str):
            row["raw_payload"] = json.loads(payload)

    for start in range(0, len(rows), batch_size):
        batch = rows[start : start + batch_size]
        conn.execute(build_quarantine_upsert_stmt(batch))
    return len(rows)
