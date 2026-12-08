import argparse
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy.engine import Engine

from smard_elt.db.schema import ensure_tables, get_engine
from smard_elt.ingestion import loader
from smard_elt.ingestion.catalog import DEFAULT_SERIES, SERIES_BY_NAME, SeriesSpec
from smard_elt.ingestion.client import SmardClient
from smard_elt.ingestion.quality import validate_measurements
from smard_elt.logging import configure_logging, get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class PipelineSummary:
    """Summary metrics produced by an ingestion pipeline execution."""

    run_id: uuid.UUID
    status: str
    series_requested: int
    records_extracted: int
    records_valid: int
    records_quarantined: int


def run_ingestion_pipeline(
    engine: Engine,
    client: SmardClient | None = None,
    series_list: Sequence[SeriesSpec] = DEFAULT_SERIES,
    chunks: int = 2,
    resolution: str = "hour",
    reference_time: datetime | None = None,
) -> PipelineSummary:
    """Execute extract -> Pandera quality gate -> idempotent Postgres load."""
    ensure_tables(engine)

    with engine.begin() as conn:
        run_id = loader.start_run(conn, series_requested=len(series_list))

    records_extracted = 0
    records_valid = 0
    records_quarantined = 0

    try:
        if client is not None:
            extracted_df = client.extract_all(
                series_list=series_list,
                chunks=chunks,
                resolution=resolution,
            )
        else:
            with SmardClient() as owned_client:
                extracted_df = owned_client.extract_all(
                    series_list=series_list,
                    chunks=chunks,
                    resolution=resolution,
                )

        records_extracted = extracted_df.height
        validation = validate_measurements(extracted_df, reference_time=reference_time)

        with engine.begin() as conn:
            records_valid = loader.upsert_measurements(conn, validation.valid_df, run_id)
            records_quarantined = loader.upsert_quarantine(conn, validation.quarantine_df, run_id)
            loader.finish_run(
                conn,
                run_id=run_id,
                status="success",
                records_extracted=records_extracted,
                records_valid=records_valid,
                records_quarantined=records_quarantined,
            )

        logger.info(
            "pipeline_run_completed",
            run_id=str(run_id),
            series_requested=len(series_list),
            records_extracted=records_extracted,
            records_valid=records_valid,
            records_quarantined=records_quarantined,
        )
        return PipelineSummary(
            run_id=run_id,
            status="success",
            series_requested=len(series_list),
            records_extracted=records_extracted,
            records_valid=records_valid,
            records_quarantined=records_quarantined,
        )
    except Exception as exc:
        with engine.begin() as conn:
            loader.finish_run(
                conn,
                run_id=run_id,
                status="failed",
                records_extracted=records_extracted,
                records_valid=records_valid,
                records_quarantined=records_quarantined,
                error_message=str(exc),
            )
        logger.error("pipeline_run_failed", run_id=str(run_id), error=str(exc))
        raise


def _parse_series_arg(raw_series: str | None) -> tuple[SeriesSpec, ...]:
    if not raw_series:
        return DEFAULT_SERIES
    selected: list[SeriesSpec] = []
    for item in raw_series.split(","):
        name = item.strip()
        if not name:
            continue
        if name not in SERIES_BY_NAME:
            available = ", ".join(sorted(SERIES_BY_NAME))
            raise ValueError(f"Unknown series '{name}'. Available: {available}")
        selected.append(SERIES_BY_NAME[name])
    return tuple(selected) or DEFAULT_SERIES


def main(argv: list[str] | None = None) -> None:
    """CLI entry point for running the SMARD ELT ingestion pipeline."""
    parser = argparse.ArgumentParser(description="Run SMARD ELT ingestion pipeline.")
    parser.add_argument("--chunks", type=int, default=2, help="Latest chunks per series.")
    parser.add_argument(
        "--resolution",
        choices=["hour", "quarterhour", "day"],
        default="hour",
        help="SMARD time resolution.",
    )
    parser.add_argument(
        "--series",
        type=str,
        default=None,
        help="Optional comma-separated series names (defaults to all configured series).",
    )
    args = parser.parse_args(argv)

    configure_logging()
    engine = get_engine()
    series_list = _parse_series_arg(args.series)
    run_ingestion_pipeline(
        engine=engine,
        series_list=series_list,
        chunks=args.chunks,
        resolution=args.resolution,
    )


if __name__ == "__main__":
    main()
