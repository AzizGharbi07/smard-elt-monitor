import argparse
import time

from dbt.cli.main import dbtRunner

from smard_elt.db.schema import get_engine
from smard_elt.db.seed_sample import seed_sample_data
from smard_elt.ingestion.pipeline import PipelineSummary, run_ingestion_pipeline
from smard_elt.logging import configure_logging, get_logger

logger = get_logger(__name__)


def run_dbt_command(
    subcommand: str,
    project_dir: str = "dbt",
    profiles_dir: str = "dbt",
) -> None:
    """Invoke a dbt CLI command via dbtRunner and raise on failure."""
    runner = dbtRunner()
    result = runner.invoke(
        [subcommand, "--project-dir", project_dir, "--profiles-dir", profiles_dir]
    )
    if not result.success:
        detail = f": {result.exception}" if result.exception else ""
        raise RuntimeError(f"dbt {subcommand} failed{detail}")
    logger.info("dbt_command_succeeded", command=subcommand)


def run_full_elt(
    chunks: int = 2,
    resolution: str = "hour",
    seed_sample: bool = False,
    fallback_to_sample: bool = False,
    project_dir: str = "dbt",
    profiles_dir: str = "dbt",
) -> PipelineSummary:
    """Execute ingestion (or sample seed) followed by dbt run and dbt test."""
    engine = get_engine()

    if seed_sample:
        summary = seed_sample_data(engine=engine)
    else:
        try:
            summary = run_ingestion_pipeline(
                engine=engine,
                chunks=chunks,
                resolution=resolution,
            )
        except Exception as exc:
            if not fallback_to_sample:
                raise
            logger.warning(
                "live_ingestion_failed_falling_back_to_sample",
                error=str(exc),
            )
            summary = seed_sample_data(engine=engine)

    run_dbt_command("run", project_dir=project_dir, profiles_dir=profiles_dir)
    run_dbt_command("test", project_dir=project_dir, profiles_dir=profiles_dir)
    logger.info(
        "full_elt_completed",
        run_id=str(summary.run_id),
        records_valid=summary.records_valid,
        records_quarantined=summary.records_quarantined,
    )
    return summary


def main(argv: list[str] | None = None) -> None:
    """CLI entry point for end-to-end SMARD ELT orchestration."""
    parser = argparse.ArgumentParser(description="Run SMARD ELT ingestion + dbt models & tests.")
    parser.add_argument("--chunks", type=int, default=2, help="Latest chunks per series.")
    parser.add_argument(
        "--resolution",
        choices=["hour", "quarterhour", "day"],
        default="hour",
        help="SMARD time resolution.",
    )
    parser.add_argument(
        "--seed-sample",
        action="store_true",
        help="Skip live SMARD API and seed deterministic sample data instead.",
    )
    parser.add_argument(
        "--fallback-to-sample",
        action="store_true",
        help="Fall back to deterministic sample data if the live SMARD API fails.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=0,
        help="If > 0, repeat ELT execution on this interval instead of running once.",
    )
    args = parser.parse_args(argv)

    configure_logging()

    while True:
        run_full_elt(
            chunks=args.chunks,
            resolution=args.resolution,
            seed_sample=args.seed_sample,
            fallback_to_sample=args.fallback_to_sample,
        )
        if args.interval_seconds <= 0:
            break
        logger.info("elt_runner_sleeping", interval_seconds=args.interval_seconds)
        time.sleep(args.interval_seconds)


if __name__ == "__main__":
    main()
