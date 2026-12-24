from datetime import date
from functools import lru_cache
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from smard_elt.config import settings
from smard_elt.db.schema import get_engine


@lru_cache(maxsize=1)
def get_ro_engine() -> Engine:
    """Return a cached SQLAlchemy engine connected with the read-only smard_ro role."""
    return get_engine(settings.ro_database_url)


class AnalyticsRepository:
    """Read-only SQL repository serving dbt marts and staging observability views."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def check_connection(self) -> bool:
        """Verify database connectivity via a lightweight SELECT 1 query."""
        with self._engine.connect() as conn:
            return conn.execute(text("SELECT 1")).scalar() == 1

    def get_overview(self) -> dict[str, Any]:
        """Return headline KPIs across energy mix and pipeline health."""
        with self._engine.connect() as conn:
            latest_energy = (
                conn.execute(
                    text(
                        """
                        SELECT timestamp_utc, renewable_share_pct, day_ahead_price_eur_mwh
                        FROM marts.mart_hourly_energy_mix
                        ORDER BY timestamp_utc DESC
                        LIMIT 1
                        """
                    )
                )
                .mappings()
                .first()
            )
            recent_24h = (
                conn.execute(
                    text(
                        """
                        SELECT
                            AVG(renewable_share_pct) AS avg_24h_renewable_share_pct,
                            AVG(day_ahead_price_eur_mwh) AS avg_24h_price_eur_mwh,
                            COALESCE(
                                SUM(CASE WHEN is_negative_price THEN 1 ELSE 0 END), 0
                            ) AS negative_price_hours_24h
                        FROM (
                            SELECT
                                renewable_share_pct,
                                day_ahead_price_eur_mwh,
                                is_negative_price
                            FROM marts.mart_hourly_energy_mix
                            ORDER BY timestamp_utc DESC
                            LIMIT 24
                        ) AS recent
                        """
                    )
                )
                .mappings()
                .first()
            )
            latest_run = (
                conn.execute(
                    text(
                        """
                        SELECT status, started_at
                        FROM staging.stg_ingestion_runs
                        ORDER BY started_at DESC
                        LIMIT 1
                        """
                    )
                )
                .mappings()
                .first()
            )
            recent_quarantine = (
                conn.execute(
                    text(
                        """
                        SELECT COALESCE(SUM(records_quarantined), 0) AS quarantined_records_7d
                        FROM (
                            SELECT records_quarantined
                            FROM marts.mart_data_quality_daily
                            ORDER BY run_date_utc DESC
                            LIMIT 7
                        ) AS recent_quality
                        """
                    )
                )
                .mappings()
                .first()
            )

        return {
            "latest_timestamp_utc": latest_energy["timestamp_utc"] if latest_energy else None,
            "latest_renewable_share_pct": (
                latest_energy["renewable_share_pct"] if latest_energy else None
            ),
            "latest_price_eur_mwh": (
                latest_energy["day_ahead_price_eur_mwh"] if latest_energy else None
            ),
            "avg_24h_renewable_share_pct": (
                recent_24h["avg_24h_renewable_share_pct"] if recent_24h else None
            ),
            "avg_24h_price_eur_mwh": recent_24h["avg_24h_price_eur_mwh"] if recent_24h else None,
            "negative_price_hours_24h": (
                int(recent_24h["negative_price_hours_24h"]) if recent_24h else 0
            ),
            "latest_run_status": latest_run["status"] if latest_run else None,
            "latest_run_at": latest_run["started_at"] if latest_run else None,
            "quarantined_records_7d": (
                int(recent_quarantine["quarantined_records_7d"]) if recent_quarantine else 0
            ),
        }

    def get_hourly_energy_mix(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 168,
    ) -> list[dict[str, Any]]:
        """Query hourly energy mix ordered chronologically (selecting the most recent window)."""
        clauses: list[str] = []
        params: dict[str, Any] = {"limit": limit}
        if start_date is not None:
            clauses.append("date_utc >= :start_date")
            params["start_date"] = start_date
        if end_date is not None:
            clauses.append("date_utc <= :end_date")
            params["end_date"] = end_date

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = text(
            f"""
            SELECT *
            FROM (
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
                    renewable_share_pct,
                    net_generation_balance_mwh,
                    is_negative_price,
                    rolling_24h_avg_price_eur_mwh,
                    rolling_24h_renewable_share_pct,
                    price_change_1h_eur_mwh
                FROM marts.mart_hourly_energy_mix
                {where_sql}
                ORDER BY timestamp_utc DESC
                LIMIT :limit
            ) AS recent
            ORDER BY timestamp_utc ASC
            """
        )
        with self._engine.connect() as conn:
            return [dict(row) for row in conn.execute(query, params).mappings().all()]

    def get_daily_energy_summary(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        """Query daily energy summary KPIs ordered chronologically."""
        clauses: list[str] = []
        params: dict[str, Any] = {"limit": limit}
        if start_date is not None:
            clauses.append("date_utc >= :start_date")
            params["start_date"] = start_date
        if end_date is not None:
            clauses.append("date_utc <= :end_date")
            params["end_date"] = end_date

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = text(
            f"""
            SELECT *
            FROM (
                SELECT
                    date_utc,
                    hours_observed,
                    total_generation_mwh,
                    total_renewable_mwh,
                    total_conventional_mwh,
                    wind_total_mwh,
                    solar_total_mwh,
                    total_grid_load_mwh,
                    renewable_share_pct,
                    avg_price_eur_mwh,
                    min_price_eur_mwh,
                    max_price_eur_mwh,
                    negative_price_hours,
                    rolling_7d_renewable_share_pct,
                    wow_price_delta_eur_mwh
                FROM marts.mart_daily_energy_summary
                {where_sql}
                ORDER BY date_utc DESC
                LIMIT :limit
            ) AS recent
            ORDER BY date_utc ASC
            """
        )
        with self._engine.connect() as conn:
            return [dict(row) for row in conn.execute(query, params).mappings().all()]

    def get_quality_daily(self, limit: int = 30) -> list[dict[str, Any]]:
        """Query daily pipeline reliability and quarantine breakdown ordered chronologically."""
        query = text(
            """
            SELECT *
            FROM (
                SELECT
                    run_date_utc,
                    total_runs,
                    successful_runs,
                    failed_runs,
                    records_extracted,
                    records_valid,
                    records_quarantined,
                    quarantine_rate_pct,
                    avg_run_duration_seconds,
                    null_value_errors,
                    out_of_range_errors,
                    other_errors
                FROM marts.mart_data_quality_daily
                ORDER BY run_date_utc DESC
                LIMIT :limit
            ) AS recent
            ORDER BY run_date_utc ASC
            """
        )
        with self._engine.connect() as conn:
            return [dict(row) for row in conn.execute(query, {"limit": limit}).mappings().all()]

    def get_ingestion_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        """Query recent ingestion runs ordered newest first."""
        query = text(
            """
            SELECT
                run_id::text AS run_id,
                started_at,
                finished_at,
                duration_seconds,
                status,
                series_requested,
                records_extracted,
                records_valid,
                records_quarantined,
                quarantine_rate_pct,
                error_message
            FROM staging.stg_ingestion_runs
            ORDER BY started_at DESC
            LIMIT :limit
            """
        )
        with self._engine.connect() as conn:
            return [dict(row) for row in conn.execute(query, {"limit": limit}).mappings().all()]

    def get_quarantine_records(
        self,
        limit: int = 50,
        failure_type: str | None = None,
    ) -> list[dict[str, Any]]:
        """Query recent quarantined records ordered newest first with optional failure filter."""
        clauses: list[str] = []
        params: dict[str, Any] = {"limit": limit}
        if failure_type:
            clauses.append("failure_type = :failure_type")
            params["failure_type"] = failure_type

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = text(
            f"""
            SELECT
                quarantine_id,
                record_hash,
                run_id::text AS run_id,
                quarantined_at,
                filter_id,
                series_name,
                region,
                resolution,
                raw_timestamp_ms,
                raw_value,
                failure_reason,
                failure_type
            FROM staging.stg_quarantine_records
            {where_sql}
            ORDER BY quarantined_at DESC
            LIMIT :limit
            """
        )
        with self._engine.connect() as conn:
            return [dict(row) for row in conn.execute(query, params).mappings().all()]
