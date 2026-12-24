from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from smard_elt.api.main import app, get_repository

SAMPLE_TS = datetime(2025, 6, 15, 12, 0, tzinfo=UTC)
SAMPLE_DATE = date(2025, 6, 15)


class StubRepository:
    """Deterministic in-memory repository stub for FastAPI endpoint tests."""

    def __init__(self, fail_db: bool = False) -> None:
        self.fail_db = fail_db
        self.last_calls: list[tuple[str, dict[str, Any]]] = []

    def _maybe_fail(self) -> None:
        if self.fail_db:
            raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    def check_connection(self) -> bool:
        self._maybe_fail()
        self.last_calls.append(("check_connection", {}))
        return True

    def get_overview(self) -> dict[str, Any]:
        self._maybe_fail()
        self.last_calls.append(("get_overview", {}))
        return {
            "latest_timestamp_utc": SAMPLE_TS,
            "latest_renewable_share_pct": Decimal("62.50"),
            "latest_price_eur_mwh": Decimal("-15.50"),
            "avg_24h_renewable_share_pct": Decimal("58.10"),
            "avg_24h_price_eur_mwh": Decimal("42.30"),
            "negative_price_hours_24h": 2,
            "latest_run_status": "success",
            "latest_run_at": SAMPLE_TS,
            "quarantined_records_7d": 2,
        }

    def get_hourly_energy_mix(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 168,
    ) -> list[dict[str, Any]]:
        self._maybe_fail()
        self.last_calls.append(
            (
                "get_hourly_energy_mix",
                {"start_date": start_date, "end_date": end_date, "limit": limit},
            )
        )
        return [
            {
                "timestamp_utc": SAMPLE_TS,
                "timestamp_berlin": datetime(2025, 6, 15, 14, 0),
                "date_utc": SAMPLE_DATE,
                "hour_utc": 12,
                "biomass_mwh": 4200.0,
                "hydropower_mwh": 2100.0,
                "wind_offshore_mwh": 4500.0,
                "wind_onshore_mwh": 14000.0,
                "photovoltaics_mwh": 12100.0,
                "brown_coal_mwh": 6500.0,
                "hard_coal_mwh": 3800.0,
                "natural_gas_mwh": 5900.0,
                "total_renewable_mwh": 36900.0,
                "total_conventional_mwh": 16200.0,
                "total_generation_mwh": 53100.0,
                "total_grid_load_mwh": 52000.0,
                "day_ahead_price_eur_mwh": -15.5,
                "renewable_share_pct": Decimal("69.49"),
                "net_generation_balance_mwh": 1100.0,
                "is_negative_price": True,
                "rolling_24h_avg_price_eur_mwh": Decimal("41.20"),
                "rolling_24h_renewable_share_pct": Decimal("59.80"),
                "price_change_1h_eur_mwh": Decimal("-10.00"),
            }
        ]

    def get_daily_energy_summary(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        self._maybe_fail()
        self.last_calls.append(
            (
                "get_daily_energy_summary",
                {"start_date": start_date, "end_date": end_date, "limit": limit},
            )
        )
        return [
            {
                "date_utc": SAMPLE_DATE,
                "hours_observed": 24,
                "total_generation_mwh": Decimal("1200000.00"),
                "total_renewable_mwh": Decimal("750000.00"),
                "total_conventional_mwh": Decimal("450000.00"),
                "wind_total_mwh": Decimal("400000.00"),
                "solar_total_mwh": Decimal("200000.00"),
                "total_grid_load_mwh": Decimal("1150000.00"),
                "renewable_share_pct": Decimal("62.50"),
                "avg_price_eur_mwh": Decimal("42.00"),
                "min_price_eur_mwh": Decimal("-15.50"),
                "max_price_eur_mwh": Decimal("88.00"),
                "negative_price_hours": 2,
                "rolling_7d_renewable_share_pct": Decimal("60.00"),
                "wow_price_delta_eur_mwh": None,
            }
        ]

    def get_quality_daily(self, limit: int = 30) -> list[dict[str, Any]]:
        self._maybe_fail()
        self.last_calls.append(("get_quality_daily", {"limit": limit}))
        return [
            {
                "run_date_utc": SAMPLE_DATE,
                "total_runs": 1,
                "successful_runs": 1,
                "failed_runs": 0,
                "records_extracted": 482,
                "records_valid": 480,
                "records_quarantined": 2,
                "quarantine_rate_pct": Decimal("0.41"),
                "avg_run_duration_seconds": Decimal("1.23"),
                "null_value_errors": 1,
                "out_of_range_errors": 1,
                "other_errors": 0,
            }
        ]

    def get_ingestion_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        self._maybe_fail()
        self.last_calls.append(("get_ingestion_runs", {"limit": limit}))
        return [
            {
                "run_id": "11111111-1111-1111-1111-111111111111",
                "started_at": SAMPLE_TS,
                "finished_at": SAMPLE_TS,
                "duration_seconds": 1.23,
                "status": "success",
                "series_requested": 10,
                "records_extracted": 482,
                "records_valid": 480,
                "records_quarantined": 2,
                "quarantine_rate_pct": Decimal("0.41"),
                "error_message": None,
            }
        ]

    def get_quarantine_records(
        self,
        limit: int = 50,
        failure_type: str | None = None,
    ) -> list[dict[str, Any]]:
        self._maybe_fail()
        self.last_calls.append(
            ("get_quarantine_records", {"limit": limit, "failure_type": failure_type})
        )
        return [
            {
                "quarantine_id": 1,
                "record_hash": "abc123",
                "run_id": "11111111-1111-1111-1111-111111111111",
                "quarantined_at": SAMPLE_TS,
                "filter_id": 4068,
                "series_name": "photovoltaics",
                "region": "DE",
                "resolution": "hour",
                "raw_timestamp_ms": 1750000000000,
                "raw_value": None,
                "failure_reason": "value: not_nullable (got null)",
                "failure_type": "null_value",
            }
        ]


@pytest.fixture(autouse=True)
def _cleanup_overrides() -> Iterator[None]:
    yield
    app.dependency_overrides.clear()


def test_all_endpoints_return_expected_payloads() -> None:
    stub = StubRepository()
    app.dependency_overrides[get_repository] = lambda: stub
    client = TestClient(app)

    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/health/db").json() == {"status": "ok", "database": "connected"}

    overview = client.get("/api/v1/overview")
    assert overview.status_code == 200
    assert overview.json()["negative_price_hours_24h"] == 2
    assert overview.json()["latest_price_eur_mwh"] == -15.5

    hourly = client.get("/api/v1/energy/hourly?start_date=2025-06-14&end_date=2025-06-15&limit=24")
    assert hourly.status_code == 200
    assert len(hourly.json()) == 1
    assert hourly.json()[0]["renewable_share_pct"] == 69.49
    assert (
        "get_hourly_energy_mix",
        {"start_date": date(2025, 6, 14), "end_date": date(2025, 6, 15), "limit": 24},
    ) in stub.last_calls

    daily = client.get("/api/v1/energy/daily?limit=7")
    assert daily.status_code == 200
    assert daily.json()[0]["hours_observed"] == 24

    quality_daily = client.get("/api/v1/quality/daily?limit=14")
    assert quality_daily.status_code == 200
    assert quality_daily.json()[0]["records_quarantined"] == 2

    runs = client.get("/api/v1/quality/runs?limit=5")
    assert runs.status_code == 200
    assert runs.json()[0]["status"] == "success"

    quarantine = client.get("/api/v1/quality/quarantine?limit=10&failure_type=null_value")
    assert quarantine.status_code == 200
    assert quarantine.json()[0]["failure_type"] == "null_value"
    assert (
        "get_quarantine_records",
        {"limit": 10, "failure_type": "null_value"},
    ) in stub.last_calls


def test_query_parameter_validation_rejects_invalid_limits() -> None:
    app.dependency_overrides[get_repository] = lambda: StubRepository()
    client = TestClient(app)

    assert client.get("/api/v1/energy/hourly?limit=0").status_code == 422
    assert client.get("/api/v1/energy/hourly?limit=5000").status_code == 422
    assert client.get("/api/v1/energy/daily?limit=500").status_code == 422
    assert client.get("/api/v1/quality/runs?limit=0").status_code == 422


def test_database_error_maps_to_http_503() -> None:
    app.dependency_overrides[get_repository] = lambda: StubRepository(fail_db=True)
    client = TestClient(app)

    res_db = client.get("/health/db")
    assert res_db.status_code == 503
    assert res_db.json() == {"detail": "Analytics database unavailable."}

    res_overview = client.get("/api/v1/overview")
    assert res_overview.status_code == 503
