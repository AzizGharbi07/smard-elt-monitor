import json
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import httpx
import polars as pl
import pytest
from sqlalchemy.dialects import postgresql

from smard_elt.ingestion import loader, pipeline
from smard_elt.ingestion.catalog import SeriesSpec
from smard_elt.ingestion.client import SmardClient
from smard_elt.ingestion.loader import build_measurements_upsert_stmt, build_quarantine_upsert_stmt

REF_TIME = datetime(2025, 1, 2, 0, 0, tzinfo=UTC)
SOLAR_SPEC = SeriesSpec(4068, "photovoltaics", "generation", "MWh", "DE")
PRICE_SPEC = SeriesSpec(4169, "day_ahead_price", "price", "EUR/MWh", "DE-LU")


class FakeEngine:
    """Minimal Engine stub supporting engine.begin() context manager."""

    @contextmanager
    def begin(self):
        yield object()


class InMemoryStore:
    """In-memory sink simulating idempotent Postgres upserts and run tracking."""

    def __init__(self) -> None:
        self.runs: dict[uuid.UUID, dict[str, Any]] = {}
        self.measurements: dict[tuple[Any, ...], dict[str, Any]] = {}
        self.quarantine: dict[str, dict[str, Any]] = {}


def _install_fake_loader(monkeypatch: pytest.MonkeyPatch, store: InMemoryStore) -> None:
    monkeypatch.setattr(pipeline, "ensure_tables", lambda engine: None)

    def fake_start_run(conn: Any, series_requested: int) -> uuid.UUID:
        run_id = uuid.uuid4()
        store.runs[run_id] = {"status": "running", "series_requested": series_requested}
        return run_id

    def fake_finish_run(
        conn: Any,
        run_id: uuid.UUID,
        status: str,
        records_extracted: int,
        records_valid: int,
        records_quarantined: int,
        error_message: str | None = None,
    ) -> None:
        store.runs[run_id].update(
            {
                "status": status,
                "records_extracted": records_extracted,
                "records_valid": records_valid,
                "records_quarantined": records_quarantined,
                "error_message": error_message,
            }
        )

    def fake_upsert_measurements(conn: Any, valid_df: pl.DataFrame, run_id: uuid.UUID) -> int:
        rows = valid_df.to_dicts()
        for row in rows:
            pk = (row["timestamp_utc"], row["filter_id"], row["region"], row["resolution"])
            store.measurements[pk] = {**row, "run_id": run_id}
        return len(rows)

    def fake_upsert_quarantine(conn: Any, quarantine_df: pl.DataFrame, run_id: uuid.UUID) -> int:
        rows = quarantine_df.to_dicts()
        for row in rows:
            payload = row["raw_payload"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            store.quarantine[row["record_hash"]] = {**row, "raw_payload": payload, "run_id": run_id}
        return len(rows)

    monkeypatch.setattr(loader, "start_run", fake_start_run)
    monkeypatch.setattr(loader, "finish_run", fake_finish_run)
    monkeypatch.setattr(loader, "upsert_measurements", fake_upsert_measurements)
    monkeypatch.setattr(loader, "upsert_quarantine", fake_upsert_quarantine)


def test_upsert_statements_compile_with_on_conflict_do_update() -> None:
    dialect = postgresql.dialect()
    m_stmt = build_measurements_upsert_stmt(
        [
            {
                "timestamp_utc": REF_TIME,
                "filter_id": 4068,
                "series_name": "photovoltaics",
                "category": "generation",
                "region": "DE",
                "resolution": "hour",
                "unit": "MWh",
                "value": 100.0,
                "run_id": uuid.uuid4(),
            }
        ]
    )
    m_sql = str(m_stmt.compile(dialect=dialect))
    assert "INSERT INTO raw.smard_measurements" in m_sql
    assert "ON CONFLICT (timestamp_utc, filter_id, region, resolution) DO UPDATE SET" in m_sql

    q_stmt = build_quarantine_upsert_stmt(
        [
            {
                "record_hash": "abc123",
                "run_id": uuid.uuid4(),
                "filter_id": 4068,
                "series_name": "photovoltaics",
                "region": "DE",
                "resolution": "hour",
                "raw_timestamp_ms": 1735689600000,
                "raw_value": -10.0,
                "failure_reason": "negative",
                "raw_payload": {"value": -10.0},
            }
        ]
    )
    q_sql = str(q_stmt.compile(dialect=dialect))
    assert "INSERT INTO quarantine.smard_rejected_records" in q_sql
    assert "ON CONFLICT (record_hash) DO UPDATE SET" in q_sql


def test_pipeline_end_to_end_and_idempotent_rerun(monkeypatch: pytest.MonkeyPatch) -> None:
    store = InMemoryStore()
    _install_fake_loader(monkeypatch, store)

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/4068/DE/index_hour.json"):
            return httpx.Response(200, json={"timestamps": [1735689600000]})
        if url.endswith("/4068/DE/4068_DE_hour_1735689600000.json"):
            return httpx.Response(
                200,
                json={
                    "series": [
                        [1735689600000, 150.0],  # valid
                        [1735693200000, -25.0],  # invalid negative generation
                        [1735696800000, None],  # invalid null value
                    ]
                },
            )
        if url.endswith("/4169/DE-LU/index_hour.json"):
            return httpx.Response(200, json={"timestamps": [1735689600000]})
        if url.endswith("/4169/DE-LU/4169_DE-LU_hour_1735689600000.json"):
            return httpx.Response(
                200,
                json={
                    "series": [
                        [1735689600000, -12.5],  # valid negative spot price
                    ]
                },
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        SmardClient(
            base_url="https://smard.test/app/chart_data", http_client=http_client
        ) as client,
    ):
        summary1 = pipeline.run_ingestion_pipeline(
            engine=FakeEngine(),  # type: ignore[arg-type]
            client=client,
            series_list=[SOLAR_SPEC, PRICE_SPEC],
            chunks=1,
            reference_time=REF_TIME,
        )
        summary2 = pipeline.run_ingestion_pipeline(
            engine=FakeEngine(),  # type: ignore[arg-type]
            client=client,
            series_list=[SOLAR_SPEC, PRICE_SPEC],
            chunks=1,
            reference_time=REF_TIME,
        )

    assert summary1.status == "success"
    assert summary1.series_requested == 2
    assert summary1.records_extracted == 4
    assert summary1.records_valid == 2
    assert summary1.records_quarantined == 2

    assert summary2.records_valid == 2
    assert summary2.records_quarantined == 2
    # Idempotent: re-running does not create duplicate keys in measurements or quarantine
    assert len(store.measurements) == 2
    assert len(store.quarantine) == 2
    assert len(store.runs) == 2


def test_pipeline_marks_run_failed_on_extraction_error(monkeypatch: pytest.MonkeyPatch) -> None:
    store = InMemoryStore()
    _install_fake_loader(monkeypatch, store)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        SmardClient(
            base_url="https://smard.test/app/chart_data",
            http_client=http_client,
            max_retries=1,
            backoff_seconds=0.0,
        ) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        pipeline.run_ingestion_pipeline(
            engine=FakeEngine(),  # type: ignore[arg-type]
            client=client,
            series_list=[SOLAR_SPEC],
            chunks=1,
            reference_time=REF_TIME,
        )

    assert len(store.runs) == 1
    run_record = next(iter(store.runs.values()))
    assert run_record["status"] == "failed"
    assert run_record["error_message"] is not None


def test_upsert_functions_accept_uuid_run_id_and_batch() -> None:
    executed_stmts: list[Any] = []

    class StubConn:
        def execute(self, stmt: Any) -> None:
            executed_stmts.append(stmt)

    run_id = uuid.uuid4()
    valid_df = pl.DataFrame(
        [
            {
                "timestamp_utc": REF_TIME,
                "filter_id": 4068,
                "series_name": "photovoltaics",
                "category": "generation",
                "region": "DE",
                "resolution": "hour",
                "unit": "MWh",
                "value": 120.0,
            },
            {
                "timestamp_utc": datetime(2025, 1, 2, 1, 0, tzinfo=UTC),
                "filter_id": 4068,
                "series_name": "photovoltaics",
                "category": "generation",
                "region": "DE",
                "resolution": "hour",
                "unit": "MWh",
                "value": 180.0,
            },
        ]
    )
    quarantine_df = pl.DataFrame(
        [
            {
                "record_hash": "hash1",
                "filter_id": 4068,
                "series_name": "photovoltaics",
                "region": "DE",
                "resolution": "hour",
                "raw_timestamp_ms": 1735776000000,
                "raw_value": -10.0,
                "failure_reason": "value: in_range",
                "raw_payload": json.dumps({"value": -10.0}),
            }
        ]
    )

    conn = StubConn()
    m_count = loader.upsert_measurements(conn, valid_df, run_id, batch_size=1)  # type: ignore[arg-type]
    q_count = loader.upsert_quarantine(conn, quarantine_df, run_id, batch_size=1)  # type: ignore[arg-type]

    assert m_count == 2
    assert q_count == 1
    # 2 batched measurement statements + 1 quarantine statement
    assert len(executed_stmts) == 3

    dialect = postgresql.dialect()
    m_sql = str(executed_stmts[0].compile(dialect=dialect))
    q_sql = str(executed_stmts[2].compile(dialect=dialect))
    assert "INSERT INTO raw.smard_measurements" in m_sql
    assert "INSERT INTO quarantine.smard_rejected_records" in q_sql

    m_params = executed_stmts[0].compile(dialect=dialect).params
    q_params = executed_stmts[2].compile(dialect=dialect).params
    assert run_id in m_params.values()
    assert run_id in q_params.values()
    assert {"value": -10.0} in q_params.values()
