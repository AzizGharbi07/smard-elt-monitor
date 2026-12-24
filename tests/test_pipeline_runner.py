import uuid

import pytest

from smard_elt import pipeline_runner
from smard_elt.ingestion.pipeline import PipelineSummary


def _make_summary(valid: int = 10, quarantined: int = 1) -> PipelineSummary:
    return PipelineSummary(
        run_id=uuid.uuid4(),
        status="success",
        series_requested=10,
        records_extracted=valid + quarantined,
        records_valid=valid,
        records_quarantined=quarantined,
    )


def test_run_full_elt_executes_ingestion_then_dbt(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    expected = _make_summary()

    monkeypatch.setattr(pipeline_runner, "get_engine", lambda: object())

    def fake_ingest(**kwargs: object) -> PipelineSummary:
        calls.append("ingest")
        return expected

    def fake_dbt(subcommand: str, project_dir: str = "dbt", profiles_dir: str = "dbt") -> None:
        calls.append(f"dbt:{subcommand}")

    monkeypatch.setattr(pipeline_runner, "run_ingestion_pipeline", fake_ingest)
    monkeypatch.setattr(pipeline_runner, "run_dbt_command", fake_dbt)

    result = pipeline_runner.run_full_elt(chunks=2, resolution="hour")

    assert result == expected
    assert calls == ["ingest", "dbt:run", "dbt:test"]


def test_run_full_elt_falls_back_to_sample_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    fallback_summary = _make_summary(valid=480, quarantined=2)

    monkeypatch.setattr(pipeline_runner, "get_engine", lambda: object())

    def failing_ingest(**kwargs: object) -> PipelineSummary:
        calls.append("ingest_failed")
        raise RuntimeError("SMARD API offline")

    def fake_seed(engine: object = None) -> PipelineSummary:
        calls.append("seed_sample")
        return fallback_summary

    def fake_dbt(subcommand: str, project_dir: str = "dbt", profiles_dir: str = "dbt") -> None:
        calls.append(f"dbt:{subcommand}")

    monkeypatch.setattr(pipeline_runner, "run_ingestion_pipeline", failing_ingest)
    monkeypatch.setattr(pipeline_runner, "seed_sample_data", fake_seed)
    monkeypatch.setattr(pipeline_runner, "run_dbt_command", fake_dbt)

    result = pipeline_runner.run_full_elt(fallback_to_sample=True)

    assert result == fallback_summary
    assert calls == ["ingest_failed", "seed_sample", "dbt:run", "dbt:test"]


def test_run_full_elt_propagates_dbt_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pipeline_runner, "get_engine", lambda: object())
    monkeypatch.setattr(pipeline_runner, "seed_sample_data", lambda engine=None: _make_summary())

    def fake_dbt(subcommand: str, project_dir: str = "dbt", profiles_dir: str = "dbt") -> None:
        if subcommand == "test":
            raise RuntimeError("dbt test failed")

    monkeypatch.setattr(pipeline_runner, "run_dbt_command", fake_dbt)

    with pytest.raises(RuntimeError, match="dbt test failed"):
        pipeline_runner.run_full_elt(seed_sample=True)
