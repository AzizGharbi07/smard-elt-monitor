from pathlib import Path

from smard_elt.db.seed_sample import build_sample_dataframe
from smard_elt.ingestion.quality import validate_measurements

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_ROOT = PROJECT_ROOT / "dbt"


def test_seed_sample_dataframe_splits_valid_and_quarantined() -> None:
    df = build_sample_dataframe()
    result = validate_measurements(df)

    assert result.total_rows == 482
    assert result.valid_rows == 480
    assert result.quarantined_rows == 2

    reasons = result.quarantine_df["failure_reason"].to_list()
    assert any("not_nullable" in r for r in reasons)
    assert any("in_range(0.0, 200000.0)" in r for r in reasons)


def test_dbt_project_structure_exists() -> None:
    expected_paths = [
        DBT_ROOT / "dbt_project.yml",
        DBT_ROOT / "profiles.yml",
        DBT_ROOT / "macros" / "generate_schema_name.sql",
        DBT_ROOT / "models" / "staging" / "_sources.yml",
        DBT_ROOT / "models" / "staging" / "_staging.yml",
        DBT_ROOT / "models" / "staging" / "stg_smard_measurements.sql",
        DBT_ROOT / "models" / "staging" / "stg_ingestion_runs.sql",
        DBT_ROOT / "models" / "staging" / "stg_quarantine_records.sql",
        DBT_ROOT / "models" / "marts" / "_marts.yml",
        DBT_ROOT / "models" / "marts" / "mart_hourly_energy_mix.sql",
        DBT_ROOT / "models" / "marts" / "mart_daily_energy_summary.sql",
        DBT_ROOT / "models" / "marts" / "mart_data_quality_daily.sql",
        DBT_ROOT / "tests" / "assert_renewable_share_bounds.sql",
        DBT_ROOT / "tests" / "assert_non_negative_generation.sql",
        DBT_ROOT / "tests" / "assert_quarantine_rate_bounds.sql",
    ]
    for path in expected_paths:
        assert path.is_file(), f"Missing expected dbt file: {path}"
