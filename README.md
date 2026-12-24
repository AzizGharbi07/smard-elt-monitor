# SMARD ELT Pipeline & Data Quality Monitor

[![CI](https://github.com/AzizGharbi07/smard-elt-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/AzizGharbi07/smard-elt-monitor/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![dbt](https://img.shields.io/badge/dbt--postgres-1.11-FF694B?logo=dbt&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115%2B-009688?logo=fastapi&logoColor=white)

An end-to-end, containerized ELT pipeline, Pandera data quality gate, dbt analytics layer, read-only FastAPI service, and Streamlit monitoring dashboard for German electricity generation, grid load, and DE-LU day-ahead spot prices from the public [Bundesnetzagentur SMARD](https://www.smard.de/) API.

---

## Problem Statement

Public energy time-series feeds are notoriously messy: future slots arrive as `null`, retries are required for transient `5xx`/`429` responses, duplicate timestamps appear across overlapping chunks, and German day-ahead electricity prices legitimately go **negative** during solar/wind peaks—so naive `value >= 0` checks silently corrupt analytics.

This project solves those issues with production-grade data engineering practices:

- **Idempotent ingestion:** Safe to re-run without duplicating rows (`ON CONFLICT DO UPDATE` on composite keys in `raw` and deterministic SHA-256 `record_hash` in `quarantine`).
- **Explicit quarantine gate:** Lazy `pandera.polars` validation routes malformed, null, non-finite, or out-of-range records into `quarantine.smard_rejected_records` with RFC 8259 JSON payloads instead of crashing the pipeline or dropping bad data silently.
- **Tested SQL modeling:** `dbt-postgres` transforms `raw` → `staging` (views) → `marts` (tables) with window-function KPIs (24h/7d rolling averages, 1h price lag, WoW delta), generic schema tests, and singular SQL domain assertions.
- **Least-privilege serving:** FastAPI connects strictly as the read-only `smard_ro` PostgreSQL role (enforced and tested in CI). This database also serves directly as the foundation for a downstream Guardrailed Text-to-SQL Agent project.
- **Zero-friction startup:** A single `docker compose up --build -d` command initializes PostgreSQL, ingests/transforms data (with automatic deterministic sample fallback if the SMARD API is unreachable), starts the API, and launches the dashboard.

---

## Architecture

```mermaid
flowchart LR
    SMARD["SMARD Public API<br/>(10 series, DE / DE-LU)"] --> Extract["Polars Extractor<br/>(httpx + backoff retries)"]
    Extract --> Gate["Pandera Quality Gate<br/>(lazy schema + domain bounds)"]
    Gate -->|Valid| Raw[("PostgreSQL<br/>raw.smard_measurements<br/>raw.ingestion_runs")]
    Gate -->|Invalid| Quarantine[("PostgreSQL<br/>quarantine.smard_rejected_records")]
    Raw --> Staging["dbt-postgres<br/>staging views"]
    Quarantine --> Staging
    Staging --> Marts[("PostgreSQL<br/>marts tables")]
    Marts -->|smard_ro read-only| API["FastAPI Service<br/>(:8000)"]
    Staging -->|smard_ro read-only| API
    API --> UI["Streamlit Monitor<br/>(:8501)"]
```

---

## Data Model & Quality Rules

### Tracked SMARD Series

| Filter ID | Series Name | Category | Unit | Region |
| --- | --- | --- | --- | --- |
| `4066` | `biomass` | `generation` | `MWh` | `DE` |
| `1226` | `hydropower` | `generation` | `MWh` | `DE` |
| `1225` | `wind_offshore` | `generation` | `MWh` | `DE` |
| `4067` | `wind_onshore` | `generation` | `MWh` | `DE` |
| `4068` | `photovoltaics` | `generation` | `MWh` | `DE` |
| `1223` | `brown_coal` | `generation` | `MWh` | `DE` |
| `4069` | `hard_coal` | `generation` | `MWh` | `DE` |
| `4071` | `natural_gas` | `generation` | `MWh` | `DE` |
| `410` | `total_grid_load` | `consumption` | `MWh` | `DE` |
| `4169` | `day_ahead_price` | `price` | `EUR/MWh` | `DE-LU` |

### Database Layers

| Schema | Object | Type | Purpose / Grain |
| --- | --- | --- | --- |
| `raw` | `ingestion_runs` | Table | Run audit log (`run_id` UUID PK, status, row counts, timestamps, error message) |
| `raw` | `smard_measurements` | Table | Validated raw records; PK `(timestamp_utc, filter_id, region, resolution)` |
| `quarantine` | `smard_rejected_records` | Table | Rejected rows with unique SHA-256 `record_hash`, failure reasons, and JSONB `raw_payload` |
| `staging` | `stg_smard_measurements` | View | Berlin local time, `energy_group` (`renewable`/`conventional`/`load`/`market`), MD5 key |
| `staging` | `stg_ingestion_runs` | View | Run duration (seconds) and daily quarantine rate (%) |
| `staging` | `stg_quarantine_records` | View | Normalized failure taxonomy (`null_value`, `non_finite`, `out_of_range`, `invalid_metadata`, `other`) |
| `marts` | `mart_hourly_energy_mix` | Table | Hourly pivoted generation mix, renewable share %, net balance, negative-price flag, 24h rolling avg & 1h price lag |
| `marts` | `mart_daily_energy_summary` | Table | Daily totals, wind/solar breakdown, min/avg/max prices, negative-price hours, 7d rolling share & WoW price delta |
| `marts` | `mart_data_quality_daily` | Table | Daily pipeline success/failure counts, quarantine rate %, and error-type breakdown |

### Pandera & dbt Quality Gates

- **Structural & metadata checks:** Non-null timestamps (`2015-01-01 UTC` to `now + 48h`), finite floats (rejects `NaN`/`Inf`), and catalog-allowlisted `filter_id`, `series_name`, `category`, `region`, `resolution`, and `unit`.
- **Category-specific bounds:**
  - `generation` / `consumption`: `[0.0, 200_000.0]` MWh
  - `price`: `[-500.0, 4_000.0]` EUR/MWh *(preserves valid negative German spot prices)*
- **Deduplication:** Intra-batch `(timestamp_utc, filter_id, region, resolution)` deduplication (`keep="last"`) prevents Postgres `CardinalityViolation` during batched upserts.
- **dbt tests:** Source & staging `unique`, `not_null`, and `accepted_values` tests plus 3 singular SQL assertions (`assert_renewable_share_bounds`, `assert_non_negative_generation`, `assert_quarantine_rate_bounds`).

---

## REST API Endpoints

Interactive OpenAPI docs are available at `http://localhost:8000/docs`.

| Method | Path | Query Params | Description |
| --- | --- | --- | --- |
| `GET` | `/health` | — | Lightweight service liveness check |
| `GET` | `/health/db` | — | Read-only PostgreSQL connectivity check (`503` on failure) |
| `GET` | `/api/v1/overview` | — | Headline KPIs (renewable share, spot price, 24h negative hours, latest run, 7d quarantined count) |
| `GET` | `/api/v1/energy/hourly` | `start_date`, `end_date`, `limit` (`1..1000`) | Hourly generation mix, load, spot price, and rolling metrics |
| `GET` | `/api/v1/energy/daily` | `start_date`, `end_date`, `limit` (`1..365`) | Daily energy mix and price summary KPIs |
| `GET` | `/api/v1/quality/daily` | `limit` (`1..365`) | Daily pipeline reliability and error-type breakdown |
| `GET` | `/api/v1/quality/runs` | `limit` (`1..200`) | Recent ingestion run audit logs |
| `GET` | `/api/v1/quality/quarantine` | `limit` (`1..500`), `failure_type` | Recent quarantined records with optional failure-type filter |

---

## Tech Stack & Engineering Tradeoffs

| Decision | Choice | Why / Tradeoff |
| --- | --- | --- |
| **Database** | PostgreSQL 16 (vs. DuckDB) | Slightly heavier than an embedded file, but enables real schema isolation, concurrent API access, and least-privilege roles (`smard_ro`) reused by a downstream Text-to-SQL agent. |
| **Validation** | `pandera.polars` + Quarantine Table | Rejecting an entire batch on one `null` breaks real-world energy feeds. Lazy row-level validation preserves valid data while making every bad record auditable. |
| **Transformations** | `dbt-postgres` (views → tables) | Keeps analytical SQL version-controlled, documented, and tested with `dbt test`. Custom `generate_schema_name` macro writes directly to `staging`/`marts` so default `smard_ro` privileges apply cleanly. |
| **Dashboard** | Streamlit + Altair via FastAPI | Decoupled from PostgreSQL (reads exclusively via FastAPI) so API contracts, caching, and read-only enforcement live in one place. |
| **Packaging & CI** | `uv` (`--frozen`) + GitHub Actions | Reproducible builds in Docker and CI; CI runs both `lint-and-test` (`ruff` + `pytest`) and `dbt-integration` (live Postgres 16 container + seeding + `dbt parse/run/test` + `smard_ro` privilege test + live FastAPI endpoint assertions). |

---

## Quickstart (One-Command Docker Compose)

```bash
cp .env.example .env
docker compose up --build -d
```

Services start in dependency order:
1. `postgres` — initializes `raw`, `staging`, `marts`, `quarantine` schemas, tables, and `smard_ro` role.
2. `elt-init` — runs `python -m smard_elt.pipeline_runner --chunks 2 --fallback-to-sample` (ingests live SMARD data, or seeds deterministic 48h sample + 2 dirty records if the API is unreachable), then executes `dbt run` and `dbt test`.
3. `api` — FastAPI service at **http://localhost:8000** (Swagger UI: **http://localhost:8000/docs**).
4. `dashboard` — Streamlit monitoring UI at **http://localhost:8501**.

To stop and remove containers:

```bash
docker compose down
```

*(Add `-v` to also reset the PostgreSQL volume.)*

---

## Local Development & CLI Usage

```bash
# Install dependencies (including dev tools)
uv sync --dev

# Lint, format check, and unit tests
uv run ruff check .
uv run ruff format --check .
uv run pytest -v

# Run live SMARD ingestion only
uv run python -m smard_elt.ingestion.pipeline --chunks 2 --resolution hour

# Seed deterministic 48h sample dataset (480 valid + 2 quarantined rows)
uv run python -m smard_elt.db.seed_sample

# Run full ELT (ingest + dbt run + dbt test)
uv run python -m smard_elt.pipeline_runner --chunks 2 --fallback-to-sample

# Run dbt commands directly
uv run dbt parse --project-dir dbt --profiles-dir dbt
uv run dbt run --project-dir dbt --profiles-dir dbt
uv run dbt test --project-dir dbt --profiles-dir dbt
```

---

## Project Structure

```text
.
├── .github/workflows/ci.yml        # lint-and-test + live Postgres dbt & API integration CI
├── db/init/
│   ├── 01_roles.sql                # Schemas & read-only smard_ro role + default grants
│   └── 02_tables.sql               # raw & quarantine tables, PKs, constraints, indexes
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── macros/generate_schema_name.sql
│   ├── models/
│   │   ├── staging/                # _sources.yml, _staging.yml, stg_*.sql views
│   │   └── marts/                  # _marts.yml, mart_*.sql tables
│   └── tests/                      # Singular SQL data quality assertions
├── src/smard_elt/
│   ├── config.py                   # Pydantic Settings (app & read-only DSNs)
│   ├── logging.py                  # Structured JSON logging via structlog
│   ├── pipeline_runner.py          # End-to-end ingest + dbtRunner orchestrator CLI
│   ├── db/                         # SQLAlchemy schema definitions & sample seeder
│   ├── ingestion/                  # SMARD catalog, Polars client, Pandera gate, loader, CLI
│   ├── api/                        # Pydantic schemas, read-only repository, FastAPI app
│   └── dashboard/                  # DashboardApiClient & Streamlit/Altair monitor UI
├── tests/                          # Unit & integration tests (23 tests)
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
└── uv.lock
```
