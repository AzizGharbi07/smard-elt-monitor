# SMARD ELT Pipeline & Data Quality Monitor

Automated ELT pipeline, data quality gate, dbt analytics models, FastAPI service, and Streamlit monitoring dashboard for German electricity generation, consumption, and spot prices ([Bundesnetzagentur SMARD](https://www.smard.de/)).

## Architecture

```mermaid
flowchart LR
    SMARD["SMARD Public API"] --> Extract["Polars Extractor"]
    Extract --> Validate["Pandera Quality Gate"]
    Validate -->|Valid| Raw["PostgreSQL (raw)"]
    Validate -->|Invalid| Quarantine["PostgreSQL (quarantine)"]
    Raw --> dbt["dbt-postgres (staging -> marts)"]
    dbt --> API["FastAPI"]
    dbt --> UI["Streamlit Monitor"]
```

## Quickstart

```bash
cp .env.example .env
docker compose up -d
```

## Development

```bash
uv sync --dev
uv run ruff check .
uv run pytest
```
