from datetime import date
from typing import Annotated

from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from smard_elt import __version__
from smard_elt.api.repository import AnalyticsRepository, get_ro_engine
from smard_elt.api.schemas import (
    DailyEnergySummaryItem,
    DataQualityDailyItem,
    DbHealthResponse,
    HealthResponse,
    HourlyEnergyMixItem,
    IngestionRunItem,
    OverviewKPIsResponse,
    QuarantineRecordItem,
)
from smard_elt.logging import configure_logging, get_logger

configure_logging()
logger = get_logger(__name__)

app = FastAPI(
    title="SMARD ELT & Data Quality Monitor",
    version=__version__,
    description=(
        "Read-only analytics & data quality API for German electricity generation, "
        "consumption, and day-ahead spot prices."
    ),
)


def get_repository() -> AnalyticsRepository:
    """FastAPI dependency providing a read-only AnalyticsRepository."""
    return AnalyticsRepository(get_ro_engine())


RepoDep = Annotated[AnalyticsRepository, Depends(get_repository)]


@app.exception_handler(SQLAlchemyError)
async def sqlalchemy_exception_handler(request: Request, exc: SQLAlchemyError) -> JSONResponse:
    """Return HTTP 503 when PostgreSQL is unavailable or a query fails."""
    logger.error("database_query_failed", path=request.url.path, error=str(exc))
    return JSONResponse(
        status_code=503,
        content={"detail": "Analytics database unavailable."},
    )


@app.get("/health", tags=["system"], response_model=HealthResponse)
def health_check() -> HealthResponse:
    """Return service liveness status without querying external dependencies."""
    return HealthResponse(status="ok", version=__version__)


@app.get("/health/db", tags=["system"], response_model=DbHealthResponse)
def database_health_check(repo: RepoDep) -> DbHealthResponse:
    """Verify read-only connectivity to PostgreSQL."""
    repo.check_connection()
    return DbHealthResponse(status="ok", database="connected")


@app.get("/api/v1/overview", tags=["analytics"], response_model=OverviewKPIsResponse)
def get_overview(repo: RepoDep) -> OverviewKPIsResponse:
    """Return headline KPIs across electricity generation and ELT pipeline quality."""
    return OverviewKPIsResponse.model_validate(repo.get_overview())


@app.get("/api/v1/energy/hourly", tags=["analytics"], response_model=list[HourlyEnergyMixItem])
def get_hourly_energy(
    repo: RepoDep,
    start_date: date | None = None,
    end_date: date | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 168,
) -> list[HourlyEnergyMixItem]:
    """Return hourly German electricity generation mix and spot prices."""
    rows = repo.get_hourly_energy_mix(start_date=start_date, end_date=end_date, limit=limit)
    return [HourlyEnergyMixItem.model_validate(row) for row in rows]


@app.get("/api/v1/energy/daily", tags=["analytics"], response_model=list[DailyEnergySummaryItem])
def get_daily_energy(
    repo: RepoDep,
    start_date: date | None = None,
    end_date: date | None = None,
    limit: Annotated[int, Query(ge=1, le=365)] = 30,
) -> list[DailyEnergySummaryItem]:
    """Return daily electricity generation, renewable share, and price KPIs."""
    rows = repo.get_daily_energy_summary(start_date=start_date, end_date=end_date, limit=limit)
    return [DailyEnergySummaryItem.model_validate(row) for row in rows]


@app.get("/api/v1/quality/daily", tags=["quality"], response_model=list[DataQualityDailyItem])
def get_quality_daily(
    repo: RepoDep,
    limit: Annotated[int, Query(ge=1, le=365)] = 30,
) -> list[DataQualityDailyItem]:
    """Return daily ELT reliability and Pandera quarantine metrics."""
    rows = repo.get_quality_daily(limit=limit)
    return [DataQualityDailyItem.model_validate(row) for row in rows]


@app.get("/api/v1/quality/runs", tags=["quality"], response_model=list[IngestionRunItem])
def get_ingestion_runs(
    repo: RepoDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 20,
) -> list[IngestionRunItem]:
    """Return recent ingestion run audit logs."""
    rows = repo.get_ingestion_runs(limit=limit)
    return [IngestionRunItem.model_validate(row) for row in rows]


@app.get("/api/v1/quality/quarantine", tags=["quality"], response_model=list[QuarantineRecordItem])
def get_quarantine_records(
    repo: RepoDep,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    failure_type: str | None = None,
) -> list[QuarantineRecordItem]:
    """Return recent quarantined records with optional failure_type filtering."""
    rows = repo.get_quarantine_records(limit=limit, failure_type=failure_type)
    return [QuarantineRecordItem.model_validate(row) for row in rows]
