from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Double,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    PrimaryKeyConstraint,
    Table,
    Text,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.engine import Engine
from sqlalchemy.sql import func

from smard_elt.config import settings

metadata = MetaData()

raw_ingestion_runs = Table(
    "ingestion_runs",
    metadata,
    Column("run_id", UUID(as_uuid=True), primary_key=True),
    Column("started_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("finished_at", DateTime(timezone=True), nullable=True),
    Column("status", Text, nullable=False),
    Column("series_requested", Integer, nullable=False),
    Column("records_extracted", Integer, nullable=False, server_default=text("0")),
    Column("records_valid", Integer, nullable=False, server_default=text("0")),
    Column("records_quarantined", Integer, nullable=False, server_default=text("0")),
    Column("error_message", Text, nullable=True),
    schema="raw",
)

raw_smard_measurements = Table(
    "smard_measurements",
    metadata,
    Column("timestamp_utc", DateTime(timezone=True), nullable=False),
    Column("filter_id", Integer, nullable=False),
    Column("series_name", Text, nullable=False),
    Column("category", Text, nullable=False),
    Column("region", Text, nullable=False),
    Column("resolution", Text, nullable=False),
    Column("unit", Text, nullable=False),
    Column("value", Double, nullable=False),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column(
        "run_id",
        UUID(as_uuid=True),
        ForeignKey("raw.ingestion_runs.run_id"),
        nullable=False,
    ),
    PrimaryKeyConstraint("timestamp_utc", "filter_id", "region", "resolution"),
    Index("idx_smard_measurements_filter_ts", "filter_id", text("timestamp_utc DESC")),
    Index("idx_smard_measurements_ingested_at", text("ingested_at DESC")),
    schema="raw",
)

quarantine_smard_rejected_records = Table(
    "smard_rejected_records",
    metadata,
    Column("id", BigInteger, primary_key=True, autoincrement=True),
    Column("record_hash", Text, nullable=False, unique=True),
    Column(
        "run_id",
        UUID(as_uuid=True),
        ForeignKey("raw.ingestion_runs.run_id"),
        nullable=False,
    ),
    Column("quarantined_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("filter_id", Integer, nullable=True),
    Column("series_name", Text, nullable=True),
    Column("region", Text, nullable=True),
    Column("resolution", Text, nullable=True),
    Column("raw_timestamp_ms", BigInteger, nullable=True),
    Column("raw_value", Double, nullable=True),
    Column("failure_reason", Text, nullable=False),
    Column("raw_payload", JSONB, nullable=False),
    Index("idx_quarantine_run_id", "run_id"),
    Index("idx_quarantine_at", text("quarantined_at DESC")),
    schema="quarantine",
)


def get_engine(database_url: str | None = None) -> Engine:
    """Create a SQLAlchemy engine for PostgreSQL."""
    return create_engine(database_url or settings.database_url, pool_pre_ping=True)


def ensure_tables(engine: Engine) -> None:
    """Create required schemas and tables if they do not already exist."""
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS quarantine"))
    metadata.create_all(engine)
