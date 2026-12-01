from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables or .env."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "smard_elt"
    postgres_user: str = "smard_app"
    postgres_password: str = "smard_dev_password"

    postgres_ro_user: str = "smard_ro"
    postgres_ro_password: str = "smard_ro_password"

    smard_base_url: str = "https://www.smard.de/app/chart_data"
    smard_region: str = "DE"

    log_level: str = "INFO"
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    @property
    def database_url(self) -> str:
        """Return SQLAlchemy connection URL for the read-write app user."""
        return (
            f"postgresql+psycopg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def ro_database_url(self) -> str:
        """Return SQLAlchemy connection URL for the read-only user."""
        return (
            f"postgresql+psycopg://{self.postgres_ro_user}:{self.postgres_ro_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()
