import os
from types import TracebackType
from typing import Any

import httpx


class DashboardApiClient:
    """Thin httpx client used by the Streamlit monitoring dashboard."""

    def __init__(
        self,
        base_url: str | None = None,
        http_client: httpx.Client | None = None,
        timeout: float = 10.0,
    ) -> None:
        raw_url = base_url or os.getenv("API_BASE_URL", "http://localhost:8000")
        self.base_url = raw_url.rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(base_url=self.base_url, timeout=timeout)

    def __enter__(self) -> "DashboardApiClient":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP client if owned by this instance."""
        if self._owns_client:
            self._client.close()

    def _get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = path if self._owns_client else f"{self.base_url}{path}"
        response = self._client.get(url, params=params)
        response.raise_for_status()
        return response.json()

    def get_overview(self) -> dict[str, Any]:
        """Fetch top-level overview KPIs."""
        return self._get_json("/api/v1/overview")

    def get_hourly_energy(self, limit: int = 168) -> list[dict[str, Any]]:
        """Fetch hourly electricity generation mix and spot prices."""
        return self._get_json("/api/v1/energy/hourly", params={"limit": limit})

    def get_daily_energy(self, limit: int = 30) -> list[dict[str, Any]]:
        """Fetch daily energy summary metrics."""
        return self._get_json("/api/v1/energy/daily", params={"limit": limit})

    def get_quality_daily(self, limit: int = 30) -> list[dict[str, Any]]:
        """Fetch daily pipeline reliability and quarantine counts."""
        return self._get_json("/api/v1/quality/daily", params={"limit": limit})

    def get_ingestion_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        """Fetch recent ingestion run logs."""
        return self._get_json("/api/v1/quality/runs", params={"limit": limit})

    def get_quarantine_records(
        self,
        limit: int = 50,
        failure_type: str | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch recent quarantined records, optionally filtered by failure_type."""
        params: dict[str, Any] = {"limit": limit}
        if failure_type:
            params["failure_type"] = failure_type
        return self._get_json("/api/v1/quality/quarantine", params=params)
