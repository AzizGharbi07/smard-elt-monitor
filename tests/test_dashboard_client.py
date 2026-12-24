import httpx
import pytest

from smard_elt.dashboard.api_client import DashboardApiClient


def test_dashboard_api_client_calls_all_endpoints_and_params() -> None:
    seen: list[tuple[str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/api/v1/overview":
            return httpx.Response(200, json={"latest_run_status": "success"})
        return httpx.Response(200, json=[{"ok": True}])

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        DashboardApiClient(base_url="http://api.test:8000", http_client=http_client) as client,
    ):
        assert client.get_overview() == {"latest_run_status": "success"}
        assert client.get_hourly_energy(limit=48) == [{"ok": True}]
        assert client.get_daily_energy(limit=14) == [{"ok": True}]
        assert client.get_quality_daily(limit=7) == [{"ok": True}]
        assert client.get_ingestion_runs(limit=10) == [{"ok": True}]
        assert client.get_quarantine_records(limit=25, failure_type="null_value") == [{"ok": True}]
        assert client.get_quarantine_records(limit=25) == [{"ok": True}]

    assert seen == [
        ("/api/v1/overview", {}),
        ("/api/v1/energy/hourly", {"limit": "48"}),
        ("/api/v1/energy/daily", {"limit": "14"}),
        ("/api/v1/quality/daily", {"limit": "7"}),
        ("/api/v1/quality/runs", {"limit": "10"}),
        ("/api/v1/quality/quarantine", {"limit": "25", "failure_type": "null_value"}),
        ("/api/v1/quality/quarantine", {"limit": "25"}),
    ]


def test_dashboard_api_client_raises_on_http_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"detail": "db down"})

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        DashboardApiClient(base_url="http://api.test:8000", http_client=http_client) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        client.get_overview()
