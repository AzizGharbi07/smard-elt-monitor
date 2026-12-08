from datetime import UTC, datetime

import httpx
import pytest

from smard_elt.ingestion.catalog import SeriesSpec
from smard_elt.ingestion.client import RAW_EXTRACT_SCHEMA, SmardClient

SOLAR_SPEC = SeriesSpec(4068, "photovoltaics", "generation", "MWh", "DE")
PRICE_SPEC = SeriesSpec(4169, "day_ahead_price", "price", "EUR/MWh", "DE-LU")


def test_extract_series_selects_latest_chunks_and_preserves_nulls() -> None:
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        url = str(request.url)
        if url.endswith("/4068/DE/index_hour.json"):
            return httpx.Response(200, json={"timestamps": [3000, 1000, 2000]})
        if url.endswith("/4068/DE/4068_DE_hour_2000.json"):
            return httpx.Response(
                200,
                json={"series": [[1735689600000, 120.5], [1735693200000, None]]},
            )
        if url.endswith("/4068/DE/4068_DE_hour_3000.json"):
            return httpx.Response(
                200,
                json={"series": [[1735696800000, 250], [None, 10.0]]},
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        SmardClient(
            base_url="https://smard.test/app/chart_data", http_client=http_client
        ) as client,
    ):
        df = client.extract_series(SOLAR_SPEC, chunks=2, resolution="hour")

    assert requested_urls == [
        "https://smard.test/app/chart_data/4068/DE/index_hour.json",
        "https://smard.test/app/chart_data/4068/DE/4068_DE_hour_2000.json",
        "https://smard.test/app/chart_data/4068/DE/4068_DE_hour_3000.json",
    ]
    assert dict(df.schema) == RAW_EXTRACT_SCHEMA
    assert df.height == 4
    assert df["value"].to_list() == [120.5, None, 250.0, 10.0]
    assert df["raw_timestamp_ms"].to_list() == [1735689600000, 1735693200000, 1735696800000, None]
    assert df["timestamp_utc"][0] == datetime(2025, 1, 1, 0, 0, tzinfo=UTC)
    assert df["timestamp_utc"][3] is None


def test_extract_all_handles_empty_chunks() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("index_hour.json"):
            return httpx.Response(200, json={"timestamps": []})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        SmardClient(
            base_url="https://smard.test/app/chart_data", http_client=http_client
        ) as client,
    ):
        df = client.extract_all([SOLAR_SPEC, PRICE_SPEC], chunks=2)

    assert df.height == 0
    assert dict(df.schema) == RAW_EXTRACT_SCHEMA


def test_client_retries_on_transient_503_and_recovers() -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, json={"error": "unavailable"})
        return httpx.Response(200, json={"timestamps": [1735689600000]})

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        SmardClient(
            base_url="https://smard.test/app/chart_data",
            http_client=http_client,
            max_retries=3,
            backoff_seconds=0.0,
        ) as client,
    ):
        timestamps = client.fetch_timestamps(4068, "DE", resolution="hour")

    assert attempts == 2
    assert timestamps == [1735689600000]


def test_client_raises_on_404_without_retrying() -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with (
        httpx.Client(transport=transport) as http_client,
        SmardClient(
            base_url="https://smard.test/app/chart_data",
            http_client=http_client,
            max_retries=3,
            backoff_seconds=0.0,
        ) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        client.fetch_timestamps(4068, "DE")

    assert attempts == 1
