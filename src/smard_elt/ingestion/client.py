import time
from collections.abc import Sequence
from types import TracebackType
from typing import Any

import httpx
import polars as pl

from smard_elt.config import settings
from smard_elt.ingestion.catalog import DEFAULT_SERIES, SeriesSpec
from smard_elt.logging import get_logger

logger = get_logger(__name__)

RAW_EXTRACT_SCHEMA: dict[str, pl.DataType] = {
    "raw_timestamp_ms": pl.Int64(),
    "timestamp_utc": pl.Datetime("ms", "UTC"),
    "filter_id": pl.Int64(),
    "series_name": pl.String(),
    "category": pl.String(),
    "region": pl.String(),
    "resolution": pl.String(),
    "unit": pl.String(),
    "value": pl.Float64(),
}


def empty_extract_df() -> pl.DataFrame:
    """Return an empty Polars DataFrame matching RAW_EXTRACT_SCHEMA."""
    return pl.DataFrame(schema=RAW_EXTRACT_SCHEMA)


class SmardClient:
    """HTTP client and Polars extractor for the public Bundesnetzagentur SMARD API."""

    def __init__(
        self,
        base_url: str | None = None,
        http_client: httpx.Client | None = None,
        timeout: float = 15.0,
        max_retries: int = 3,
        backoff_seconds: float = 0.5,
    ) -> None:
        self.base_url = (base_url or settings.smard_base_url).rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout)
        self.max_retries = max(1, max_retries)
        self.backoff_seconds = backoff_seconds

    def __enter__(self) -> "SmardClient":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying httpx.Client if owned by this instance."""
        if self._owns_client:
            self._client.close()

    def _get_json(self, url: str) -> dict[str, Any]:
        """Fetch JSON from url with exponential backoff on transient failures."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self._client.get(url)
                if response.status_code >= 500 or response.status_code == 429:
                    response.raise_for_status()
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as exc:
                is_retryable = exc.response.status_code >= 500 or exc.response.status_code == 429
                if not is_retryable or attempt == self.max_retries:
                    raise
                last_exc = exc
            except httpx.HTTPError as exc:
                if attempt == self.max_retries:
                    raise
                last_exc = exc

            sleep_for = self.backoff_seconds * (2 ** (attempt - 1))
            logger.warning(
                "smard_request_retry",
                url=url,
                attempt=attempt,
                sleep_seconds=sleep_for,
                error=str(last_exc),
            )
            if sleep_for > 0:
                time.sleep(sleep_for)

        assert last_exc is not None  # pragma: no cover
        raise last_exc  # pragma: no cover

    def fetch_timestamps(
        self,
        filter_id: int,
        region: str,
        resolution: str = "hour",
    ) -> list[int]:
        """Fetch sorted chunk index timestamps (epoch ms) for a SMARD series."""
        url = f"{self.base_url}/{filter_id}/{region}/index_{resolution}.json"
        payload = self._get_json(url)
        timestamps = payload.get("timestamps", [])
        return sorted(int(ts) for ts in timestamps)

    def fetch_series_chunk(
        self,
        filter_id: int,
        region: str,
        timestamp_ms: int,
        resolution: str = "hour",
    ) -> list[list[int | float | None]]:
        """Fetch raw [timestamp_ms, value] pairs for a single SMARD chunk."""
        url = (
            f"{self.base_url}/{filter_id}/{region}/"
            f"{filter_id}_{region}_{resolution}_{timestamp_ms}.json"
        )
        payload = self._get_json(url)
        return payload.get("series", [])

    def extract_series(
        self,
        spec: SeriesSpec,
        chunks: int = 2,
        resolution: str = "hour",
    ) -> pl.DataFrame:
        """Extract the latest N chunks for a series into a typed Polars DataFrame."""
        if chunks <= 0:
            return empty_extract_df()

        timestamps = self.fetch_timestamps(spec.filter_id, spec.region, resolution=resolution)
        if not timestamps:
            return empty_extract_df()

        selected_timestamps = timestamps[-chunks:]
        raw_timestamps: list[int | None] = []
        raw_values: list[float | None] = []

        for chunk_ts in selected_timestamps:
            rows = self.fetch_series_chunk(
                spec.filter_id,
                spec.region,
                chunk_ts,
                resolution=resolution,
            )
            for pair in rows:
                ts_val = int(pair[0]) if len(pair) > 0 and pair[0] is not None else None
                num_val = float(pair[1]) if len(pair) > 1 and pair[1] is not None else None
                raw_timestamps.append(ts_val)
                raw_values.append(num_val)

        if not raw_timestamps:
            return empty_extract_df()

        df = pl.DataFrame(
            {
                "raw_timestamp_ms": pl.Series(raw_timestamps, dtype=pl.Int64),
                "value": pl.Series(raw_values, dtype=pl.Float64),
            }
        ).with_columns(
            pl.from_epoch(pl.col("raw_timestamp_ms"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .cast(pl.Datetime("ms", "UTC"))
            .alias("timestamp_utc"),
            pl.lit(spec.filter_id, dtype=pl.Int64).alias("filter_id"),
            pl.lit(spec.series_name, dtype=pl.String).alias("series_name"),
            pl.lit(spec.category, dtype=pl.String).alias("category"),
            pl.lit(spec.region, dtype=pl.String).alias("region"),
            pl.lit(resolution, dtype=pl.String).alias("resolution"),
            pl.lit(spec.unit, dtype=pl.String).alias("unit"),
        )

        return df.select(list(RAW_EXTRACT_SCHEMA.keys()))

    def extract_all(
        self,
        series_list: Sequence[SeriesSpec] = DEFAULT_SERIES,
        chunks: int = 2,
        resolution: str = "hour",
    ) -> pl.DataFrame:
        """Extract all configured SMARD series and concatenate into one Polars DataFrame."""
        frames = [
            self.extract_series(spec, chunks=chunks, resolution=resolution) for spec in series_list
        ]
        non_empty = [frame for frame in frames if frame.height > 0]
        if not non_empty:
            return empty_extract_df()
        return pl.concat(non_empty, how="vertical")
