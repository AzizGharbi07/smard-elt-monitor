from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class SeriesSpec:
    """Metadata describing a Bundesnetzagentur SMARD time series."""

    filter_id: int
    series_name: str
    category: Literal["generation", "consumption", "price"]
    unit: Literal["MWh", "EUR/MWh"]
    region: str = "DE"


DEFAULT_SERIES: tuple[SeriesSpec, ...] = (
    SeriesSpec(4066, "biomass", "generation", "MWh", "DE"),
    SeriesSpec(1226, "hydropower", "generation", "MWh", "DE"),
    SeriesSpec(1225, "wind_offshore", "generation", "MWh", "DE"),
    SeriesSpec(4067, "wind_onshore", "generation", "MWh", "DE"),
    SeriesSpec(4068, "photovoltaics", "generation", "MWh", "DE"),
    SeriesSpec(1223, "brown_coal", "generation", "MWh", "DE"),
    SeriesSpec(4069, "hard_coal", "generation", "MWh", "DE"),
    SeriesSpec(4071, "natural_gas", "generation", "MWh", "DE"),
    SeriesSpec(410, "total_grid_load", "consumption", "MWh", "DE"),
    SeriesSpec(4169, "day_ahead_price", "price", "EUR/MWh", "DE-LU"),
)

SERIES_BY_NAME: dict[str, SeriesSpec] = {spec.series_name: spec for spec in DEFAULT_SERIES}

VALID_FILTER_IDS: frozenset[int] = frozenset(spec.filter_id for spec in DEFAULT_SERIES)
VALID_SERIES_NAMES: frozenset[str] = frozenset(spec.series_name for spec in DEFAULT_SERIES)
VALID_REGIONS: frozenset[str] = frozenset(spec.region for spec in DEFAULT_SERIES)
VALID_CATEGORIES: frozenset[str] = frozenset(spec.category for spec in DEFAULT_SERIES)
VALID_UNITS: frozenset[str] = frozenset(spec.unit for spec in DEFAULT_SERIES)
