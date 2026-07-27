import asyncio
from datetime import datetime
from enum import Enum
from functools import lru_cache
from typing import Annotated, Any, Self

import numpy as np
import polars as pl
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel

from .constituents import read_coefficients
from .exceptions import StationNotFoundError
from .settings import get_settings
from .validators import NAIVE_DATETIME_NOTE, UtcDatetime

# Type alias for numpy arrays in Pydantic models
NpArray = Annotated[np.ndarray, Field()]


class _CamelModel(BaseModel):
    """Base model with camelCase alias generation for API serialization."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class _NumpyModel(BaseModel):
    """Base model that allows numpy array fields."""

    model_config = ConfigDict(arbitrary_types_allowed=True, populate_by_name=True)


class TimeSeriesCode(str, Enum):
    WLP = "wlp"
    WLP_HILO = "wlp-hilo"


class Resolution(str, Enum):
    ONE_MINUTE = "ONE_MINUTE"
    THREE_MINUTES = "THREE_MINUTES"
    FIVE_MINUTES = "FIVE_MINUTES"
    FIFTEEN_MINUTES = "FIFTEEN_MINUTES"
    SIXTY_MINUTES = "SIXTY_MINUTES"


# Resolution to minutes mapping
RESOLUTION_MINUTES = {
    Resolution.ONE_MINUTE: 1,
    Resolution.THREE_MINUTES: 3,
    Resolution.FIVE_MINUTES: 5,
    Resolution.FIFTEEN_MINUTES: 15,
    Resolution.SIXTY_MINUTES: 60,
}


class Station(_CamelModel):
    id: str
    code: str
    official_name: str
    operating: bool
    latitude: float
    longitude: float
    type: str
    alternative_name: str | None = None

    @field_validator("alternative_name", mode="before")
    @classmethod
    def empty_string_to_none(cls, v: str | None) -> str | None:
        """Convert empty strings to None."""
        return None if v == "" else v

    @classmethod
    def _from_station_id_sync(cls, station_id: str, settings) -> Self:
        """Synchronous helper for loading station data."""
        stations_raw = (
            pl.scan_parquet(
                settings.station_data_path, storage_options=settings.storage_options
            )
            .filter(pl.col("id") == station_id)
            .collect()
        )
        if len(stations_raw) == 0:
            raise StationNotFoundError(station_id)
        station = stations_raw.to_dicts()[0]
        return cls(**station)

    @classmethod
    async def from_station_id(cls, station_id: str) -> Self:
        """Load station data asynchronously."""
        settings = get_settings()
        return await asyncio.to_thread(cls._from_station_id_sync, station_id, settings)


class TideDataPoint(_CamelModel):
    event_date: datetime
    value: float

    def round(self, ndigits: int = 3) -> Self:
        """Round value to ndigits."""
        self.value = np.round(self.value, ndigits)
        return self


class TidePredictionRequest(_CamelModel):
    """Request model for POST endpoint with arbitrary datetime list."""

    event_dates: Annotated[
        list[UtcDatetime],
        Field(description=f"List of ISO8601 datetime strings. {NAIVE_DATETIME_NOTE}"),
    ]


class StationPredictionRequest(_CamelModel):
    """Single station prediction request with its event dates."""

    station_id: str
    event_dates: Annotated[
        list[UtcDatetime],
        Field(description=f"List of ISO8601 datetime strings. {NAIVE_DATETIME_NOTE}"),
    ]


class StationTideData(_CamelModel):
    """Tide prediction data for a single station."""

    station_id: str
    data: list[TideDataPoint]


class _CoeffOpt(BaseModel):
    """Options used during utide harmonic analysis."""

    twodim: bool = False
    gwchlint: bool = False
    gwchnone: bool = False
    nodiagn: int = 0
    nodsatlint: int = 0
    nodsatnone: int = 0
    notrend: bool = False
    prefilt: list[Any] = []


class _CoeffAux(_NumpyModel):
    """Auxiliary data for utide coefficient reconstruction."""

    frq: Annotated[NpArray, Field(alias="frequency")]
    lind: NpArray
    reftime: float
    lat: Annotated[float, Field(alias="latitude")]
    opt: _CoeffOpt


@lru_cache(maxsize=512)
def _load_tide_coefficients_cached(
    station_id: str, constituents_dir: str, storage_key: str
) -> "TideCoefficients":
    """Cached loader for tide coefficients.

    Args:
        station_id: Station identifier
        constituents_dir: Directory containing coefficient files
        storage_key: Hashable key representing storage options (e.g., "s3" or "local")

    Returns:
        TideCoefficients instance

    Raises:
        CoefficientsNotFoundError: If coefficient file not found or cannot be read
        CoefficientsFormatError: If the file is readable but does not match the
            expected format (see `constituents`). Nothing is defaulted here: a
            file missing e.g. `reftime` would otherwise reconstruct against a
            bogus epoch and return wrong-but-plausible water levels.

    Caches up to 512 stations, comfortably above the ~320 stations that have
    models built. The previous bound of 128 was below the station count, so
    traffic spread across stations evicted entries that were about to be needed
    again and every miss cost two object reads (see `read_coefficients`). The
    whole set is ~1MB of arrays, so caching all of it is cheaper than the
    reloads.
    """
    # Reconstruct storage_options from storage_key
    storage_options = {"skip_signature": "true"} if storage_key == "s3" else {}

    coefficients = read_coefficients(station_id, constituents_dir, storage_options)
    df = coefficients.constituents
    metadata = coefficients.metadata

    return TideCoefficients(
        constituent_name=df["constituent_name"].to_numpy(),
        amplitude=df["amplitude"].to_numpy(),
        phase=df["phase"].to_numpy(),
        amplitude_ci=df["amplitude_ci"].to_numpy(),
        mean=metadata.mean,
        slope=metadata.slope,
        aux=_CoeffAux(
            frequency=df["frequency"].to_numpy(),
            lind=df["lind"].to_numpy(),
            reftime=metadata.reftime,
            latitude=metadata.latitude,
            opt=_CoeffOpt(**metadata.opt),
        ),
    )


class TideCoefficients(_NumpyModel):
    """Tide coefficients loaded from a station's parquet file.

    This model stores the utide coefficient structure needed for tide reconstruction.
    Use the `from_station_id` class method to load coefficients for a specific station.
    """

    name: Annotated[NpArray, Field(alias="constituent_name")]
    A: Annotated[NpArray, Field(alias="amplitude")]
    g: Annotated[NpArray, Field(alias="phase")]
    A_ci: Annotated[NpArray, Field(alias="amplitude_ci")]
    mean: float
    slope: float
    aux: _CoeffAux

    @classmethod
    async def from_station_id(cls, station_id: str) -> Self:
        """Load tide coefficients for a station from Parquet file (with caching, async)."""
        settings = get_settings()

        # Create hashable storage key from settings
        storage_key = "s3" if settings.is_s3_data else "local"

        # Wrap cached synchronous loader in thread to avoid blocking
        return await asyncio.to_thread(
            _load_tide_coefficients_cached,
            station_id,
            settings.station_constituents_dir,
            storage_key,
        )
