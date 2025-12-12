import secrets
from datetime import datetime, timedelta

import polars as pl
import utide
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .models import (
    RESOLUTION_MINUTES,
    Resolution,
    Station,
    TideCoefficients,
    TideDataPoint,
    TidePredictionRequest,
)
from .settings import Settings

settings = Settings()
STATION_DATA_PATH = settings.station_data_path

app = FastAPI(
    openapi_tags=[
        {
            "name": "stations",
            "description": "Endpoint to retrieve summary information on stations -- Point de terminaison pour obtenir des informations sommaires sur les stations",
        },
        {
            "name": "data",
            "description": "Endpoint to retrieve data from a specific station -- Point de terminaison pour les données d'une station spécifique",
        },
    ]
)

router = APIRouter(prefix="/api/v1")

# Security setup
security = HTTPBasic()


def verify_credentials(credentials: HTTPBasicCredentials = Depends(security)) -> str:
    """Verify HTTP Basic Auth credentials."""
    correct_username = secrets.compare_digest(
        credentials.username, settings.auth_username
    )
    correct_password = secrets.compare_digest(
        credentials.password, settings.auth_password
    )

    if not (correct_username and correct_password):
        raise HTTPException(
            status_code=401,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Basic"},
        )
    return credentials.username


# Load station data once at module level for Lambda warm starts
# Use lazy loading for efficient filtering
STATIONS_LAZY = pl.scan_parquet(
    STATION_DATA_PATH, storage_options=settings.storage_options
).sort("officialName")


def _validate_station_exists(station_id: str) -> None:
    """Validate that a station exists in the database."""
    station_df = STATIONS_LAZY.filter(pl.col("id") == station_id).collect()
    if station_df.height == 0:
        raise HTTPException(status_code=404, detail=f"Station {station_id} not found")


def _predict_tides(coef_data: dict, time_array: list[datetime]) -> list[TideDataPoint]:
    """Generate tide predictions for given times using utide."""
    tide = utide.reconstruct(time_array, coef_data, verbose=False)

    return [TideDataPoint(event_date=t, value=h) for t, h in zip(time_array, tide.h)]


@router.get(
    "/stations",
    response_model=list[Station],
    response_model_by_alias=True,
    tags=["stations"],
    summary="Retrieves all stations",
)
def get_stations(
    username: str = Depends(verify_credentials),
    name: str | None = Query(
        default=None,
        description="Filter stations by name (case-insensitive substring match on officialName or alternativeName)",
    ),
):
    """Retrieves all stations matching specified filters."""
    query = STATIONS_LAZY
    if name:
        pattern = f"(?i){name}"
        query = query.filter(
            pl.col("officialName").str.contains(pattern)
            | pl.col("alternativeName").str.contains(pattern)
        )
    stations = [Station(**row) for row in query.collect().to_dicts()]
    return stations


@router.get(
    "/stations/{station_id}",
    response_model=Station,
    response_model_by_alias=True,
    tags=["stations"],
    summary="Obtains a particular station by its identifier",
)
def get_station(station_id: str, username: str = Depends(verify_credentials)):
    """Obtains a particular station by its identifier."""
    station_df = STATIONS_LAZY.filter(pl.col("id") == station_id).collect()

    if station_df.height == 0:
        raise HTTPException(status_code=404, detail=f"Station {station_id} not found")

    station = Station(**station_df.to_dicts()[0])
    return station


@router.get(
    "/stations/{station_id}/data",
    response_model=list[TideDataPoint],
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data",
)
def get_station_data(
    station_id: str,
    start_time: datetime = Query(
        ..., alias="from", description="Start time in ISO8601 format"
    ),
    end_time: datetime = Query(
        ..., alias="to", description="End time in ISO8601 format"
    ),
    resolution: Resolution = Query(
        Resolution.FIFTEEN_MINUTES, description="Time resolution for predictions"
    ),
    username: str = Depends(verify_credentials),
):
    """Retrieves time series data using filters for time span, resolution, and code."""
    _validate_station_exists(station_id)
    coef = TideCoefficients.from_station_id(station_id, settings)

    if start_time >= end_time:
        raise HTTPException(
            status_code=400, detail="Start time must be before end time"
        )

    # Generate time array based on resolution
    minutes = RESOLUTION_MINUTES[resolution]
    time_delta_total = end_time - start_time
    num_points = int(time_delta_total.total_seconds() / (minutes * 60)) + 1

    time_array = [
        start_time + timedelta(minutes=i * minutes) for i in range(num_points)
    ]

    return _predict_tides(coef.model_dump(), time_array)


@router.post(
    "/stations/{station_id}/data",
    response_model=list[TideDataPoint],
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data at arbitrary datetime points",
)
def post_station_data(
    station_id: str,
    request: TidePredictionRequest,
    username: str = Depends(verify_credentials),
):
    """Retrieves time series data at arbitrary datetime points."""
    _validate_station_exists(station_id)
    coef = TideCoefficients.from_station_id(station_id, settings)

    if not request.event_dates:
        raise HTTPException(
            status_code=400, detail="At least one datetime must be provided"
        )

    return _predict_tides(coef.model_dump(), request.event_dates)


app.include_router(router)
