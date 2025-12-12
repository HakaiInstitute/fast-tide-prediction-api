import json
import secrets
from datetime import datetime, timedelta

import polars as pl
import pyarrow.parquet as pq
import utide
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .models import (
    RESOLUTION_MINUTES,
    Resolution,
    Station,
    TideDataPoint,
    TidePredictionRequest,
)
from .settings import Settings

settings = Settings()
STATION_CONSTITUENTS_DIR = settings.station_constituents_dir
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


def _load_station_coefficients(station_id: str) -> utide.utilities.Bunch:
    """Load tide coefficients for a station from Parquet file."""
    # Construct path differently for S3 vs local filesystem
    if settings.is_s3_data:
        # For S3 URLs, use string concatenation
        coef_path = f"{STATION_CONSTITUENTS_DIR.rstrip('/')}/coefs_{station_id}.parquet"
    else:
        # For local paths, use Path operations
        from pathlib import Path
        coef_path = str(Path(STATION_CONSTITUENTS_DIR) / f"coefs_{station_id}.parquet")

    # Load the Parquet file with constituent data
    # Polars will raise an error if the file doesn't exist
    try:
        df = pl.read_parquet(coef_path, storage_options=settings.storage_options)
    except Exception as e:
        raise HTTPException(
            status_code=404,
            detail=f"No tide model available for station {station_id}",
        ) from e

    # Read metadata from Parquet file metadata
    if settings.is_s3_data:
        import pyarrow.fs as pafs
        s3_fs = pafs.S3FileSystem(anonymous=True)
        parquet_file = pq.ParquetFile(coef_path.replace("s3://", ""), filesystem=s3_fs)
    else:
        parquet_file = pq.ParquetFile(coef_path)
    metadata = parquet_file.schema_arrow.metadata or {}

    # Extract station-level metadata
    mean = float(metadata.get(b"mean", b"0.0").decode())
    slope = float(metadata.get(b"slope", b"0.0").decode())
    reftime = float(metadata.get(b"reftime", b"0.0").decode())
    latitude = float(metadata.get(b"latitude", b"0.0").decode())
    opt_data = json.loads(metadata.get(b"opt", b"{}").decode())

    # Reconstruct the utide coefficient structure
    coef = utide.utilities.Bunch()
    coef["name"] = df["constituent_name"].to_numpy()
    coef["A"] = df["amplitude"].to_numpy()
    coef["g"] = df["phase"].to_numpy()
    coef["A_ci"] = df["amplitude_ci"].to_numpy()
    coef["mean"] = mean
    coef["slope"] = slope

    # Reconstruct aux structure with opt
    aux = utide.utilities.Bunch()
    aux["frq"] = df["frequency"].to_numpy()
    aux["lind"] = df["lind"].to_numpy()
    aux["reftime"] = reftime
    aux["lat"] = latitude

    # Reconstruct opt structure
    opt = utide.utilities.Bunch()
    opt["twodim"] = opt_data.get("twodim", False)
    opt["gwchlint"] = opt_data.get("gwchlint", False)
    opt["gwchnone"] = opt_data.get("gwchnone", False)
    opt["nodiagn"] = opt_data.get("nodiagn", 0)
    opt["nodsatlint"] = opt_data.get("nodsatlint", 0)
    opt["nodsatnone"] = opt_data.get("nodsatnone", 0)
    opt["notrend"] = opt_data.get("notrend", False)
    opt["prefilt"] = opt_data.get("prefilt", [])
    aux["opt"] = opt

    coef["aux"] = aux

    return coef


def _predict_tides(coef_data: dict, time_array: list[datetime]) -> list[TideDataPoint]:
    """Generate tide predictions for given times using utide."""
    tide = utide.reconstruct(time_array, coef_data, verbose=False)

    return [
        TideDataPoint(event_date=t.isoformat().replace("+00:00", "Z"), value=float(h))
        for t, h in zip(time_array, tide.h)
    ]


@router.get(
    "/stations",
    response_model=list[Station],
    response_model_by_alias=True,
    tags=["stations"],
    summary="Retrieves all stations",
)
def get_stations(username: str = Depends(verify_credentials)):
    """Retrieves all stations matching specified filters."""
    stations = [Station(**row) for row in STATIONS_LAZY.collect().to_dicts()]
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
    coef_data = _load_station_coefficients(station_id)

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

    return _predict_tides(coef_data, time_array)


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
    coef_data = _load_station_coefficients(station_id)

    # Parse all datetime strings
    if not request.event_dates:
        raise HTTPException(
            status_code=400, detail="At least one datetime must be provided"
        )

    return _predict_tides(coef_data, request.event_dates)


app.include_router(router)
