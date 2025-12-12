from datetime import datetime, timedelta
from typing import Annotated

import plotly.express as px
import polars as pl
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import HTMLResponse

from .models import (
    RESOLUTION_MINUTES,
    Resolution,
    Station,
    TideCoefficients,
    TideDataPoint,
    TidePredictionRequest,
)
from .settings import Settings
from .utils import (
    load_stations_df,
    predict_tides,
    verify_credentials,
)

settings = Settings()

router = APIRouter(prefix="/api/v1")


@router.get(
    "/stations",
    response_model_by_alias=True,
    tags=["stations"],
    summary="Retrieves all stations",
)
def get_stations(
    name: Annotated[
        str | None,
        Query(
            description="Filter stations by name (case-insensitive substring match on officialName or alternativeName)",
        ),
    ] = None,
    stations: pl.LazyFrame = Depends(load_stations_df),
    _: str = Depends(verify_credentials),
) -> list[Station]:
    """Retrieves all stations matching specified filters."""
    if name:
        pattern = f"(?i){name}"
        stations = stations.filter(
            pl.col("officialName").str.contains(pattern)
            | pl.col("alternativeName").str.contains(pattern)
        )
    return [
        Station(**row) for row in stations.sort("officialName").collect().to_dicts()
    ]


@router.get(
    "/stations/{station_id}",
    response_model_by_alias=True,
    tags=["stations"],
    summary="Obtains a particular station by its identifier",
)
def get_station(
    station: Annotated[Station, Depends(Station.from_station_id)],
    _: str = Depends(verify_credentials),
) -> Station:
    """Obtains a particular station by its identifier."""
    return station


@router.get(
    "/stations/{station_id}/data",
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data",
)
def get_station_data(
    coef: Annotated[TideCoefficients, Depends(TideCoefficients.from_station_id)],
    start_time: Annotated[
        datetime, Query(alias="from", description="Start time in ISO8601 format")
    ],
    end_time: Annotated[
        datetime, Query(alias="to", description="End time in ISO8601 format")
    ],
    resolution: Annotated[
        Resolution, Query(description="Time resolution for predictions")
    ] = Resolution.FIFTEEN_MINUTES,
    _: str = Depends(verify_credentials),
) -> list[TideDataPoint]:
    """Retrieves time series data using filters for time span, resolution, and code."""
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

    return predict_tides(coef.model_dump(), time_array)


@router.post(
    "/stations/{station_id}/data",
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data at arbitrary datetime points",
)
def post_station_data(
    coef: Annotated[TideCoefficients, Depends(TideCoefficients.from_station_id)],
    request: TidePredictionRequest,
    _: str = Depends(verify_credentials),
) -> list[TideDataPoint]:
    """Retrieves time series data at arbitrary datetime points."""
    if not request.event_dates:
        raise HTTPException(
            status_code=400, detail="At least one datetime must be provided"
        )

    return predict_tides(coef.model_dump(), request.event_dates)


@router.get(
    "/stations/{station_id}/data/plot",
    response_class=HTMLResponse,
    tags=["data"],
    summary="Retrieves time series data and plots it",
)
def plot_station_data(
    station: Annotated[Station, Depends(Station.from_station_id)],
    coef: Annotated[TideCoefficients, Depends(TideCoefficients.from_station_id)],
    start_time: Annotated[
        datetime, Query(alias="from", description="Start time in ISO8601 format")
    ],
    end_time: Annotated[
        datetime, Query(alias="to", description="End time in ISO8601 format")
    ],
    resolution: Annotated[
        Resolution, Query(description="Time resolution for predictions")
    ] = Resolution.FIFTEEN_MINUTES,
    div_only: Annotated[
        bool, Query(description="Return just an HTML div element")
    ] = False,
    username: str = Depends(verify_credentials),
):
    """Retrieves time series data using filters for time span, resolution, and code."""
    data = get_station_data(coef, start_time, end_time, resolution, username)
    df = pl.DataFrame(data)
    fig = px.line(
        df,
        x="event_date",
        y="value",
        title=f"Tides for {station.official_name}",
        labels={"event_date": "Time", "value": "Height (m)"},
        template="plotly",
    )
    fig.update_layout(title_x=0.5)
    return fig.to_html(include_plotlyjs="cdn", full_html=(not div_only))
