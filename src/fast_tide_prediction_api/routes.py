from datetime import datetime, timedelta
from typing import Annotated

import plotly.express as px
import polars as pl
from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query
from fastapi.responses import HTMLResponse

from .models import (
    RESOLUTION_MINUTES,
    Resolution,
    Station,
    TideCoefficients,
    TideDataPoint,
    TidePredictionRequest,
)
from .utils import load_stations_df, predict_tides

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
            description="Used to search for case-insensitive substring match on officialName or alternativeName",
        ),
    ] = None,
    stations: pl.LazyFrame = Depends(load_stations_df),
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
    station_id: Annotated[str, Path(description="The id of the station")],
) -> Station:
    """Obtains a particular station by its identifier."""
    return Station.from_station_id(station_id)


@router.get(
    "/stations/{station_id}/data",
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data",
)
def get_station_data(
    station_id: Annotated[str, Path(description="The id of the station")],
    start_time: Annotated[
        datetime,
        Query(
            alias="from",
            description="Start date in ISO 8601 format.",
            example="2025-12-15T15:45:00Z",
        ),
    ],
    end_time: Annotated[
        datetime,
        Query(
            alias="to",
            description="End date in ISO 8601 format.",
            example="2025-12-16T15:45:00Z",
        ),
    ],
    resolution: Annotated[
        Resolution, Query(description="Resolution of time series data.")
    ] = Resolution.FIFTEEN_MINUTES,
) -> list[TideDataPoint]:
    """Retrieves time series data using filters for time span, resolution, and code."""
    coef = TideCoefficients.from_station_id(station_id)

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
    station_id: Annotated[str, Path(description="The id of the station")],
    request: Annotated[
        TidePredictionRequest,
        Body(description="Times to predict in ISO 8601 format."),
    ],
) -> list[TideDataPoint]:
    """Retrieves time series data at arbitrary datetime points."""
    coef = TideCoefficients.from_station_id(station_id)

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
    station_id: Annotated[str, Path(description="The id of the station")],
    start_time: Annotated[
        datetime,
        Query(
            alias="from",
            description="Start date in ISO 8601 format.",
            example="2025-12-15T15:45:00Z",
        ),
    ],
    end_time: Annotated[
        datetime,
        Query(
            alias="to",
            description="End date in ISO 8601 format.",
            example="2025-12-16T15:45:00Z",
        ),
    ],
    resolution: Annotated[
        Resolution, Query(description="Resolution of time series data.")
    ] = Resolution.FIFTEEN_MINUTES,
    div_only: Annotated[
        bool, Query(description="Return an HTML div element instead of complete page.")
    ] = False,
):
    """Retrieves time series data using filters for time span, resolution, and code."""
    station = Station.from_station_id(station_id)

    data = get_station_data(station_id, start_time, end_time, resolution)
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
