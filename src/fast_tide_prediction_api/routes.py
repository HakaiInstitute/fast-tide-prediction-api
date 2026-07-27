import asyncio
from datetime import datetime, timedelta
from typing import Annotated

import numpy as np
import plotly.express as px
import polars as pl
from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query
from fastapi.responses import HTMLResponse

from .exceptions import CoefficientsNotFoundError, StationNotFoundError
from .models import (
    RESOLUTION_MINUTES,
    Resolution,
    Station,
    StationPredictionRequest,
    StationTideData,
    TideCoefficients,
    TideDataPoint,
    TidePredictionRequest,
    TimeSeriesCode,
)
from .settings import Settings, get_settings
from .utils import load_stations_df, predict_tides, verify_credentials
from .validators import NAIVE_DATETIME_NOTE, check_prediction_point_limit, ensure_utc

# Auth is applied to the router rather than to the app, so that the unauthenticated
# /health probe defined in main.py stays outside it while every data route below
# still requires credentials.
router = APIRouter(prefix="/api/v1", dependencies=[Depends(verify_credentials)])


@router.get(
    "/stations",
    response_model_by_alias=True,
    tags=["stations"],
    summary="Retrieves all stations",
)
async def get_stations(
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
        # Literal substring match: the name is user input and must never be
        # compiled as a regex.
        needle = name.lower()

        def _contains(column: str) -> pl.Expr:
            # A null alternativeName must not match, and must not null out the
            # whole predicate under Kleene logic.
            return (
                pl.col(column)
                .str.to_lowercase()
                .str.contains(needle, literal=True)
                .fill_null(False)
            )

        stations = stations.filter(
            _contains("officialName") | _contains("alternativeName")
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
async def get_station(
    station_id: Annotated[str, Path(description="The id of the station")],
) -> Station:
    """Obtains a particular station by its identifier."""
    return await Station.from_station_id(station_id)


@router.get(
    "/stations/{station_id}/data",
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data",
)
async def get_station_data(
    station_id: Annotated[str, Path(description="The id of the station")],
    start_time: Annotated[
        datetime,
        Query(
            alias="from",
            description=f"Start date in ISO 8601 format. {NAIVE_DATETIME_NOTE}",
            examples=["2025-12-15T15:45:00Z"],
        ),
    ],
    end_time: Annotated[
        datetime,
        Query(
            alias="to",
            description=f"End date in ISO 8601 format. {NAIVE_DATETIME_NOTE}",
            examples=["2025-12-16T15:45:00Z"],
        ),
    ],
    time_series_code: Annotated[
        TimeSeriesCode, Query(description="Code of the time series.")
    ] = TimeSeriesCode.WLP,
    resolution: Annotated[
        Resolution | None,
        Query(
            description="Resolution of time series data. Defaults to 1min data for 'wlp_hilo', otherwise 15min."
        ),
    ] = None,
    settings: Settings = Depends(get_settings),
) -> list[TideDataPoint]:
    """Retrieves time series data using filters for time span, resolution, and code.

    Datetimes without a UTC offset are interpreted as UTC, not as the server's
    local time. All returned timestamps are UTC.
    """
    start_time = ensure_utc(start_time)
    end_time = ensure_utc(end_time)

    coef = await TideCoefficients.from_station_id(station_id)

    if start_time >= end_time:
        raise HTTPException(
            status_code=400, detail="Start time must be before end time"
        )

    # Handle unspecified resolution
    if resolution is None:
        if time_series_code == TimeSeriesCode.WLP_HILO:
            resolution = Resolution.ONE_MINUTE
        else:
            resolution = Resolution.FIFTEEN_MINUTES

    # Generate time array based on resolution
    minutes = RESOLUTION_MINUTES[resolution]
    time_delta_total = end_time - start_time
    num_points = int(time_delta_total.total_seconds() / (minutes * 60)) + 1
    check_prediction_point_limit(num_points, settings.max_prediction_points)

    time_array = [
        start_time + timedelta(minutes=i * minutes) for i in range(num_points)
    ]
    tides = await predict_tides(coef.model_dump(), time_array)

    if time_series_code == TimeSeriesCode.WLP_HILO:
        # Filter to only high and low tides (local maxima and minima)
        if len(tides) < 3:
            return []

        def _filter_extrema(tides_list):
            """Helper to filter extrema in separate thread."""
            values = np.array([t.value for t in tides_list])
            # Compare each interior point with neighbors using vectorized operations
            is_local_max = (values[1:-1] > values[:-2]) & (values[1:-1] > values[2:])
            is_local_min = (values[1:-1] < values[:-2]) & (values[1:-1] < values[2:])
            is_extremum = is_local_max | is_local_min
            # Get indices of extrema (offset by 1 for interior points)
            extremum_indices = np.where(is_extremum)[0] + 1
            return [tides_list[i].round(3) for i in extremum_indices]

        return await asyncio.to_thread(_filter_extrema, tides)

    return [t.round(3) for t in tides]


@router.post(
    "/stations/{station_id}/data",
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data at arbitrary datetime points",
)
async def post_station_data(
    station_id: Annotated[str, Path(description="The id of the station")],
    request: Annotated[
        TidePredictionRequest,
        Body(description="Times to predict in ISO 8601 format."),
    ],
    settings: Settings = Depends(get_settings),
) -> list[TideDataPoint]:
    """Retrieves time series data at arbitrary datetime points.

    Datetimes without a UTC offset are interpreted as UTC, not as the server's
    local time. All returned timestamps are UTC.
    """
    coef = await TideCoefficients.from_station_id(station_id)

    if not request.event_dates:
        raise HTTPException(
            status_code=400, detail="At least one datetime must be provided"
        )

    check_prediction_point_limit(
        len(request.event_dates), settings.max_prediction_points
    )

    tides = await predict_tides(coef.model_dump(), request.event_dates)
    return [t.round(3) for t in tides]


@router.post(
    "/stations/data/bulk",
    response_model_by_alias=True,
    tags=["data"],
    summary="Retrieves time series data for multiple stations at arbitrary datetime points",
)
async def post_bulk_station_data(
    requests: Annotated[
        list[StationPredictionRequest],
        Body(description="List of stations with their event dates in ISO 8601 format."),
    ],
    batch_size: Annotated[
        int,
        Query(
            description="Number of event dates to process per batch (default: 1000)",
            ge=1,
            le=10000,
        ),
    ] = 1000,
    settings: Settings = Depends(get_settings),
) -> list[StationTideData]:
    """Retrieves time series data for multiple stations at arbitrary datetime points.

    Processes stations sequentially and batches event dates within each station
    to manage memory usage efficiently.

    Datetimes without a UTC offset are interpreted as UTC, not as the server's
    local time. All returned timestamps are UTC.
    """
    if not requests:
        raise HTTPException(
            status_code=400, detail="At least one station request must be provided"
        )

    check_prediction_point_limit(
        sum(len(req.event_dates) for req in requests), settings.max_prediction_points
    )

    results = []

    # Process each station sequentially to avoid memory issues
    for req in requests:
        if not req.event_dates:
            raise HTTPException(
                status_code=400,
                detail=f"Station {req.station_id} must have at least one event date",
            )

        try:
            coef = await TideCoefficients.from_station_id(req.station_id)
            coef_dict = coef.model_dump()

            all_tides = []

            # Process event dates in batches
            for i in range(0, len(req.event_dates), batch_size):
                batch_dates = req.event_dates[i : i + batch_size]
                batch_tides = await predict_tides(coef_dict, batch_dates)
                all_tides.extend(batch_tides)

            results.append(
                StationTideData(
                    station_id=req.station_id,
                    data=[t.round(3) for t in all_tides],
                )
            )

            # Clear references to help with memory management
            del coef, coef_dict, all_tides

        except (StationNotFoundError, CoefficientsNotFoundError) as e:
            # Name the offending station, since the caller passed many. Only
            # genuine not-found errors map to 404: a corrupt coefficient file
            # (CoefficientsFormatError) is a server-side data problem and must
            # propagate as a 500, exactly as it does on the single-station
            # routes.
            raise HTTPException(
                status_code=404,
                detail=f"Failed to get predictions for station {req.station_id}: {e}",
            ) from e

    return results


@router.get(
    "/stations/{station_id}/data/plot",
    response_class=HTMLResponse,
    tags=["data"],
    summary="Retrieves time series data and plots it",
)
async def plot_station_data(
    station_id: Annotated[str, Path(description="The id of the station")],
    start_time: Annotated[
        datetime,
        Query(
            alias="from",
            description=f"Start date in ISO 8601 format. {NAIVE_DATETIME_NOTE}",
            examples=["2025-12-15T15:45:00Z"],
        ),
    ],
    end_time: Annotated[
        datetime,
        Query(
            alias="to",
            description=f"End date in ISO 8601 format. {NAIVE_DATETIME_NOTE}",
            examples=["2025-12-16T15:45:00Z"],
        ),
    ],
    resolution: Annotated[
        Resolution, Query(description="Resolution of time series data.")
    ] = Resolution.FIFTEEN_MINUTES,
    div_only: Annotated[
        bool, Query(description="Return an HTML div element instead of complete page.")
    ] = False,
    settings: Settings = Depends(get_settings),
):
    """Retrieves time series data using filters for time span, resolution, and code.

    Datetimes without a UTC offset are interpreted as UTC, not as the server's
    local time. All returned timestamps are UTC.
    """
    station = await Station.from_station_id(station_id)

    data = await get_station_data(
        station_id,
        ensure_utc(start_time),
        ensure_utc(end_time),
        TimeSeriesCode.WLP,
        resolution,
        settings,
    )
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


@router.get("/sentry-debug")
async def trigger_error():
    division_by_zero = 1 / 0
    return division_by_zero
