import asyncio
import secrets
from datetime import datetime

import polars as pl
import utide
from fastapi import Depends, HTTPException
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .models import TideDataPoint
from .settings import Settings, get_settings
from .validators import ensure_utc

# Security setup
security = HTTPBasic()


async def verify_credentials(
    credentials: HTTPBasicCredentials = Depends(security),
    settings: Settings = Depends(get_settings),
) -> str:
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


async def load_stations_df(settings: Settings = Depends(get_settings)) -> pl.LazyFrame:
    """Load stations dataframe with settings dependency."""
    # Wrap I/O operation in thread to avoid blocking
    return await asyncio.to_thread(
        pl.scan_parquet,
        settings.station_data_path,
        storage_options=settings.storage_options,
    )


def _predict_tides_sync(
    coef_data: dict, time_array: list[datetime]
) -> list[TideDataPoint]:
    """Synchronous helper for tide predictions using utide."""
    # Normalize before calling timestamp(): a naive datetime would otherwise
    # resolve against the server's local timezone, shifting every prediction.
    utc_times = [ensure_utc(t) for t in time_array]
    times = [t.timestamp() * 1000 for t in utc_times]
    tide = utide.reconstruct(times, coef_data, verbose=False)
    return [TideDataPoint(event_date=t, value=h) for t, h in zip(utc_times, tide.h)]


async def predict_tides(
    coef_data: dict, time_array: list[datetime]
) -> list[TideDataPoint]:
    """Generate tide predictions for given times using utide (async wrapper)."""
    # Wrap CPU-bound utide operation in thread to avoid blocking event loop
    return await asyncio.to_thread(_predict_tides_sync, coef_data, time_array)
