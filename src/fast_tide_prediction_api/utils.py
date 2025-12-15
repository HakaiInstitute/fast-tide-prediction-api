import secrets
from datetime import datetime

import polars as pl
import utide
from fastapi import Depends, HTTPException
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .models import TideDataPoint
from .settings import Settings, get_settings

# Security setup
security = HTTPBasic()


def verify_credentials(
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


def load_stations_df(settings: Settings = Depends(get_settings)) -> pl.LazyFrame:
    """Load stations dataframe with settings dependency."""
    return pl.scan_parquet(
        settings.station_data_path, storage_options=settings.storage_options
    )


def predict_tides(coef_data: dict, time_array: list[datetime]) -> list[TideDataPoint]:
    """Generate tide predictions for given times using utide."""
    times = [t.timestamp() * 1000 for t in time_array]
    tide = utide.reconstruct(times, coef_data, verbose=False)

    return [TideDataPoint(event_date=t, value=h) for t, h in zip(time_array, tide.h)]
