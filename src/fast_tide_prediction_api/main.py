import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import polars as pl
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .exceptions import CoefficientsNotFoundError, StationNotFoundError
from .routes import router
from .sentry import init_sentry
from .settings import get_settings

# Must run before the app is created so Sentry can instrument Starlette/FastAPI.
init_sentry()

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Fail fast at startup if required settings (e.g. auth credentials) are missing."""
    get_settings()
    yield


app = FastAPI(
    lifespan=lifespan,
    title="Fast Tide Prediction API",
    description="""
A high-performance tide prediction API that reproduces a subset of functionality from the
Canadian Hydrographic Service (CHS) **API for the Integrated Water Level System**.

**Original CHS API**: [https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/](https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/swagger-ui/index.html)

## Disclaimer

⚠️**Use at your own risk.**⚠️

While we strive to reproduce the CHS tidal models to the greatest extent of accuracy possible,
**we provide no guarantees regarding the accuracy or reliability of the predictions provided by this API**.

Tidal predictions are critical for marine navigation, safety, and planning. Errors in tide predictions could lead to
serious consequences including vessel groundings, navigation hazards, or loss of life.

**We strongly encourage users requiring the highest level of accuracy to use the official
Canadian Hydrographic Service API** at the URL above.

This service is provided for research, development, and non-critical applications. It should
not be used as the sole source of information for safety-critical decisions.

## Time zones

Datetimes supplied without a UTC offset are interpreted as UTC, never as the server's local
time, and all returned timestamps are UTC.

## Attribution

Tidal data and harmonic constituents are derived from observations provided by the Canadian
Hydrographic Service, Fisheries and Oceans Canada.
    """.strip(),
    contact={
        "name": "Hakai Institute",
        "email": "api.support@hakai.org",
    },
    openapi_tags=[
        {
            "name": "stations",
            "description": "Endpoint to retrieve summary information on stations",
        },
        {
            "name": "data",
            "description": "Endpoint to retrieve data from a specific station",
        },
    ],
)


@app.exception_handler(StationNotFoundError)
async def station_not_found_handler(
    request: Request, exc: StationNotFoundError
) -> JSONResponse:
    """Translate an unknown station id into a 404."""
    return JSONResponse(status_code=404, content={"detail": str(exc)})


@app.exception_handler(CoefficientsNotFoundError)
async def coefficients_not_found_handler(
    request: Request, exc: CoefficientsNotFoundError
) -> JSONResponse:
    """Translate missing harmonic coefficients into a 404."""
    return JSONResponse(status_code=404, content={"detail": str(exc)})


def _probe_station_data() -> None:
    """Touch the station data source, without reading the whole table.

    `scan_parquet` resolves and reads the file's schema, so a missing path, a
    bad S3 URL or an unreadable file fails here — which is the misconfiguration
    a deploy-time probe needs to catch.
    """
    settings = get_settings()
    pl.scan_parquet(
        settings.station_data_path, storage_options=settings.storage_options
    ).collect_schema()


@app.get("/health", tags=["health"], summary="Liveness and readiness probe")
async def health() -> JSONResponse:
    """Report whether the service can reach its station data.

    Deliberately unauthenticated so container orchestrators can probe it, and
    deliberately cheap: it reads the parquet schema rather than any rows. Never
    raises — an unreachable data source is reported as 503 so the probe result
    is the status code rather than a stack trace.
    """
    try:
        await asyncio.to_thread(_probe_station_data)
    except Exception:
        # The probe is unauthenticated, so keep error details (paths, S3 errors)
        # out of the response and in the logs only.
        logger.warning("Health check failed: station data unreadable", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={"status": "unhealthy", "detail": "station data unreadable"},
        )
    return JSONResponse(status_code=200, content={"status": "ok"})


app.include_router(router)
