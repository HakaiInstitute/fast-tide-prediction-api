from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from .exceptions import CoefficientsNotFoundError, StationNotFoundError
from .routes import router
from .utils import verify_credentials

app = FastAPI(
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
    dependencies=[Depends(verify_credentials)],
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


app.include_router(router)
