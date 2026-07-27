"""Client for the Canadian Hydrographic Service (CHS) IWLS API.

The base URL, request timeout and rate limiting all live here so that every
caller shares one definition. Each endpoint is exposed twice:

* a plain ``fetch_*`` function holding the logic, which is directly unit
  testable without a Prefect server, and
* a Prefect ``@task`` wrapper carrying the retry counts and the ``chs-api``
  concurrency tag, which is what the flows call.

Rate limiting is belt-and-braces with the ``chs-api`` concurrency limit: the
Prefect tag serialises task runs, while ``MIN_REQUEST_INTERVAL`` enforces the
spacing between successive requests regardless of which endpoint is hit.
"""

import threading
import time

import httpx
from prefect import task

BASE_URL = "https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1"

REQUEST_TIMEOUT = 10

# Seconds to leave between successive CHS requests. Module level so tests can
# monkeypatch it to 0.
MIN_REQUEST_INTERVAL = 2.0

# Maximum span the API will serve in one request at SIXTY_MINUTES resolution.
# Documented on the `resolution` parameter of /stations/{id}/data: "it is equal
# to a week (7 days) multiplied by the resolution, but the maximum available is
# 31 days. (a month)". This is why tide data has to be fetched in batches.
MAX_BATCH_DAYS = 31

_rate_limit_lock = threading.Lock()
_last_request_at: float | None = None


def _throttle() -> None:
    """Block until at least MIN_REQUEST_INTERVAL has passed since the last request."""
    global _last_request_at
    with _rate_limit_lock:
        if _last_request_at is not None:
            wait = MIN_REQUEST_INTERVAL - (time.monotonic() - _last_request_at)
            if wait > 0:
                time.sleep(wait)
        _last_request_at = time.monotonic()


def request(path: str, params: dict | None = None) -> httpx.Response:
    """Issue a rate-limited GET against the CHS API and raise on error status."""
    _throttle()
    res = httpx.get(
        f"{BASE_URL}/{path.lstrip('/')}",
        params=params,
        timeout=REQUEST_TIMEOUT,
    )
    res.raise_for_status()
    return res


def fetch_stations(region_code: str = "PAC") -> list[dict]:
    """Return metadata for every station in a CHS region."""
    return request("stations", params={"chs-region-code": region_code}).json()


def fetch_station_data_holdings(station_id: str) -> dict[str, list[dict]]:
    """Return the available data windows for a station, keyed by time series id."""
    holdings = request(f"stations/{station_id}/holdings").json()
    return {h["timeSeriesId"]: h["dataHoldings"] for h in holdings}


def fetch_tide_data_batch(
    station_id: str,
    from_: str,
    to_: str,
    time_series_code: str = "wlp",
    resolution: str = "SIXTY_MINUTES",
) -> list[dict]:
    """Return one batch of time series observations for a station."""
    return request(
        f"stations/{station_id}/data",
        params={
            "time-series-code": time_series_code,
            "from": from_,
            "to": to_,
            "resolution": resolution,
        },
    ).json()


get_stations = task(retries=3, tags=["chs-api"], name="get_stations")(fetch_stations)

get_station_data_holdings = task(
    retries=3, tags=["chs-api"], name="get_station_data_holdings"
)(fetch_station_data_holdings)

get_tide_data_batch = task(retries=5, tags=["chs-api"], name="get_tide_data_batch")(
    fetch_tide_data_batch
)
