"""Error-handling tests for the tide prediction API.

Self-contained by design: no conftest.py, and no dependency on the real
``data/`` directory (which is gitignored and absent in CI). Each test runs
against a synthetic parquet fixture written into ``tmp_path``.
"""

import json

import polars as pl
import pytest
from fastapi.testclient import TestClient

from src.fast_tide_prediction_api.main import app
from src.fast_tide_prediction_api.models import _load_tide_coefficients_cached
from src.fast_tide_prediction_api.settings import get_settings

# Station ids present in the synthetic fixture.
STATION_WITH_COEFS = "teststation01"
STATION_WITHOUT_COEFS = "teststation03"
UNKNOWN_STATION = "nosuchstation"

# Constituent values copied from the shape of a real coefficient file; the
# `lind` indices must be valid utide constituent indices for reconstruction.
_CONSTITUENTS = {
    "constituent_name": ["M2", "K1", "S2", "N2", "O1"],
    "amplitude": [1.452796, 0.471108, 0.457601, 0.295401, 0.290100],
    "phase": [253.920456, 253.249713, 284.479709, 228.385126, 237.860504],
    "amplitude_ci": [2.51e-06, 2.51e-06, 2.54e-06, 2.30e-06, 2.27e-06],
    "frequency": [
        0.08051140067319555,
        0.04178074622180843,
        0.08333333333333333,
        0.0789992486954947,
        0.038730654451387125,
    ],
    "lind": [47, 20, 56, 41, 12],
}

_COEF_METADATA = {
    "mean": "3.050001454669321",
    "slope": "1.5018896151896954e-09",
    "reftime": "739967.0",
    "latitude": "52.77758",
    "opt": json.dumps(
        {
            "twodim": False,
            "gwchlint": False,
            "gwchnone": False,
            "nodiagn": 0,
            "nodsatlint": 0,
            "nodsatnone": 0,
            "notrend": False,
            "prefilt": [],
        }
    ),
}


def write_fixture(tmp_path):
    """Write a synthetic station table and coefficient files under tmp_path.

    Returns the (station_data_path, constituents_dir) pair.
    """
    stations = pl.DataFrame(
        [
            {
                "id": STATION_WITH_COEFS,
                "code": "00001",
                "officialName": "Test Harbour",
                "operating": True,
                "latitude": 52.77758,
                "longitude": -131.011,
                "type": "PERMANENT",
                "alternativeName": None,
            },
            {
                "id": "teststation02",
                "code": "00002",
                "officialName": "Spider Island (North)",
                "operating": False,
                "latitude": 51.654504,
                "longitude": -128.231,
                "type": "TEMPORARY",
                "alternativeName": "Ile de l'Araignee",
            },
            {
                "id": STATION_WITHOUT_COEFS,
                "code": "00003",
                "officialName": "Maple Bay",
                "operating": True,
                "latitude": 48.8,
                "longitude": -123.60961,
                "type": "TEMPORARY",
                "alternativeName": None,
            },
        ]
    )
    station_data_path = tmp_path / "station_data.parquet"
    stations.write_parquet(station_data_path)

    constituents_dir = tmp_path / "station_constituents"
    constituents_dir.mkdir()
    coefs = pl.DataFrame(_CONSTITUENTS)
    for station_id in (STATION_WITH_COEFS, "teststation02"):
        coefs.write_parquet(
            constituents_dir / f"coefs_{station_id}.parquet",
            metadata={**_COEF_METADATA, "station_id": station_id},
        )

    return station_data_path, constituents_dir


def clear_caches():
    """Drop the lru_caches that would otherwise pin stale settings/data."""
    get_settings.cache_clear()
    _load_tide_coefficients_cached.cache_clear()


@pytest.fixture(autouse=True)
def configure_app(tmp_path, monkeypatch):
    """Point the app at the synthetic fixture for every test."""
    station_data_path, constituents_dir = write_fixture(tmp_path)
    monkeypatch.setenv("FAST_TIDE_PREDICTION_STATION_DATA_PATH", str(station_data_path))
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_USERNAME", "test-user")
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_PASSWORD", "test-password")
    monkeypatch.setenv(
        "FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR", str(constituents_dir)
    )
    clear_caches()
    yield
    clear_caches()


@pytest.fixture
def client():
    # raise_server_exceptions=False so unhandled errors become 500 responses
    # instead of propagating, letting us assert 4xx-vs-5xx.
    test_client = TestClient(app, raise_server_exceptions=False)
    test_client.auth = ("test-user", "test-password")
    return test_client


def set_max_points(monkeypatch, value):
    """Lower the response-size cap so over-limit tests stay fast."""
    monkeypatch.setenv("FAST_TIDE_PREDICTION_MAX_PREDICTION_POINTS", str(value))
    get_settings.cache_clear()


def test_missing_credentials_returns_401(client):
    unauthenticated = TestClient(app, raise_server_exceptions=False)
    assert unauthenticated.get("/api/v1/stations").status_code == 401


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/api/v1/stations"),
        ("GET", f"/api/v1/stations/{STATION_WITH_COEFS}"),
        ("GET", f"/api/v1/stations/{STATION_WITH_COEFS}/data"),
        ("GET", f"/api/v1/stations/{STATION_WITH_COEFS}/data/plot"),
        ("POST", f"/api/v1/stations/{STATION_WITH_COEFS}/data"),
        ("POST", "/api/v1/stations/data/bulk"),
    ],
)
def test_every_data_route_still_requires_credentials(method, path):
    """Regression guard: auth moved from the app onto the router for /health.

    401 must win over any other failure, including the missing query params and
    request bodies these calls deliberately omit.
    """
    unauthenticated = TestClient(app, raise_server_exceptions=False)
    assert unauthenticated.request(method, path).status_code == 401


def test_health_is_reachable_without_credentials():
    unauthenticated = TestClient(app, raise_server_exceptions=False)
    response = unauthenticated.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_health_reports_unhealthy_when_station_data_is_missing(monkeypatch, tmp_path):
    """A misconfigured data path must be a 503, not a 500 or a stack trace."""
    monkeypatch.setenv(
        "FAST_TIDE_PREDICTION_STATION_DATA_PATH", str(tmp_path / "nonexistent.parquet")
    )
    clear_caches()

    unauthenticated = TestClient(app, raise_server_exceptions=False)
    response = unauthenticated.get("/health")

    assert response.status_code == 503
    assert response.json() == {
        "status": "unhealthy",
        "detail": "station data unreadable",
    }
    # Unauthenticated endpoint: must not leak filesystem paths or error text.
    assert str(tmp_path) not in response.text


def test_unknown_station_returns_404(client):
    response = client.get(f"/api/v1/stations/{UNKNOWN_STATION}")
    assert response.status_code == 404
    assert response.json() == {"detail": f"Station {UNKNOWN_STATION} not found"}


def test_unknown_station_data_returns_404(client):
    response = client.get(
        f"/api/v1/stations/{UNKNOWN_STATION}/data",
        params={"from": "2025-06-01T00:00:00Z", "to": "2025-06-01T01:00:00Z"},
    )
    assert response.status_code == 404
    assert UNKNOWN_STATION in response.json()["detail"]


def test_station_without_coefficients_returns_404(client):
    response = client.get(
        f"/api/v1/stations/{STATION_WITHOUT_COEFS}/data",
        params={"from": "2025-06-01T00:00:00Z", "to": "2025-06-01T01:00:00Z"},
    )
    assert response.status_code == 404
    assert response.json() == {
        "detail": f"Coefficients for station {STATION_WITHOUT_COEFS} not found"
    }


def test_unknown_station_post_data_returns_404(client):
    response = client.post(
        f"/api/v1/stations/{UNKNOWN_STATION}/data",
        json={"eventDates": ["2025-06-01T00:00:00Z"]},
    )
    assert response.status_code == 404


def test_unknown_station_plot_returns_404(client):
    response = client.get(
        f"/api/v1/stations/{UNKNOWN_STATION}/data/plot",
        params={"from": "2025-06-01T00:00:00Z", "to": "2025-06-01T01:00:00Z"},
    )
    assert response.status_code == 404


def test_bulk_unknown_station_returns_404(client):
    response = client.post(
        "/api/v1/stations/data/bulk",
        json=[
            {"stationId": UNKNOWN_STATION, "eventDates": ["2025-06-01T00:00:00Z"]},
        ],
    )
    assert response.status_code == 404
    assert UNKNOWN_STATION in response.json()["detail"]


def test_reversed_time_range_returns_400(client):
    response = client.get(
        f"/api/v1/stations/{STATION_WITH_COEFS}/data",
        params={"from": "2025-06-02T00:00:00Z", "to": "2025-06-01T00:00:00Z"},
    )
    assert response.status_code == 400
    assert response.json() == {"detail": "Start time must be before end time"}


def test_equal_start_and_end_returns_400(client):
    response = client.get(
        f"/api/v1/stations/{STATION_WITH_COEFS}/data",
        params={"from": "2025-06-01T00:00:00Z", "to": "2025-06-01T00:00:00Z"},
    )
    assert response.status_code == 400


def test_empty_event_dates_returns_400(client):
    response = client.post(
        f"/api/v1/stations/{STATION_WITH_COEFS}/data", json={"eventDates": []}
    )
    assert response.status_code == 400


def test_empty_bulk_request_returns_400(client):
    response = client.post("/api/v1/stations/data/bulk", json=[])
    assert response.status_code == 400


def test_get_data_over_cap_returns_400(client):
    """A two-century minute-resolution range must be rejected, not attempted."""
    response = client.get(
        f"/api/v1/stations/{STATION_WITH_COEFS}/data",
        params={
            "from": "1900-01-01T00:00:00Z",
            "to": "2100-01-01T00:00:00Z",
            "resolution": "ONE_MINUTE",
        },
    )
    assert response.status_code == 400
    detail = response.json()["detail"]
    assert "105190561" in detail
    assert "500000" in detail


def test_get_data_under_cap_succeeds(client, monkeypatch):
    set_max_points(monkeypatch, 5)
    response = client.get(
        f"/api/v1/stations/{STATION_WITH_COEFS}/data",
        params={
            "from": "2025-06-01T00:00:00Z",
            "to": "2025-06-01T01:00:00Z",
            "resolution": "SIXTY_MINUTES",
        },
    )
    assert response.status_code == 200
    assert len(response.json()) == 2


def test_post_data_over_cap_returns_400(client, monkeypatch):
    set_max_points(monkeypatch, 3)
    response = client.post(
        f"/api/v1/stations/{STATION_WITH_COEFS}/data",
        json={"eventDates": [f"2025-06-0{i}T00:00:00Z" for i in range(1, 6)]},
    )
    assert response.status_code == 400
    detail = response.json()["detail"]
    assert "5 prediction points" in detail
    assert "limit of 3" in detail


def test_bulk_data_over_cap_counts_all_stations(client, monkeypatch):
    """The bulk cap applies to the total across stations, not per station."""
    set_max_points(monkeypatch, 5)
    dates = [f"2025-06-0{i}T00:00:00Z" for i in range(1, 4)]
    response = client.post(
        "/api/v1/stations/data/bulk",
        json=[
            {"stationId": STATION_WITH_COEFS, "eventDates": dates},
            {"stationId": "teststation02", "eventDates": dates},
        ],
    )
    assert response.status_code == 400
    assert "6 prediction points" in response.json()["detail"]


def test_bulk_data_under_cap_succeeds(client, monkeypatch):
    set_max_points(monkeypatch, 6)
    dates = [f"2025-06-0{i}T00:00:00Z" for i in range(1, 4)]
    response = client.post(
        "/api/v1/stations/data/bulk",
        json=[
            {"stationId": STATION_WITH_COEFS, "eventDates": dates},
            {"stationId": "teststation02", "eventDates": dates},
        ],
    )
    assert response.status_code == 200
    body = response.json()
    assert [entry["stationId"] for entry in body] == [
        STATION_WITH_COEFS,
        "teststation02",
    ]
    assert all(len(entry["data"]) == 3 for entry in body)


def _write_corrupt_coefficients(constituents_dir, station_id):
    """Write a readable parquet whose metadata is missing a required key."""
    source = constituents_dir / f"coefs_{STATION_WITH_COEFS}.parquet"
    metadata = dict(pl.read_parquet_metadata(source))
    del metadata["reftime"]
    pl.read_parquet(source).write_parquet(
        constituents_dir / f"coefs_{station_id}.parquet", metadata=metadata
    )


def test_corrupt_coefficients_are_a_server_error_not_a_404(client, tmp_path):
    """A corrupt coefficient file is a server-side data problem, so it is a 5xx.

    Regression guard for the interaction between the not-found handlers and
    CoefficientsFormatError: both subclass DomainError, but only the not-found
    errors may become a 404. Reporting a corrupt file as 404 would tell callers
    the station does not exist and hide a broken artifact in the bucket.
    """
    _write_corrupt_coefficients(
        tmp_path / "station_constituents", STATION_WITHOUT_COEFS
    )

    response = client.get(
        f"/api/v1/stations/{STATION_WITHOUT_COEFS}/data",
        params={"from": "2025-06-01T00:00:00Z", "to": "2025-06-01T01:00:00Z"},
    )

    assert response.status_code == 500


def test_bulk_corrupt_coefficients_match_the_single_station_status(client, tmp_path):
    """The bulk route must not relabel a corrupt file as a 404."""
    _write_corrupt_coefficients(
        tmp_path / "station_constituents", STATION_WITHOUT_COEFS
    )

    response = client.post(
        "/api/v1/stations/data/bulk",
        json=[
            {
                "stationId": STATION_WITHOUT_COEFS,
                "eventDates": ["2025-06-01T00:00:00Z"],
            }
        ],
    )

    assert response.status_code == 500
