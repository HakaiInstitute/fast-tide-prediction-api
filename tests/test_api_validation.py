"""Input-normalization tests for the tide prediction API.

Self-contained by design: no conftest.py, and no dependency on the real
``data/`` directory (which is gitignored and absent in CI). Each test runs
against a synthetic parquet fixture written into ``tmp_path``.
"""

import json
import os
import time
from datetime import UTC, datetime

import polars as pl
import pytest
from fastapi.testclient import TestClient

from src.fast_tide_prediction_api.main import app
from src.fast_tide_prediction_api.models import _load_tide_coefficients_cached
from src.fast_tide_prediction_api.settings import get_settings
from src.fast_tide_prediction_api.validators import ensure_utc

STATION_ID = "teststation01"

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
    "station_id": STATION_ID,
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
    """Write a synthetic station table and coefficient file under tmp_path.

    Station names deliberately include regex metacharacters and a null
    alternativeName so the name filter can be exercised.
    """
    stations = pl.DataFrame(
        [
            {
                "id": STATION_ID,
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
                "id": "teststation03",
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
    pl.DataFrame(_CONSTITUENTS).write_parquet(
        constituents_dir / f"coefs_{STATION_ID}.parquet", metadata=_COEF_METADATA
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
    test_client = TestClient(app, raise_server_exceptions=False)
    test_client.auth = ("test-user", "test-password")
    return test_client


@pytest.fixture
def non_utc_timezone():
    """Force a non-UTC process timezone.

    Without this the naive-datetime tests pass trivially, because a naive
    datetime resolved against a UTC process clock already yields UTC.
    Not managed by monkeypatch: tzset() must be called after the env is
    restored, which happens after monkeypatch's own teardown.
    """
    if not hasattr(time, "tzset"):
        pytest.skip("forcing a process timezone requires time.tzset")

    original = os.environ.get("TZ")
    os.environ["TZ"] = "America/Vancouver"
    time.tzset()
    try:
        yield
    finally:
        if original is None:
            del os.environ["TZ"]
        else:
            os.environ["TZ"] = original
        time.tzset()


def get_data(client, start, end, **params):
    response = client.get(
        f"/api/v1/stations/{STATION_ID}/data",
        params={"from": start, "to": end, **params},
    )
    assert response.status_code == 200, response.text
    return response.json()


# --- ensure_utc unit behaviour ------------------------------------------------


def test_ensure_utc_treats_naive_as_utc():
    assert ensure_utc(datetime(2025, 6, 1, 12, 0)) == datetime(
        2025, 6, 1, 12, 0, tzinfo=UTC
    )


def test_ensure_utc_converts_aware_to_utc():
    parsed = datetime.fromisoformat("2025-06-01T05:00:00-07:00")
    assert ensure_utc(parsed) == datetime(2025, 6, 1, 12, 0, tzinfo=UTC)


# --- datetime handling on the GET data route ---------------------------------


def test_naive_datetime_is_interpreted_as_utc(client, non_utc_timezone):
    """The bug: a naive datetime used to resolve against the server's TZ."""
    naive = get_data(client, "2025-06-01T00:00:00", "2025-06-01T01:00:00")
    explicit = get_data(client, "2025-06-01T00:00:00Z", "2025-06-01T01:00:00Z")
    assert naive == explicit


def test_zulu_and_numeric_utc_offset_agree(client, non_utc_timezone):
    zulu = get_data(client, "2025-06-01T00:00:00Z", "2025-06-01T01:00:00Z")
    numeric = get_data(client, "2025-06-01T00:00:00+00:00", "2025-06-01T01:00:00+00:00")
    assert zulu == numeric


def test_non_utc_offset_is_converted(client, non_utc_timezone):
    """A -07:00 timestamp must equal the same instant expressed in UTC."""
    pacific = get_data(client, "2025-05-31T17:00:00-07:00", "2025-05-31T18:00:00-07:00")
    utc = get_data(client, "2025-06-01T00:00:00Z", "2025-06-01T01:00:00Z")
    assert pacific == utc


def test_predictions_are_sensitive_to_a_seven_hour_shift(client, non_utc_timezone):
    """Guards the tests above from passing on a time-insensitive model."""
    midnight_utc = get_data(client, "2025-06-01T00:00:00Z", "2025-06-01T01:00:00Z")
    seven_hours_later = get_data(
        client, "2025-06-01T00:00:00-07:00", "2025-06-01T01:00:00-07:00"
    )
    assert midnight_utc[0]["value"] != seven_hours_later[0]["value"]


def test_returned_timestamps_are_utc(client, non_utc_timezone):
    data = get_data(client, "2025-06-01T00:00:00", "2025-06-01T01:00:00")
    assert data[0]["eventDate"] == "2025-06-01T00:00:00Z"


# --- datetime handling on the POST routes ------------------------------------


def test_post_naive_event_dates_are_utc(client, non_utc_timezone):
    def post(event_date):
        response = client.post(
            f"/api/v1/stations/{STATION_ID}/data", json={"eventDates": [event_date]}
        )
        assert response.status_code == 200, response.text
        return response.json()

    assert post("2025-06-01T00:00:00") == post("2025-06-01T00:00:00Z")
    assert post("2025-05-31T17:00:00-07:00") == post("2025-06-01T00:00:00Z")


def test_bulk_naive_event_dates_are_utc(client, non_utc_timezone):
    def post(event_date):
        response = client.post(
            "/api/v1/stations/data/bulk",
            json=[{"stationId": STATION_ID, "eventDates": [event_date]}],
        )
        assert response.status_code == 200, response.text
        return response.json()

    assert post("2025-06-01T00:00:00") == post("2025-06-01T00:00:00Z")


def test_plot_accepts_naive_datetimes(client, non_utc_timezone):
    response = client.get(
        f"/api/v1/stations/{STATION_ID}/data/plot",
        params={"from": "2025-06-01T00:00:00", "to": "2025-06-01T06:00:00"},
    )
    assert response.status_code == 200, response.text
    assert "plotly" in response.text


# --- name filtering ----------------------------------------------------------


def names(client, **params):
    response = client.get("/api/v1/stations", params=params)
    assert response.status_code == 200, response.text
    return [station["officialName"] for station in response.json()]


def test_unbalanced_parenthesis_is_not_a_server_error(client):
    """`?name=(` used to reach polars as an invalid regex and 500.

    It is now a literal search, so it matches the one station whose name
    actually contains a parenthesis.
    """
    response = client.get("/api/v1/stations", params={"name": "("})
    assert response.status_code == 200
    assert [station["officialName"] for station in response.json()] == [
        "Spider Island (North)"
    ]


def test_regex_metacharacters_are_matched_literally(client):
    assert names(client, name=".*") == []
    assert names(client, name="Island (North)") == ["Spider Island (North)"]


def test_catastrophic_backtracking_pattern_is_inert(client):
    response = client.get("/api/v1/stations", params={"name": "(a+)+$"})
    assert response.status_code == 200
    assert response.json() == []


def test_name_filter_is_case_insensitive(client):
    assert names(client, name="sPiDeR") == ["Spider Island (North)"]
    assert names(client, name="SPIDER") == ["Spider Island (North)"]


def test_name_filter_matches_alternative_name(client):
    assert names(client, name="araignee") == ["Spider Island (North)"]


def test_null_alternative_name_does_not_suppress_official_name_match(client):
    """Stations 01 and 03 have a null alternativeName."""
    assert names(client, name="bay") == ["Maple Bay"]
    assert names(client, name="harbour") == ["Test Harbour"]


def test_unfiltered_listing_returns_all_stations(client):
    assert names(client) == ["Maple Bay", "Spider Island (North)", "Test Harbour"]


# --- misc validation ---------------------------------------------------------


def test_default_time_series_code_is_wlp(client):
    """The default used to be the bare string "wlp" rather than the enum."""
    default = get_data(client, "2025-06-01T00:00:00Z", "2025-06-01T06:00:00Z")
    explicit = get_data(
        client, "2025-06-01T00:00:00Z", "2025-06-01T06:00:00Z", time_series_code="wlp"
    )
    assert default == explicit
    # 15 minute resolution is the wlp default: 6h -> 25 points inclusive.
    assert len(default) == 25


def test_wlp_hilo_returns_fewer_points_than_wlp(client):
    hilo = get_data(
        client,
        "2025-06-01T00:00:00Z",
        "2025-06-02T00:00:00Z",
        time_series_code="wlp-hilo",
    )
    assert 0 < len(hilo) < 10


def test_invalid_time_series_code_is_rejected(client):
    response = client.get(
        f"/api/v1/stations/{STATION_ID}/data",
        params={
            "from": "2025-06-01T00:00:00Z",
            "to": "2025-06-01T01:00:00Z",
            "time_series_code": "not-a-code",
        },
    )
    assert response.status_code == 422
