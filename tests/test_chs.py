"""Tests for the CHS API client.

These never touch the network: httpx.get is replaced with a client backed by
httpx.MockTransport, so the handler sees the exact request the code built.
"""

import httpx
import pytest

from src.scripts import chs


@pytest.fixture(autouse=True)
def _no_rate_limit(monkeypatch):
    """Keep tests fast and independent of the real 2s spacing."""
    monkeypatch.setattr(chs, "MIN_REQUEST_INTERVAL", 0.0)
    monkeypatch.setattr(chs, "_last_request_at", None)


def mock_chs(monkeypatch, handler):
    """Route chs.request through MockTransport and record every request."""
    requests: list[httpx.Request] = []

    def recording_handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    client = httpx.Client(transport=httpx.MockTransport(recording_handler))

    def fake_get(url, params=None, timeout=None):
        return client.get(url, params=params)

    monkeypatch.setattr(chs.httpx, "get", fake_get)
    return requests


def json_response(payload, status_code=200):
    return lambda request: httpx.Response(status_code, json=payload)


def test_fetch_stations_requests_stations_endpoint_with_region(monkeypatch):
    requests = mock_chs(monkeypatch, json_response([{"id": "abc"}]))

    assert chs.fetch_stations() == [{"id": "abc"}]

    (request,) = requests
    assert request.url.path == "/api/v1/stations"
    assert request.url.params["chs-region-code"] == "PAC"


def test_fetch_stations_passes_region_code_through(monkeypatch):
    requests = mock_chs(monkeypatch, json_response([]))

    chs.fetch_stations(region_code="ATL")

    assert requests[0].url.params["chs-region-code"] == "ATL"


def test_fetch_station_data_holdings_keys_by_time_series_id(monkeypatch):
    payload = [
        {
            "timeSeriesId": "ts-1",
            "dataHoldings": [{"dateStart": "2020-01-01T00:00:00Z"}],
        },
        {"timeSeriesId": "ts-2", "dataHoldings": []},
    ]
    requests = mock_chs(monkeypatch, json_response(payload))

    holdings = chs.fetch_station_data_holdings("station-9")

    assert set(holdings) == {"ts-1", "ts-2"}
    assert holdings["ts-1"] == [{"dateStart": "2020-01-01T00:00:00Z"}]
    assert requests[0].url.path == "/api/v1/stations/station-9/holdings"


def test_fetch_tide_data_batch_sends_all_query_params(monkeypatch):
    requests = mock_chs(monkeypatch, json_response([{"eventDate": "x", "value": 1.0}]))

    chs.fetch_tide_data_batch(
        "station-9",
        "2024-01-01T00:00:00Z",
        "2024-02-01T00:00:00Z",
        time_series_code="wlo",
    )

    request = requests[0]
    assert request.url.path == "/api/v1/stations/station-9/data"
    assert request.url.params["time-series-code"] == "wlo"
    assert request.url.params["from"] == "2024-01-01T00:00:00Z"
    assert request.url.params["to"] == "2024-02-01T00:00:00Z"
    assert request.url.params["resolution"] == "SIXTY_MINUTES"


def test_base_url_is_defined_once():
    """The base URL must not be re-hardcoded at the call sites."""
    from src.scripts import build_station_models, pull_station_data

    for module in (build_station_models, pull_station_data):
        source = open(module.__file__, encoding="utf-8").read()
        assert "iwls" not in source


@pytest.mark.parametrize("status_code", [400, 404, 500, 503])
def test_request_raises_for_error_status(monkeypatch, status_code):
    mock_chs(monkeypatch, json_response({"message": "boom"}, status_code=status_code))

    with pytest.raises(httpx.HTTPStatusError) as excinfo:
        chs.fetch_stations()

    assert excinfo.value.response.status_code == status_code


def test_error_surfaces_status_and_body(monkeypatch):
    """Regression: get_stations used to raise a bare ValueError('Something went wrong')."""
    mock_chs(monkeypatch, json_response({"message": "region unknown"}, status_code=422))

    with pytest.raises(httpx.HTTPStatusError) as excinfo:
        chs.fetch_stations(region_code="NOPE")

    assert "422" in str(excinfo.value)
    assert excinfo.value.response.json() == {"message": "region unknown"}


def test_requests_are_spaced_by_the_rate_limit(monkeypatch):
    monkeypatch.setattr(chs, "MIN_REQUEST_INTERVAL", 2.0)
    mock_chs(monkeypatch, json_response([]))

    slept: list[float] = []
    monkeypatch.setattr(chs.time, "sleep", slept.append)

    chs.fetch_stations()
    assert slept == [], "the first request should not wait"

    chs.fetch_stations()
    assert len(slept) == 1
    assert 1.5 < slept[0] <= 2.0


def test_timeout_is_applied(monkeypatch):
    recorded = {}

    def fake_get(url, params=None, timeout=None):
        recorded["timeout"] = timeout
        return httpx.Response(200, json=[], request=httpx.Request("GET", url))

    monkeypatch.setattr(chs.httpx, "get", fake_get)
    chs.fetch_stations()

    assert recorded["timeout"] == chs.REQUEST_TIMEOUT


def test_holdings_request_is_rate_limited_like_other_calls(monkeypatch):
    """The holdings call used to skip the timeout and share no rate limiter."""
    monkeypatch.setattr(chs, "MIN_REQUEST_INTERVAL", 2.0)
    mock_chs(monkeypatch, json_response([]))

    slept: list[float] = []
    monkeypatch.setattr(chs.time, "sleep", slept.append)

    chs.fetch_stations()
    chs.fetch_station_data_holdings("station-1")

    assert len(slept) == 1, "spacing is shared across endpoints"


@pytest.mark.parametrize(
    ("wrapper", "retries"),
    [
        (chs.get_stations, 3),
        (chs.get_station_data_holdings, 3),
        (chs.get_tide_data_batch, 5),
    ],
)
def test_prefect_wrappers_keep_tags_and_retries(wrapper, retries):
    assert "chs-api" in wrapper.tags
    assert wrapper.retries == retries
