"""Smoke tests: the app imports and its configuration surface behaves.

These deliberately avoid touching the `data/` directory, which is gitignored and
absent in CI. Behavioural tests for the endpoints live alongside them in tests/.
"""

import pytest


def test_app_imports_and_is_titled():
    from src.fast_tide_prediction_api.main import app

    assert app.title == "Fast Tide Prediction API"


def test_expected_v1_routes_are_registered():
    from src.fast_tide_prediction_api.main import app

    paths = {route.path for route in app.routes}  # type: ignore[attr-defined]
    expected = {
        "/api/v1/stations",
        "/api/v1/stations/{station_id}",
        "/api/v1/stations/{station_id}/data",
        "/api/v1/stations/data/bulk",
        "/api/v1/stations/{station_id}/data/plot",
    }
    # Subset rather than equality so adding routes does not break this test.
    assert expected <= paths


def test_settings_read_from_env_prefix(monkeypatch, tmp_path):
    from src.fast_tide_prediction_api.settings import Settings

    monkeypatch.setenv(
        "FAST_TIDE_PREDICTION_STATION_DATA_PATH", str(tmp_path / "stations.parquet")
    )
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_USERNAME", "user")
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_PASSWORD", "not-the-default")

    settings = Settings()

    assert settings.station_data_path == str(tmp_path / "stations.parquet")
    assert settings.auth_password == "not-the-default"
    assert settings.is_s3_data is False
    assert settings.storage_options == {}


def test_s3_paths_use_anonymous_storage_options(monkeypatch):
    from src.fast_tide_prediction_api.settings import Settings

    monkeypatch.setenv(
        "FAST_TIDE_PREDICTION_STATION_DATA_PATH", "s3://example-bucket/stations.parquet"
    )
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_USERNAME", "user")
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_PASSWORD", "password")

    settings = Settings()

    assert settings.is_s3_data is True
    assert settings.storage_options == {"skip_signature": "true"}


@pytest.mark.parametrize("missing", ["USERNAME", "PASSWORD"])
def test_settings_require_auth_credentials(monkeypatch, missing):
    """No default credentials: a missing username or password must fail loudly."""
    from pydantic import ValidationError

    from src.fast_tide_prediction_api.settings import Settings

    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_USERNAME", "user")
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_PASSWORD", "password")
    monkeypatch.delenv(f"FAST_TIDE_PREDICTION_AUTH_{missing}")

    with pytest.raises(ValidationError):
        Settings()
