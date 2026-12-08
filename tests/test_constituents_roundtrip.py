"""Tests for the coefficient parquet format.

The parquet files are the only interface between the data-processing scripts
and the API, so what is pinned here is not the file layout as such but the
*predictions*: solve -> write -> read -> reconstruct must give the same water
levels as reconstructing straight off the ``utide.solve()`` result. Change the
metadata encoding and this fails.

Everything is synthesised in ``tmp_path``; nothing reads the real ``data/``
directory (which is gitignored and absent in CI).
"""

import asyncio

import numpy as np
import polars as pl
import pyarrow.parquet as pq
import pytest
import utide
from numpy.testing import assert_allclose

from src.fast_tide_prediction_api.constituents import (
    FLOAT_METADATA_KEYS,
    FORMAT_VERSION,
    FORMAT_VERSION_METADATA_KEY,
    OPT_FIELDS,
    OPT_METADATA_KEY,
    STATION_ID_METADATA_KEY,
    CoefficientsFormatError,
    coefficients_path,
    read_coefficients,
    write_coefficients,
)
from src.fast_tide_prediction_api.exceptions import CoefficientsNotFoundError
from src.fast_tide_prediction_api.models import (
    TideCoefficients,
    _load_tide_coefficients_cached,
)
from src.fast_tide_prediction_api.settings import get_settings

STATION_ID = "synthetictest"
LATITUDE = 49.0

# (amplitude in m, phase in degrees, period in hours)
_TIDE_SIGNAL = {
    "M2": (1.5, 250.0, 12.4206012),
    "S2": (0.45, 285.0, 12.0),
    "K1": (0.47, 253.0, 23.9344696),
    "O1": (0.27, 235.0, 25.8193417),
}
_MEAN_LEVEL = 3.0


@pytest.fixture(autouse=True)
def _clear_caches(monkeypatch):
    """Both the coefficient loader and the settings are lru_cached."""
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_USERNAME", "test-user")
    monkeypatch.setenv("FAST_TIDE_PREDICTION_AUTH_PASSWORD", "test-password")
    _load_tide_coefficients_cached.cache_clear()
    get_settings.cache_clear()
    yield
    _load_tide_coefficients_cached.cache_clear()
    get_settings.cache_clear()


@pytest.fixture(scope="module")
def solved_coefficients():
    """A real ``utide.solve()`` result, using the same parameters as the scripts.

    A year of hourly data keeps this at well under a second even with
    ``conf_int="MC"``, so there is no need to deviate from what
    ``build_station_models.solve_coefs`` actually does.
    """
    hours = 365 * 24
    times = np.datetime64("2020-01-01T00:00") + np.arange(hours) * np.timedelta64(
        1, "h"
    )
    elapsed = np.arange(hours, dtype=float)

    elevation = np.full(hours, _MEAN_LEVEL)
    for amplitude, phase, period in _TIDE_SIGNAL.values():
        elevation += amplitude * np.cos(
            2 * np.pi * elapsed / period - np.deg2rad(phase)
        )
    # A little noise so the confidence intervals are non-degenerate.
    elevation += np.random.default_rng(0).normal(0.0, 0.02, hours)

    return utide.solve(
        times,
        elevation,
        lat=LATITUDE,
        conf_int="MC",
        method="robust",
        Rayleigh_min=1,
        verbose=False,
    )


@pytest.fixture
def prediction_times():
    """Times to predict at, deliberately outside the window that was fitted.

    A wrong ``reftime`` or ``slope`` shows up here; inside the fit window a
    reftime error can stay small enough to hide.
    """
    start = np.datetime64("2021-06-01T00:00")
    times = start + np.arange(30 * 24 * 4) * np.timedelta64(15, "m")
    # utils._predict_tides_sync hands utide milliseconds since the epoch; use
    # the same representation so this exercises the production call.
    return times.astype("datetime64[ms]").astype(float)


def _reconstruct(coefficients, times) -> np.ndarray:
    return utide.reconstruct(times, coefficients, verbose=False).h


def _load_through_api(constituents_dir) -> TideCoefficients:
    """Load exactly the way the API does, cache included."""
    return _load_tide_coefficients_cached(STATION_ID, str(constituents_dir), "local")


def _patch_metadata(path, *, drop=(), update=None):
    """Rewrite a coefficient file's key/value metadata, keeping the columns."""
    table = pq.read_table(path)
    metadata = dict(table.schema.metadata or {})
    for key in drop:
        metadata.pop(key.encode(), None)
    for key, value in (update or {}).items():
        metadata[key.encode()] = value.encode()
    pq.write_table(table.replace_schema_metadata(metadata), path, compression="zstd")


def test_round_trip_preserves_predictions(
    solved_coefficients, prediction_times, tmp_path
):
    """The contract: a written-then-read file predicts what the solve did.

    This is the assertion the whole format hangs off. Both sides are fed to
    ``utide.reconstruct`` over identical timestamps.
    """
    write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    round_tripped = _load_through_api(tmp_path)

    expected = _reconstruct(solved_coefficients, prediction_times)
    actual = _reconstruct(round_tripped.model_dump(), prediction_times)

    # Every value survives as a float64, so this should be exact; the tight
    # tolerance is there to catch a lossy encoding, not numerical drift.
    assert_allclose(actual, expected, rtol=1e-12, atol=1e-12)


def test_round_trip_preserves_coefficients(solved_coefficients, tmp_path):
    """The individual fields, so a failure above is easy to localise."""
    write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    loaded = _load_through_api(tmp_path)

    assert list(loaded.name) == list(solved_coefficients.name)
    assert_allclose(loaded.A, solved_coefficients.A, rtol=0, atol=0)
    assert_allclose(loaded.g, solved_coefficients.g, rtol=0, atol=0)
    assert_allclose(loaded.A_ci, solved_coefficients.A_ci, rtol=0, atol=0)
    assert loaded.mean == solved_coefficients.mean
    assert loaded.slope == solved_coefficients.slope
    assert_allclose(loaded.aux.frq, solved_coefficients.aux.frq, rtol=0, atol=0)
    assert list(loaded.aux.lind) == list(solved_coefficients.aux.lind)
    assert loaded.aux.reftime == solved_coefficients.aux.reftime
    assert loaded.aux.lat == LATITUDE
    for field in OPT_FIELDS:
        assert getattr(loaded.aux.opt, field) == solved_coefficients.aux.opt[field]


def test_written_metadata_keys(solved_coefficients, tmp_path):
    """Pins the on-disk key names, since old files in the bucket rely on them."""
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)

    assert path == tmp_path / f"coefs_{STATION_ID}.parquet"
    metadata = pl.read_parquet_metadata(path)
    assert metadata[STATION_ID_METADATA_KEY] == STATION_ID
    assert metadata[FORMAT_VERSION_METADATA_KEY] == FORMAT_VERSION
    for key in FLOAT_METADATA_KEYS:
        assert key in metadata
    assert set(pl.read_parquet(path).columns) == {
        "constituent_name",
        "amplitude",
        "phase",
        "amplitude_ci",
        "frequency",
        "lind",
    }


def test_reader_accepts_files_without_a_format_version(
    solved_coefficients, prediction_times, tmp_path
):
    """The ~300 files already in S3 predate versioning; they must still load.

    A missing ``format_version`` means version 1, not "reject".
    """
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, drop=[FORMAT_VERSION_METADATA_KEY])
    assert FORMAT_VERSION_METADATA_KEY not in pl.read_parquet_metadata(path)

    loaded = _load_through_api(tmp_path)
    assert_allclose(
        _reconstruct(loaded.model_dump(), prediction_times),
        _reconstruct(solved_coefficients, prediction_times),
        rtol=1e-12,
        atol=1e-12,
    )
    assert read_coefficients(STATION_ID, tmp_path).metadata.format_version == "1"


def test_unknown_format_version_is_rejected(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, update={FORMAT_VERSION_METADATA_KEY: "2"})

    with pytest.raises(CoefficientsFormatError, match="format_version"):
        _load_through_api(tmp_path)


@pytest.mark.parametrize("key", FLOAT_METADATA_KEYS)
def test_missing_numeric_metadata_raises_instead_of_defaulting(
    solved_coefficients, tmp_path, key
):
    """Silently defaulting reftime/mean/slope/latitude yields wrong tides."""
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, drop=[key])

    with pytest.raises(CoefficientsFormatError, match=key):
        _load_through_api(tmp_path)


def test_unparseable_numeric_metadata_raises(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, update={"reftime": "not-a-number"})

    with pytest.raises(CoefficientsFormatError, match="reftime"):
        _load_through_api(tmp_path)


def test_missing_opt_metadata_raises(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, drop=[OPT_METADATA_KEY])

    with pytest.raises(CoefficientsFormatError, match=OPT_METADATA_KEY):
        _load_through_api(tmp_path)


def test_incomplete_opt_metadata_raises(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, update={OPT_METADATA_KEY: '{"twodim": false}'})

    with pytest.raises(CoefficientsFormatError, match="notrend"):
        _load_through_api(tmp_path)


def test_invalid_opt_json_raises(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    _patch_metadata(path, update={OPT_METADATA_KEY: "{not json"})

    with pytest.raises(CoefficientsFormatError, match="JSON"):
        _load_through_api(tmp_path)


def test_missing_column_raises(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    table = pq.read_table(path)
    pq.write_table(table.drop_columns(["lind"]), path, compression="zstd")

    with pytest.raises(CoefficientsFormatError, match="lind"):
        _load_through_api(tmp_path)


def test_empty_file_raises(solved_coefficients, tmp_path):
    path = write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    table = pq.read_table(path)
    pq.write_table(table.slice(0, 0), path, compression="zstd")

    with pytest.raises(CoefficientsFormatError, match="no constituents"):
        _load_through_api(tmp_path)


def test_absent_file_raises_not_found(tmp_path):
    """A missing station is still a not-found, not a format error."""
    assert not (tmp_path / f"coefs_{STATION_ID}.parquet").exists()

    with pytest.raises(CoefficientsNotFoundError):
        _load_through_api(tmp_path)


def test_from_station_id_reads_the_configured_directory(
    solved_coefficients, prediction_times, tmp_path, monkeypatch
):
    """The public API entry point, end to end through Settings."""
    write_coefficients(solved_coefficients, STATION_ID, tmp_path)
    monkeypatch.setenv("FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR", str(tmp_path))
    get_settings.cache_clear()

    loaded = asyncio.run(TideCoefficients.from_station_id(STATION_ID))

    assert_allclose(
        _reconstruct(loaded.model_dump(), prediction_times),
        _reconstruct(solved_coefficients, prediction_times),
        rtol=1e-12,
        atol=1e-12,
    )


def test_coefficients_path_supports_s3_prefixes():
    """The reader is also pointed at s3:// prefixes in deployment."""
    assert (
        coefficients_path("s3://bucket/station_constituents", "abc123")
        == "s3://bucket/station_constituents/coefs_abc123.parquet"
    )
