"""Custom (non-CHS) stations must describe themselves in exactly one place.

The latitude passed to ``utide.solve`` when building a custom station's model
and the latitude published for that station in ``station_data.parquet`` have to
agree: utide uses it to compute nodal corrections, so if the two drift apart the
solved model no longer corresponds to the position clients are told about, and
nothing in the pipeline would notice.
"""

from src.scripts import build_hakaipruthbay_model as builder
from src.scripts.config import CUSTOM_STATIONS, HAKAI_PRUTH_BAY


def test_pruth_bay_is_registered_as_a_custom_station():
    assert HAKAI_PRUTH_BAY in CUSTOM_STATIONS


def test_builder_solves_at_the_registered_latitude():
    """Regression guard for the duplicated latitude constant."""
    assert builder.LATITUDE == HAKAI_PRUTH_BAY["latitude"]


def test_builder_writes_the_registered_station_id():
    """The output file name must match the id advertised to clients.

    The API resolves coefficients as ``coefs_{station_id}.parquet``, so a
    mismatch here means the station is listed but its predictions 404.
    """
    assert builder.STATION_ID == HAKAI_PRUTH_BAY["id"]


def test_builder_does_not_hardcode_station_identity():
    """The literals must not reappear in the module source.

    Cheap but effective: it fails if someone reintroduces a second copy of the
    latitude or id instead of reading it from config.
    """
    from pathlib import Path

    source = Path(builder.__file__).read_text()
    assert str(HAKAI_PRUTH_BAY["latitude"]) not in source
    assert f'"{HAKAI_PRUTH_BAY["id"]}"' not in source


def test_every_custom_station_has_the_fields_the_api_model_requires():
    """Custom stations are concatenated onto the CHS frame, so fields must match.

    A missing key would surface as a null in station_data.parquet and fail
    validation in the API's Station model at request time.
    """
    required = {
        "id",
        "code",
        "officialName",
        "latitude",
        "longitude",
        "type",
        "operating",
    }
    for station in CUSTOM_STATIONS:
        assert required <= set(station), (
            f"custom station {station.get('id')!r} is missing {required - set(station)}"
        )
