from pathlib import Path

DATA_DIR = Path(__file__).parents[2] / "data"
STATION_DATA_FILE = DATA_DIR / "station_data.parquet"
TIDE_COMPONENTS_DIR = DATA_DIR / "station_constituents"

# Stations that failed to build are recorded here for debugging. Kept inside
# DATA_DIR so build runs do not leave untracked files in the repo root.
FAILED_BUILDS_FILE = DATA_DIR / "failed_to_build.csv"

# Stations that are not served by the CHS API and are modelled from local data.
# This is the single source of truth for their metadata: the latitude here is
# the same value that must be passed to utide.solve when building the model, so
# both the advertised station and the solved model stay in agreement.
HAKAI_PRUTH_BAY = {
    "id": "hakaipruthbay",
    "code": 99999,
    "officialName": "Hakai Pruth Bay",
    "latitude": 51.654504,
    "longitude": -128.129455,
    "type": "TEMPORARY",
    "operating": True,
}

CUSTOM_STATIONS = [HAKAI_PRUTH_BAY]
