import polars as pl
from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.assets import materialize

from .build_station_models import get_stations
from .config import STATION_DATA_FILE, TIDE_COMPONENTS_DIR


@task
def remove_unmodelled_stations(stations: pl.DataFrame) -> pl.DataFrame:
    # Support both .parquet (new) and .npz (legacy) formats
    modelled_station_ids = {
        s.stem[len("coefs_") :] for s in TIDE_COMPONENTS_DIR.glob("*.parquet")
    } | {s.stem[len("coefs_") :] for s in TIDE_COMPONENTS_DIR.glob("*.npz")}
    return stations.filter(pl.col("id").is_in(modelled_station_ids))


@materialize(f"file://{STATION_DATA_FILE}", tags=["disk"])
def save_station_data(stations: pl.DataFrame) -> str:
    with open(STATION_DATA_FILE, "wb") as f:
        stations.write_parquet(f)
    return str(STATION_DATA_FILE)


@task
def add_hakaipruthbay_station(stations: pl.DataFrame) -> pl.DataFrame:
    """Add Hakai Pruth Bay custom station to the station list."""
    hakaipruthbay = pl.DataFrame(
        {
            "id": ["hakaipruthbay"],
            "code": [99999],
            "officialName": ["Hakai Pruth Bay"],
            "latitude": [51.654504],
            "longitude": [-128.129455],
            "type": ["TEMPORARY"],
            "operating": [True],
        }
    )
    return pl.concat([stations, hakaipruthbay], how="diagonal_relaxed")


@flow(log_prints=True)
def pull_station_data():
    raw_stations = get_stations()

    stations = pl.DataFrame(raw_stations, infer_schema_length=200)
    stations = remove_unmodelled_stations(stations)
    stations = add_hakaipruthbay_station(stations)
    outputfile = save_station_data(stations)
    print(f"Saved {len(stations)} stations to {outputfile}")

    create_table_artifact(stations.to_dict(as_series=False), "stations")


if __name__ == "__main__":
    pull_station_data()
