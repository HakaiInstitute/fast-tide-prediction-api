import polars as pl
from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.assets import materialize

from .chs import get_stations
from .config import CUSTOM_STATIONS, STATION_DATA_FILE, TIDE_COMPONENTS_DIR


@task
def remove_unmodelled_stations(stations: pl.DataFrame) -> pl.DataFrame:
    modelled_station_ids = {
        s.stem[len("coefs_") :] for s in TIDE_COMPONENTS_DIR.glob("*.parquet")
    }
    return stations.filter(pl.col("id").is_in(modelled_station_ids))


@materialize(f"file://{STATION_DATA_FILE}", tags=["disk"])
def save_station_data(stations: pl.DataFrame) -> str:
    STATION_DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(STATION_DATA_FILE, "wb") as f:
        stations.write_parquet(f)
    return str(STATION_DATA_FILE)


@task
def add_custom_stations(stations: pl.DataFrame) -> pl.DataFrame:
    """Add stations modelled from local data to the CHS station list.

    Their metadata lives in config.CUSTOM_STATIONS so that the latitude
    advertised here is the same one used to solve the model.
    """
    custom = pl.DataFrame(CUSTOM_STATIONS)
    return pl.concat([stations, custom], how="diagonal_relaxed")


@flow(log_prints=True)
def pull_station_data():
    raw_stations = get_stations()

    stations = pl.DataFrame(raw_stations, infer_schema_length=200)
    stations = remove_unmodelled_stations(stations)
    stations = add_custom_stations(stations)
    outputfile = save_station_data(stations)
    print(f"Saved {len(stations)} stations to {outputfile}")

    create_table_artifact(stations.to_dict(as_series=False), "stations")


if __name__ == "__main__":
    pull_station_data()
