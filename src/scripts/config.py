from pathlib import Path

DATA_DIR = Path(__file__).parents[2] / "data"
STATION_DATA_FILE = DATA_DIR / "station_data.parquet"
TIDE_COMPONENTS_DIR = DATA_DIR / "station_constituents"
