from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    station_data_path: str = str(
        Path(__file__).parents[2] / "data" / "station_data.parquet"
    )
    station_constituents_dir: str = str(
        Path(__file__).parents[2] / "data" / "station_constituents"
    )
    auth_username: str = "admin"
    auth_password: str = "admin"

    model_config = SettingsConfigDict(env_prefix="fast_tide_prediction_", frozen=True)

    @property
    def is_s3_data(self) -> bool:
        """Check if data paths are S3 URLs."""
        return self.station_data_path.startswith("s3://")

    @property
    def storage_options(self) -> dict[str, str]:
        """Get storage options for S3 access (anonymous public buckets)."""
        if self.is_s3_data:
            return {"skip_signature": "true"}
        return {}


@lru_cache
def get_settings() -> Settings:
    """Get cached Settings instance for dependency injection."""
    return Settings()
