from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    station_data_path: str = str(
        Path(__file__).parents[2] / "data" / "station_data.parquet"
    )
    station_constituents_dir: str = str(
        Path(__file__).parents[2] / "data" / "station_constituents"
    )
    # Required, with no defaults: this repo is public, so any default value would
    # be a published credential. The app refuses to start without both.
    auth_username: str = Field(min_length=1)
    auth_password: str = Field(min_length=1)
    # Upper bound on the number of tide predictions a single request may
    # materialize. Unbounded requests can exhaust memory and block workers.
    max_prediction_points: int = 500_000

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
