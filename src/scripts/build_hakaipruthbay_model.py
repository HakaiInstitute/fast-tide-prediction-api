#!/usr/bin/env python
"""
Prefect flow to build tide model for Hakai Pruth Bay station.

This station uses custom data and custom utide parameters:
- method: "robust" (instead of "ols")
- Rayleigh_min: 1 (instead of 0.95)
"""

from datetime import timedelta
from pathlib import Path

import polars as pl
import utide
from prefect import flow, task

from ..fast_tide_prediction_api.constituents import write_coefficients
from .config import HAKAI_PRUTH_BAY, TIDE_COMPONENTS_DIR

# The latitude used to solve the model must match the one advertised for the
# station, so both come from config.HAKAI_PRUTH_BAY rather than being repeated
# here. utide uses it to compute nodal corrections, so a mismatch between the
# solved model and the published station position would be a real error.
STATION_ID = HAKAI_PRUTH_BAY["id"]
LATITUDE = HAKAI_PRUTH_BAY["latitude"]


@task
def load_pruth_data(csv_path: str) -> pl.DataFrame:
    """Load Pruth Bay tide data from CSV."""
    df = pl.read_csv(csv_path)
    df = df.with_columns(
        pl.col("time").str.to_datetime() + timedelta(hours=8)  # Convert to UTC
    )
    print(f"Loaded {len(df)} records from {csv_path}")
    return df


@task(tags=["heavy"])
def solve_pruth_coefs(df: pl.DataFrame) -> utide.utilities.Bunch:
    """
    Solve tidal constituents for Pruth Bay using robust method.

    Uses custom parameters optimized for this location:
    - lat: config.HAKAI_PRUTH_BAY["latitude"]
    - method: "robust" (more resistant to outliers)
    - Rayleigh_min: 1 (stricter constituent separation)
    """
    coefs = utide.solve(
        df["time"].to_numpy(),
        df["elevation"].to_numpy(),
        lat=LATITUDE,
        conf_int="MC",
        method="robust",
        Rayleigh_min=1,
    )

    # Log constituent info
    constituents_df = pl.DataFrame(
        {
            "constituent": coefs.name,
            "amplitude": coefs.A,
            "phase": coefs.g,
            "snr": coefs.A / coefs.A_ci,  # signal-to-noise ratio
        }
    ).sort("amplitude", descending=True)

    print(f"\nSolved {len(constituents_df)} constituents")
    print("Top 5 by amplitude:")
    print(constituents_df.head(5))

    return coefs


@task(tags=["disk"])
def save_coefficients(coefs: utide.utilities.Bunch, station_id: str = STATION_ID):
    """Save tide coefficients as Parquet for efficient loading."""
    # The on-disk format is owned by the API package, which is the only reader.
    output_path = write_coefficients(coefs, station_id, TIDE_COMPONENTS_DIR)

    print(f"\n✓ Saved to {output_path}")
    print(f"  Size: {output_path.stat().st_size / 1024:.1f}KB")


@flow
def build_hakaipruthbay_model(
    csv_path: str = str(Path(__file__).parent / "PruthTides2018_2025_15min.csv"),
):
    """
    Build tide prediction model for Hakai Pruth Bay station.

    Args:
        csv_path: Path to CSV file with columns 'time' and 'elevation'
    """
    TIDE_COMPONENTS_DIR.mkdir(parents=True, exist_ok=True)

    # Load data (using all available data, not splitting train/val)
    df = load_pruth_data(csv_path)

    # Solve coefficients with robust method
    coefs = solve_pruth_coefs(df)

    # Save to Parquet format
    save_coefficients(coefs, station_id=STATION_ID)

    print("\n✓ Hakai Pruth Bay model complete")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Build tide model for Hakai Pruth Bay station"
    )
    parser.add_argument(
        "--csv-path",
        default=str(Path(__file__).parent / "PruthTides2018_2025_15min.csv"),
        help="Path to CSV file with tide data",
    )

    args = parser.parse_args()
    build_hakaipruthbay_model(csv_path=args.csv_path)
