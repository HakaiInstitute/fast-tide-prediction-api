#!/usr/bin/env python
"""
Prefect flow to build tide model for Hakai Pruth Bay station.

This station uses custom data and custom utide parameters:
- method: "robust" (instead of "ols")
- Rayleigh_min: 1 (instead of 0.95)
"""

import json
from datetime import timedelta
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import utide
from prefect import flow, task

from .config import TIDE_COMPONENTS_DIR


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
    - lat: 51.654504 (Pruth Bay latitude)
    - method: "robust" (more resistant to outliers)
    - Rayleigh_min: 1 (stricter constituent separation)
    """
    coefs = utide.solve(
        df["time"].to_numpy(),
        df["elevation"].to_numpy(),
        lat=51.654504,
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
def save_coefficients(coefs: utide.utilities.Bunch, station_id: str = "hakaipruthbay"):
    """Save tide coefficients as Parquet for efficient loading."""

    # Extract essential fields for prediction
    aux = coefs.aux

    # Build dataframe with one row per constituent
    df = pl.DataFrame(
        {
            "constituent_name": coefs.name,
            "amplitude": coefs.A,
            "phase": coefs.g,
            "amplitude_ci": coefs.A_ci,
            "frequency": aux.frq,
            "lind": aux.lind,
        }
    )

    # Extract essential opt fields (only those needed for reconstruction)
    opt_fields = {
        "twodim": bool(aux.opt.twodim),
        "gwchlint": bool(aux.opt.gwchlint),
        "gwchnone": bool(aux.opt.gwchnone),
        "nodiagn": int(aux.opt.nodiagn),
        "nodsatlint": int(aux.opt.nodsatlint),
        "nodsatnone": int(aux.opt.nodsatnone),
        "notrend": bool(aux.opt.notrend),
        "prefilt": list(aux.opt.prefilt),
    }

    # Station-level metadata (stored as Parquet metadata)
    metadata = {
        b"station_id": station_id.encode(),
        b"mean": str(float(coefs.mean)).encode(),
        b"slope": str(float(coefs.slope)).encode(),
        b"reftime": str(float(aux.reftime)).encode(),
        b"latitude": str(float(aux.lat)).encode(),
        b"opt": json.dumps(opt_fields).encode(),
    }

    # Convert to Arrow table and add custom metadata
    arrow_table = df.to_arrow()
    existing_metadata = arrow_table.schema.metadata or {}
    combined_metadata = {**existing_metadata, **metadata}
    arrow_table = arrow_table.replace_schema_metadata(combined_metadata)

    # Save as Parquet with metadata
    output_path = TIDE_COMPONENTS_DIR / f"coefs_{station_id}.parquet"
    pq.write_table(arrow_table, output_path, compression="zstd")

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
    save_coefficients(coefs, station_id="hakaipruthbay")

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
