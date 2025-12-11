#!/usr/bin/env python
"""
Migration script to convert NPZ coefficient files to Parquet format.

This script:
1. Finds all .npz files in the station_constituents directory
2. Loads each file and extracts essential prediction data
3. Saves as compressed Parquet files (98.9% smaller)
4. Validates that predictions match between formats
5. Optionally removes old NPZ files after successful conversion
"""

import sys
from pathlib import Path

import numpy as np
import polars as pl
import pyarrow.parquet as pq
import utide
from datetime import datetime, timedelta

from config import TIDE_COMPONENTS_DIR


def load_npz_file(npz_path: Path) -> dict:
    """Load an NPZ file and return its contents."""
    npz_data = np.load(npz_path, allow_pickle=True)

    coef_data = {}
    for k in npz_data.files:
        val = npz_data[k]
        if isinstance(val, np.ndarray) and val.shape == () and val.dtype == object:
            coef_data[k] = val.item()
        else:
            coef_data[k] = val

    return coef_data


def convert_to_parquet(npz_data: dict, output_path: Path, station_id: str):
    """Convert NPZ data to Parquet format with metadata."""
    import json

    aux = npz_data["aux"]

    # Build dataframe with one row per constituent
    df = pl.DataFrame(
        {
            "constituent_name": npz_data["name"],
            "amplitude": npz_data["A"],
            "phase": npz_data["g"],
            "amplitude_ci": npz_data["A_ci"],
            "frequency": aux.frq,
            "lind": aux.lind,
        }
    )

    # Extract essential opt fields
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

    # Station-level metadata
    metadata = {
        b"station_id": station_id.encode(),
        b"mean": str(float(npz_data["mean"])).encode(),
        b"slope": str(float(npz_data["slope"])).encode(),
        b"reftime": str(float(aux.reftime)).encode(),
        b"latitude": str(float(aux.lat)).encode(),
        b"opt": json.dumps(opt_fields).encode(),
    }

    # Convert to Arrow table and add custom metadata
    arrow_table = df.to_arrow()
    existing_metadata = arrow_table.schema.metadata or {}
    combined_metadata = {**existing_metadata, **metadata}
    arrow_table = arrow_table.replace_schema_metadata(combined_metadata)

    # Save as Parquet with compression
    pq.write_table(arrow_table, output_path, compression="zstd")


def validate_conversion(npz_path: Path, parquet_path: Path) -> bool:
    """Validate that Parquet file produces same predictions as NPZ."""
    import json

    # Load NPZ
    npz_data = load_npz_file(npz_path)
    npz_coef = utide.utilities.Bunch(**npz_data)

    # Load Parquet
    df = pl.read_parquet(parquet_path)
    parquet_file = pq.ParquetFile(parquet_path)
    metadata = parquet_file.schema_arrow.metadata or {}

    # Reconstruct coefficient structure
    parquet_coef = utide.utilities.Bunch()
    parquet_coef["name"] = df["constituent_name"].to_numpy()
    parquet_coef["A"] = df["amplitude"].to_numpy()
    parquet_coef["g"] = df["phase"].to_numpy()
    parquet_coef["A_ci"] = df["amplitude_ci"].to_numpy()
    parquet_coef["mean"] = float(metadata[b"mean"].decode())
    parquet_coef["slope"] = float(metadata[b"slope"].decode())

    aux = utide.utilities.Bunch()
    aux["frq"] = df["frequency"].to_numpy()
    aux["lind"] = df["lind"].to_numpy()
    aux["reftime"] = float(metadata[b"reftime"].decode())
    aux["lat"] = float(metadata[b"latitude"].decode())

    # Reconstruct opt structure
    opt_data = json.loads(metadata[b"opt"].decode())
    opt = utide.utilities.Bunch()
    opt["twodim"] = opt_data.get("twodim", False)
    opt["gwchlint"] = opt_data.get("gwchlint", False)
    opt["gwchnone"] = opt_data.get("gwchnone", False)
    opt["nodiagn"] = opt_data.get("nodiagn", 0)
    opt["nodsatlint"] = opt_data.get("nodsatlint", 0)
    opt["nodsatnone"] = opt_data.get("nodsatnone", 0)
    opt["notrend"] = opt_data.get("notrend", False)
    opt["prefilt"] = opt_data.get("prefilt", [])
    aux["opt"] = opt

    parquet_coef["aux"] = aux

    # Generate test predictions
    test_times = np.array([datetime.now() + timedelta(hours=i) for i in range(24)])

    npz_result = utide.reconstruct(test_times, npz_coef, verbose=False)
    parquet_result = utide.reconstruct(test_times, parquet_coef, verbose=False)

    # Compare results
    max_diff = np.abs(npz_result.h - parquet_result.h).max()

    return max_diff < 1e-10  # Tolerance for floating point precision


def main(delete_npz: bool = False):
    """
    Main migration function.

    Args:
        delete_npz: If True, delete NPZ files after successful conversion
    """
    npz_files = list(TIDE_COMPONENTS_DIR.glob("*.npz"))

    if not npz_files:
        print("No NPZ files found to convert.")
        return

    print(f"Found {len(npz_files)} NPZ files to convert")
    print(f"Output directory: {TIDE_COMPONENTS_DIR}")
    print("-" * 60)

    total_npz_size = 0
    total_parquet_size = 0
    successful = 0
    failed = []

    for npz_path in npz_files:
        station_id = npz_path.stem[len("coefs_") :]
        parquet_path = TIDE_COMPONENTS_DIR / f"coefs_{station_id}.parquet"

        try:
            # Get original size
            npz_size = npz_path.stat().st_size
            total_npz_size += npz_size

            # Convert
            npz_data = load_npz_file(npz_path)
            convert_to_parquet(npz_data, parquet_path, station_id)

            # Validate
            if not validate_conversion(npz_path, parquet_path):
                raise ValueError("Validation failed: predictions don't match")

            # Get new size
            parquet_size = parquet_path.stat().st_size
            total_parquet_size += parquet_size

            reduction = (1 - parquet_size / npz_size) * 100
            print(
                f"✓ {station_id}: {npz_size / 1024:.1f}KB → {parquet_size / 1024:.1f}KB ({reduction:.1f}% reduction)"
            )

            # Delete NPZ if requested
            if delete_npz:
                npz_path.unlink()
                print(f"  Deleted {npz_path.name}")

            successful += 1

        except Exception as e:
            print(f"✗ {station_id}: FAILED - {str(e)}")
            failed.append((station_id, str(e)))
            # Remove failed parquet file if it exists
            if parquet_path.exists():
                parquet_path.unlink()

    print("-" * 60)
    print("\nConversion complete:")
    print(f"  Successful: {successful}/{len(npz_files)}")
    print(f"  Failed: {len(failed)}/{len(npz_files)}")
    print(
        f"  Total size: {total_npz_size / 1024 / 1024:.2f}MB → {total_parquet_size / 1024 / 1024:.2f}MB"
    )
    print(
        f"  Overall reduction: {(1 - total_parquet_size / total_npz_size) * 100:.1f}%"
    )

    if failed:
        print("\nFailed conversions:")
        for station_id, error in failed:
            print(f"  - {station_id}: {error}")
        sys.exit(1)

    if not delete_npz:
        print(
            "\nNOTE: NPZ files were not deleted. Run with --delete-npz to remove them."
        )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Migrate NPZ coefficient files to Parquet format"
    )
    parser.add_argument(
        "--delete-npz",
        action="store_true",
        help="Delete NPZ files after successful conversion",
    )

    args = parser.parse_args()
    main(delete_npz=args.delete_npz)
