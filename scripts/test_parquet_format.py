#!/usr/bin/env python
"""
Test script to validate that the Parquet format works correctly with utide.

This script creates a minimal test case by:
1. Generating synthetic tide data
2. Running utide.solve() to get coefficients
3. Saving as Parquet
4. Loading from Parquet
5. Running utide.reconstruct() to verify predictions work
"""

import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pyarrow.parquet as pq
import utide


def save_coefficients_as_parquet(coefs, output_path: Path, station_id: str):
    """Save tide coefficients as Parquet (same logic as in build_station_models.py)."""
    import json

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

    # Save as Parquet with compression
    pq.write_table(arrow_table, output_path, compression="zstd")


def load_coefficients_from_parquet(parquet_path: Path) -> utide.utilities.Bunch:
    """Load tide coefficients from Parquet (same logic as in main.py)."""
    import json

    df = pl.read_parquet(parquet_path)

    # Read metadata
    parquet_file = pq.ParquetFile(parquet_path)
    metadata = parquet_file.schema_arrow.metadata or {}

    # Extract station-level metadata
    mean = float(metadata.get(b"mean", b"0.0").decode())
    slope = float(metadata.get(b"slope", b"0.0").decode())
    reftime = float(metadata.get(b"reftime", b"0.0").decode())
    latitude = float(metadata.get(b"latitude", b"0.0").decode())
    opt_data = json.loads(metadata.get(b"opt", b"{}").decode())

    # Reconstruct the utide coefficient structure
    coef = utide.utilities.Bunch()
    coef["name"] = df["constituent_name"].to_numpy()
    coef["A"] = df["amplitude"].to_numpy()
    coef["g"] = df["phase"].to_numpy()
    coef["A_ci"] = df["amplitude_ci"].to_numpy()
    coef["mean"] = mean
    coef["slope"] = slope

    # Reconstruct aux structure with opt
    aux = utide.utilities.Bunch()
    aux["frq"] = df["frequency"].to_numpy()
    aux["lind"] = df["lind"].to_numpy()
    aux["reftime"] = reftime
    aux["lat"] = latitude

    # Reconstruct opt structure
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

    coef["aux"] = aux

    return coef


def main():
    print("=" * 60)
    print("Testing Parquet format for UTide coefficients")
    print("=" * 60)

    # Generate synthetic tide data
    print("\n1. Generating synthetic tide data...")
    start_time = datetime(2024, 1, 1)
    times = np.array(
        [start_time + timedelta(hours=i * 0.25) for i in range(365 * 24 * 4)]
    )  # 15-min intervals for 1 year

    # Create synthetic tide signal (M2, S2, K1 constituents)
    # M2: 12.42 hour period, S2: 12 hour period, K1: 23.93 hour period
    t_hours = np.array([(t - start_time).total_seconds() / 3600 for t in times])
    tide_signal = (
        1.5 * np.sin(2 * np.pi * t_hours / 12.42 + 0.5)  # M2
        + 0.5 * np.sin(2 * np.pi * t_hours / 12.00 + 1.2)  # S2
        + 0.3 * np.sin(2 * np.pi * t_hours / 23.93 + 0.8)  # K1
        + 2.0  # mean water level
    )

    print(f"   Generated {len(times)} tide observations over 1 year")

    # Run UTide harmonic analysis
    print("\n2. Running UTide harmonic analysis...")
    coef = utide.solve(
        times,
        tide_signal,
        lat=49.0,
        nodal=True,
        trend=True,
        method="ols",
        conf_int="MC",
        Rayleigh_min=0.95,
        verbose=False,
    )
    print(f"   Identified {len(coef.name)} tidal constituents")

    # Test with temporary directory
    with tempfile.TemporaryDirectory() as tmpdir:
        tmpdir_path = Path(tmpdir)
        parquet_path = tmpdir_path / "test_coefs.parquet"

        # Save as Parquet
        print("\n3. Saving coefficients as Parquet...")
        save_coefficients_as_parquet(coef, parquet_path, "test_station")
        parquet_size = parquet_path.stat().st_size
        print(f"   Parquet file size: {parquet_size / 1024:.2f} KB")

        # Load from Parquet
        print("\n4. Loading coefficients from Parquet...")
        loaded_coef = load_coefficients_from_parquet(parquet_path)
        print(f"   Loaded {len(loaded_coef.name)} constituents")

        # Generate predictions using original coefficients
        print("\n5. Testing predictions...")
        test_times = np.array(
            [start_time + timedelta(days=i) for i in range(30)]
        )  # 30 days

        original_predictions = utide.reconstruct(test_times, coef, verbose=False)
        print(f"   Original predictions: {len(original_predictions.h)} values")

        # Generate predictions using loaded coefficients
        loaded_predictions = utide.reconstruct(test_times, loaded_coef, verbose=False)
        print(f"   Loaded predictions: {len(loaded_predictions.h)} values")

        # Compare predictions
        print("\n6. Comparing predictions...")
        max_diff = np.abs(original_predictions.h - loaded_predictions.h).max()
        mean_diff = np.abs(original_predictions.h - loaded_predictions.h).mean()

        print(f"   Max difference: {max_diff:.12f} meters")
        print(f"   Mean difference: {mean_diff:.12f} meters")

        if max_diff < 1e-10:
            print("\n✅ SUCCESS: Predictions match perfectly!")
        else:
            print(f"\n⚠️  WARNING: Predictions differ by {max_diff} meters")
            return False

    print("\n" + "=" * 60)
    print("All tests passed! Parquet format works correctly.")
    print("=" * 60)
    return True


if __name__ == "__main__":
    import sys

    success = main()
    sys.exit(0 if success else 1)
