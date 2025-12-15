import asyncio
import csv
import json
from datetime import date, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from time import sleep

import httpx
import polars as pl
import pyarrow.parquet as pq
import utide
from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.client.orchestration import get_client

from .config import TIDE_COMPONENTS_DIR

CONCURRENCY_LIMITS = {
    "chs-api": 1,
    "station": 3,
    "disk": 4,
    "heavy": 4,
}


async def setup_concurrency_limits():
    async with get_client() as client:
        for tag, limit in CONCURRENCY_LIMITS.items():
            await client.create_concurrency_limit(tag=tag, concurrency_limit=limit)


def get_output_path(station_id: str) -> Path:
    return TIDE_COMPONENTS_DIR / f"coefs_{station_id}.parquet"


@task(retries=3, tags=["chs-api"])
def get_stations(region_code: str = "PAC") -> list[dict]:
    sleep(2)
    stations = httpx.get(
        "https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/stations",
        params={
            "chs-region-code": region_code,
        },
        timeout=10,
    )
    if stations.is_success:
        return stations.json()

    raise ValueError("Something went wrong")


@task(retries=5, tags=["chs-api"])
def _get_tide_data_batch(
    station_id: str,
    from_: str,
    to_: str,
    time_series_code: str = "wlp",
):
    sleep(2)
    res = httpx.get(
        f"https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/stations/{station_id}/data",
        params={
            "time-series-code": time_series_code,
            "from": from_,
            "to": to_,
            "resolution": "FIFTEEN_MINUTES",
        },
        timeout=10,
    )
    res.raise_for_status()
    return res.json()


@task(retries=3)
def get_tide_data(
    station_id: str,
    start_date: datetime | date,
    end_date: datetime | date,
    time_series_code: str = "wlp",
):
    date_range = pl.date_range(
        start=start_date, end=end_date, interval="1mo", eager=True
    )
    dates = [d.strftime("%Y-%m-%dT%H:%M:%SZ") for d in date_range]

    result = []
    paired_dates = list(pairwise(dates))

    for from_, to_ in paired_dates:
        d = _get_tide_data_batch(
            station_id, from_, to_, time_series_code=time_series_code
        )
        result.extend(d)

    df = pl.DataFrame(result)
    return df.select(
        pl.col("eventDate").str.to_datetime(format="%Y-%m-%dT%H:%M:%SZ").alias("time"),
        pl.col("value").alias("elevation"),
    )


@task(tags=["heavy"])
def solve_coefs(df, selected_station):
    coef = utide.solve(
        df["time"].to_numpy(),
        df["elevation"].to_numpy(),
        lat=selected_station["latitude"],
        nodal=True,
        trend=True,
        method="ols",
        conf_int="MC",
        Rayleigh_min=0.95,
    )

    constituents_df = pl.DataFrame(
        {
            "constituent": coef.name,
            "amplitude": coef.A,
            "phase": coef.g,
            "snr": coef.A / coef.A_ci,  # signal-to-noise ratio
        }
    ).sort("amplitude", descending=True)

    create_table_artifact(
        constituents_df.to_dict(as_series=False),
        "constituents",
        f"constituents_{selected_station['officialName']}",
    )

    return coef


@task(tags=["disk"])
def save_coefficients(coefs, station):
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
        "prefilt": list(aux.opt.prefilt),  # Usually empty list
    }

    # Station-level metadata (stored as Parquet metadata)
    metadata = {
        b"station_id": str(station["id"]).encode(),
        b"mean": str(float(coefs.mean)).encode(),
        b"slope": str(float(coefs.slope)).encode(),
        b"reftime": str(float(aux.reftime)).encode(),
        b"latitude": str(float(aux.lat)).encode(),
        b"opt": json.dumps(opt_fields).encode(),  # Store opt as JSON
    }

    # Convert to Arrow table and add custom metadata
    arrow_table = df.to_arrow()
    existing_metadata = arrow_table.schema.metadata or {}
    combined_metadata = {**existing_metadata, **metadata}
    arrow_table = arrow_table.replace_schema_metadata(combined_metadata)

    # Save as Parquet with metadata
    output_path = TIDE_COMPONENTS_DIR / f"coefs_{station['id']}.parquet"
    pq.write_table(arrow_table, output_path, compression="zstd")


@task
def get_time_series(station) -> tuple[str | None, str | None]:
    time_series_available = {s["code"]: s["id"] for s in station["timeSeries"]}

    if "wlp" in time_series_available.keys():
        return "wlp", time_series_available["wlp"]
    elif "wlp-hilo" in time_series_available.keys():
        return "wlp-hilo", time_series_available["wlp-hilo"]
    elif "wlo" in time_series_available.keys():
        return "wlo", time_series_available["wlo"]
    else:
        return None, None


@task(retries=3, tags=["chs-api"])
def get_station_data_holdings(station):
    sleep(2)
    res = httpx.get(
        f"https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/stations/{station['id']}/holdings"
    )
    res.raise_for_status()
    holdings = res.json()
    return {h["timeSeriesId"]: h["dataHoldings"] for h in holdings}


@task
def get_start_end_dates(station, timeseries_id) -> tuple[datetime, datetime]:
    holdings = get_station_data_holdings(station)
    dates = holdings[timeseries_id][0]
    date_start = datetime.fromisoformat(dates["dateStart"])
    date_end = datetime.fromisoformat(dates["dateEnd"])

    # Need a year of data if possible or max amount available
    date_end = min(date_end, date_start + timedelta(days=365))
    return date_start, date_end


@task(tags=["station"])
def process_station(station: dict):
    """Process a single station - skips if output already exists."""
    output_path = get_output_path(station["id"])
    if output_path.exists():
        return {
            "station": station["officialName"],
            "status": "skipped",
            "reason": "output exists",
        }

    code, timeseries_id = get_time_series(station)
    if code is None:
        return {
            "station": station["officialName"],
            "status": "skipped",
            "reason": "no valid timeseries",
        }

    start_date, end_date = get_start_end_dates(station, timeseries_id)
    tide_data = get_tide_data(
        station["id"],
        start_date,
        end_date,
        time_series_code=code,
    )
    coefs = solve_coefs(tide_data, station)
    save_coefficients(coefs, station)

    return {"station": station["officialName"], "status": "completed"}


@flow
def build_station_models():
    asyncio.run(setup_concurrency_limits())
    TIDE_COMPONENTS_DIR.mkdir(parents=True, exist_ok=True)

    stations = get_stations()
    stations.sort(key=lambda s: s["officialName"])

    existing_model_ids = {
        s.stem[len("coefs_") :] for s in TIDE_COMPONENTS_DIR.glob("*.parquet")
    }
    print(len(stations))

    # Remove stations from list that are already processed
    stations = [s for s in stations if s["id"] not in existing_model_ids]
    print(len(stations))

    failed_csv_path = TIDE_COMPONENTS_DIR.parents[1] / "failed_to_build.csv"

    futures = process_station.map(stations)
    results = []
    for future, station in zip(futures, stations):
        try:
            results.append(future.result())
        except Exception as e:
            error_info = {
                "station": station["officialName"],
                "status": "failed",
                "error": str(e),
            }
            results.append(error_info)

            # Append failure to CSV file
            file_exists = failed_csv_path.exists()
            with open(failed_csv_path, "a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(
                    f, fieldnames=["station_id", "station_name", "error"]
                )
                if not file_exists:
                    writer.writeheader()
                writer.writerow(
                    {
                        "station_id": station["id"],
                        "station_name": station["officialName"],
                        "error": str(e),
                    }
                )

    return results


if __name__ == "__main__":
    build_station_models()
