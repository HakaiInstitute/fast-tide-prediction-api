from datetime import datetime, date, timedelta
from itertools import pairwise
from pathlib import Path
from time import sleep

import httpx
import numpy as np
import pandas as pd
import polars as pl
import utide
from prefect import task, flow
from prefect.artifacts import create_table_artifact

TIDE_COMPONENTS_DIR = Path("./tide_components")


def get_output_path(station_id: str) -> Path:
    return TIDE_COMPONENTS_DIR / f"coefs_{station_id}.npz"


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
            "resolution": "FIFTEEN_MINUTES"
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
    date_range = pd.date_range(start=start_date, end=end_date, freq='MS')
    dates = [d.strftime("%Y-%m-%dT%H:%M:%SZ") for d in date_range]

    result = []
    paired_dates = list(pairwise(dates))

    for from_, to_ in paired_dates:
        d = _get_tide_data_batch(station_id, from_, to_, time_series_code=time_series_code)
        result.extend(d)

    df = pl.DataFrame(result)
    return df.select(
        pl.col("eventDate").str.to_datetime(format="%Y-%m-%dT%H:%M:%SZ").alias("time"),
        pl.col("value").alias("elevation")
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

    constituents_df = pd.DataFrame(
        {
            "constituent": coef.name,
            "amplitude": coef.A,
            "phase": coef.g,
            "snr": coef.A / coef.A_ci,  # signal-to-noise ratio
        }
    ).sort_values("amplitude", ascending=False)

    create_table_artifact(constituents_df.to_dict(orient='records'), "constituents",
                          f"constituents_{selected_station['officialName']}")

    return coef


@task(tags=["disk"])
def save_coefficients(coefs, station):
    np.savez(f"./tide_components/coefs_{station['id']}.npz", **coefs)


@task
def get_time_series(station) -> tuple[str | None, str | None]:
    time_series_available = dict((s["code"], s["id"]) for s in station['timeSeries'])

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
        f"https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/stations/{station['id']}/holdings")
    res.raise_for_status()
    holdings = res.json()
    return dict((h["timeSeriesId"], h["dataHoldings"]) for h in holdings)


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
        return {"station": station["officialName"], "status": "skipped", "reason": "output exists"}

    code, timeseries_id = get_time_series(station)
    if code is None:
        return {"station": station["officialName"], "status": "skipped", "reason": "no valid timeseries"}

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
def main():
    TIDE_COMPONENTS_DIR.mkdir(parents=True, exist_ok=True)

    stations = get_stations()
    stations.sort(key=lambda s: s["officialName"])

    futures = process_station.map(stations)
    results = []
    for future, station in zip(futures, stations):
        try:
            results.append(future.result())
        except Exception as e:
            results.append({"station": station["officialName"], "status": "failed", "error": str(e)})

    return results


if __name__ == "__main__":
    main()
