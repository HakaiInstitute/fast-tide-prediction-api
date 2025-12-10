from datetime import datetime, date, timedelta
from itertools import pairwise
from time import sleep

import httpx
import numpy as np
import pandas as pd
import polars as pl
import utide
from prefect import task, flow
from prefect.artifacts import create_table_artifact, create_progress_artifact, update_progress_artifact


@task(retries=3)
def get_stations(region_code: str = "PAC") -> list[dict]:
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


@task(retries=5)
def _get_tide_data_batch(
        station_id: str,
        from_: str,
        to_: str,
        time_series_code: str = "wlp",
):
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
    progress_artifact_id = create_progress_artifact(progress=0.0, description="Fetching data")

    paired_dates = list(pairwise(dates))

    for i, (from_, to_) in enumerate(paired_dates):
        sleep(2)  # Have to go slow to not hit the CHS api limits...
        d = _get_tide_data_batch(station_id, from_, to_, time_series_code=time_series_code)
        result.extend(d)
        update_progress_artifact(artifact_id=progress_artifact_id, progress=(((i + 1) / len(paired_dates)) * 100.0))

    df = pl.DataFrame(result)
    return df.select(
        pl.col("eventDate").str.to_datetime(format="%Y-%m-%dT%H:%M:%SZ").alias("time"),
        pl.col("value").alias("elevation")
    )


@task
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


@task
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


@task
def get_station_data_holdings(station):
    sleep(2)
    res = httpx.get(f"https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/stations/{station['id']}/holdings")
    res.raise_for_status()
    return res.json()


@task
def get_start_end_dates(station, timeseries_id) -> tuple[datetime, datetime]:
    holdings = get_station_data_holdings(station)
    holdings = dict((h["timeSeriesId"], h["dataHoldings"]) for h in holdings)

    dates_available = holdings[timeseries_id]
    date_start = datetime.fromisoformat(dates_available[0]["startDate"])
    date_end = datetime.fromisoformat(dates_available[0]["endDate"])

    # Need a year of data if possible or max amount available
    date_end = min(date_end, date_start + timedelta(days=365))
    return date_start, date_end


@flow
def main():
    stations = get_stations()
    stations.sort(key=lambda s: s["officialName"])

    future = None
    progress_artifact_id = create_progress_artifact(progress=0.0, description="Processing station")
    for i, station in enumerate(stations):
        code, timeseries_id = get_time_series(station)
        if code is None:
            continue

        start_date, end_date = get_start_end_dates(station, timeseries_id)
        tide_data = get_tide_data(
            station["id"],
            start_date,
            end_date,
            time_series_code=code,
        )
        if future is not None:
            future.wait()
        coefs = solve_coefs.submit(tide_data, station)
        future = save_coefficients.submit(coefs, station)

        update_progress_artifact(artifact_id=progress_artifact_id, progress=((i + 1) / len(stations)) * 100.0)


if __name__ == "__main__":
    main()
