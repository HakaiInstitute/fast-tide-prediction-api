import asyncio
import calendar
import csv
import json
from datetime import datetime, timedelta, timezone
from itertools import pairwise
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import utide
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact
from prefect.client.orchestration import get_client

from . import chs
from .config import FAILED_BUILDS_FILE, TIDE_COMPONENTS_DIR

CONCURRENCY_LIMITS = {
    "chs-api": 1,
    "station": 3,
    "disk": 4,
    "heavy": 1,
}

# Most history to feed into the harmonic analysis, when the station has it.
MAX_HISTORY = timedelta(days=365 * 4)

# Nudge the final request past the last observation. The CHS docs do not say
# whether `to` is inclusive, so this guarantees the last observation is fetched
# either way; duplicates from overlapping batch edges are dropped afterwards.
BATCH_END_PADDING = timedelta(seconds=1)


async def setup_concurrency_limits():
    async with get_client() as client:
        for tag, limit in CONCURRENCY_LIMITS.items():
            await client.create_concurrency_limit(tag=tag, concurrency_limit=limit)


def get_output_path(station_id: str) -> Path:
    return TIDE_COMPONENTS_DIR / f"coefs_{station_id}.parquet"


def _add_months(dt: datetime, months: int) -> datetime:
    """Advance a datetime by whole calendar months, clamping to month length."""
    month_index = dt.month - 1 + months
    year = dt.year + month_index // 12
    month = month_index % 12 + 1
    day = min(dt.day, calendar.monthrange(year, month)[1])
    return dt.replace(year=year, month=month, day=day)


def _format_timestamp(dt: datetime) -> str:
    """Render a datetime as the UTC ISO 8601 string the CHS API expects."""
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def build_batch_boundaries(start_date: datetime, end_date: datetime) -> list[datetime]:
    """Return the batch edges covering all of [start_date, end_date].

    The CHS API caps a single response at roughly a month of hourly data, so the
    span is walked in calendar-month steps. The final edge sits just past
    ``end_date`` so the trailing partial month is requested too, and no batch is
    allowed to exceed the documented maximum span.
    """
    if end_date <= start_date:
        raise ValueError(f"end_date {end_date} must be after start_date {start_date}")

    boundaries = [start_date]
    step = 1
    while (boundary := _add_months(start_date, step)) < end_date:
        boundaries.append(boundary)
        step += 1
    boundaries.append(end_date + BATCH_END_PADDING)

    # Keep every batch within the span the API will serve.
    max_span = timedelta(days=chs.MAX_BATCH_DAYS)
    capped = [boundaries[0]]
    for boundary in boundaries[1:]:
        while boundary - capped[-1] > max_span:
            capped.append(capped[-1] + max_span)
        capped.append(boundary)
    return capped


def build_date_batches(
    start_date: datetime, end_date: datetime
) -> list[tuple[str, str]]:
    """Return ``(from, to)`` request parameters covering [start_date, end_date]."""
    boundaries = build_batch_boundaries(start_date, end_date)
    return [
        (_format_timestamp(from_), _format_timestamp(to_))
        for from_, to_ in pairwise(boundaries)
    ]


def records_to_tide_frame(records: list[dict]) -> pl.DataFrame:
    """Turn raw CHS observations into a sorted, duplicate-free tide frame.

    Consecutive batches share a boundary timestamp, so the same observation can
    come back twice. utide.solve must not see duplicated times.
    """
    return (
        pl.DataFrame(records)
        .select(
            pl.col("eventDate")
            .str.to_datetime(format="%Y-%m-%dT%H:%M:%SZ")
            .alias("time"),
            pl.col("value").alias("elevation"),
        )
        .unique(subset="time", keep="first")
        .sort("time")
    )


@task(retries=3)
def get_tide_data(
    station_id: str,
    start_date: datetime,
    end_date: datetime,
    time_series_code: str = "wlp",
):
    logger = get_run_logger()

    records = []
    for from_, to_ in build_date_batches(start_date, end_date):
        records.extend(
            chs.get_tide_data_batch(
                station_id, from_, to_, time_series_code=time_series_code
            )
        )

    if not records:
        raise ValueError(
            f"CHS returned no {time_series_code} observations for station "
            f"{station_id} between {_format_timestamp(start_date)} and "
            f"{_format_timestamp(end_date)}"
        )

    df = records_to_tide_frame(records)
    if (duplicates := len(records) - len(df)) > 0:
        logger.info(
            "Dropped %s duplicate timestamps from %s batch boundaries for station %s",
            duplicates,
            time_series_code,
            station_id,
        )

    return df


@task(tags=["heavy"])
def solve_coefs(df, selected_station):
    coef = utide.solve(
        df["time"].to_numpy(),
        df["elevation"].to_numpy(),
        lat=selected_station["latitude"],
        conf_int="MC",
        method="robust",
        Rayleigh_min=1,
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


def get_time_series(station) -> tuple[str | None, str | None]:
    time_series_available = {s["code"]: s["id"] for s in station["timeSeries"]}

    if "wlp" in time_series_available.keys():
        return "wlp", time_series_available["wlp"]
    elif "wlo" in time_series_available.keys():
        return "wlo", time_series_available["wlo"]
    else:
        return None, None


def _parse_holding_date(value: str) -> datetime:
    """Parse a CHS holdings timestamp, treating a naive value as UTC."""
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def get_start_end_dates(
    holdings: dict[str, list[dict]],
    timeseries_id: str,
    max_history: timedelta = MAX_HISTORY,
) -> tuple[datetime, datetime] | None:
    """Pick the most recent data window for a time series.

    Holdings are not guaranteed to arrive in date order, so the window ending
    latest is selected explicitly. Returns ``None`` when the time series has no
    usable holdings, so the caller can record a clear skip reason instead of
    raising a KeyError into the generic failure path.
    """
    windows = [
        (_parse_holding_date(h["dateEnd"]), _parse_holding_date(h["dateStart"]))
        for h in holdings.get(timeseries_id) or []
        if h.get("dateStart") and h.get("dateEnd")
    ]
    if not windows:
        return None

    date_end, date_start = max(windows)

    # Use as much history as utide can get, up to MAX_HISTORY.
    date_start = max(date_start, date_end - max_history)
    if date_end <= date_start:
        return None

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

    holdings = chs.get_station_data_holdings(station["id"])
    window = get_start_end_dates(holdings, timeseries_id)
    if window is None:
        return {
            "station": station["officialName"],
            "status": "skipped",
            "reason": f"no data holdings for time series {code} ({timeseries_id})",
        }

    start_date, end_date = window
    tide_data = get_tide_data(
        station["id"],
        start_date,
        end_date,
        time_series_code=code,
    )
    coefs = solve_coefs(tide_data, station)
    save_coefficients(coefs, station)

    return {"station": station["officialName"], "status": "completed"}


@flow(log_prints=True)
def build_station_models():
    logger = get_run_logger()

    asyncio.run(setup_concurrency_limits())
    TIDE_COMPONENTS_DIR.mkdir(parents=True, exist_ok=True)
    FAILED_BUILDS_FILE.parent.mkdir(parents=True, exist_ok=True)

    stations = chs.get_stations()
    stations.sort(key=lambda s: s["officialName"])

    # process_station is the single place that decides whether a station is
    # already built, so that skipped stations still show up in the results.
    already_built = sum(1 for s in stations if get_output_path(s["id"]).exists())
    logger.info("Fetched %s stations from the CHS API", len(stations))
    logger.info(
        "%s stations already have a model and will be skipped, %s left to build",
        already_built,
        len(stations) - already_built,
    )

    futures = process_station.map(stations)
    results = []
    with open(FAILED_BUILDS_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["station_id", "station_name", "error"])
        writer.writeheader()

        for future, station in zip(futures, stations):
            try:
                results.append(future.result())
            except Exception as e:
                logger.warning(
                    "Failed to build model for %s (%s): %s",
                    station["officialName"],
                    station["id"],
                    e,
                )
                results.append(
                    {
                        "station": station["officialName"],
                        "status": "failed",
                        "error": str(e),
                    }
                )
                writer.writerow(
                    {
                        "station_id": station["id"],
                        "station_name": station["officialName"],
                        "error": str(e),
                    }
                )
                f.flush()

    return results


if __name__ == "__main__":
    build_station_models()
