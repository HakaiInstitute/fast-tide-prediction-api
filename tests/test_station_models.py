"""Tests for the pure logic in the station model build flow.

Everything here exercises plain functions, so no Prefect server, no network and
no data/ directory are required.
"""

from datetime import UTC, datetime, timedelta

import pytest

from src.scripts import chs
from src.scripts.build_station_models import (
    MAX_HISTORY,
    build_batch_boundaries,
    build_date_batches,
    get_output_path,
    get_start_end_dates,
    get_time_series,
    records_to_tide_frame,
)
from src.scripts.config import (
    CUSTOM_STATIONS,
    DATA_DIR,
    FAILED_BUILDS_FILE,
    HAKAI_PRUTH_BAY,
)

FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def parse(stamp: str) -> datetime:
    return datetime.strptime(stamp, FORMAT).replace(tzinfo=UTC)


# --------------------------------------------------------------------------
# Batch date ranges
# --------------------------------------------------------------------------


def test_batches_cover_the_trailing_partial_month():
    """Regression: pairwise over monthly boundaries dropped the final partial month."""
    start = datetime(2021, 1, 1, tzinfo=UTC)
    end = datetime(2021, 3, 20, 13, 0, tzinfo=UTC)

    batches = build_date_batches(start, end)

    assert parse(batches[0][0]) == start
    assert parse(batches[-1][1]) > end, "last batch must reach past end_date"


def test_batches_are_contiguous_with_no_gaps():
    start = datetime(2020, 5, 17, 6, 30, tzinfo=UTC)
    end = datetime(2024, 5, 17, 6, 30, tzinfo=UTC)

    batches = build_date_batches(start, end)

    for (_, previous_to), (next_from, _) in zip(batches, batches[1:]):
        assert previous_to == next_from, "a gap here would silently drop observations"


def test_batches_span_the_full_requested_window():
    start = datetime(2019, 11, 13, 19, 18, tzinfo=UTC)
    end = datetime(2023, 2, 28, 4, 5, tzinfo=UTC)

    batches = build_date_batches(start, end)

    assert parse(batches[0][0]) <= start
    assert parse(batches[-1][1]) >= end


def test_start_time_of_day_is_not_truncated_to_midnight():
    """Regression: pl.date_range returned Date, throwing away the time of day."""
    start = datetime(2021, 3, 17, 14, 30, tzinfo=UTC)
    end = datetime(2021, 6, 2, 9, 15, tzinfo=UTC)

    batches = build_date_batches(start, end)

    assert batches[0][0] == "2021-03-17T14:30:00Z"


def test_no_batch_exceeds_the_documented_api_span():
    start = datetime(2020, 1, 1, tzinfo=UTC)
    end = datetime(2024, 1, 1, tzinfo=UTC)

    boundaries = build_batch_boundaries(start, end)

    for from_, to_ in zip(boundaries, boundaries[1:]):
        assert to_ - from_ <= timedelta(days=chs.MAX_BATCH_DAYS)


def test_short_window_is_a_single_batch():
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = datetime(2024, 1, 10, tzinfo=UTC)

    batches = build_date_batches(start, end)

    assert len(batches) == 1
    assert parse(batches[0][1]) > end


def test_boundaries_step_by_calendar_month():
    start = datetime(2024, 1, 31, tzinfo=UTC)
    end = datetime(2024, 4, 30, tzinfo=UTC)

    boundaries = build_batch_boundaries(start, end)

    # 31 Jan -> 29 Feb (clamped to month length) -> 31 Mar
    assert boundaries[0] == start
    assert boundaries[1] == datetime(2024, 2, 29, tzinfo=UTC)
    assert boundaries[2] == datetime(2024, 3, 31, tzinfo=UTC)


def test_month_boundaries_roll_over_the_year():
    start = datetime(2023, 11, 15, tzinfo=UTC)
    end = datetime(2024, 2, 15, tzinfo=UTC)

    boundaries = build_batch_boundaries(start, end)

    assert boundaries[1] == datetime(2023, 12, 15, tzinfo=UTC)
    assert boundaries[2] == datetime(2024, 1, 15, tzinfo=UTC)


def test_batch_timestamps_are_formatted_as_utc():
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = datetime(2024, 1, 5, tzinfo=UTC)

    from_, to_ = build_date_batches(start, end)[0]

    assert from_ == "2024-01-01T00:00:00Z"
    assert to_.endswith("Z")


def test_end_before_start_is_rejected():
    start = datetime(2024, 1, 10, tzinfo=UTC)
    end = datetime(2024, 1, 1, tzinfo=UTC)

    with pytest.raises(ValueError, match="must be after"):
        build_date_batches(start, end)


# --------------------------------------------------------------------------
# Duplicate boundary observations
# --------------------------------------------------------------------------


def test_duplicate_boundary_timestamps_are_dropped():
    """`to` of one batch equals `from` of the next, so an observation can repeat."""
    records = [
        {"eventDate": "2024-01-31T23:00:00Z", "value": 1.0},
        {"eventDate": "2024-02-01T00:00:00Z", "value": 2.0},
        # start of the next batch repeats the shared boundary
        {"eventDate": "2024-02-01T00:00:00Z", "value": 2.0},
        {"eventDate": "2024-02-01T01:00:00Z", "value": 3.0},
    ]

    df = records_to_tide_frame(records)

    assert len(df) == 3
    assert df["time"].n_unique() == 3


def test_tide_frame_is_sorted_by_time():
    records = [
        {"eventDate": "2024-02-01T01:00:00Z", "value": 3.0},
        {"eventDate": "2024-01-31T23:00:00Z", "value": 1.0},
        {"eventDate": "2024-02-01T00:00:00Z", "value": 2.0},
    ]

    df = records_to_tide_frame(records)

    assert df["time"].is_sorted()
    assert df["elevation"].to_list() == [1.0, 2.0, 3.0]


def test_tide_frame_exposes_time_and_elevation_columns():
    records = [{"eventDate": "2024-01-01T00:00:00Z", "value": 1.5, "qcFlagCode": "1"}]

    df = records_to_tide_frame(records)

    assert df.columns == ["time", "elevation"]


# --------------------------------------------------------------------------
# Holdings selection
# --------------------------------------------------------------------------


def test_latest_holding_is_picked_from_unsorted_holdings():
    """Regression: the code took holdings[-1], assuming the API sorted them."""
    holdings = {
        "ts-1": [
            {"dateStart": "2022-01-01T00:00:00Z", "dateEnd": "2022-06-01T00:00:00Z"},
            {"dateStart": "2010-01-01T00:00:00Z", "dateEnd": "2011-01-01T00:00:00Z"},
            {"dateStart": "2015-01-01T00:00:00Z", "dateEnd": "2016-01-01T00:00:00Z"},
        ]
    }

    start, end = get_start_end_dates(holdings, "ts-1")

    assert end == datetime(2022, 6, 1, tzinfo=UTC)
    assert start == datetime(2022, 1, 1, tzinfo=UTC)


def test_holdings_start_is_clamped_to_max_history():
    holdings = {
        "ts-1": [
            {"dateStart": "1980-01-01T00:00:00Z", "dateEnd": "2024-01-01T00:00:00Z"}
        ]
    }

    start, end = get_start_end_dates(holdings, "ts-1")

    assert end == datetime(2024, 1, 1, tzinfo=UTC)
    assert start == end - MAX_HISTORY


def test_short_holdings_keep_their_own_start():
    holdings = {
        "ts-1": [
            {"dateStart": "2023-06-01T00:00:00Z", "dateEnd": "2024-01-01T00:00:00Z"}
        ]
    }

    start, _ = get_start_end_dates(holdings, "ts-1")

    assert start == datetime(2023, 6, 1, tzinfo=UTC)


def test_missing_time_series_returns_none_instead_of_keyerror():
    """Regression: holdings[timeseries_id] raised an opaque KeyError."""
    holdings = {
        "ts-other": [
            {"dateStart": "2023-01-01T00:00:00Z", "dateEnd": "2024-01-01T00:00:00Z"}
        ]
    }

    assert get_start_end_dates(holdings, "ts-1") is None


@pytest.mark.parametrize(
    "holdings",
    [
        {},
        {"ts-1": []},
        {"ts-1": None},
        {"ts-1": [{"dateStart": None, "dateEnd": None}]},
        {"ts-1": [{"dateStart": "2023-01-01T00:00:00Z"}]},
    ],
    ids=["empty", "empty-list", "null-list", "null-dates", "missing-end"],
)
def test_unusable_holdings_return_none(holdings):
    assert get_start_end_dates(holdings, "ts-1") is None


def test_zero_length_holding_returns_none():
    holdings = {
        "ts-1": [
            {"dateStart": "2024-01-01T00:00:00Z", "dateEnd": "2024-01-01T00:00:00Z"}
        ]
    }

    assert get_start_end_dates(holdings, "ts-1") is None


def test_naive_holding_dates_are_treated_as_utc():
    holdings = {"ts-1": [{"dateStart": "2023-01-01T00:00:00", "dateEnd": "2024-01-01"}]}

    start, end = get_start_end_dates(holdings, "ts-1")

    assert start.tzinfo is not None
    assert end == datetime(2024, 1, 1, tzinfo=UTC)


def test_selected_window_feeds_batching_cleanly():
    holdings = {
        "ts-1": [
            {"dateStart": "2023-01-15T07:45:00Z", "dateEnd": "2024-03-02T11:20:00Z"}
        ]
    }

    start, end = get_start_end_dates(holdings, "ts-1")
    batches = build_date_batches(start, end)

    assert parse(batches[0][0]) == start
    assert parse(batches[-1][1]) > end


# --------------------------------------------------------------------------
# Time series selection
# --------------------------------------------------------------------------


def test_wlp_is_preferred_over_wlo():
    station = {"timeSeries": [{"code": "wlo", "id": "o"}, {"code": "wlp", "id": "p"}]}

    assert get_time_series(station) == ("wlp", "p")


def test_wlo_is_used_when_wlp_is_absent():
    station = {"timeSeries": [{"code": "wlo", "id": "o"}, {"code": "wcp1", "id": "x"}]}

    assert get_time_series(station) == ("wlo", "o")


def test_no_usable_time_series_returns_none():
    station = {"timeSeries": [{"code": "wcp1", "id": "x"}]}

    assert get_time_series(station) == (None, None)


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------


def test_failed_builds_file_lives_under_the_data_dir():
    """Regression: it was written to the repo root and left untracked there."""
    assert FAILED_BUILDS_FILE.parent == DATA_DIR


def test_output_path_is_under_the_data_dir():
    assert get_output_path("abc123").name == "coefs_abc123.parquet"
    assert DATA_DIR in get_output_path("abc123").parents


def test_pruth_bay_latitude_has_one_definition():
    assert HAKAI_PRUTH_BAY in CUSTOM_STATIONS
    assert HAKAI_PRUTH_BAY["latitude"] == pytest.approx(51.654504)
    assert HAKAI_PRUTH_BAY["id"] == "hakaipruthbay"


def test_custom_stations_have_the_fields_the_station_table_needs():
    required = {"id", "code", "officialName", "latitude", "longitude"}
    for station in CUSTOM_STATIONS:
        assert required <= set(station)
