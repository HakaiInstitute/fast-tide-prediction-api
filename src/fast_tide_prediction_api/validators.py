"""Normalization and validation of client-supplied request values."""

from datetime import UTC, datetime
from typing import Annotated

from fastapi import HTTPException
from pydantic import AfterValidator

NAIVE_DATETIME_NOTE = (
    "Datetimes without a UTC offset are interpreted as UTC, not as the "
    "server's local time. All returned timestamps are UTC."
)


def ensure_utc(value: datetime) -> datetime:
    """Normalize a datetime to UTC.

    A naive datetime is interpreted as UTC rather than resolved against the
    server process timezone, so predictions never depend on the deployment's
    ``TZ``. Aware datetimes are converted to UTC.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


UtcDatetime = Annotated[datetime, AfterValidator(ensure_utc)]
"""A datetime that is always normalized to UTC, treating naive input as UTC."""


def check_prediction_point_limit(requested: int, limit: int) -> None:
    """Reject requests that would materialize more predictions than allowed.

    Raises:
        HTTPException: 400 if ``requested`` exceeds ``limit``.
    """
    if requested > limit:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Request would generate {requested} prediction points, which "
                f"exceeds the limit of {limit}. Narrow the time range, use a "
                f"coarser resolution, or split the request."
            ),
        )
