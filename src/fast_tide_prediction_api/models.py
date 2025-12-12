from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Resolution(str, Enum):
    ONE_MINUTE = "ONE_MINUTE"
    THREE_MINUTES = "THREE_MINUTES"
    FIVE_MINUTES = "FIVE_MINUTES"
    FIFTEEN_MINUTES = "FIFTEEN_MINUTES"
    SIXTY_MINUTES = "SIXTY_MINUTES"


# Resolution to minutes mapping
RESOLUTION_MINUTES = {
    Resolution.ONE_MINUTE: 1,
    Resolution.THREE_MINUTES: 3,
    Resolution.FIVE_MINUTES: 5,
    Resolution.FIFTEEN_MINUTES: 15,
    Resolution.SIXTY_MINUTES: 60,
}


class Station(BaseModel):
    model_config = ConfigDict(
        populate_by_name=True,
    )

    id: str
    code: str
    official_name: str = Field(alias="officialName")
    operating: bool
    latitude: float
    longitude: float
    type: str
    alternative_name: str | None = Field(default=None, alias="alternativeName")

    @field_validator("alternative_name", mode="before")
    @classmethod
    def empty_string_to_none(cls, v: str | None) -> str | None:
        """Convert empty strings to None."""
        if v == "":
            return None
        return v


class TideDataPoint(BaseModel):
    model_config = ConfigDict(
        populate_by_name=True,
    )

    event_date: datetime = Field(alias="eventDate")
    value: float


class TidePredictionRequest(BaseModel):
    """Request model for POST endpoint with arbitrary datetime list."""

    event_dates: list[datetime] = Field(
        ..., description="List of ISO8601 datetime strings", alias="eventDates"
    )
