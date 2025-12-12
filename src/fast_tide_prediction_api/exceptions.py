"""Domain exceptions for the tide prediction API.

These exceptions represent business logic errors and should be caught
at the HTTP layer and converted to appropriate HTTP responses.
"""


class DomainError(Exception):
    """Base exception for domain errors."""

    pass


class StationNotFoundError(DomainError):
    """Raised when a station ID is not found in the database."""

    def __init__(self, station_id: str):
        self.station_id = station_id
        super().__init__(f"Station {station_id} not found")


class CoefficientsNotFoundError(DomainError):
    """Raised when coefficient files are not found for a station."""

    def __init__(self, station_id: str):
        self.station_id = station_id
        super().__init__(f"Coefficients for station {station_id} not found")
