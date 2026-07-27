"""Sentry error monitoring and structured logging.

Configured via the standard `SENTRY_*` environment variables. Sentry is a no-op
unless `SENTRY_DSN` is set, so local development and tests need no extra setup.
"""

import logging

import sentry_sdk
from pydantic_settings import BaseSettings, SettingsConfigDict
from sentry_sdk.integrations.logging import LoggingIntegration


class SentrySettings(BaseSettings):
    dsn: str = ""
    environment: str = "development"
    release: str | None = None
    traces_sample_rate: float = 0.0
    profile_session_sample_rate: float = 0.0
    enable_logs: bool = True

    model_config = SettingsConfigDict(env_prefix="sentry_", frozen=True)


def init_sentry() -> bool:
    """Initialize Sentry if a DSN is configured. Returns True if initialized."""
    settings = SentrySettings()

    if not settings.dsn:
        return False

    sentry_sdk.init(
        dsn=settings.dsn,
        environment=settings.environment,
        # Empty string when the image was built without the SENTRY_RELEASE build
        # arg; normalize to None so Sentry falls back to its own detection.
        release=settings.release or None,
        traces_sample_rate=settings.traces_sample_rate,
        profile_session_sample_rate=settings.profile_session_sample_rate,
        profile_lifecycle="trace",
        enable_logs=settings.enable_logs,
        # Left off deliberately: requests carry HTTP Basic Auth credentials, and
        # this API has no user accounts worth attaching to events.
        send_default_pii=False,
        integrations=[
            LoggingIntegration(
                level=logging.INFO,  # INFO and above become breadcrumbs
                event_level=logging.ERROR,  # ERROR and above become events
            )
        ],
    )
    return True
