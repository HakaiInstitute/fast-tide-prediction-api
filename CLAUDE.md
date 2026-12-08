# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This project extracts tidal harmonic coefficients from Canadian Hydrographic Service (CHS) tide station data and serves predictions via a FastAPI application. The project has two main components:

1. **Data processing scripts**: Prefect workflows that fetch tide data and compute harmonic constituents
2. **API service**: FastAPI application serving tide predictions with HTTP Basic Auth

## Commands

```bash
# Install dependencies (using uv package manager)
uv sync

# Start Prefect server (required for data processing workflows)
uv run prefect server start
# In another terminal, set API URL
export PREFECT_API_URL=http://127.0.0.1:4200/api

# Build CHS station models (run harmonic analysis on all Pacific region stations)
uv run python -m src.scripts.build_station_models

# Build Hakai Pruth Bay model (custom station using local CSV data)
# (defaults to src/scripts/PruthTides2018_2025_15min.csv; override with --csv-path)
uv run python -m src.scripts.build_hakaipruthbay_model

# Pull and save station metadata
uv run python -m src.scripts.pull_station_data

# Run API development server with auto-reload
fastapi dev ./src/fast_tide_prediction_api/main.py

# Run linting
uv run ruff check

# Format code
uv run ruff format

# Run tests (hermetic: no data/ directory or CHS API access required)
uv run pytest

# Build Docker image
docker build -t fast-tide-prediction-api .

# Run via Docker Compose (port 8800, reads data from public S3)
docker compose up
```

## Architecture

### Data Processing (src/scripts/)

Three Prefect workflows orchestrate data collection and processing:

**`build_station_models.py`** - Main workflow for CHS stations:
1. Fetches all tide stations from CHS API (Pacific region by default)
2. Processes each station in parallel using `process_station.map()`
3. For each station:
   - Determines available time series (wlp or wlo)
   - Fetches up to 4 years of tide data at 60-minute intervals
   - Runs harmonic analysis using `utide.solve()` with `method="robust"` and `Rayleigh_min=1`
   - Saves coefficients as compressed Parquet files in `data/station_constituents/`
   - Records failures to `data/failed_to_build.csv` for debugging
4. Skips stations that already have models (enables incremental rebuilds)

**`build_hakaipruthbay_model.py`** - Custom workflow for Hakai Pruth Bay station:
- Loads local CSV data (default `src/scripts/PruthTides2018_2025_15min.csv`) and converts from PST to UTC
- Uses custom parameters: `lat=51.654504`, `method="robust"`, `Rayleigh_min=1`
- Station metadata (including that latitude) lives in `CUSTOM_STATIONS` in `config.py`
- Saves as `coefs_hakaipruthbay.parquet`

**`pull_station_data.py`** - Generates station metadata:
- Fetches station list from CHS API
- Filters to only stations with computed models (checking `data/station_constituents/`)
- Appends `CUSTOM_STATIONS` from `config.py`
- Saves as Parquet file to `data/station_data.parquet`

**Concurrency management**: Uses Prefect concurrency limits to throttle API requests and manage compute:
- `chs-api`: 1 (serial API calls with 2s rate limiting to respect CHS API)
- `station`: 3 (3 stations processed in parallel)
- `disk`: 4 (4 concurrent file I/O operations)
- `heavy`: 1 (1 concurrent harmonic analysis - CPU intensive)

**CHS client**: `src/scripts/chs.py` holds the base URL, timeout, 2s rate limiting and the 31-day max batch size, with
plain `fetch_*` functions (unit-testable) wrapped by Prefect tasks.

**Configuration**: Shared paths in `src/scripts/config.py`:
- `DATA_DIR`: Project root `data/`
- `STATION_DATA_FILE`: `data/station_data.parquet`
- `TIDE_COMPONENTS_DIR`: `data/station_constituents/`
- `FAILED_BUILDS_FILE`: `data/failed_to_build.csv`
- `CUSTOM_STATIONS`: stations modelled from local data (currently Hakai Pruth Bay)

### API Service (src/fast_tide_prediction_api/)

FastAPI application with the following structure:

**`main.py`**: FastAPI app definition
- HTTP Basic Auth required for all `/api/v1` endpoints (configurable via environment variables)
- `GET /health`: unauthenticated probe; returns 503 if the station data file can't be read
- API documentation at `/docs` and `/redoc`
- Calls `init_sentry()` before app creation so Sentry can instrument Starlette/FastAPI

**`routes.py`**: API endpoints
- `GET /api/v1/stations`: List all stations (filterable by name)
- `GET /api/v1/stations/{station_id}`: Get specific station details
- `GET /api/v1/stations/{station_id}/data`: Get tide predictions for time range
  - Supports `wlp` (water level predictions) and `wlp-hilo` (high/low tides only)
  - Configurable resolution: ONE_MINUTE, THREE_MINUTES, FIVE_MINUTES, FIFTEEN_MINUTES, SIXTY_MINUTES
  - Defaults to 1min for wlp-hilo, 15min for wlp
- `POST /api/v1/stations/{station_id}/data`: Get predictions at arbitrary times
- `POST /api/v1/stations/data/bulk`: Get predictions for multiple stations at arbitrary times
- `GET /api/v1/stations/{station_id}/data/plot`: Interactive Plotly visualization
- Naive datetimes are treated as UTC; requests over `max_prediction_points` return 400 (see `validators.py`)

**`models.py`**: Pydantic models for request/response validation
- `Station`: Station metadata
- `TideCoefficients`: Harmonic constituent data loaded from Parquet with metadata
- `TideDataPoint`: Single tide prediction (event_date + value)
- `TidePredictionRequest`: POST request body for arbitrary times
- Enums for `TimeSeriesCode` and `Resolution`

**`utils.py`**: Core prediction logic
- `predict_tides()`: Async wrapper around `utide.reconstruct()` that runs in thread pool to avoid blocking event loop
- `load_stations_df()`: Loads station metadata as Polars LazyFrame with S3 support
- `verify_credentials()`: HTTP Basic Auth using secrets.compare_digest for timing-attack resistance

**`settings.py`**: Configuration via environment variables
- `FAST_TIDE_PREDICTION_STATION_DATA_PATH`: Path to station data (supports S3 URLs with anonymous access)
- `FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR`: Path to constituent directory
- `FAST_TIDE_PREDICTION_AUTH_USERNAME`: Required, no default (startup fails if unset)
- `FAST_TIDE_PREDICTION_AUTH_PASSWORD`: Required, no default (startup fails if unset)
- `FAST_TIDE_PREDICTION_MAX_PREDICTION_POINTS`: Default 500000

Sentry uses standard `SENTRY_*` env vars instead — see `sentry.py`.

**`sentry.py`**: Sentry error monitoring and structured logging
- `SentrySettings`: configured via standard `SENTRY_*` env vars (separate from the `FAST_TIDE_PREDICTION_` prefix so
  Sentry tooling conventions still apply)
- `init_sentry()`: no-op returning `False` when `SENTRY_DSN` is unset, so local dev and tests need no setup
- `send_default_pii=False` deliberately: requests carry HTTP Basic Auth credentials

**`constituents.py`**: Single definition of the coefficient Parquet format, used by both the scripts (write) and the API
(read). Bump `FORMAT_VERSION` for incompatible changes. Must not import pyarrow at module level (dev-only dependency).

**`validators.py`**: UTC normalization of request datetimes and the prediction-point limit check

**`exceptions.py`**: Custom exception types

**S3 support**: The API can read data from S3 buckets using anonymous access (via `skip_signature: true` in storage_options). This enables deployment scenarios where data is stored in public S3 buckets.

### CHS API Integration

All CHS data fetched from `https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/`:
- Station metadata: `/stations?chs-region-code=PAC`
- Data holdings: `/stations/{id}/holdings`
- Time series data: `/stations/{id}/data?time-series-code={wlp|wlo}&from={iso8601}&to={iso8601}&resolution=SIXTY_MINUTES`

### CI and Deployment

- `.github/workflows/test.yml`: ruff check, ruff format --check, and pytest on PRs and pushes to `main`
- `.github/workflows/build_and_bump.yml`: on push to `main`, builds the image with `SENTRY_RELEASE=<sha>` baked in,
  pushes it to `ghcr.io/hakaiinstitute/fast-tide-prediction-api` (`sha-<sha7>`, `main-<sha7>`, `main`, `latest`) using
  `GITHUB_TOKEN`, creates the matching Sentry release, then bumps the `sha-<sha7>` tag in the
  `HakaiInstitute/hakai-webapps-stacks-uvic1_server_hakai_app` repo (`fast-tide-prediction/docker-compose.yml`), which
  rolls out the production deploy. `CI_TOKEN` is used only by that bump job.
- All third-party actions are pinned to commit SHAs with a version comment; update both together
- The image contains no data (`data/` is in `.dockerignore`): point the data path env vars at S3 or a mounted volume

## Data Format

**Parquet file structure** for tide coefficients (`coefs_{station_id}.parquet`):
- **Columns**: `constituent_name`, `amplitude`, `phase`, `amplitude_ci`, `frequency`, `lind`
- **Metadata** (stored in Parquet schema metadata):
  - `format_version`: Layout version (currently `1`; missing means 1)
  - `station_id`: Station identifier
  - `mean`: Mean water level
  - `slope`: Trend slope
  - `reftime`: UTide reference time (`coefs.aux.reftime`, a date number in days)
  - `latitude`: Station latitude
  - `opt`: JSON-encoded UTide options needed for reconstruction
- Compressed with ZSTD for efficient storage (~5.6 KB per station)

## Dependencies

**Core dependencies** (main application): `fastapi`, `utide`, `polars`, `pydantic`, `pydantic-settings`, `s3fs`, `plotly`, `numpy`, `sentry-sdk`

**Dev dependencies** (includes scripts): `httpx`, `prefect`, `pyarrow`, `pytest`, `ruff`, `pre-commit`

Requires Python >= 3.13
