# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This project extracts tidal harmonic coefficients from Canadian Hydrographic Service (CHS) tide station data and deploys a FastAPI-based prediction service to AWS Lambda. The project has two main components:

1. **Data extraction scripts**: Prefect workflows that fetch tide data and compute harmonic constituents
2. **API service**: FastAPI application for serving tide predictions (deployed via AWS Lambda)

## Commands

```bash
# Install dependencies (using uv package manager)
uv sync

# Build station models (run harmonic analysis on all stations)
uv run --group scripts python scripts/build_station_models.py

# Pull and save station metadata
uv run --group scripts python scripts/pull_station_data.py

# Run linting
uv run ruff check

# Format code
uv run ruff format
```

## Architecture

### Data Processing (scripts/)

Two Prefect workflows orchestrate data collection and processing:

**`build_station_models.py`** - Main workflow that:
1. Fetches all tide stations from CHS API (Pacific region by default)
2. Processes each station in parallel using `process_station.map()`
3. For each station:
   - Determines available time series (wlp, wlp-hilo, or wlo)
   - Fetches up to 1 year of tide data at 15-minute intervals
   - Runs harmonic analysis using `utide.solve()` to extract tidal constituents
   - Saves coefficients as compressed `.parquet` files in `public/station_constituents/` (5.6 KB each, 98.9% smaller than legacy NPZ format)

**`pull_station_data.py`** - Generates station metadata:
- Fetches station list from CHS API
- Filters to only stations with computed models
- Saves as Parquet file to `public/station_data.parquet`

**Concurrency management**: Uses Prefect concurrency limits to throttle API requests and manage compute resources:
- `chs-api`: 1 (serial API calls with 2s rate limiting)
- `station`: 3 (3 stations processed in parallel)
- `disk`: 4 (4 concurrent file I/O operations)
- `heavy`: 4 (4 concurrent harmonic analyses)

**Configuration**: Shared paths defined in `scripts/config.py`

### API Service (src/tide_predictions_api/)

FastAPI application wrapped with Mangum for AWS Lambda deployment:
- `main.py`: FastAPI app with placeholder endpoints (needs tide prediction logic)
- `models.py`: Pydantic model for Station data
- Deployed using Serverless Framework (`serverless.yml`) with Docker image to AWS Lambda

### CHS API Integration

All data fetched from `api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca`:
- Station metadata: `/api/v1/stations`
- Data holdings: `/api/v1/stations/{id}/holdings`
- Time series data: `/api/v1/stations/{id}/data`

## Deployment

The API is configured for AWS Lambda deployment:
```bash
# Deploy to AWS (requires AWS credentials and Serverless Framework)
serverless deploy
```

Dockerfile builds a Lambda-compatible image with tide constituent data bundled.

## Dependencies

**Core dependencies**: `fastapi`, `utide`, `polars`, `pydantic`, `mangum`, `ruff`, `pyarrow`

**Script dependencies** (dependency group "scripts"): `httpx`, `numpy`, `plotly`, `prefect`

Requires Python >= 3.14

## Data Format

Tide coefficients are stored as compressed Parquet files (not NPZ). See `PARQUET_MIGRATION.md` for migration details if working with legacy NPZ files.
