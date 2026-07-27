# Fast Tide Prediction API

A FastAPI-based tide prediction service that models tidal harmonic coefficients from Canadian Hydrographic Service
(CHS) tide station data and serves predictions via a containerized API.

## Disclaimer

**⚠️ Use at your own risk. ⚠️**

While we strive to reproduce the CHS tidal models to the greatest extent of accuracy possible, **we provide no
guarantees regarding the accuracy or reliability of the predictions provided by this API**.

Tidal predictions are critical for marine navigation, safety, and planning. Errors in tide predictions could lead to
serious consequences including vessel groundings, navigation hazards, or loss of life.

**We strongly encourage users requiring the highest level of accuracy to use the official Canadian Hydrographic Service
API**
at [https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/](https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/swagger-ui/index.html).

This service is provided for research, development, and non-critical applications. It should not be used as the sole
source of information for safety-critical decisions.

## Attribution

Tidal data and harmonic constituents are derived from observations provided by the Canadian Hydrographic Service,
Fisheries and Oceans Canada.

## Overview

This project consists of two main components:

1. **Data Extraction Pipeline**: Prefect workflows that fetch tide data from CHS API and compute harmonic constituents
   using UTide
2. **Prediction API**: FastAPI application serving tide predictions via Docker container

The pipeline processes tide stations from the Pacific region, performs harmonic analysis to extract tidal constituents,
and stores the coefficients as compressed Parquet files for efficient serving. The API is deployed
at [https://fast-tide-prediction.server.hakai.app/docs](https://fast-tide-prediction.server.hakai.app/docs).

## Installation

This project uses [`uv`](https://github.com/astral-sh/uv) for fast Python package management.

```bash
# Install uv if you don't have it
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install project dependencies (including dev dependencies for running data processing scripts)
uv sync
```

## Data Processing

### 1. Start Prefect Server

The data processing workflows require a running Prefect server for orchestration.

```bash
# Start the Prefect server (in a separate terminal)
uv run prefect server start

# In your main terminal, set the Prefect API URL
export PREFECT_API_URL=http://127.0.0.1:4200/api
```

### 2. Build Station Models

Run the data processing scripts in the following order. These scripts must be run with a Prefect server running (see
step 1 above).

#### a. Build CHS Station Models

Fetches all Pacific region tide stations from CHS API and computes harmonic coefficients:

```bash
uv run python -m src.scripts.build_station_models
```

This script will:

- Fetch all tide stations from the CHS API (Pacific region by default)
- Process each station in parallel using Prefect's `process_station.map()`
- Download up to 4 years of tide data per station at 60-minute intervals
- Perform harmonic analysis using UTide with `method="robust"` and `Rayleigh_min=1`
- Save coefficients as compressed Parquet files to `data/station_constituents/`
- Record any failures to `failed_to_build.csv` for debugging
- Skip stations that already have models (enables incremental rebuilds)

**Concurrency**: The workflow uses Prefect concurrency limits to throttle API requests (1 concurrent API call with 2s
rate limiting) and manage compute resources (3 stations processed in parallel, 1 concurrent harmonic analysis).

**Note**: This process may take several hours to complete for all stations.

#### b. Build Hakai Pruth Bay Model

Build the custom model for Hakai Pruth Bay station using local data:

```bash
uv run python -m src.scripts.build_hakaipruthbay_model
```

This uses custom parameters (`lat=51.654504`, `method="robust"`, `Rayleigh_min=1`) and saves the coefficients as
`data/station_constituents/coefs_hakaipruthbay.parquet`.

#### c. Pull Station Metadata

Generate the station metadata file used by the API:

```bash
uv run python -m src.scripts.pull_station_data
```

This creates `data/station_data.parquet` containing metadata for all stations that have computed models in
`data/station_constituents/`.

### 3. Sync Model Files to AWS S3

After building the models, sync the generated files to the S3 bucket for use by the deployed API:

```bash
# Sync station constituents directory
aws s3 sync data/station_constituents/ s3://fast-tide-prediction-data-aa21bk/station_constituents/

# Sync station metadata file
aws s3 cp data/station_data.parquet s3://fast-tide-prediction-data-aa21bk/station_data.parquet
```

The API is configured to read from these S3 paths with anonymous access enabled.

## Running the API

### Development Server

Start the FastAPI development server with auto-reload:

```bash
fastapi dev ./src/fast_tide_prediction_api/main.py
```

The API will be available at `http://127.0.0.1:8000`

- API documentation: `http://127.0.0.1:8000/docs`
- Alternative docs: `http://127.0.0.1:8000/redoc`

### API Endpoints

The API provides the following endpoints (all require HTTP Basic Authentication):

- `GET /api/v1/stations` - List all stations (filterable by name)
- `GET /api/v1/stations/{station_id}` - Get specific station details
- `GET /api/v1/stations/{station_id}/data` - Get tide predictions for a time range
    - Supports `wlp` (water level predictions) and `wlp-hilo` (high/low tides only)
    - Configurable resolution: ONE_MINUTE, THREE_MINUTES, FIVE_MINUTES, FIFTEEN_MINUTES, SIXTY_MINUTES
    - Defaults to 1min for wlp-hilo, 15min for wlp
- `POST /api/v1/stations/{station_id}/data` - Get predictions at arbitrary times
- `POST /api/v1/stations/data/bulk` - Get predictions for multiple stations at arbitrary times
- `GET /api/v1/stations/{station_id}/data/plot` - Interactive Plotly visualization

### Authentication

The API uses HTTP Basic Authentication. Default credentials are:

- **Username**: `admin`
- **Password**: `admin`

These can be configured via environment variables:

- `FAST_TIDE_PREDICTION_AUTH_USERNAME`
- `FAST_TIDE_PREDICTION_AUTH_PASSWORD`

### Error Monitoring (Sentry)

Unhandled exceptions and `ERROR`-level log records are reported to [Sentry](https://sentry.io) when a DSN is
configured. Sentry is completely disabled if `SENTRY_DSN` is unset, so no setup is needed for local development.

| Variable                               | Default         | Description                                                              |
|----------------------------------------|-----------------|--------------------------------------------------------------------------|
| `SENTRY_DSN`                           | *(unset)*       | Project DSN. Leave unset to disable Sentry entirely.                     |
| `SENTRY_ENVIRONMENT`                   | `development`   | Environment tag, e.g. `production`.                                      |
| `SENTRY_RELEASE`                       | *(unset)*       | Release identifier. Baked into the image by CI as the full commit SHA — see [Deployment](#deployment-to-caprover). |
| `SENTRY_TRACES_SAMPLE_RATE`            | `0.0`           | Fraction of requests traced for performance monitoring. `0.0` = errors only. |
| `SENTRY_PROFILE_SESSION_SAMPLE_RATE`   | `0.0`           | Fraction of traced requests profiled. Requires a non-zero trace rate.    |
| `SENTRY_ENABLE_LOGS`                   | `true`          | Forward structured logs to Sentry.                                       |

`send_default_pii` is deliberately off: requests carry HTTP Basic Auth credentials, and the API has no user accounts
worth attaching to events.

## Deployment

### Container Build and Registry

The project is containerized using Docker and automatically built and pushed to GitHub Container Registry on every push
to the `main` branch via GitHub Actions.

- **Container Registry**: `ghcr.io/hakaiinstitute/fast-tide-prediction-api:latest`
- **Build Process**: Automated via `.github/workflows/` on push to main

### Deployment to CapRover

Pushes to `main` build the image, push it to GHCR, and then redeploy the Hakai Institute's CapRover instance at
`hakai.app` automatically. CapRover pulls the prebuilt image rather than building it, so `buildx` support on the
CapRover host is not required.

The deployed API is available
at: [https://fast-tide-prediction.server.hakai.app/docs](https://fast-tide-prediction.server.hakai.app/docs)

#### One-time setup

Because the repository (and therefore the GHCR package) is private, CapRover needs credentials to pull the image.

1. Create a GitHub personal access token (classic) with only the `read:packages` scope.
2. In CapRover, go to **Cluster → Docker Registry Configuration → Add Remote Registry** and enter:
    - Domain: `ghcr.io`
    - Username: your GitHub username
    - Password: the `read:packages` token
    - Image prefix: `hakaiinstitute` (lowercase)
3. In the CapRover app, go to **App Configs** and set:
    - Container HTTP Port: `8000`
    - The environment variables from `compose.yml` (see [Authentication](#authentication)
      and [Error Monitoring (Sentry)](#error-monitoring-sentry))
    - Enable HTTPS and force redirect
4. In **App Configs**, click **Enable App Token** and copy the generated token.
5. Add these GitHub Actions repository secrets
   (**Settings → Secrets and variables → Actions → New repository secret**):

   | Secret               | Value                                                             |
   |----------------------|-------------------------------------------------------------------|
   | `CAPROVER_SERVER`    | `https://captain.server.hakai.app`                                |
   | `CAPROVER_APP_NAME`  | The CapRover app name                                             |
   | `CAPROVER_APP_TOKEN` | The app token from step 4                                         |
   | `SENTRY_AUTH_TOKEN`  | Sentry **organization** auth token (fixed `org:ci` scope)         |
   | `SENTRY_ORG`         | Sentry organization slug                                          |
   | `SENTRY_PROJECT`     | Sentry project slug                                               |

Each deploy targets the immutable `main-<short-sha>` tag rather than `latest`, so CapRover always pulls the newly built
image.

#### Sentry releases

Every push to `main` registers a Sentry release named after the full commit SHA and associates the commits it contains,
which is what powers suspect-commit attribution and regression tracking in the Sentry UI. Two pieces have to agree for
this to work:

- The workflow builds the image with `--build-arg SENTRY_RELEASE=$GITHUB_SHA`, baking the value into the image so the
  running app reports it.
- The `getsentry/action-release` step creates a release with that same SHA before the deploy step runs.

Because the release identity lives in the image, do **not** set `SENTRY_RELEASE` in App Configs — a value there would
override the baked-in one and go stale. `SENTRY_DSN` and `SENTRY_ENVIRONMENT=production` do belong in App Configs,
since they are properties of the deploy target rather than the image.

Commit association needs full git history, which is why the checkout step uses `fetch-depth: 0`.

#### Manual deploy

To roll back or deploy a specific build, use **Deployment → Method 6: Deploy via ImageName** in the CapRover app and
supply a tag, e.g. `ghcr.io/hakaiinstitute/fast-tide-prediction-api:main-a1b2c3d`.

### Docker Compose (Local Development)

You can also run the API locally using Docker Compose:

```bash
docker compose up
```

This will build and run the container with the configuration specified in `compose.yml`, exposing the API on port 8800.

## Project Structure

```
.
├── src/
│   ├── scripts/                    # Data processing scripts
│   │   ├── build_station_models.py     # Main workflow for CHS stations
│   │   ├── build_hakaipruthbay_model.py   # Custom workflow for Hakai Pruth
│   │   ├── pull_station_data.py        # Station metadata extraction
│   │   └── config.py                   # Shared configuration
│   └── fast_tide_prediction_api/  # FastAPI application
│       ├── main.py                 # App definition
│       ├── routes.py               # API endpoints
│       ├── models.py               # Pydantic models
│       ├── utils.py                # Core prediction logic
│       ├── settings.py             # Configuration via environment variables
│       ├── sentry.py               # Sentry error monitoring setup
│       └── exceptions.py           # Custom exception types
├── data/
│   ├── station_constituents/       # Harmonic coefficients (Parquet)
│   └── station_data.parquet        # Station metadata
├── Dockerfile                      # Container image definition
├── compose.yml                     # Docker Compose configuration
└── pyproject.toml                  # Project dependencies
```

## Development

### Code Quality

```bash
# Run linting
uv run ruff check

# Format code
uv run ruff format
```

### Tests

```bash
uv run pytest
```

Tests are hermetic: they build their own station metadata and coefficient fixtures in a
temporary directory and point the app at them via the `FAST_TIDE_PREDICTION_*` environment
variables. They do **not** read the gitignored `data/` directory and do **not** contact the
CHS API, so they run in CI where neither is available.

Linting, format checking, and tests run on every pull request and on pushes to `main`
via `.github/workflows/test.yml`.

### Monitoring Prefect Workflows

Access the Prefect UI at `http://127.0.0.1:4200` to monitor workflow runs, view logs, and inspect task execution.

## Data Source

All tide data is fetched from the Canadian Hydrographic Service API:

- Base URL: `https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/`
- Station metadata: `/stations?chs-region-code=PAC`
- Data holdings: `/stations/{id}/holdings`
- Time series data:
  `/stations/{id}/data?time-series-code={wlp|wlo}&from={iso8601}&to={iso8601}&resolution=SIXTY_MINUTES`

## Data Format

Harmonic coefficients are stored as compressed Parquet files (`coefs_{station_id}.parquet`) with the following
structure:

**Columns**: `constituent_name`, `amplitude`, `phase`, `amplitude_ci`, `frequency`, `lind`

**Metadata** (stored in Parquet schema metadata):

- `station_id`: Station identifier
- `mean`: Mean water level
- `slope`: Trend slope
- `reftime`: Reference time (Unix timestamp in milliseconds)
- `latitude`: Station latitude
- `opt`: JSON-encoded UTide options needed for reconstruction

Files are compressed with ZSTD for efficient storage (~5.6 KB per station).

## Dependencies

- **Python**: >= 3.13
- **Core (API)**: `fastapi`, `utide`, `polars`, `pydantic`, `pydantic-settings`, `s3fs`, `plotly`, `numpy`
- **Dev (Data Processing Scripts)**: `httpx`, `prefect`, `pyarrow`, `pytest`, `ruff`, `pre-commit`

The API supports reading data from S3 buckets with anonymous access, enabling deployment with data stored in cloud
storage.

## License

MIT License - Copyright (c) 2025 Hakai Institute

See [LICENSE](LICENSE) for details.
