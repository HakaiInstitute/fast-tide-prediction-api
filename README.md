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
- Record any failures to `data/failed_to_build.csv` for debugging
- Skip stations that already have models (enables incremental rebuilds)

**Concurrency**: The workflow uses Prefect concurrency limits to throttle API requests (1 concurrent API call with 2s
rate limiting) and manage compute resources (3 stations processed in parallel, 1 concurrent harmonic analysis).

**Note**: This process may take several hours to complete for all stations.

#### b. Build Hakai Pruth Bay Model

Build the custom model for Hakai Pruth Bay station using local data:

```bash
uv run python -m src.scripts.build_hakaipruthbay_model

# Or point it at a different CSV (columns: time, elevation; times in PST)
uv run python -m src.scripts.build_hakaipruthbay_model --csv-path path/to/tides.csv
```

By default this reads `src/scripts/PruthTides2018_2025_15min.csv`. It uses custom parameters (`lat=51.654504`,
`method="robust"`, `Rayleigh_min=1`) and saves the coefficients as
`data/station_constituents/coefs_hakaipruthbay.parquet`. The station's metadata (name, coordinates) is defined in
`CUSTOM_STATIONS` in `src/scripts/config.py`.

#### c. Pull Station Metadata

Generate the station metadata file used by the API:

```bash
uv run python -m src.scripts.pull_station_data
```

This creates `data/station_data.parquet` containing metadata for all CHS stations that have computed models in
`data/station_constituents/`, plus the custom stations from `src/scripts/config.py`.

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

All `/api/v1` endpoints require HTTP Basic Authentication:

- `GET /api/v1/stations` - List all stations (filterable by name)
- `GET /api/v1/stations/{station_id}` - Get specific station details
- `GET /api/v1/stations/{station_id}/data` - Get tide predictions for a time range
    - Supports `wlp` (water level predictions) and `wlp-hilo` (high/low tides only)
    - Configurable resolution: ONE_MINUTE, THREE_MINUTES, FIVE_MINUTES, FIFTEEN_MINUTES, SIXTY_MINUTES
    - Defaults to 1min for wlp-hilo, 15min for wlp
- `POST /api/v1/stations/{station_id}/data` - Get predictions at arbitrary times
- `POST /api/v1/stations/data/bulk` - Get predictions for multiple stations at arbitrary times
    - Event dates are processed in batches per station (`batch_size` query parameter, 1–10000, default 1000)
- `GET /api/v1/stations/{station_id}/data/plot` - Interactive Plotly visualization

One endpoint is unauthenticated:

- `GET /health` - Liveness/readiness probe. Returns `200` if the station data file is readable, `503` otherwise.

Datetimes without a UTC offset are interpreted as UTC, and all returned timestamps are UTC. A request that would
generate more prediction points than `FAST_TIDE_PREDICTION_MAX_PREDICTION_POINTS` is rejected with `400`.

### Configuration

The API is configured with environment variables:

| Variable                                        | Default                        | Description                                                         |
|-------------------------------------------------|--------------------------------|---------------------------------------------------------------------|
| `FAST_TIDE_PREDICTION_STATION_DATA_PATH`        | `data/station_data.parquet`    | Station metadata file. Local path or `s3://` URL.                   |
| `FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR` | `data/station_constituents`    | Directory of `coefs_{station_id}.parquet` files. Local or `s3://`.  |
| `FAST_TIDE_PREDICTION_AUTH_USERNAME`            | *(required)*                   | HTTP Basic Auth username.                                           |
| `FAST_TIDE_PREDICTION_AUTH_PASSWORD`            | *(required)*                   | HTTP Basic Auth password.                                           |
| `FAST_TIDE_PREDICTION_MAX_PREDICTION_POINTS`    | `500000`                       | Maximum prediction points a single request may generate.            |

The default data paths are relative to the repository root. S3 paths are read anonymously (unsigned requests), so the
bucket must be publicly readable. `compose.yml` also sets `AWS_SKIP_SIGNATURE=true` and
`AWS_EC2_METADATA_DISABLED=true` so the AWS client doesn't go looking for credentials. Do the same in other
deployments.

### Authentication

The API uses HTTP Basic Authentication. There are no default credentials: the app refuses to start unless both
`FAST_TIDE_PREDICTION_AUTH_USERNAME` and `FAST_TIDE_PREDICTION_AUTH_PASSWORD` are set (see [Configuration](#configuration)).

### Error Monitoring (Sentry)

Unhandled exceptions and `ERROR`-level log records are reported to [Sentry](https://sentry.io) when a DSN is
configured. Sentry is completely disabled if `SENTRY_DSN` is unset, so no setup is needed for local development.

| Variable                               | Default         | Description                                                              |
|----------------------------------------|-----------------|--------------------------------------------------------------------------|
| `SENTRY_DSN`                           | *(unset)*       | Project DSN. Leave unset to disable Sentry entirely.                     |
| `SENTRY_ENVIRONMENT`                   | `development`   | Environment tag, e.g. `production`.                                      |
| `SENTRY_RELEASE`                       | *(unset)*       | Release identifier. Baked into the image by CI as the full commit SHA — see [Sentry releases](#sentry-releases). |
| `SENTRY_TRACES_SAMPLE_RATE`            | `0.0`           | Fraction of requests traced for performance monitoring. `0.0` = errors only. |
| `SENTRY_PROFILE_SESSION_SAMPLE_RATE`   | `0.0`           | Fraction of traced requests profiled. Requires a non-zero trace rate.    |
| `SENTRY_ENABLE_LOGS`                   | `true`          | Forward structured logs to Sentry.                                       |

`send_default_pii` is deliberately off: requests carry HTTP Basic Auth credentials, and the API has no user accounts
worth attaching to events.

## Deployment

The API ships as a single Docker image. It keeps no local state: station data and coefficients are read from the
paths in [Configuration](#configuration), so you can run as many replicas as you like. Coefficients are cached in
memory once loaded, so restart the container after you publish rebuilt models.

### Container image

Every push to `main` builds the image and publishes it to GitHub Container Registry:

- `ghcr.io/hakaiinstitute/fast-tide-prediction-api:latest` (and `:main`, `:main-<short-sha>`) from
  `.github/workflows/docker-publish.yml`, which also creates the matching [Sentry release](#sentry-releases)
- `ghcr.io/hakaiinstitute/fast-tide-prediction-api:sha-<short-sha>` from `.github/workflows/build_and_bump.yml`, which
  then updates the image tag in the Hakai server stacks repository to roll out the production deploy

Pin an immutable `main-<short-sha>` or `sha-<short-sha>` tag in production so redeploys and rollbacks are predictable.

The package is private. Log in before pulling with a GitHub personal access token (classic) that has the
`read:packages` scope:

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u <github-username> --password-stdin
```

### Running with Docker

The image does **not** contain any tide data (`data/` is excluded by `.dockerignore`). Either point it at the public
S3 bucket:

```bash
docker run -d --name fast-tide-prediction-api \
  --restart unless-stopped \
  -p 8000:8000 \
  -e FAST_TIDE_PREDICTION_AUTH_USERNAME=<username> \
  -e FAST_TIDE_PREDICTION_AUTH_PASSWORD=<password> \
  -e FAST_TIDE_PREDICTION_STATION_DATA_PATH=s3://fast-tide-prediction-data-aa21bk/station_data.parquet \
  -e FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR=s3://fast-tide-prediction-data-aa21bk/station_constituents/ \
  -e AWS_SKIP_SIGNATURE=true \
  -e AWS_EC2_METADATA_DISABLED=true \
  -e SENTRY_DSN=<dsn> \
  -e SENTRY_ENVIRONMENT=production \
  ghcr.io/hakaiinstitute/fast-tide-prediction-api:latest
```

or mount a locally built `data/` directory read-only:

```bash
docker run -d --name fast-tide-prediction-api \
  --restart unless-stopped \
  -p 8000:8000 \
  -v "$(pwd)/data:/data:ro" \
  -e FAST_TIDE_PREDICTION_AUTH_USERNAME=<username> \
  -e FAST_TIDE_PREDICTION_AUTH_PASSWORD=<password> \
  -e FAST_TIDE_PREDICTION_STATION_DATA_PATH=/data/station_data.parquet \
  -e FAST_TIDE_PREDICTION_STATION_CONSTITUENTS_DIR=/data/station_constituents \
  ghcr.io/hakaiinstitute/fast-tide-prediction-api:latest
```

The container listens on port `8000` and runs as a non-root user (uid 999). Some notes for production:

- Use strong, unique values for the (required) auth credentials.
- Put the container behind a reverse proxy (e.g. Caddy, Traefik, nginx) that terminates TLS. HTTP Basic Auth sends
  credentials in every request, so never expose it over plain HTTP.
- Use `GET /health` (unauthenticated) for container or load-balancer health checks. It returns `503` if the station
  data cannot be read, which catches a bad data path or an unreachable bucket at deploy time.
- Omit `SENTRY_DSN` to run without error monitoring.

To update, pull the new tag and recreate the container:

```bash
docker pull ghcr.io/hakaiinstitute/fast-tide-prediction-api:latest
docker rm -f fast-tide-prediction-api
# ...then re-run the `docker run` command above
```

### Docker Compose (local development)

`compose.yml` builds the image from source and runs it against the public S3 bucket. Set credentials first, in
your shell or a `.env` file (gitignored):

```bash
export FAST_TIDE_PREDICTION_AUTH_USERNAME=<username>
export FAST_TIDE_PREDICTION_AUTH_PASSWORD=<password>
docker compose up
```

The API is exposed on `http://localhost:8800`. Sentry stays disabled unless `SENTRY_DSN` is set in your shell.

### Sentry releases

Every push to `main` registers a Sentry release named after the full commit SHA and associates the commits it contains,
which is what powers suspect-commit attribution and regression tracking in the Sentry UI. Two pieces have to agree for
this to work:

- `docker-publish.yml` builds the image with `--build-arg SENTRY_RELEASE=$GITHUB_SHA`, baking the value into the image
  so the running app reports it.
- The `getsentry/action-release` step in the same workflow creates a release with that same SHA.

Because the release identity lives in the image, do **not** set `SENTRY_RELEASE` in the runtime environment. A value
there would override the baked-in one and go stale. `SENTRY_DSN` and `SENTRY_ENVIRONMENT=production` do belong in the
runtime environment, since they are properties of the deploy target rather than the image.

Commit association needs full git history, which is why the checkout step uses `fetch-depth: 0`. The workflow needs
these GitHub Actions repository secrets:

| Secret              | Value                                                     |
|---------------------|-----------------------------------------------------------|
| `SENTRY_AUTH_TOKEN` | Sentry **organization** auth token (fixed `org:ci` scope) |
| `SENTRY_ORG`        | Sentry organization slug                                  |
| `SENTRY_PROJECT`    | Sentry project slug                                       |

## Project Structure

```
.
├── src/
│   ├── scripts/                    # Data processing scripts
│   │   ├── build_station_models.py     # Main workflow for CHS stations
│   │   ├── build_hakaipruthbay_model.py   # Custom workflow for Hakai Pruth
│   │   ├── pull_station_data.py        # Station metadata extraction
│   │   ├── chs.py                      # Rate-limited CHS API client
│   │   └── config.py                   # Shared paths and custom station metadata
│   └── fast_tide_prediction_api/  # FastAPI application
│       ├── main.py                 # App definition
│       ├── routes.py               # API endpoints
│       ├── models.py               # Pydantic models
│       ├── utils.py                # Core prediction logic
│       ├── constituents.py         # Coefficient Parquet format (read and write)
│       ├── validators.py           # Request normalization (UTC, size limits)
│       ├── settings.py             # Configuration via environment variables
│       ├── sentry.py               # Sentry error monitoring setup
│       └── exceptions.py           # Custom exception types
├── tests/                          # Hermetic pytest suite
├── data/                           # Generated by the scripts (gitignored)
│   ├── station_constituents/       # Harmonic coefficients (Parquet)
│   ├── station_data.parquet        # Station metadata
│   └── failed_to_build.csv         # Stations that failed to build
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

- `format_version`: Layout version (currently `1`; files without it are read as version 1)
- `station_id`: Station identifier
- `mean`: Mean water level
- `slope`: Trend slope
- `reftime`: Reference time from UTide (`coefs.aux.reftime`, a date number in days)
- `latitude`: Station latitude
- `opt`: JSON-encoded UTide options needed for reconstruction

Files are compressed with ZSTD for efficient storage (~5.6 KB per station). The format is defined in one place,
`src/fast_tide_prediction_api/constituents.py`, which both the scripts and the API use.

## Dependencies

- **Python**: >= 3.13
- **Core (API)**: `fastapi`, `utide`, `polars`, `pydantic`, `pydantic-settings`, `s3fs`, `plotly`, `numpy`, `sentry-sdk`
- **Dev (Data Processing Scripts)**: `httpx`, `prefect`, `pyarrow`, `pytest`, `ruff`, `pre-commit`

The API supports reading data from S3 buckets with anonymous access, enabling deployment with data stored in cloud
storage.

## License

MIT License - Copyright (c) 2025 Hakai Institute

See [LICENSE](LICENSE) for details.
