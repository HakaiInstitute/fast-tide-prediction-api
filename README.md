# tide-prediction-api

A FastAPI-based tide prediction service that extracts tidal harmonic coefficients from Canadian Hydrographic Service (
CHS) tide station data and deploys predictions to AWS Lambda.

## Overview

This project consists of two main components:

1. **Data Extraction Pipeline**: Prefect workflows that fetch tide data from CHS API and compute harmonic constituents
   using UTide
2. **Prediction API**: FastAPI application serving tide predictions, deployable to AWS Lambda

The pipeline processes tide stations from the Pacific region, performs harmonic analysis to extract tidal constituents,
and stores the coefficients as compressed Parquet files for efficient serving.

## Installation

This project uses [`uv`](https://github.com/astral-sh/uv) for fast Python package management.

```bash
# Install uv if you don't have it
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install project dependencies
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

Run the data processing scripts in the following order:

#### a. Build CHS Station Models

Fetches all Pacific region tide stations from CHS API and computes harmonic coefficients:

```bash
uv run --group scripts python scripts/build_station_models.py
```

This script will:

- Fetch all tide stations from the CHS API
- Download up to 1 year of tide data per station (15-minute intervals)
- Perform harmonic analysis using UTide
- Save coefficients as compressed Parquet files to `public/station_constituents/`

**Note**: This process is parallelized and rate-limited. It may take several hours to complete for all stations.

#### b. Build Hakai Pruth Bay Model

Build the custom model for Hakai Pruth Bay station using local data:

```bash
uv run --group scripts python scripts/build_hakaipruth_model.py --csv-path ./PruthTides2018_2025_15min.csv
```

This uses a robust fitting method optimized for this specific location.

#### c. Pull Station Metadata

Generate the station metadata file used by the API:

```bash
uv run --group scripts python scripts/pull_station_data.py
```

This creates `public/station_data.parquet` containing metadata for all modeled stations.

## Running the API

### Development Server

Start the FastAPI development server with auto-reload:

```bash
fastapi dev ./src/fast_tide_predictions_api/main.py
```

The API will be available at `http://127.0.0.1:8000`

- API documentation: `http://127.0.0.1:8000/docs`
- Alternative docs: `http://127.0.0.1:8000/redoc`

## Deployment

The API is configured for deployment to AWS Lambda using the Serverless Framework.

### Prerequisites

1. Install Serverless Framework:

```bash
npm install -g serverless
```

2. Configure AWS credentials:

```bash
aws configure
```

### Deploy to AWS

```bash
# Deploy to AWS Lambda
serverless deploy

# Deploy to a specific stage
serverless deploy --stage production

# View deployment info
serverless info
```

The deployment uses a Docker image to package the API along with all tide constituent data files. The Lambda function is
configured in `serverless.yml`.

### Deployment Performance

Docker-based Lambda deployments are typically **slower than zip-based deployments**. Expect 2-5 minutes per deployment
due to:

- Building the Docker image (multi-stage build)
- Pushing ~150-300 MB image to AWS ECR
- AWS Lambda pulling and updating the function

#### Speed Optimization Tips

1. **Enable Docker BuildKit** for better layer caching:
   ```bash
   export DOCKER_BUILDKIT=1
   serverless deploy
   ```

2. **Code-only updates** (skips image rebuild):
   ```bash
   serverless deploy function -f api
   ```

3. **Local testing** to avoid unnecessary deployments:
   ```bash
   # Run FastAPI locally
   fastapi dev ./src/fast_tide_predictions_api/main.py

   # Or invoke locally with Serverless
   serverless invoke local -f api
   ```

4. **Profile your deployment** to identify bottlenecks:
   ```bash
   time serverless deploy
   ```

### Remove Deployment

```bash
serverless remove
```

## Project Structure

```
.
├── scripts/                        # Data processing scripts
│   ├── build_station_models.py     # Main workflow for CHS stations
│   ├── build_hakaipruth_model.py   # Custom workflow for Hakai Pruth
│   ├── pull_station_data.py        # Station metadata extraction
│   └── config.py                   # Shared configuration
├── src/
│   └── fast_tide_predictions_api/  # FastAPI application
│       ├── main.py                 # API routes and app definition
│       └── models.py               # Pydantic models
├── public/
│   ├── station_constituents/       # Harmonic coefficients (Parquet)
│   └── station_data.parquet        # Station metadata
├── Dockerfile                      # Lambda deployment image
├── serverless.yml                  # Serverless Framework config
└── pyproject.toml                  # Project dependencies
```

## Development

### Code Quality

```bash
# Run linting
uv run ruff check

# Format code
uv run ruff format

# Type checking (if configured)
uv run mypy .
```

### Monitoring Prefect Workflows

Access the Prefect UI at `http://127.0.0.1:4200` to monitor workflow runs, view logs, and inspect task execution.

## Data Source

All tide data is fetched from the Canadian Hydrographic Service API:

- Base URL: `https://api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca/api/v1/`
- Station metadata: `/stations`
- Time series data: `/stations/{id}/data`

## Dependencies

- **Python**: >= 3.13
- **Core**: `fastapi`, `utide`, `polars`, `pydantic`, `mangum`, `pyarrow`
- **Scripts**: `httpx`, `numpy`, `plotly`, `prefect`
- **Development**: `ruff`

## License

MIT License - Copyright (c) 2025 Hakai Institute

See [LICENSE](LICENSE) for details.
