# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a Python project for reverse engineering tide data from the Canadian Hydrographic Service (CHS) API. It fetches tide station data from the Pacific region, performs harmonic analysis using the UTide library, and saves tidal constituent coefficients for each station.

## Commands

```bash
# Install dependencies (using uv package manager)
uv sync

# Run the main Prefect workflow
uv run python chs_reverse_engineering.py

# Prefect is configured to use a local server at localhost:4200
# Start local Prefect server before running:
prefect server start
```

## Architecture

The project uses **Prefect** for workflow orchestration with a single flow (`main`) that:
1. Fetches all tide stations from the CHS API for a region
2. Processes each station in parallel using `process_station.map()`
3. For each station: fetches tide data, solves harmonic coefficients with UTide, saves results as `.npz` files

Key components:
- **CHS API integration**: Uses `httpx` to fetch station metadata and time series data from `api.iwls-sine.azure.cloud-nuage.dfo-mpo.gc.ca`
- **Harmonic analysis**: Uses `utide.solve()` to compute tidal constituents (amplitude, phase, SNR)
- **Output**: Coefficients stored in `./tide_components/coefs_{station_id}.npz`

Task tags are used for Prefect work pool routing:
- `chs-api`: API calls with rate limiting (2s sleep)
- `heavy`: CPU-intensive harmonic analysis
- `disk`: File I/O operations
- `station`: Per-station processing

## Dependencies

Key libraries: `prefect`, `httpx`, `utide`, `polars`, `pandas`, `numpy`

Requires Python >= 3.14
