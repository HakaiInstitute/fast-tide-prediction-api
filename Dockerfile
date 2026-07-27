# syntax=docker/dockerfile:1.4
FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim AS builder
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy

# Omit development dependencies
ENV UV_NO_DEV=1

# Disable Python downloads, because we want to use the system interpreter
# across both images. If using a managed Python version, it needs to be
# copied from the build image into the final image; see `standalone.Dockerfile`
# for an example.
ENV UV_PYTHON_DOWNLOADS=0

WORKDIR /app
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-install-project
COPY pyproject.toml uv.lock /app/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked


# Then, use a final image without uv
FROM python:3.13-slim-bookworm

LABEL org.opencontainers.image.source="https://github.com/HakaiInstitute/fast-tide-prediction-api"
LABEL org.opencontainers.image.licenses="MIT"

# Setup a non-root user
RUN groupadd --system --gid 999 nonroot \
 && useradd --system --gid 999 --uid 999 --create-home nonroot
USER nonroot

WORKDIR /app

# Copy the application from the builder
COPY --from=builder --chown=nonroot:nonroot /app /app
ENV PATH="/app/.venv/bin:$PATH"

# Copy source code
COPY --chown=nonroot:nonroot . /app

# Stamped by CI with the commit SHA so Sentry attributes events to a build.
# Kept last so changing it only invalidates this layer. Empty for local builds.
ARG SENTRY_RELEASE=""
ENV SENTRY_RELEASE=${SENTRY_RELEASE}

# Run the FastAPI application by default
CMD ["fastapi", "run", "--host", "0.0.0.0", "src/fast_tide_prediction_api/main.py"]
