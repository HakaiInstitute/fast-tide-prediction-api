# Build stage: Install dependencies
FROM public.ecr.aws/lambda/python:3.13 AS builder

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Set working directory
WORKDIR /build

# Copy dependency files
COPY pyproject.toml uv.lock ./

# Create a virtual environment and install dependencies
# Using venv allows us to copy just what we need to final stage
# Cache mount speeds up rebuilds by persisting uv's download cache
RUN --mount=type=cache,target=/root/.cache/uv \
    uv venv /build/venv && \
    uv sync --frozen --no-install-project --no-dev

# Final stage: Minimal runtime image
FROM public.ecr.aws/lambda/python:3.13
LABEL authors="taylor.denouden"

# Copy installed dependencies from builder
COPY --from=builder /build/venv/lib/python3.13/site-packages/ /var/lang/lib/python3.13/site-packages/

# Set working directory
WORKDIR ${LAMBDA_TASK_ROOT}

# Copy the public data (tide constituents and station metadata)
COPY public/ ${LAMBDA_TASK_ROOT}/public/

# Copy the FastAPI app source code
COPY src/ ${LAMBDA_TASK_ROOT}/src/

# Set the handler (points to the Mangum handler in main.py)
CMD ["src.fast_tide_predictions_api.main.handler"]
