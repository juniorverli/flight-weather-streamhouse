# One Dockerfile for the three Python services; pick one with --build-arg SERVICE=<name>.
# Built from the repository root so the uv workspace and lock file are available.
FROM docker.io/library/python:3.12-slim-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /usr/local/bin/uv

ARG SERVICE
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH" PYTHONUNBUFFERED=1
WORKDIR /app

# Dependencies first (cached unless the lock file changes), then the code.
COPY pyproject.toml uv.lock .python-version README.md ./
COPY services/simulator/pyproject.toml services/simulator/pyproject.toml
COPY services/weather/pyproject.toml services/weather/pyproject.toml
COPY services/dashboard/pyproject.toml services/dashboard/pyproject.toml
RUN mkdir -p services/simulator/src/streamhouse_simulator services/weather/src/streamhouse_weather \
             services/dashboard/src/streamhouse_dashboard \
 && uv sync --frozen --no-dev --no-install-workspace --package "streamhouse-${SERVICE}"

COPY services services
COPY data data
RUN uv sync --frozen --no-dev --package "streamhouse-${SERVICE}"

RUN useradd --create-home app && mkdir /cache && chown app /cache
USER app

# The dashboard needs DuckDB's extensions at runtime; fetch them now so the container
# works without internet access.
RUN if [ "$SERVICE" = "dashboard" ]; then \
      python -c "import duckdb; c = duckdb.connect(); c.execute('INSTALL httpfs'); c.execute('INSTALL iceberg')"; \
    fi
