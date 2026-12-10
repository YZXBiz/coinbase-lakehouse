# Build context is the repo root: gcloud builds submit --config ingest/cloudbuild.yaml (_DOCKERFILE=trading/Dockerfile)
FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1

# Only the trading group: psycopg and requests, nothing of Spark, Kafka or Airflow.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-default-groups --group trading --no-install-project

COPY trading ./trading
USER nobody
CMD ["/app/.venv/bin/python", "-m", "trading.simulator"]
