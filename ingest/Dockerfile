# Build context is the repo root: gcloud builds submit --config ingest/cloudbuild.yaml .
FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1

# Only the ingest group: no Spark, Airflow or dev tools in the image.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-default-groups --group ingest --no-install-project

COPY ingest ./ingest
USER nobody
CMD ["/app/.venv/bin/python", "-m", "ingest.app"]
