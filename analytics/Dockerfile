# The marts job's container for Serverless Spark: the dbt project and a Python environment that has dbt.
# Spark, Java and PySpark are mounted from the host at run time (Google's custom-container contract), so the
# image carries neither; the default runtime lacks dbt, which is the only reason this image exists.
FROM debian:12-slim

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends procps tini libjemalloc2 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2

COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_LINK_MODE=copy
# The locked versions, minus pyspark: the job must use the Spark the host mounts, not a second copy.
COPY pyproject.toml uv.lock /tmp/lock/
RUN cd /tmp/lock \
    && uv export --frozen --no-dev --no-emit-project --no-default-groups --group spark --group analytics \
         --no-hashes --format requirements-txt | grep -v '^pyspark==' > /tmp/requirements.txt \
    && uv venv --python 3.13 /opt/venv \
    && uv pip install --python /opt/venv/bin/python --no-deps -r /tmp/requirements.txt \
    && rm -rf /tmp/lock /tmp/requirements.txt /root/.cache
ENV PYSPARK_PYTHON=/opt/venv/bin/python

COPY analytics /opt/analytics

# Google's contract: the workload runs as spark (uid/gid 1099), with a home directory.
RUN groupadd -g 1099 spark && useradd -u 1099 -g 1099 -d /home/spark -m spark \
    && chmod -R a+rX /opt/venv /opt/python /opt/analytics
USER spark
