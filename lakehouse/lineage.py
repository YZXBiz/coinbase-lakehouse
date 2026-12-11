"""Lineage: every job run says what it read and wrote, as OpenLineage run events.

Events land in ops.lineage_events (queryable lineage next to the data, see docs/queries/lineage.sql) and, in the
cloud, in Dataplex through the Data Lineage API, which accepts OpenLineage directly. Dataproc's automatic lineage
does not cover Spark streaming reads, and every incremental job here reads that way, so the jobs declare their
inputs and outputs themselves: one table below, reviewed like code.

A lineage outage never fails a job: the event is logged as a warning and the data keeps flowing.
"""

import json
import os
import urllib.error
import urllib.request
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from pyspark.sql import SparkSession

from lakehouse.log import log
from lakehouse.secrets import metadata_token
from lakehouse.tables import COMMON_PROPERTIES, Tables

NAMESPACE: Final = "coinbase-lakehouse"
PRODUCER: Final = "https://github.com/YZXBiz/coinbase-lakehouse"
SCHEMA_URL: Final = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent"
DATA_LINEAGE_ENV: Final = "LAKEHOUSE_LINEAGE_PARENT"  # projects/<p>/locations/<region>; unset = lake table only


class RunState(StrEnum):
    """OpenLineage run event types this repository emits."""

    START = "START"
    COMPLETE = "COMPLETE"
    FAIL = "FAIL"


@dataclass(frozen=True, slots=True)
class Io:
    """What a job reads and writes. Tables are namespace.table; external sources are scheme://name."""

    inputs: tuple[str, ...]
    outputs: tuple[str, ...]


JOBS: Final[dict[str, Io]] = {
    "silver": Io(("bronze.trades_raw",), ("silver.trades", "silver.trades_quarantine")),
    "silver_cdc": Io(
        ("bronze.cdc_events",), ("silver.trading_accounts", "silver.trading_orders", "silver.trading_fills")
    ),
    "erasure": Io(("silver.trading_accounts",), ("bronze.cdc_events", "ops.erasure_log")),
    "gold": Io(("silver.trades",), ("gold.ohlcv_1m",)),
    "market_dq": Io(("silver.trades", "silver.trades_quarantine", "gold.ohlcv_1m"), ("ops.dq_results",)),
    "trading_gold": Io(("silver.trading_fills", "silver.trading_orders", "gold.ohlcv_1m"), ("gold.fills_execution",)),
    "slo": Io(("ops.dq_results",), ("ops.slo_status",)),
    "marts": Io(("gold.ohlcv_1m", "gold.fills_execution"), ("marts.market_daily", "marts.execution_quality_daily")),
    "trading_dq": Io(
        (
            "silver.trading_accounts",
            "silver.trading_orders",
            "silver.trading_fills",
            "gold.fills_execution",
            "bronze.cdc_events",
            "ops.erasure_log",
            "postgres://trading",
        ),
        ("ops.dq_results",),
    ),
}


def ensure_lineage_events(spark: SparkSession, t: Tables) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.lineage_events} (
            event_time TIMESTAMP     NOT NULL,
            job        STRING        NOT NULL,
            run_id     STRING        NOT NULL,
            event_type STRING        NOT NULL COMMENT 'START, COMPLETE or FAIL',
            inputs     ARRAY<STRING> NOT NULL,
            outputs    ARRAY<STRING> NOT NULL,
            event      STRING        NOT NULL COMMENT 'the OpenLineage run event as sent'
        ) USING iceberg
        PARTITIONED BY (days(event_time))
        COMMENT 'Which job run read and wrote which datasets: lineage, from the jobs themselves.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)


def dataset(name: str) -> dict[str, str]:
    """Dataplex has no OpenLineage namespace for Iceberg tables in a BigLake REST catalog (it rejects
    `iceberg://...` with 400), but accepts `custom` names; external sources keep their scheme in the name."""
    return {"namespace": "custom", "name": f"{NAMESPACE}.{name.replace('://', '.')}"}


def event(job: str, run_id: str, state: RunState, now: datetime, io: Io | None = None) -> dict[str, object]:
    io = io or JOBS[job]
    return {
        "eventType": state.value,
        "eventTime": now.isoformat().replace("+00:00", "Z"),
        "run": {"runId": run_id},
        "job": {"namespace": NAMESPACE, "name": job},
        "inputs": [dataset(i) for i in io.inputs],
        "outputs": [dataset(o) for o in io.outputs],
        "producer": PRODUCER,
        "schemaURL": SCHEMA_URL,
    }


def _send_to_dataplex(parent: str, body: dict[str, object]) -> None:
    request = urllib.request.Request(
        f"https://datalineage.googleapis.com/v1/{parent}:processOpenLineageRunEvent",
        data=json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {metadata_token()}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10):  # noqa: S310 (fixed https URL)
            pass
    except urllib.error.HTTPError as e:  # the body says why, e.g. an unrecognized dataset name
        raise RuntimeError(f"Data Lineage API {e.code}: {e.read().decode()[:300]}") from e


def emit(spark: SparkSession, t: Tables, job: str, run_id: str, state: RunState, *, io: Io | None = None) -> None:
    now = datetime.now(UTC)
    io = io or JOBS[job]
    body = event(job, run_id, state, now, io)
    row = [(now.replace(tzinfo=None), job, run_id, state.value, list(io.inputs), list(io.outputs), json.dumps(body))]
    try:
        spark.createDataFrame(row, spark.table(t.lineage_events).schema).writeTo(t.lineage_events).append()
        if parent := os.environ.get(DATA_LINEAGE_ENV, ""):
            _send_to_dataplex(parent, body)
    except Exception as e:
        log("lineage_failed", {"job": job, "event_type": state.value, "error": str(e)[:300]}, "WARNING")


@contextmanager
def tracked(spark: SparkSession, t: Tables, job: str, io: Io | None = None) -> Generator[None]:
    """START before the job, COMPLETE after it, FAIL (then re-raise) if it raises. `io` is for jobs not in JOBS,
    such as declarative data products, whose inputs come from their SQL."""
    run_id = str(uuid.uuid4())
    emit(spark, t, job, run_id, RunState.START, io=io)
    try:
        yield
    except BaseException:
        emit(spark, t, job, run_id, RunState.FAIL, io=io)
        raise
    emit(spark, t, job, run_id, RunState.COMPLETE, io=io)
