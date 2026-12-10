"""Right to erasure, proven on disk: after the lifecycle runs, no file anywhere holds the erased person's data."""

import json
from itertools import count
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse import cdc, erasure
from lakehouse.tables import Tables
from tests.test_cdc import KEY, NOW, account, event, token

pytestmark = pytest.mark.spark
Lake = tuple[SparkSession, Tables, str]
_offsets = count(1000)
ADA, GRACE = "ada@example.com", "grace@example.com"


def land(spark: SparkSession, t: Tables, events: list[tuple[int, str | None]]) -> None:
    """Debezium-shaped rows: the record key carries the account id, as the real connector does."""
    rows = [
        (cdc.ACCOUNTS.topic, 0, next(_offsets), NOW, json.dumps({"account_id": a}), payload, NOW)
        for a, payload in events
    ]
    spark.createDataFrame(rows, spark.table(t.bronze_cdc).schema).writeTo(t.bronze_cdc).append()


def files_on_disk(spark: SparkSession, table: str) -> list[str]:
    location = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("col_name = 'Location'").first()
    assert location is not None
    root = str(location[1]).removeprefix("file:")
    return [str(p) for p in Path(root).rglob("*.parquet")]


def everything_on_disk(spark: SparkSession, t: Tables) -> str:
    """Every row of every Parquet file, referenced or not, of the two tables that held Ada's data, as text."""
    text: list[str] = []
    for table in (t.bronze_cdc, cdc.target_name(t, cdc.ACCOUNTS)):
        files = files_on_disk(spark, table)
        if files:
            text += [json.dumps(r.asDict(), default=str) for r in spark.read.parquet(*files).collect()]
    return "\n".join(text)


def test_erasure_removes_every_copy_and_the_stream_keeps_working(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [(1, event("c", 100, account(1, ADA))), (2, event("c", 101, account(2, GRACE)))])
    land(spark, t, [(1, event("u", 110, account(1, ADA, country="FR")))])
    cdc.run(spark, t, checkpoints, KEY)
    land(spark, t, [(1, event("d", 120, None, before={"account_id": 1})), (1, None)])  # closure + Kafka tombstone
    cdc.run(spark, t, checkpoints, KEY)
    assert ADA in everything_on_disk(spark, t)

    assert erasure.run(spark, t) == 1
    assert erasure.run(spark, t) == 0  # idempotent: logged requests are not erased twice
    log = spark.table(t.erasure_log).collect()
    assert [(r["account_id"], r["events_deleted"]) for r in log] == [(1, 4)]
    current = spark.table(t.bronze_cdc).collect()
    assert all(json.loads(r["record_key"])["account_id"] == 2 for r in current)  # logically gone, Grace intact

    # The stream keeps appending and the pipeline keeps consuming, so the reader's position moves past the erasure.
    # (A delete snapshot alone does not move it: the reader skips it without committing a new position.)
    land(spark, t, [(2, event("u", 125, account(2, GRACE, country="SG")))])
    cdc.run(spark, t, checkpoints, KEY)
    # Then what the daily maintenance does. Expiry itself deletes the files only expired snapshots referenced
    # (orphan removal is for files of commits that never completed).
    for table in (t.bronze_cdc, cdc.target_name(t, cdc.ACCOUNTS)):
        name = t.short(table)
        spark.sql(f"CALL lake.system.expire_snapshots(table => '{name}', older_than => now(), retain_last => 1)")

    on_disk = everything_on_disk(spark, t)
    assert ADA not in on_disk
    assert token(ADA) not in on_disk
    assert GRACE in on_disk  # nothing else was lost

    land(spark, t, [(2, event("u", 130, account(2, GRACE, country="JP")))])
    cdc.run(spark, t, checkpoints, KEY)  # the incremental reader survived the expiry
    grace = spark.sql(f"SELECT country FROM {cdc.target_name(t, cdc.ACCOUNTS)} WHERE account_id = 2").first()
    assert grace is not None
    assert grace[0] == "JP"
