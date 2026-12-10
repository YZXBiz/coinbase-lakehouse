"""Right to erasure, proven on disk: after the lifecycle runs, no file anywhere holds the erased person's data."""

import json
import time
from itertools import count
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse import cdc, erasure, maintenance, trading_dq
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
    assert erasure.run(spark, t) == 0  # logged once
    log = spark.table(t.erasure_log).collect()
    assert [(r["account_id"], r["events_deleted"]) for r in log] == [(1, 4)]
    assert accounts_in_bronze(spark, t) == {2}  # logically gone, Grace intact

    # A Kafka replay before compaction re-lands Ada's events: silver ignores them (older LSN), erasure purges them.
    land(spark, t, [(1, event("u", 110, account(1, ADA, country="FR")))])
    cdc.run(spark, t, checkpoints, KEY)
    assert erasure.run(spark, t) == 0
    assert accounts_in_bronze(spark, t) == {2}

    # Past the deadline with pre-erasure snapshots still retained: a compliance breach, and DQ says so.
    spark.sql(f"UPDATE {t.erasure_log} SET physical_deadline = TIMESTAMP '2000-01-01 00:00:00'")
    assert not trading_dq.erasure_overdue(spark, t).passed

    # The daily maintenance, as deployed (retention 0 days here instead of 3). The CDC tables keep no spare
    # snapshot, so this completes the erasure even though the table is quiet.
    time.sleep(1.1)  # maintenance truncates its cutoff to the second
    maintenance.maintain(spark, t, snapshot_days=0, bronze_days=30)
    on_disk = everything_on_disk(spark, t)
    assert ADA not in on_disk
    assert token(ADA) not in on_disk
    assert GRACE in on_disk  # nothing else was lost
    assert trading_dq.erasure_overdue(spark, t).passed

    # The CDC reader's position was expired with the rest: it resets and replays bronze, which changes nothing
    # silver already has, then applies the new change.
    land(spark, t, [(2, event("u", 130, account(2, GRACE, country="JP")))])
    cdc.run(spark, t, checkpoints, KEY)
    rows = spark.sql(f"SELECT account_id, country, cdc_deleted FROM {cdc.target_name(t, cdc.ACCOUNTS)}").collect()
    assert sorted((r["account_id"], r["country"], r["cdc_deleted"]) for r in rows) == [
        (1, None, True),
        (2, "JP", False),
    ]


def accounts_in_bronze(spark: SparkSession, t: Tables) -> set[int]:
    return {json.loads(r["record_key"])["account_id"] for r in spark.table(t.bronze_cdc).collect()}
