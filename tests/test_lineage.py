"""Lineage: every pipeline stage reports what it read and wrote, as valid OpenLineage, and failures say so."""

import json

import pytest
from pyspark.sql import SparkSession

from governance import contracts
from lakehouse import lineage
from lakehouse.tables import Tables

Lake = tuple[SparkSession, Tables, str]


def test_every_dataset_in_the_lineage_map_is_a_contracted_table_or_an_external_source():
    tables = set(contracts.tables(contracts.load()))
    for job, io in lineage.JOBS.items():
        for name in (*io.inputs, *io.outputs):
            assert name in tables or "://" in name, f"{job}: {name} is neither a lake table nor scheme://source"


def test_events_follow_openlineage():
    from datetime import UTC, datetime

    e = lineage.event(
        "gold", "0b0e5e51-2b3e-4b5e-9a3e-000000000001", lineage.RunState.COMPLETE, datetime(2026, 12, 10, tzinfo=UTC)
    )
    assert e["eventTime"] == "2026-12-10T00:00:00Z"
    assert e["job"] == {"namespace": "coinbase-lakehouse", "name": "gold"}
    # The form Dataplex accepted when this was run against the real Data Lineage API.
    assert e["inputs"] == [{"namespace": "custom", "name": "coinbase-lakehouse.silver.trades"}]
    assert lineage.dataset("postgres://trading") == {
        "namespace": "custom",
        "name": "coinbase-lakehouse.postgres.trading",
    }


@pytest.mark.spark
def test_a_run_records_start_and_complete_and_a_failure_records_fail(lake: Lake):
    spark, t, _ = lake
    with lineage.tracked(spark, t, "silver"):
        pass
    with pytest.raises(RuntimeError), lineage.tracked(spark, t, "gold"):
        raise RuntimeError("transform bug")

    rows = spark.sql(f"SELECT job, event_type, outputs, event FROM {t.lineage_events} ORDER BY event_time").collect()
    assert [(r["job"], r["event_type"]) for r in rows] == [
        ("silver", "START"), ("silver", "COMPLETE"), ("gold", "START"), ("gold", "FAIL"),
    ]  # fmt: skip
    assert rows[1]["outputs"] == ["silver.trades", "silver.trades_quarantine"]
    assert json.loads(rows[3]["event"])["eventType"] == "FAIL"
