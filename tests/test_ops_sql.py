"""Every runbook query in docs/queries/ must run against real tables, so it works when someone needs it on call."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse import dq, gold, lineage, silver, slo
from lakehouse.tables import Tables

pytestmark = pytest.mark.spark
SQL = sorted((Path(__file__).parent.parent / "docs" / "queries").glob("*.sql"))
NOW = datetime.now(UTC).replace(tzinfo=None, microsecond=0)


def _ingest(spark: SparkSession, t: Tables, checkpoints: str, trades: list[tuple[int, str, datetime]]) -> None:
    payloads = [
        json.dumps(
            {
                "type": "match",
                "product_id": "BTC-USD",
                "trade_id": i,
                "side": "buy",
                "price": price,
                "size": "1",
                "time": at.isoformat() + "Z",
            }
        )
        for i, price, at in trades
    ]
    rows = [("kafka", 0, i, NOW, "BTC-USD", p, NOW) for (i, _, _), p in zip(trades, payloads, strict=True)]
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)


@pytest.fixture
def populated(lake: tuple[SparkSession, Tables, str]) -> tuple[SparkSession, Tables]:
    spark, t, checkpoints = lake
    _ingest(spark, t, checkpoints, [(i, str(100 + i), NOW - timedelta(minutes=30)) for i in range(1, 6)])
    dq.publish(spark, t)
    # Processed but not yet published: leaves a bar waiting on the audit branch.
    with lineage.tracked(spark, t, "gold"):
        _ingest(spark, t, checkpoints, [(6, "120", NOW - timedelta(minutes=10))])
    slo.run(spark, t, NOW)
    return spark, t


@pytest.mark.parametrize("path", SQL, ids=[p.name for p in SQL])
def test_runbook_query_runs(populated: tuple[SparkSession, Tables], path: Path):
    spark, t = populated
    rows = spark.sql(
        path.read_text().format(
            silver_trades=t.silver, gold_bars=t.gold, lineage_events=t.lineage_events, slo_status=t.slo_status
        )
    ).collect()
    assert rows, f"{path.name} returned nothing on the fixture data"
