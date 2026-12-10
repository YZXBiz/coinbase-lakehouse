"""End-to-end tests of the Spark jobs against a real (local) Iceberg catalog."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession

from lakehouse import backfill, dq, gold, maintenance, silver
from lakehouse.tables import AUDIT_BRANCH, Tables

pytestmark = pytest.mark.spark
Lake = tuple[SparkSession, Tables, str]

NOW = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
T0 = NOW - timedelta(minutes=30)  # comfortably inside the DQ window and past the settle time


def trade(trade_id: int, price: str, size: str = "1", product: str = "BTC-USD", at: datetime = T0, **extra: Any) -> str:
    return json.dumps(
        {"type": "match", "product_id": product, "trade_id": trade_id, "side": "buy",
         "price": price, "size": size, "time": at.isoformat() + "Z", **extra}
    )  # fmt: skip


def land(spark: SparkSession, t: Tables, payloads: list[str], offset: int = 0) -> None:
    rows = [("kafka", 0, offset + i, NOW, None, p, NOW) for i, p in enumerate(payloads)]
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()


def count(spark: SparkSession, table: str) -> int:
    return spark.table(table).count()


def test_silver_validates_dedupes_and_is_incremental(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [trade(1, "100"), trade(2, "101"), trade(2, "101"), "{not json", trade(3, "-5")])
    silver.run(spark, t, checkpoints)

    assert count(spark, t.silver) == 2  # duplicate replay collapsed
    reasons = sorted(r["reason"] for r in spark.table(t.quarantine).collect())
    assert reasons == ["payload is not a JSON object", "price missing or not positive"]

    # The next run sees only newly appended bronze, and re-delivered trades are still not duplicated.
    land(spark, t, [trade(2, "101"), trade(4, "102")], offset=100)
    silver.run(spark, t, checkpoints)
    assert sorted(r["trade_id"] for r in spark.table(t.silver).collect()) == [1, 2, 4]
    assert count(spark, t.quarantine) == 2


def test_gold_writes_bars_to_audit_branch_only(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [trade(1, "100", "1"), trade(2, "110", "1"), trade(3, "90", "2"), trade(4, "105", "1")])
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    assert count(spark, t.gold) == 0  # main untouched until audited
    bar = spark.sql(f"SELECT * FROM {t.gold} VERSION AS OF '{AUDIT_BRANCH}'").first()
    assert bar is not None
    assert (bar["open"], bar["high"], bar["low"], bar["close"]) == tuple(map(Decimal, ("100", "110", "90", "105")))
    assert bar["volume"] == Decimal(5)
    assert bar["trade_count"] == 4
    assert bar["vwap"] == Decimal(495) / 5  # (100 + 110 + 90*2 + 105) / 5


def test_late_trade_corrects_existing_bar(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [trade(1, "100"), trade(3, "100")])
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)
    land(spark, t, [trade(2, "150")], offset=10)  # arrives late, same minute
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    bars = spark.sql(f"SELECT * FROM {t.gold} VERSION AS OF '{AUDIT_BRANCH}'").collect()
    assert len(bars) == 1
    assert (bars[0]["high"], bars[0]["trade_count"]) == (Decimal(150), 3)


def test_dq_publishes_good_data_to_main(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [trade(i, str(100 + i)) for i in range(1, 6)])
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    assert dq.run(spark, t, window_hours=3, max_lag_minutes=20)
    assert count(spark, t.gold) == 1  # now visible on main
    failed = spark.sql(f"SELECT check_name FROM {t.dq_results} WHERE NOT passed").collect()
    assert failed == []


def test_dq_blocks_publish_when_silver_has_duplicates(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [trade(1, "100"), trade(2, "101")])
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)
    # Simulate a bug that bypassed the merge: the same trade twice in silver.
    spark.sql(f"INSERT INTO {t.silver} SELECT * FROM {t.silver} WHERE trade_id = 1")

    assert not dq.run(spark, t, window_hours=3, max_lag_minutes=20)
    assert count(spark, t.gold) == 0  # main kept its last good (empty) state
    failed = {r["check_name"] for r in spark.sql(f"SELECT check_name FROM {t.dq_results} WHERE NOT passed").collect()}
    assert {"silver_unique_trade", "gold_reconciles_silver"} <= failed


def test_dq_warns_on_trade_id_gaps_without_blocking(lake: Lake):
    spark, t, checkpoints = lake
    land(spark, t, [trade(1, "100"), trade(5, "101")])
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    assert dq.run(spark, t, window_hours=3, max_lag_minutes=20)
    gap = spark.sql(
        f"SELECT passed, observed FROM {t.dq_results} WHERE check_name = 'silver_trade_id_continuity'"
    ).first()
    assert gap is not None
    assert (gap["passed"], gap["observed"]) == (False, 3.0)


def test_dq_fails_on_stale_data(lake: Lake):
    spark, t, checkpoints = lake
    old = NOW - timedelta(hours=2)
    rows = [("kafka", 0, 0, old, None, trade(1, "100", at=old), old)]
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    assert not dq.run(spark, t, window_hours=3, max_lag_minutes=20)


def test_backfill_fills_gaps_and_silver_absorbs_them(lake: Lake, monkeypatch: pytest.MonkeyPatch):
    spark, t, checkpoints = lake
    land(spark, t, [trade(10, "100"), trade(14, "101")])
    silver.run(spark, t, checkpoints)

    calls: list[tuple[str, int]] = []

    def fake_page(product: str, after: int) -> list[dict[str, Any]]:
        calls.append((product, after))
        ids = [i for i in range(after - 1, 0, -1)][:3]
        return [
            {"trade_id": i, "side": "sell", "price": "100.5", "size": "0.1", "time": T0.isoformat() + "Z"} for i in ids
        ]

    monkeypatch.setattr(backfill, "fetch_page", fake_page)
    assert backfill.run(spark, t, hours=24, max_requests_per_gap=5) == 3
    silver.run(spark, t, checkpoints)

    assert sorted(r["trade_id"] for r in spark.table(t.silver).collect()) == [10, 11, 12, 13, 14]
    assert calls == [("BTC-USD", 14)]  # one page covered the 3-trade hole
    assert backfill.find_gaps(spark, t, NOW - timedelta(days=1)) == []


def test_maintenance_runs_and_keeps_wap_publishable(lake: Lake):
    spark, t, checkpoints = lake
    for i in range(6):  # several small commits -> something to compact
        land(spark, t, [trade(i + 1, "100")], offset=i)
        silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    maintenance.maintain(spark, t, snapshot_days=0, bronze_days=30)

    assert count(spark, t.silver) == 6
    assert dq.run(spark, t, window_hours=3, max_lag_minutes=20)  # fast-forward still possible after maintenance


def test_null_kafka_value_lands_in_bronze_and_is_quarantined(lake: Lake):
    spark, t, checkpoints = lake
    from lakehouse.tables import migrate

    migrate(spark, t)
    migrate(spark, t)  # migrations must be safe to re-run
    rows = [("kafka", 0, 0, NOW, "BTC-USD", None, NOW)]
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    silver.run(spark, t, checkpoints)

    assert count(spark, t.silver) == 0
    assert [r["reason"] for r in spark.table(t.quarantine).collect()] == ["payload is not a JSON object"]


def test_cold_start_with_no_data_warns_but_does_not_block(lake: Lake):
    spark, t, checkpoints = lake
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)

    assert dq.run(spark, t, window_hours=3, max_lag_minutes=20)
    fresh = spark.sql(f"SELECT severity, passed FROM {t.dq_results} WHERE check_name = 'silver_freshness'").first()
    assert fresh is not None
    assert (fresh["severity"], fresh["passed"]) == ("warn", False)


def test_job_startup_ddl_commits_nothing_when_tables_exist(lake: Lake):
    """Every job runs ensure_tables + migrate at start, concurrently with the stream: they must not commit."""
    from lakehouse.tables import ensure_tables, migrate

    spark, t, _ = lake
    migrate(spark, t)

    def metadata_versions() -> dict[str, int]:
        return {name: count(spark, f"{name}.metadata_log_entries") for name in (t.bronze, t.silver, t.gold)}

    before = metadata_versions()
    ensure_tables(spark, t)
    migrate(spark, t)
    assert metadata_versions() == before


def test_incremental_reads_survive_expiry_of_the_snapshot_they_started_on(lake: Lake):
    """Regression: Iceberg's availableNow planned from the stream's first offset, so expiring that snapshot (as
    daily maintenance does after 3 days) broke every incremental job. See lakehouse/incremental.py."""
    spark, t, checkpoints = lake
    land(spark, t, [trade(1, "100")])
    silver.run(spark, t, checkpoints)
    land(spark, t, [trade(2, "101")], offset=10)
    silver.run(spark, t, checkpoints)  # caught up: the reader's position is the newest snapshot

    spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{t.short(t.bronze)}', older_than => now(), retain_last => 1)"
    )
    land(spark, t, [trade(3, "102")], offset=20)
    silver.run(spark, t, checkpoints)

    assert sorted(r["trade_id"] for r in spark.table(t.silver).collect()) == [1, 2, 3]
