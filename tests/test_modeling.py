"""SCD2 dimension and historical reprocessing, against a local Iceberg catalog."""

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession

from lakehouse import dim_products, dq, gold, reprocess, silver
from lakehouse.tables import AUDIT_BRANCH, Tables

pytestmark = pytest.mark.spark
Lake = tuple[SparkSession, Tables, str]

BTC = {
    "id": "BTC-USD", "base_currency": "BTC", "quote_currency": "USD", "status": "online", "trading_disabled": False,
    "cancel_only": False, "post_only": False, "limit_only": False, "min_market_funds": "1", "display_name": "BTC-USD",
}  # fmt: skip
ETH = {**BTC, "id": "ETH-USD", "base_currency": "ETH", "display_name": "ETH-USD"}
# The lake stores naive UTC timestamps (session time zone is UTC).
T1, T2, T3 = (datetime(2026, 12, d, tzinfo=UTC).replace(tzinfo=None) for d in (1, 2, 3))


def versions(spark: SparkSession, t: Tables, product: str) -> list[tuple[Any, ...]]:
    rows = spark.sql(
        f"SELECT status, valid_from, valid_to, is_current FROM {t.dim_products} "
        f"WHERE product_id = '{product}' ORDER BY valid_from"
    ).collect()
    return [tuple(r) for r in rows]


def apply(spark: SparkSession, t: Tables, products: list[dict[str, Any]], at: datetime) -> dict[str, int]:
    return dim_products.apply_snapshot(spark, t, dim_products.snapshot_frame(spark, products), at)


def test_scd2_opens_closes_and_ignores_untracked_changes(lake: Lake):
    spark, t, _ = lake
    apply(spark, t, [BTC, ETH], T1)
    assert versions(spark, t, "BTC-USD") == [("online", T1, None, True)]

    # BTC goes cancel-only; ETH only changes its display name, which is not a tracked attribute.
    stats = apply(
        spark, t, [{**BTC, "status": "cancel_only", "cancel_only": True}, {**ETH, "display_name": "Ether"}], T2
    )
    assert stats["changed"] == 1
    assert versions(spark, t, "BTC-USD") == [("online", T1, T2, False), ("cancel_only", T2, None, True)]
    assert versions(spark, t, "ETH-USD") == [("online", T1, None, True)]


def test_scd2_is_idempotent(lake: Lake):
    spark, t, _ = lake
    apply(spark, t, [BTC], T1)
    apply(spark, t, [BTC], T2)  # same attributes, later snapshot
    assert versions(spark, t, "BTC-USD") == [("online", T1, None, True)]


def test_scd2_closes_products_that_disappear(lake: Lake):
    spark, t, _ = lake
    apply(spark, t, [BTC, ETH], T1)
    apply(spark, t, [BTC], T3)  # ETH delisted from the catalogue
    assert versions(spark, t, "ETH-USD") == [("online", T1, T3, False)]
    current = spark.sql(f"SELECT count(*) AS n FROM {t.dim_products} WHERE is_current").first()
    assert current is not None
    assert current["n"] == 1


def test_as_of_join_picks_the_version_valid_at_trade_time(lake: Lake):
    spark, t, _ = lake
    apply(spark, t, [BTC], T1)
    apply(spark, t, [{**BTC, "status": "cancel_only", "cancel_only": True}], T2)
    trades = spark.createDataFrame(
        [("BTC-USD", T1 + timedelta(hours=12)), ("BTC-USD", T2 + timedelta(hours=1))],
        "product_id string, traded_at timestamp",
    )
    trades.createOrReplaceTempView("trades")
    query = f"""
        SELECT d.status FROM trades x
        LEFT JOIN {t.dim_products} d
          ON d.product_id = x.product_id AND x.traded_at >= d.valid_from
         AND (d.valid_to IS NULL OR x.traded_at < d.valid_to)
        ORDER BY x.traded_at"""
    statuses = [r["status"] for r in spark.sql(query).collect()]
    assert statuses == ["online", "cancel_only"]


NOW = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
# Two days back, so the "recent" trades below (NOW - 30 min) can never fall inside it, even just after midnight.
DAY = (NOW - timedelta(days=2)).date()
NEXT = DAY + timedelta(days=1)


def trade(trade_id: int, price: str, at: datetime) -> str:
    return json.dumps({"type": "match", "product_id": "BTC-USD", "trade_id": trade_id, "side": "buy",
                       "price": price, "size": "1", "time": at.isoformat() + "Z"})  # fmt: skip


def load_day_and_recent(lake: Lake) -> None:
    """Three trades on DAY, one recent trade that keeps the data fresh; processed and published."""
    spark, t, checkpoints = lake
    at = datetime.combine(DAY, datetime.min.time()) + timedelta(hours=10)
    rows = [("kafka", 0, i, at, "BTC-USD", trade(i + 1, str(100 + i), at), at) for i in range(3)]
    rows.append(("kafka", 0, 9, NOW, "BTC-USD", trade(50, "200", NOW - timedelta(minutes=30)), NOW))
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)
    dq.publish(spark, t)


def gold_refs(spark: SparkSession, t: Tables) -> dict[str, int]:
    return {r["name"]: r["snapshot_id"] for r in spark.sql(f"SELECT name, snapshot_id FROM {t.gold}.refs").collect()}


def test_reprocess_rebuilds_a_day_from_bronze_and_republishes(lake: Lake):
    spark, t, _ = lake
    load_day_and_recent(lake)
    # A "bug" corrupted the day in silver: one trade lost, one price wrong.
    spark.sql(f"DELETE FROM {t.silver} WHERE trade_id = 1")
    spark.sql(f"UPDATE {t.silver} SET price = 999 WHERE trade_id = 2")

    assert reprocess.run(spark, t, DAY, NEXT, max_lag_minutes=60)

    day_trades = spark.sql(
        f"SELECT trade_id, price FROM {t.silver} WHERE traded_at < TIMESTAMP '{NEXT}' ORDER BY trade_id"
    ).collect()
    assert [(r["trade_id"], r["price"]) for r in day_trades] == [
        (1, Decimal(100)),
        (2, Decimal(101)),
        (3, Decimal(102)),
    ]
    bar = spark.sql(f"SELECT high, trade_count FROM {t.gold} WHERE minute < TIMESTAMP '{NEXT}'").first()  # main
    assert bar is not None
    assert (bar["high"], bar["trade_count"]) == (Decimal(102), 3)
    refs = gold_refs(spark, t)
    assert refs["main"] == refs[AUDIT_BRANCH]


def test_reprocess_refuses_to_delete_trades_bronze_cannot_rebuild(lake: Lake):
    spark, t, _ = lake
    load_day_and_recent(lake)
    # A trade only silver knows about, e.g. its bronze row is past retention.
    spark.sql(f"""INSERT INTO {t.silver} SELECT product_id, 99, side, price, size, traded_at, source, ingested_at,
                  kafka_partition, kafka_offset FROM {t.silver} WHERE trade_id = 1""")
    before = sorted(r["trade_id"] for r in spark.table(t.silver).collect())

    with pytest.raises(reprocess.UnrebuildableRange, match="1 silver trades"):
        reprocess.run(spark, t, DAY, NEXT, max_lag_minutes=60)

    assert sorted(r["trade_id"] for r in spark.table(t.silver).collect()) == before


def test_reprocess_does_not_publish_unchecked_recent_data(lake: Lake):
    spark, t, _ = lake
    load_day_and_recent(lake)
    main_before = gold_refs(spark, t)["main"]
    # The regular pipeline is blocked by a duplicate in recent data; reprocessing an old day must not release it.
    spark.sql(f"INSERT INTO {t.silver} SELECT * FROM {t.silver} WHERE trade_id = 50")

    assert not reprocess.run(spark, t, DAY, NEXT, max_lag_minutes=60)
    assert gold_refs(spark, t)["main"] == main_before


def test_reprocess_leaves_other_days_alone(lake: Lake):
    spark, t, checkpoints = lake
    rows = [("kafka", 0, 0, NOW, "BTC-USD", trade(7, "300", NOW), NOW)]
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    silver.run(spark, t, checkpoints)

    reprocess.run(spark, t, date(2020, 1, 1), date(2020, 1, 2), max_lag_minutes=60)

    assert [r["trade_id"] for r in spark.table(t.silver).collect()] == [7]
