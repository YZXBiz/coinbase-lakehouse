"""The trading data product: fills joined to audited bars, audited (incl. source reconciliation), published."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pyspark.sql import DataFrame, SparkSession

from lakehouse import cdc, gold, silver, trading_dq, trading_gold
from lakehouse.dq import Window
from lakehouse.tables import Tables
from tests.test_cdc import KEY, event, land

pytestmark = pytest.mark.spark
Lake = tuple[SparkSession, Tables, str]
MINUTE = (datetime.now(UTC) - timedelta(minutes=30)).replace(tzinfo=None, second=0, microsecond=0)
ISO = MINUTE.isoformat() + ".000000Z"


def market(lake: Lake) -> None:
    """Two BTC trades in MINUTE: 100 x 1 and 110 x 3, so VWAP = 107.5."""
    spark, t, checkpoints = lake
    trades = [(1, "100", "1"), (2, "110", "3")]
    rows = [
        ("kafka", 0, i, MINUTE, "BTC-USD",
         json.dumps({"type": "match", "product_id": "BTC-USD", "trade_id": i, "side": "buy", "price": p,
                     "size": s, "time": (MINUTE + timedelta(seconds=i)).isoformat() + "Z"}), MINUTE)
        for i, p, s in trades
    ]  # fmt: skip
    spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    silver.run(spark, t, checkpoints)
    gold.run(spark, t, checkpoints)


def trading(lake: Lake, *, with_order: bool = True) -> None:
    spark, t, checkpoints = lake
    order = {"order_id": 7, "account_id": 1, "product_id": "BTC-USD", "side": "buy", "quantity": "2.0000000000",
             "limit_price": "110.0000000000", "status": "filled", "created_at": ISO, "updated_at": ISO}  # fmt: skip
    fill = {"fill_id": 70, "order_id": 7, "price": "108.5000000000", "quantity": "2.0000000000",
            "fee": "0.8680000000", "filled_at": ISO}  # fmt: skip
    if with_order:
        land(spark, t, [event("c", 100, order)], cdc.ORDERS.topic)
    land(spark, t, [event("c", 101, fill)], cdc.FILLS.topic)
    cdc.run(spark, t, checkpoints, KEY)
    trading_gold.run(spark, t)


def source_from_silver(spark: SparkSession, t: Tables) -> dict[str, DataFrame]:
    """A source that agrees with silver: what reconciliation sees when CDC delivered everything."""
    return {
        s.source_table: spark.table(cdc.target_name(t, s))
        .where("NOT cdc_deleted")
        .select(s.key[0].name, trading_dq.VERSION_COLUMN[s.source_table])
        for s in cdc.TABLES
    }


def published(spark: SparkSession, t: Tables) -> list[tuple[int, float]]:
    rows = spark.sql(f"SELECT fill_id, slippage_bps FROM {t.fills_execution} VERSION AS OF 'main'").collect()
    return [(r["fill_id"], r["slippage_bps"]) for r in rows]


def test_fills_join_audited_bars_and_publish_with_slippage(lake: Lake):
    spark, t, _ = lake
    market(lake)
    trading(lake)

    ok = trading_dq.audit_and_publish(spark, t, Window.ending_now(3), source_from_silver(spark, t), 60)

    assert ok
    [(fill_id, bps)] = published(spark, t)
    assert fill_id == 70
    # bought at 108.5 against a 107.5 VWAP: (108.5 - 107.5) / 107.5 * 10,000 bps worse for the trader
    assert bps == pytest.approx(float((Decimal("108.5") - Decimal("107.5")) / Decimal("107.5") * 10_000))


def test_a_source_row_missing_from_silver_blocks_publishing(lake: Lake):
    spark, t, _ = lake
    market(lake)
    trading(lake)
    source = source_from_silver(spark, t)
    lost = spark.sql(f"SELECT CAST(71 AS BIGINT) AS fill_id, TIMESTAMP '{MINUTE}' AS filled_at")
    source["fills"] = source["fills"].unionByName(lost)  # the database has a fill CDC never delivered

    assert not trading_dq.audit_and_publish(spark, t, Window.ending_now(3), source, 60)
    assert published(spark, t) == []
    failed = spark.sql(f"SELECT check_name FROM {t.dq_results} WHERE NOT passed AND severity = 'error'").collect()
    assert [r[0] for r in failed] == ["cdc_fills_missing_or_stale"]


def test_a_fill_without_its_order_blocks_publishing(lake: Lake):
    spark, t, _ = lake
    market(lake)
    trading(lake, with_order=False)

    assert not trading_dq.audit_and_publish(spark, t, Window.ending_now(3), None, 60)
    failed = {r[0] for r in spark.sql(f"SELECT check_name FROM {t.dq_results} WHERE NOT passed").collect()}
    assert "fills_have_orders" in failed


def test_an_email_escaping_into_a_published_table_blocks_publishing(lake: Lake):
    spark, t, checkpoints = lake
    market(lake)
    trading(lake)
    # A source bug writes an email into a free-text column: tokenization never sees it, the scan does.
    order = {"order_id": 7, "account_id": 1, "product_id": "BTC-USD", "side": "buy", "quantity": "2.0000000000",
             "limit_price": "110.0000000000", "status": "ada@example.com",
             "created_at": ISO, "updated_at": ISO}  # fmt: skip
    land(spark, t, [event("u", 102, order)], cdc.ORDERS.topic)
    cdc.run(spark, t, checkpoints, KEY)

    assert not trading_dq.audit_and_publish(spark, t, Window.ending_now(3), source_from_silver(spark, t), 60)
    failed = {r[0] for r in spark.sql(f"SELECT check_name FROM {t.dq_results} WHERE NOT passed").collect()}
    assert failed >= {"pii_leak"}
    assert published(spark, t) == []
