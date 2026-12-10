"""Analyst marts: dbt builds them from published gold only, with the right numbers, and publishes all or none."""

from typing import Any

import pytest
from pyspark.sql import SparkSession

from lakehouse import marts
from lakehouse.tables import Tables

pytestmark = pytest.mark.spark
Lake = tuple[SparkSession, Tables, str]
DAY = "2026-12-10"


def bar(spark: SparkSession, table: str, product: str, minute: str, ohlc: tuple[int, int, int, int],
        volume: float, vwap: float, trades: int) -> None:  # fmt: skip
    o, h, low, c = ohlc
    spark.sql(f"""
        INSERT INTO {table} (product_id, minute, open, high, low, close, volume, vwap, trade_count, updated_at)
        VALUES ('{product}', TIMESTAMP '{DAY} {minute}:00', {o}, {h}, {low}, {c}, {volume}, {vwap}, {trades},
                current_timestamp())
    """)


def fill(spark: SparkSession, t: Tables, fill_id: int, side: str, notional: int, slippage: float | None) -> None:
    bar_vwap, slippage_bps = ("NULL", "NULL") if slippage is None else (100, slippage)
    spark.sql(f"""
        INSERT INTO {t.fills_execution} (fill_id, order_id, account_id, product_id, side, quantity, price, fee,
            notional, limit_price, filled_at, bar_vwap, slippage_bps, updated_at)
        VALUES ({fill_id}, {fill_id}, 1, 'BTC-USD', '{side}', 1, {notional}, 0.5, {notional}, {notional},
                TIMESTAMP '{DAY} 10:00:30', {bar_vwap}, {slippage_bps}, current_timestamp())
    """)


def rows(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    return [r.asDict() for r in spark.table(table).orderBy(*spark.table(table).columns[:3]).collect()]


def test_marts_roll_up_published_data_with_hand_worked_numbers(lake: Lake):
    spark, t, _ = lake
    bar(spark, t.gold, "BTC-USD", "10:00", (100, 105, 99, 101), volume=2, vwap=102, trades=3)
    bar(spark, t.gold, "BTC-USD", "10:01", (101, 110, 100, 108), volume=3, vwap=107, trades=4)
    bar(spark, f"{t.gold}.branch_audit", "ETH-USD", "10:00", (1, 1, 1, 1), volume=1, vwap=1, trades=1)  # unpublished
    fill(spark, t, 1, "buy", 100, 10.0)
    fill(spark, t, 2, "buy", 300, -2.0)
    fill(spark, t, 3, "buy", 50, None)  # no trades in its minute: counted, but not in slippage statistics
    fill(spark, t, 4, "sell", 200, 4.0)

    marts.build(spark, t)

    (day,) = rows(spark, t.marts[0])  # ETH lives only on the audit branch: not in the mart
    assert (day["product_id"], str(day["day"])) == ("BTC-USD", DAY)
    assert (day["open"], day["high"], day["low"], day["close"]) == (100, 110, 99, 108)
    assert (day["volume"], day["trade_count"], day["active_minutes"]) == (5, 7, 2)
    assert day["vwap"] == pytest.approx((102 * 2 + 107 * 3) / 5)  # 105, weighted by volume

    buy, sell = rows(spark, t.marts[1])
    assert (buy["side"], buy["fills"], buy["fills_with_bar"], buy["notional"]) == ("buy", 3, 2, 450)
    assert buy["slippage_bps_weighted"] == pytest.approx((10 * 100 - 2 * 300) / 400)  # 1.0, by notional
    assert (buy["slippage_bps_p50"], buy["slippage_bps_p95"], buy["worse_than_vwap_share"]) == (-2.0, 10.0, 0.5)
    assert (sell["side"], sell["fills"], sell["slippage_bps_weighted"]) == ("sell", 1, 4.0)


def test_a_failing_dbt_test_restores_every_mart_to_the_previous_set(lake: Lake):
    spark, t, _ = lake
    bar(spark, t.gold, "BTC-USD", "10:00", (100, 105, 99, 101), volume=2, vwap=102, trades=3)
    fill(spark, t, 1, "buy", 100, 10.0)
    marts.build(spark, t)
    good = {table: (marts.current_snapshot(spark, table), rows(spark, table)) for table in t.marts}

    bar(spark, t.gold, "SOL-USD", "10:00", (1, 1, 1, 1), volume=-1, vwap=1, trades=1)  # breaks volume >= 0
    fill(spark, t, 2, "sell", 100, 1.0)  # a valid change to the other mart, which must not publish either
    with pytest.raises(marts.MartsFailed, match="market_daily_volume_positive"):
        marts.build(spark, t)

    assert {table: (marts.current_snapshot(spark, table), rows(spark, table)) for table in t.marts} == good


def test_a_failing_first_build_leaves_no_marts(lake: Lake):
    spark, t, _ = lake
    bar(spark, t.gold, "SOL-USD", "10:00", (1, 1, 1, 1), volume=-1, vwap=1, trades=1)
    with pytest.raises(marts.MartsFailed):
        marts.build(spark, t)
    assert not any(spark.catalog.tableExists(table) for table in t.marts)
