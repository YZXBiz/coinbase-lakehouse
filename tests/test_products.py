"""The self-service control plane: a data product is one contract file, and the platform builds the rest."""

import copy
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession

from governance import contracts
from governance.contracts import Operator
from lakehouse import products
from lakehouse.tables import Tables

pytestmark = pytest.mark.spark
Lake = tuple[SparkSession, Tables, str]
NOW = datetime.now(UTC).replace(tzinfo=None, minute=0, second=0, microsecond=0)
VOLATILITY = "gold.volatility_1h"


def bar(spark: SparkSession, t: Tables, at: datetime, o: float, h: float, low: float, c: float) -> None:
    spark.sql(f"""
        INSERT INTO {t.gold} (product_id, minute, open, high, low, close, volume, vwap, trade_count, updated_at)
        VALUES ('BTC-USD', TIMESTAMP '{at}', {o}, {h}, {low}, {c}, 1, {c}, 1, current_timestamp())
    """)


def new_product(tmp_path: Path, **changes: Any) -> dict[str, contracts.Contract]:
    """A brand-new product written as a file, next to the real contracts: no code involved."""
    doc = copy.deepcopy(contracts.read(contracts.CONTRACTS / "market-volatility.odcs.yaml"))
    doc |= {"id": "test-product", "dataProduct": "test-product"}
    doc["schema"][0] |= {"name": "test_product", "physicalName": "gold.test_product"} | changes
    (tmp_path / "test-product.odcs.yaml").write_text(yaml.safe_dump(doc, sort_keys=False))
    return contracts.load() | contracts.load(tmp_path)


def test_the_example_product_is_built_audited_and_published_from_its_contract(lake: Lake):
    spark, t, _ = lake
    hour = NOW - timedelta(hours=2)
    bar(spark, t, hour, 100, 112, 98, 100)
    bar(spark, t, hour + timedelta(minutes=1), 100, 111, 99, 110)
    bar(spark, t, hour + timedelta(minutes=2), 110, 110, 97, 99)
    bar(spark, t, hour + timedelta(hours=1), 99, 106, 99, 105)  # a single bar: one return, no deviation

    d = products.find(contracts.load(), VOLATILITY)
    assert d.inputs == ("gold.ohlcv_1m",)  # lineage, read from the SQL
    assert products.run(spark, t, d)

    first, second = (r.asDict() for r in spark.table(f"lake.{VOLATILITY}").orderBy("hour").collect())  # main
    returns = [math.log(110 / 100), math.log(99 / 110)]
    assert first["bars"] == 3
    assert first["realized_vol"] == pytest.approx(abs(returns[0] - returns[1]) / math.sqrt(2) * math.sqrt(60))
    assert first["range_pct"] == pytest.approx((112 - 97) / 100)
    assert (second["bars"], second["realized_vol"]) == (1, None)

    checks = {r["check_name"]: r["passed"] for r in spark.table(t.dq_results).collect()}
    assert d.table.pipeline is not None
    assert checks == {r.name: True for r in d.table.pipeline.rules}
    (status,) = spark.table(t.slo_status).where("slo = 'market_volatility_quality'").collect()
    assert (status["target"], status["window_runs"], status["bad_runs"]) == (0.98, 1, 0)
    (event,) = (
        spark.table(t.lineage_events).where(f"job = 'product:{VOLATILITY}' AND event_type = 'COMPLETE'").collect()
    )
    assert list(event["inputs"]) == ["gold.ohlcv_1m"]


def test_a_new_product_is_one_file_and_a_failing_blocking_rule_keeps_main(lake: Lake, tmp_path: Path):
    spark, t, _ = lake
    bar(spark, t, NOW - timedelta(hours=1), 100, 101, 99, 100)
    failing = {"name": "never_published", "type": "library", "metric": "rowCount", "mustBe": 0, "severity": "error"}
    known = new_product(tmp_path, quality=[failing])

    d = products.find(known, "gold.test_product")
    assert not products.run(spark, t, d)
    assert spark.table("lake.gold.test_product").count() == 0  # main never moved
    assert spark.sql("SELECT count(*) FROM lake.gold.test_product VERSION AS OF 'audit'").first()[0] == 1  # ty: ignore[not-subscriptable]

    # A copied contract shares rule names; each product's SLO still counts only its own runs.
    products.run(spark, t, products.find(known, VOLATILITY))
    (status,) = spark.table(t.slo_status).where("slo = 'market_volatility_quality'").collect()
    assert status["window_runs"] == 1


def test_a_product_may_read_only_contracted_tables(tmp_path: Path):
    leaky = "SELECT product_id, minute AS hour FROM silver.private_notes"
    with pytest.raises(products.ProductError, match=r"silver\.private_notes"):
        products.declared(new_product(tmp_path, customProperties=[{"property": "transform", "value": leaky}]))


def test_retention_keeps_only_the_contracts_window(lake: Lake):
    spark, t, _ = lake
    bar(spark, t, NOW - timedelta(days=100), 100, 101, 99, 100)  # older than the 90-day retention
    bar(spark, t, NOW - timedelta(hours=1), 100, 101, 99, 100)
    products.run(spark, t, products.find(contracts.load(), VOLATILITY))
    assert spark.table(f"lake.{VOLATILITY}").count() == 1


@pytest.mark.parametrize("d", products.declared(contracts.load()), ids=lambda d: d.table.physical_name)
def test_every_declared_product_runs(lake: Lake, d: products.Declared):
    """A new contract's SQL is executed in CI, not only its table created: a typo or a missing column fails here."""
    spark, t, _ = lake
    products.run(spark, t, d)
    assert spark.table(f"lake.{d.table.physical_name}").columns == [c.name for c in d.table.columns]


def test_operators_follow_odcs():
    assert Operator.MUST_BE.holds(0, 0.0)
    assert not Operator.MUST_BE_GREATER_THAN.holds(0, 0.0)
    assert Operator.MUST_BE_BETWEEN.holds(5, (1.0, 60.0))
    assert Operator.MUST_NOT_BE_BETWEEN.holds(61, (1.0, 60.0))
