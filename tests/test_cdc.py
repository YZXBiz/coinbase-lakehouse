"""CDC apply: Debezium change events in bronze -> current-state silver, under every ordering hazard."""

import hashlib
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from itertools import count
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from lakehouse import cdc
from lakehouse.tables import Tables

pytestmark = pytest.mark.spark
KEY = "test-key"
NOW = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
Lake = tuple[SparkSession, Tables, str]
_offsets = count()


def account(account_id: int, email: str = "ada@example.com", country: str = "US", **extra: str) -> dict[str, Any]:
    return {
        "account_id": account_id,
        "email": email,
        "full_name": "Ada Lovelace",
        "country": country,
        "status": "active",
        "created_at": "2026-12-10T10:00:00.000000Z",
        "updated_at": "2026-12-10T10:00:00.000000Z",
    } | extra


def event(op: str, lsn: int, after: dict[str, Any] | None, before: dict[str, Any] | None = None) -> str:
    return json.dumps(
        {
            "before": before,
            "after": after,
            "op": op,
            "source": {"lsn": lsn, "txId": lsn // 10, "ts_ms": 1_796_900_000_000 + lsn, "snapshot": "false"},
            "ts_ms": 1_796_900_000_000 + lsn,
        }
    )


def land(spark: SparkSession, t: Tables, payloads: Sequence[str | None], topic: str = cdc.ACCOUNTS.topic) -> None:
    rows = [(topic, 0, next(_offsets), NOW, '{"account_id": 1}', p, NOW) for p in payloads]
    spark.createDataFrame(rows, spark.table(t.bronze_cdc).schema).writeTo(t.bronze_cdc).append()


def apply(lake: Lake) -> None:
    spark, t, checkpoints = lake
    cdc.run(spark, t, checkpoints, KEY)


def accounts(spark: SparkSession, t: Tables) -> dict[int, Row]:
    return {r["account_id"]: r for r in spark.table(cdc.target_name(t, cdc.ACCOUNTS)).collect()}


def token(email: str) -> str:
    return hashlib.sha256((KEY + email.lower()).encode()).hexdigest()


def test_snapshot_then_changes_land_as_current_state_with_pii_tokenized(lake: Lake):
    spark, t, _ = lake
    land(spark, t, [event("r", 100, account(1)), event("c", 110, account(2, "Grace@Example.com"))])
    land(spark, t, [event("u", 120, account(1, country="DE"))])
    apply(lake)

    rows = accounts(spark, t)
    assert rows[1]["country"] == "DE"
    assert rows[1]["cdc_op"] == "u"
    assert rows[1]["cdc_lsn"] == 120
    assert rows[2]["email_token"] == token("grace@example.com")
    assert "email" not in rows[1]
    assert "full_name" not in rows[1]


def test_insert_update_delete_in_one_batch_leaves_a_tombstone(lake: Lake):
    spark, t, _ = lake
    land(
        spark,
        t,
        [
            event("c", 100, account(1)),
            event("u", 101, account(1, country="FR")),
            event("d", 102, None, before={"account_id": 1}),
            None,  # the Kafka tombstone Debezium sends after a delete
        ],
    )
    apply(lake)

    row = accounts(spark, t)[1]
    assert row["cdc_deleted"]
    assert row["cdc_lsn"] == 102
    assert row["email_token"] is None
    assert row["country"] is None
    assert row["status"] is None


def test_replayed_batch_changes_nothing(lake: Lake):
    spark, t, _ = lake
    batch = [event("c", 100, account(1)), event("u", 110, account(1, country="JP"))]
    land(spark, t, batch)
    apply(lake)
    before = accounts(spark, t)[1].asDict()
    land(spark, t, batch)  # at-least-once delivery: the same events again
    apply(lake)

    after = accounts(spark, t)[1].asDict()
    assert {k: v for k, v in after.items() if k != "cdc_applied_at"} == {
        k: v for k, v in before.items() if k != "cdc_applied_at"
    }


def test_an_old_update_arriving_after_the_delete_cannot_resurrect_the_row(lake: Lake):
    spark, t, _ = lake
    land(spark, t, [event("c", 100, account(1)), event("d", 130, None, before={"account_id": 1})])
    apply(lake)
    land(spark, t, [event("u", 120, account(1, country="GB"))])  # older LSN, delivered late
    apply(lake)

    row = accounts(spark, t)[1]
    assert row["cdc_deleted"]
    assert row["cdc_lsn"] == 130
    assert row["country"] is None


def test_toasted_unchanged_values_keep_their_current_value(lake: Lake):
    spark, t, _ = lake
    land(spark, t, [event("c", 100, account(1))])
    apply(lake)
    land(spark, t, [event("u", 110, account(1, country="SG", email=cdc.UNAVAILABLE))])
    apply(lake)

    row = accounts(spark, t)[1]
    assert row["country"] == "SG"
    assert row["email_token"] == token("ada@example.com")


def test_orders_and_fills_types_and_unrelated_topics(lake: Lake):
    spark, t, _ = lake
    order = {
        "order_id": 7,
        "account_id": 1,
        "product_id": "BTC-USD",
        "side": "buy",
        "quantity": "0.0100000000",
        "limit_price": "47000.0000000000",
        "status": "open",
        "created_at": "2026-12-10T10:00:00.000000Z",
        "updated_at": "2026-12-10T10:00:00.000000Z",
    }
    land(spark, t, [event("c", 100, order), event("u", 101, order | {"status": "filled"})], "trading.public.orders")
    land(spark, t, ['{"ts_ms": 1}'], "__debezium-heartbeat.trading")
    apply(lake)

    rows = spark.table(cdc.target_name(t, cdc.ORDERS)).collect()
    assert len(rows) == 1
    assert rows[0]["status"] == "filled"
    assert str(rows[0]["limit_price"]) == "47000.0000000000"
    # Compared in SQL (session time zone UTC): collect() would shift it to the machine's local time.
    created = spark.sql(f"SELECT CAST(created_at AS STRING) FROM {cdc.target_name(t, cdc.ORDERS)}").first()
    assert created is not None
    assert created[0] == "2026-12-10 10:00:00"


def test_cold_start_with_no_change_events_does_nothing(lake: Lake):
    spark, t, _ = lake
    apply(lake)
    assert spark.table(cdc.target_name(t, cdc.ACCOUNTS)).count() == 0
