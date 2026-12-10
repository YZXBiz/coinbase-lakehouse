"""End to end through real infrastructure: Postgres -> Debezium -> Kafka -> Spark stream -> bronze -> silver.

Starts compose.yaml (the same stack as `make cdc-up`), changes the trading database with SQL, and checks that
silver converges to exactly the database's state, including a delete, a multi-row transaction, the initial
snapshot, and a full replay of every event from Kafka offset zero. Then reconciles silver against the database
over JDBC as a read-only user, the way the pipeline audits it in production.
"""

import hashlib
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
import requests
from pyspark.sql import SparkSession

from lakehouse import cdc, trading_dq
from lakehouse.dq import Severity, Window
from lakehouse.stream_bronze import cdc_query, kafka_options
from lakehouse.tables import Tables
from trading import local_connector
from trading.simulator import apply_schema

pytestmark = [pytest.mark.e2e, pytest.mark.spark]
ROOT = Path(__file__).parent.parent
KEY = "e2e-key"
Lake = tuple[SparkSession, Tables, str]


@pytest.fixture(scope="module")
def stack() -> Iterator[None]:
    from testcontainers.compose import DockerCompose

    compose = DockerCompose(ROOT, compose_file_name="compose.yaml", wait=True)
    compose.start()
    try:
        yield
    finally:
        compose.stop()


def db() -> psycopg.Connection:
    return psycopg.connect(local_connector.LOCAL_DATABASE_URL, autocommit=True)


def wait_for_slot(timeout: float = 60) -> None:
    """Changes made before the connector's replication slot exists are never streamed: the initial snapshot shows
    only the state at snapshot time. Wait for the slot before changing anything that must arrive as an event."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with db() as conn:
            if (
                conn.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = 'dbz_trading' AND active").fetchone()
                is not None
            ):
                return
        time.sleep(1)
    pytest.fail("Debezium never activated its replication slot")


def drain(lake: Lake, checkpoint: str, silver_checkpoint: str) -> None:
    """Kafka -> bronze (everything available now), then bronze -> silver."""
    spark, t, _ = lake
    options = kafka_options("localhost:29092", "none")
    query = cdc_query(spark, t, checkpoint, options, pattern=r"trading\.public\..+", trigger_seconds=None)
    query.awaitTermination()
    cdc.run(spark, t, silver_checkpoint, KEY)


def source_state() -> dict[str, set[tuple[Any, ...]]]:
    with db() as conn:
        accounts = conn.execute("SELECT account_id, email, country, status FROM accounts").fetchall()
        orders = conn.execute("SELECT order_id, account_id, status, quantity::text FROM orders").fetchall()
        fills = conn.execute("SELECT fill_id, order_id, price::text FROM fills").fetchall()
    token = lambda email: hashlib.sha256((KEY + email.lower()).encode()).hexdigest()  # noqa: E731
    return {
        "accounts": {(a, token(e), c, s) for a, e, c, s in accounts},
        "orders": set(orders),
        "fills": set(fills),
    }


def silver_state(spark: SparkSession, t: Tables) -> dict[str, set[tuple[Any, ...]]]:
    def rows(spec: cdc.CdcTable, cols: str) -> set[tuple[Any, ...]]:
        table = cdc.target_name(t, spec)
        return {tuple(r) for r in spark.sql(f"SELECT {cols} FROM {table} WHERE NOT cdc_deleted").collect()}

    return {
        "accounts": rows(cdc.ACCOUNTS, "account_id, email_token, country, status"),
        "orders": rows(cdc.ORDERS, "order_id, account_id, status, CAST(quantity AS STRING)"),
        "fills": rows(cdc.FILLS, "fill_id, order_id, CAST(price AS STRING)"),
    }


def converge(lake: Lake, checkpoint: str, silver_checkpoint: str, timeout: float = 90) -> None:
    """Debezium publishes asynchronously: drain until silver matches the database, or fail with the difference."""
    spark, t, _ = lake
    deadline = time.monotonic() + timeout
    while True:
        drain(lake, checkpoint, silver_checkpoint)
        source, silver = source_state(), silver_state(spark, t)
        if source == silver:
            return
        if time.monotonic() > deadline:
            pytest.fail(f"silver did not converge:\nsource {source}\nsilver {silver}")
        time.sleep(3)


def test_silver_converges_to_the_database_through_real_cdc(stack: None, lake: Lake, tmp_path: Path):
    spark, t, _ = lake
    with db() as conn:
        apply_schema(conn)
        # Before the connector exists: these rows arrive through Debezium's initial snapshot (op "r").
        conn.execute(
            "INSERT INTO accounts (email, full_name, country, status) VALUES"
            " ('ada@example.com', 'Ada Lovelace', 'GB', 'active'),"
            " ('grace@example.com', 'Grace Hopper', 'US', 'active')"
        )
    requests.put(
        f"{local_connector.CONNECT_URL}/connectors/trading/config", json=local_connector.local_config(), timeout=30
    ).raise_for_status()
    wait_for_slot()

    with db() as conn:
        ada, grace = (r[0] for r in conn.execute("SELECT account_id FROM accounts ORDER BY account_id").fetchall())
        conn.execute(
            "INSERT INTO orders (account_id, product_id, side, quantity, limit_price, status) VALUES"
            " (%s, 'BTC-USD', 'buy', 0.01, 47000, 'open'), (%s, 'ETH-USD', 'sell', 0.5, 1500, 'open')",
            (ada, grace),
        )
        btc, eth = (r[0] for r in conn.execute("SELECT order_id FROM orders ORDER BY order_id").fetchall())
        with conn.transaction():  # a fill and its order's status change commit together
            conn.execute("INSERT INTO fills (order_id, price, quantity, fee) VALUES (%s, 46990, 0.01, 1.88)", (btc,))
            conn.execute("UPDATE orders SET status = 'filled' WHERE order_id = %s", (btc,))
        conn.execute("UPDATE orders SET status = 'cancelled' WHERE order_id = %s", (eth,))
        conn.execute("UPDATE accounts SET country = 'DE' WHERE account_id = %s", (grace,))
        conn.execute("DELETE FROM accounts WHERE account_id = %s", (ada,))  # account closure

    bronze, silver = str(tmp_path / "bronze"), str(tmp_path / "silver")
    converge(lake, bronze, silver)

    closed = spark.sql(f"SELECT * FROM {cdc.target_name(t, cdc.ACCOUNTS)} WHERE account_id = {ada}").first()
    assert closed is not None
    assert closed["cdc_deleted"]
    assert closed["email_token"] is None
    # Both seed rows arrived through the initial snapshot (op r) before streaming took over.
    snapshot_events = spark.sql(f'SELECT count(*) FROM {t.bronze_cdc} WHERE payload LIKE \'%"op":"r"%\'').first()
    assert snapshot_events is not None
    assert snapshot_events[0] == 2

    # Replay everything: re-read every topic from offset zero into bronze, then re-apply all of bronze to silver.
    before = silver_state(spark, t)
    drain(lake, str(tmp_path / "bronze-replay"), str(tmp_path / "silver-replay"))
    assert silver_state(spark, t) == before

    # Reconciliation over JDBC, with only the grants the simulator gives the reader (SELECT, nothing else).
    with db() as conn:
        conn.execute("DROP ROLE IF EXISTS lakehouse_reader")
        conn.execute("CREATE ROLE lakehouse_reader LOGIN PASSWORD 'local-dev-only'")
        apply_schema(conn, reader_user="lakehouse_reader")
    source = trading_dq.jdbc_source(
        spark, "jdbc:postgresql://localhost:15432/trading?user=lakehouse_reader&password=local-dev-only"
    )
    now = datetime.now(UTC).replace(tzinfo=None)
    everything = Window(start=now - timedelta(hours=1), settled=now + timedelta(hours=1), now=now)  # all settled
    results = [
        r for spec in cdc.TABLES for r in trading_dq.reconcile(spark, t, spec, source[spec.source_table], everything)
    ]
    assert [r.check_name for r in results if r.severity is Severity.ERROR and not r.passed] == []
