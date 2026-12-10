"""End to end for the real-time path: Postgres -> Debezium -> Kafka -> Flink SQL -> trading.fills.slippage.

Starts compose.yaml with the `flink` profile, publishes market trades the way the ingester does (keyed by
product, Coinbase's JSON), changes the trading database, and checks the job's upserted output against hand-worked
numbers: VWAP with a replayed trade counted once, side-adjusted slippage, a fill in a minute with no trades kept
with nulls, a deleted fill removed. Then stops the job with a savepoint, writes a fill while it is down, and
resumes: the new fill joins the bar held in restored state, and nothing that was already emitted is emitted again.
"""

import json
import re
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from testcontainers.compose import DockerCompose

from trading import local_connector
from trading.simulator import apply_schema

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).parent.parent
BOOTSTRAP = "localhost:29092"
SINK = "trading.fills.slippage"
CDC_TOPICS = ("trading.public.orders", "trading.public.fills")


@pytest.fixture(scope="module")
def stack() -> Iterator[DockerCompose]:
    compose = DockerCompose(ROOT, compose_file_name="compose.yaml", profiles=["flink"], build=True, wait=True)
    compose.start()
    try:
        yield compose
    finally:
        compose.stop()


def job(compose: DockerCompose, *args: str) -> str:
    out, err, code = compose.exec_in_container(["/opt/flink/jobs/job.sh", *args], service_name="jobmanager")
    assert code == 0, f"job.sh {args} failed:\n{out}\n{err}"
    assert "[ERROR]" not in out, out  # the SQL client reports a failed statement but still exits 0
    return out


def trade(trade_id: int, product: str, price: str, size: str, at: str, kind: str = "match") -> tuple[str, str]:
    """A message as the ingester publishes it: Coinbase's raw JSON (numbers as strings), keyed by product."""
    body = {"type": kind, "trade_id": trade_id, "product_id": product, "side": "buy", "price": price, "size": size}
    return product, json.dumps(body | {"time": at})


def publish(messages: list[tuple[str, str]]) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    for key, value in messages:
        producer.produce("coinbase.trades.raw", key=key, value=value)
    assert producer.flush(30) == 0


def wait_for_topics(admin: AdminClient, topics: tuple[str, ...], timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    while not set(topics) <= set(admin.list_topics(timeout=10).topics):
        if time.monotonic() > deadline:
            pytest.fail(f"Debezium never created {topics}")
        time.sleep(1)


def read_sink() -> list[tuple[int, dict[str, Any] | None]]:
    """Every message on the output topic, oldest first: (fill_id, row), row None for a tombstone (a delete)."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"e2e-{time.monotonic_ns()}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})  # fmt: skip
    consumer.subscribe([SINK])
    messages, idle_polls = [], 0
    while idle_polls < 3:  # three empty polls in a row: caught up
        msg = consumer.poll(2)
        if msg is None:
            idle_polls += 1
            continue
        idle_polls = 0
        if msg.error() is None:
            key, value = msg.key(), msg.value()
            assert key is not None, "the sink always writes a key"
            messages.append((json.loads(key)["fill_id"], json.loads(value) if value is not None else None))
    consumer.close()
    return messages


def latest(messages: list[tuple[int, dict[str, Any] | None]]) -> dict[int, dict[str, Any]]:
    """The table the topic encodes: last value per key, tombstones removing it (what compaction converges to)."""
    table: dict[int, dict[str, Any]] = {}
    for fill_id, row in messages:
        if row is None:
            table.pop(fill_id, None)
        else:
            table[fill_id] = row
    return table


def converge(expected: dict[int, float | None], timeout: float = 120) -> list[tuple[int, dict[str, Any] | None]]:
    """Poll the output until every fill has the expected slippage (None = no bar), or fail with what is there."""
    deadline = time.monotonic() + timeout
    while True:
        messages = read_sink()
        table = latest(messages)
        got = {k: v["slippage_bps"] for k, v in table.items()}
        if got.keys() == expected.keys() and all(
            (got[k] is None) if e is None else (got[k] == pytest.approx(e, rel=1e-12)) for k, e in expected.items()
        ):
            return messages
        if time.monotonic() > deadline:
            pytest.fail(f"output did not converge:\nexpected {expected}\ngot      {got}")
        time.sleep(3)


def fill(conn: Any, order: int, price: str, at: str) -> int:
    row = conn.execute(
        "INSERT INTO fills (order_id, price, quantity, fee, filled_at) VALUES (%s, %s, 1, 0.1, %s) RETURNING fill_id",
        (order, price, at),
    ).fetchone()
    assert row is not None
    return int(row[0])


def bps(price: float, vwap: float, side: str) -> float:
    vs = (price - vwap) / vwap * 10_000
    return vs if side == "buy" else -vs


def test_slippage_in_real_time_and_across_a_savepoint_restart(stack: DockerCompose):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    # Three partitions and two products, as in the cloud: one partition stays empty, and without the source's
    # idle timeout it would hold the watermark (and every window) back forever.
    admin.create_topics([NewTopic("coinbase.trades.raw", num_partitions=3, replication_factor=1)])[
        "coinbase.trades.raw"
    ].result()

    with local_connector.connect() as conn:
        apply_schema(conn)
    local_connector.register()
    local_connector.wait_for_slot()

    with local_connector.connect() as conn:
        created = conn.execute(
            "INSERT INTO accounts (email, full_name, country, status)"
            " VALUES ('ada@example.com', 'Ada Lovelace', 'GB', 'active') RETURNING account_id"
        ).fetchone()
        assert created is not None
        account = created[0]
        orders = conn.execute(
            "INSERT INTO orders (account_id, product_id, side, quantity, limit_price, status) VALUES"
            " (%(a)s, 'BTC-USD', 'buy', 1, 120, 'open'), (%(a)s, 'ETH-USD', 'sell', 1, 1900, 'open'),"
            " (%(a)s, 'BTC-USD', 'buy', 1, 120, 'open') RETURNING order_id",
            {"a": account},
        ).fetchall()
        btc, eth, btc_quiet = (r[0] for r in orders)

        a = fill(conn, btc, "108", "2026-12-10 10:00:30+00")  # whole second: Debezium sends no fraction
        b = fill(conn, eth, "1990", "2026-12-10 10:00:59.5+00")
        c = fill(conn, btc_quiet, "111", "2026-12-10 10:05:00+00")  # no trades in that minute: no bar
        d = fill(conn, btc, "100", "2026-12-10 10:00:31+00")
        conn.execute("UPDATE orders SET status = 'filled' WHERE order_id IN (%s, %s)", (btc, eth))
        conn.execute("DELETE FROM fills WHERE fill_id = %s", (d,))

    wait_for_topics(admin, CDC_TOPICS)
    job(stack, "start")
    publish([
        trade(1, "BTC-USD", "100", "1", "2026-12-10T10:00:10Z"),
        trade(2, "BTC-USD", "110", "3", "2026-12-10T10:00:40.123456Z"),
        trade(2, "BTC-USD", "110", "3", "2026-12-10T10:00:40.123456Z", kind="last_match"),  # replay after reconnect
        trade(3, "ETH-USD", "2000", "1", "2026-12-10T10:00:20.5Z"),
        trade(4, "BTC-USD", "120", "1", "2026-12-10T10:02:00Z"),  # later trades move the watermark past 10:01
        trade(5, "ETH-USD", "2100", "1", "2026-12-10T10:02:00Z"),
    ])  # fmt: skip

    btc_vwap = (100 * 1 + 110 * 3) / 4  # 107.5: the replayed trade counts once
    expected: dict[int, float | None] = {a: bps(108, btc_vwap, "buy"), b: bps(1990, 2000, "sell"), c: None}
    table = latest(converge(expected))
    assert table[a]["bar_vwap"] == pytest.approx(btc_vwap)
    assert (table[a]["product_id"], table[a]["side"]) == ("BTC-USD", "buy")
    assert (table[c]["product_id"], table[c]["bar_vwap"]) == ("BTC-USD", None)

    stopped = job(stack, "stop")
    savepoint = re.search(r"Savepoint completed\. Path: (\S+)", stopped)
    assert savepoint, stopped
    before = read_sink()  # final: the job is stopped
    with local_connector.connect() as conn:  # written while the job is down
        e = fill(conn, btc, "109", "2026-12-10 10:00:45+00")
    job(stack, "start", savepoint.group(1))

    # The 10:00 bar closed before the stop and is not recomputed: e can only join it from restored state.
    after = converge(expected | {e: bps(109, btc_vwap, "buy")})
    emitted_before, emitted_after = Counter(k for k, _ in before), Counter(k for k, _ in after)
    assert {k: emitted_after[k] for k in (a, b, c)} == {k: emitted_before[k] for k in (a, b, c)}  # no replay
