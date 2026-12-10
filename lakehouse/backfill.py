"""Repair trade_id gaps from Coinbase's REST API into bronze; silver and gold pick the rows up on their next run.

This is the recovery path for an outage longer than anything the stream can replay: the continuity
check finds the holes, this job fills them, and the idempotent silver merge makes rerunning it safe.
"""

import argparse
import json
import time
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from pyspark.sql import SparkSession

from lakehouse import cli
from lakehouse.log import log
from lakehouse.tables import Tables

REST_URL = "https://api.exchange.coinbase.com/products/{product}/trades?limit=1000"
PAGE_SIZE = 1000


@dataclass(frozen=True, slots=True)
class Gap:
    product_id: str
    after: int  # last trade_id we have before the hole
    before: int  # first trade_id we have after it

    @property
    def missing(self) -> int:
        return self.before - self.after - 1


def find_gaps(spark: SparkSession, t: Tables, since: datetime) -> list[Gap]:
    rows = spark.sql(f"""
        SELECT product_id, prev_id, trade_id FROM (
            SELECT product_id, trade_id, lag(trade_id) OVER (PARTITION BY product_id ORDER BY trade_id) AS prev_id
            FROM {t.silver} WHERE traded_at >= TIMESTAMP '{since}')
        WHERE trade_id - prev_id > 1
    """).collect()
    return [Gap(r["product_id"], r["prev_id"], r["trade_id"]) for r in rows]


def fetch_page(product: str, after: int | None = None) -> list[dict[str, Any]]:
    """Trades with trade_id < after (the latest ones when after is None), newest first.

    Coinbase paginates backwards from the cursor.
    """
    url = REST_URL.format(product=product) + ("" if after is None else f"&after={after}")
    request = urllib.request.Request(  # noqa: S310 (fixed https URL)
        url, headers={"User-Agent": "coinbase-lakehouse-backfill"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
        body: Any = json.load(response)
    if not isinstance(body, list):
        raise RuntimeError(f"unexpected response for {product}: {str(body)[:200]}")
    return body


def fill(gap: Gap, max_requests: int) -> Iterator[dict[str, Any]]:
    cursor, requests = gap.before, 0
    while cursor > gap.after + 1 and requests < max_requests:
        page = fetch_page(gap.product_id, cursor)
        requests += 1
        if not page:
            return
        for trade in page:
            if gap.after < int(trade["trade_id"]) < gap.before:
                yield trade
        cursor = min(int(trade["trade_id"]) for trade in page)
        if len(page) < PAGE_SIZE:
            return
        time.sleep(0.2)  # public endpoint allows ~10 req/s; stay well under it


def as_bronze_payload(product: str, trade: dict[str, Any]) -> str:
    """Reshape a REST trade into the websocket message shape so silver parses both the same way."""
    return json.dumps(
        {"type": "match", "product_id": product, "trade_id": trade["trade_id"], "side": trade["side"],
         "price": trade["price"], "size": trade["size"], "time": trade["time"]}
    )  # fmt: skip


def run(spark: SparkSession, t: Tables, hours: int, max_requests_per_gap: int) -> int:
    since = datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=hours)
    gaps = find_gaps(spark, t, since)
    log("backfill_gaps", {"gaps": len(gaps), "missing": sum(g.missing for g in gaps)})
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = [
        ("rest_backfill", None, None, None, gap.product_id, as_bronze_payload(gap.product_id, trade), now)
        for gap in gaps
        for trade in fill(gap, max_requests_per_gap)
    ]
    if rows:
        spark.createDataFrame(rows, spark.table(t.bronze).schema).writeTo(t.bronze).append()
    log("backfill_done", {"rows_written": len(rows)})
    return len(rows)


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--hours", type=int, default=24)
        p.add_argument("--max-requests-per-gap", type=int, default=200)

    args = cli.parse(configure=configure)
    spark, tables = cli.session("backfill", args.catalog)
    run(spark, tables, args.extra.hours, args.extra.max_requests_per_gap)


if __name__ == "__main__":
    main()
