"""Paper-trading service: the operational system whose database CDC replicates into the lakehouse.

Traders sign up, place limit orders against live Coinbase prices, get filled when the market crosses their
limit, cancel stale orders, change their details and sometimes close their account. Every kind of change a
CDC pipeline has to handle happens here: inserts, updates, deletes, and multi-row transactions (a fill and its
order's status change commit together).

All personal data is fake (`example.com` addresses, invented names).
"""

import json
import os
import random
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import LiteralString, cast

import psycopg
import requests
from psycopg import sql

SCHEMA = Path(__file__).with_name("schema.sql")
TICKER_URL = "https://api.exchange.coinbase.com/products/{product}/ticker"
FIRST = ("Ada", "Grace", "Alan", "Edsger", "Barbara", "Donald", "Frances", "Ken", "Radia", "Leslie")
LAST = ("Lovelace", "Hopper", "Turing", "Dijkstra", "Liskov", "Knuth", "Allen", "Thompson", "Perlman", "Lamport")
COUNTRIES = ("US", "GB", "DE", "FR", "SG", "JP", "CA", "AU")
FEE_RATE = Decimal("0.004")


class Action(StrEnum):
    SIGNUP = "signup"
    ORDER = "order"
    CANCEL = "cancel"
    UPDATE_ACCOUNT = "update_account"
    CLOSE_ACCOUNT = "close_account"


# Relative frequency of each action per tick; matching runs on every tick regardless.
WEIGHTS: Mapping[Action, int] = {
    Action.SIGNUP: 2,
    Action.ORDER: 12,
    Action.CANCEL: 3,
    Action.UPDATE_ACCOUNT: 2,
    Action.CLOSE_ACCOUNT: 1,
}


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    products: tuple[str, ...]
    tick_seconds: float
    replication_user: str = ""  # the CDC connector's database user; empty locally (it connects as the owner)
    reader_user: str = ""  # the reconciliation job's database user

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        url = env.get("DATABASE_URL", "")
        if not url:
            raise ValueError("DATABASE_URL is required")
        products = tuple(p for p in env.get("PRODUCTS", "BTC-USD,ETH-USD").split(",") if p)
        return cls(
            url,
            products,
            float(env.get("TICK_SECONDS", "1")),
            env.get("REPLICATION_USER", ""),
            env.get("READER_USER", ""),
        )


def log(event: str, fields: Mapping[str, object] | None = None, severity: str = "INFO") -> None:
    print(json.dumps({"severity": severity, "event": event, **(fields or {})}, default=str), flush=True)


def crosses(side: str, limit_price: Decimal, market: Decimal) -> bool:
    """A resting limit order fills once the market trades through its price."""
    return market <= limit_price if side == "buy" else market >= limit_price


def limit_near(market: Decimal, side: str, rng: random.Random) -> Decimal:
    """Most orders rest slightly away from the market, so some fill within seconds and some never do."""
    offset = Decimal(str(rng.uniform(-0.0005, 0.002)))
    sign = -1 if side == "buy" else 1
    return (market * (1 + sign * offset)).quantize(Decimal("0.01"))


class Prices:
    """Latest trade price per product from Coinbase's public ticker, refreshed at most every few seconds."""

    def __init__(self, session: requests.Session, max_age_seconds: float = 5) -> None:
        self._session = session
        self._max_age = max_age_seconds
        self._cache: dict[str, tuple[float, Decimal]] = {}

    def get(self, product: str) -> Decimal:
        cached = self._cache.get(product)
        if cached is not None and time.monotonic() - cached[0] < self._max_age:
            return cached[1]
        response = self._session.get(TICKER_URL.format(product=product), timeout=10)
        response.raise_for_status()
        body: object = response.json()
        if not isinstance(body, dict) or not isinstance(body.get("price"), str):
            raise ValueError(f"unexpected ticker response for {product}")
        price = Decimal(body["price"])
        self._cache[product] = (time.monotonic(), price)
        return price


def apply_schema(conn: psycopg.Connection, *, replication_user: str = "", reader_user: str = "") -> None:
    """Tables, the publication, and the grants the readers need: SQL Terraform cannot run (it needs a session
    as the tables' owner). Idempotent, so it runs on every start."""
    with conn.transaction():
        conn.execute(cast(LiteralString, SCHEMA.read_text()))  # a file shipped with the code, not input
        # Debezium streams the WAL (REPLICATION) and snapshots the tables; reconciliation only reads them.
        if replication_user:
            conn.execute(sql.SQL("ALTER USER {} WITH REPLICATION").format(sql.Identifier(replication_user)))
        for user in filter(None, (replication_user, reader_user)):
            conn.execute(sql.SQL("GRANT SELECT ON accounts, orders, fills TO {}").format(sql.Identifier(user)))


def random_account(conn: psycopg.Connection) -> int | None:
    # shortcut: ORDER BY random() scans every account; fine for thousands, use TABLESAMPLE beyond that.
    row = conn.execute("SELECT account_id FROM accounts ORDER BY random() LIMIT 1").fetchone()
    return None if row is None else int(row[0])


def signup(conn: psycopg.Connection, rng: random.Random) -> None:
    first, last = rng.choice(FIRST), rng.choice(LAST)
    email = f"{first}.{last}.{rng.getrandbits(32):08x}@example.com".lower()
    conn.execute(
        "INSERT INTO accounts (email, full_name, country, status) VALUES (%s, %s, %s, 'active')",
        (email, f"{first} {last}", rng.choice(COUNTRIES)),
    )


def place_order(conn: psycopg.Connection, rng: random.Random, prices: Prices, products: tuple[str, ...]) -> None:
    account = random_account(conn)
    if account is None:
        return
    product, side = rng.choice(products), rng.choice(("buy", "sell"))
    quantity = Decimal(str(round(rng.uniform(0.001, 0.05), 6)))
    conn.execute(
        "INSERT INTO orders (account_id, product_id, side, quantity, limit_price, status)"
        " VALUES (%s, %s, %s, %s, %s, 'open')",
        (account, product, side, quantity, limit_near(prices.get(product), side, rng)),
    )


def match_orders(conn: psycopg.Connection, prices: Prices, products: tuple[str, ...]) -> int:
    """Fill every open order the market has crossed: the fill and the status change commit as one transaction."""
    filled = 0
    for product in products:
        market = prices.get(product)
        rows = conn.execute(
            "SELECT order_id, side, quantity, limit_price FROM orders WHERE product_id = %s AND status = 'open'",
            (product,),
        ).fetchall()
        for order_id, side, quantity, limit_price in rows:
            if not crosses(side, limit_price, market):
                continue
            with conn.transaction():
                conn.execute(
                    "INSERT INTO fills (order_id, price, quantity, fee) VALUES (%s, %s, %s, %s)",
                    (order_id, market, quantity, (market * quantity * FEE_RATE).quantize(Decimal("0.0000000001"))),
                )
                conn.execute(
                    "UPDATE orders SET status = 'filled', updated_at = now() WHERE order_id = %s AND status = 'open'",
                    (order_id,),
                )
            filled += 1
    return filled


def cancel_stale(conn: psycopg.Connection) -> None:
    conn.execute(
        "UPDATE orders SET status = 'cancelled', updated_at = now()"
        " WHERE order_id = (SELECT order_id FROM orders WHERE status = 'open'"
        "                   AND created_at < now() - interval '2 minutes' ORDER BY created_at LIMIT 1)"
    )


def update_account(conn: psycopg.Connection, rng: random.Random) -> None:
    account = random_account(conn)
    if account is None:
        return
    if rng.random() < 0.5:
        conn.execute(
            "UPDATE accounts SET country = %s, updated_at = now() WHERE account_id = %s",
            (rng.choice(COUNTRIES), account),
        )
    else:
        conn.execute(
            "UPDATE accounts SET status = CASE status WHEN 'active' THEN 'suspended' ELSE 'active' END,"
            " updated_at = now() WHERE account_id = %s",
            (account,),
        )


def close_account(conn: psycopg.Connection, rng: random.Random) -> None:
    """Account closure: the row and its PII are deleted; CDC carries the delete, erasure purges the copies."""
    account = random_account(conn)
    if account is not None:
        conn.execute("DELETE FROM accounts WHERE account_id = %s", (account,))


def tick(conn: psycopg.Connection, rng: random.Random, prices: Prices, products: tuple[str, ...]) -> Action:
    action = rng.choices(list(WEIGHTS), weights=list(WEIGHTS.values()))[0]
    with conn.transaction():
        match action:
            case Action.SIGNUP:
                signup(conn, rng)
            case Action.ORDER:
                place_order(conn, rng, prices, products)
            case Action.CANCEL:
                cancel_stale(conn)
            case Action.UPDATE_ACCOUNT:
                update_account(conn, rng)
            case Action.CLOSE_ACCOUNT:
                close_account(conn, rng)
    match_orders(conn, prices, products)
    return action


def main() -> None:
    settings = Settings.from_env(os.environ)
    rng = random.Random()  # noqa: S311 (simulated trading, not cryptography)
    prices = Prices(requests.Session())
    with psycopg.connect(settings.database_url, autocommit=True) as conn:
        apply_schema(conn, replication_user=settings.replication_user, reader_user=settings.reader_user)
        for _ in range(5):  # a few traders before the first order
            with conn.transaction():
                signup(conn, rng)
        log("trading_started", {"products": settings.products})
        counts: dict[str, int] = {}
        last_report = time.monotonic()
        while True:
            try:
                action = tick(conn, rng, prices, settings.products)
                counts[action] = counts.get(action, 0) + 1
            except requests.RequestException as e:  # price feed hiccup: skip the tick, keep trading
                log("price_unavailable", {"error": str(e)}, "WARNING")
            if time.monotonic() - last_report >= 60:
                log("heartbeat", {"actions": counts, "at": datetime.now(UTC)})
                counts.clear()
                last_report = time.monotonic()
            time.sleep(settings.tick_seconds)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
