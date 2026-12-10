"""The data contract for Coinbase trade messages, enforced where they enter the system.

Coinbase is an external, untrusted source: every message is parsed into a `Trade` or rejected with
a reason here, so nothing downstream has to guess what a field might contain.
"""

import json
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any

PRODUCT_ID = re.compile(r"^[A-Z0-9]{2,10}-[A-Z0-9]{2,10}$")


class Side(StrEnum):
    """Side of the resting (maker) order, per Coinbase's matches channel contract."""

    BUY = "buy"
    SELL = "sell"


class MessageKind(StrEnum):
    TRADE = "match"
    # Replayed on every (re)subscribe, so reconnects produce duplicates. Kept: downstream dedupes on trade_id.
    REPLAYED_TRADE = "last_match"


class InvalidMessage(ValueError):
    """A message claimed to be a trade but broke the contract. It goes to the dead-letter topic."""


@dataclass(frozen=True, slots=True)
class Trade:
    product_id: str
    trade_id: int
    side: Side
    price: Decimal
    size: Decimal
    traded_at: datetime
    replayed: bool


def parse(raw: str | bytes) -> Trade | None:
    """Parse one websocket message.

    Returns None for messages that are not trades (subscription acks, heartbeats).
    Raises InvalidMessage for a trade that breaks the contract, or for bytes that are not JSON.
    """
    try:
        msg: Any = json.loads(raw)
    except json.JSONDecodeError as e:
        raise InvalidMessage(f"not JSON: {e.msg}") from e
    if not isinstance(msg, dict):
        raise InvalidMessage("message is not a JSON object")

    kind = msg.get("type")
    if kind not in (MessageKind.TRADE, MessageKind.REPLAYED_TRADE):
        return None
    fields: dict[str, Any] = msg
    return Trade(
        product_id=_product_id(fields),
        trade_id=_positive_int(fields, "trade_id"),
        side=_side(fields),
        price=_positive_decimal(fields, "price"),
        size=_positive_decimal(fields, "size"),
        traded_at=_timestamp(fields),
        replayed=kind == MessageKind.REPLAYED_TRADE,
    )


def _field(msg: dict[str, Any], name: str) -> Any:
    if name not in msg or msg[name] is None:
        raise InvalidMessage(f"missing field {name!r}")
    return msg[name]


def _product_id(msg: dict[str, Any]) -> str:
    value = _field(msg, "product_id")
    if not isinstance(value, str) or not PRODUCT_ID.match(value):
        raise InvalidMessage(f"product_id {value!r} is not like 'BTC-USD'")
    return value


def _positive_int(msg: dict[str, Any], name: str) -> int:
    value = _field(msg, name)
    # bool is an int subclass; True must not pass as trade_id 1
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidMessage(f"{name} {value!r} is not a positive integer")
    return value


def _positive_decimal(msg: dict[str, Any], name: str) -> Decimal:
    value = _field(msg, name)
    # Coinbase sends prices as strings so no precision is lost to floats; a float here means the contract changed.
    if not isinstance(value, str):
        raise InvalidMessage(f"{name} must be a decimal string, got {type(value).__name__}")
    try:
        number = Decimal(value)
    except InvalidOperation as e:
        raise InvalidMessage(f"{name} {value!r} is not a decimal") from e
    if not number.is_finite() or number <= 0:
        raise InvalidMessage(f"{name} {value!r} is not a positive finite number")
    return number


def _side(msg: dict[str, Any]) -> Side:
    value = _field(msg, "side")
    try:
        return Side(value)
    except ValueError as e:
        raise InvalidMessage(f"side {value!r} is not buy or sell") from e


def _timestamp(msg: dict[str, Any]) -> datetime:
    value = _field(msg, "time")
    if not isinstance(value, str):
        raise InvalidMessage("time must be an ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as e:
        raise InvalidMessage(f"time {value!r} is not ISO-8601") from e
    if parsed.tzinfo is None:
        raise InvalidMessage(f"time {value!r} has no timezone")
    return parsed
