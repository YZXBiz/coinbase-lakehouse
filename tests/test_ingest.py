import base64
import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from confluent_kafka import KafkaError, Message

from ingest.app import Stats, delivery_callback, route
from ingest.config import KafkaAuth, Settings
from ingest.events import InvalidMessage, Side, parse
from ingest.kafka_auth import build_token

GOOD = {
    "type": "match",
    "trade_id": 862583144,
    "side": "sell",
    "size": "0.06559106",
    "price": "1481.45",
    "product_id": "ETH-USD",
    "sequence": 106815484862,
    "time": "2026-12-10T06:37:37.435655Z",
}
SETTINGS = Settings.from_env({"KAFKA_BOOTSTRAP": "localhost:9092", "TOPIC_RAW": "raw", "TOPIC_DLQ": "dlq"})
NOW = datetime(2026, 12, 10, tzinfo=UTC)


def message(**overrides: object) -> str:
    return json.dumps({**GOOD, **overrides})


def test_parses_a_trade_without_losing_precision():
    trade = parse(message())
    assert trade is not None
    assert trade.price == Decimal("1481.45")
    assert trade.size == Decimal("0.06559106")
    assert trade.side is Side.SELL
    assert trade.traded_at.tzinfo is not None
    assert not trade.replayed


def test_replayed_trade_is_kept_and_flagged():
    trade = parse(message(type="last_match"))
    assert trade is not None
    assert trade.replayed


@pytest.mark.parametrize("kind", ["subscriptions", "heartbeat", "ticker"])
def test_control_messages_are_not_trades(kind: str):
    assert parse(json.dumps({"type": kind})) is None


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"price": 1481.45}, "decimal string"),  # a float would silently lose precision
        ({"price": "-1"}, "positive"),
        ({"price": "NaN"}, "finite"),
        ({"size": "abc"}, "not a decimal"),
        ({"trade_id": True}, "positive integer"),
        ({"trade_id": "123"}, "positive integer"),
        ({"side": "long"}, "buy or sell"),
        ({"product_id": "btcusd"}, "BTC-USD"),
        ({"time": "2026-12-10T06:37:37"}, "timezone"),
        ({"time": None}, "missing"),
    ],
)
def test_contract_violations_are_rejected_with_a_reason(overrides: dict[str, object], reason: str):
    with pytest.raises(InvalidMessage, match=reason):
        parse(message(**overrides))


def test_non_json_is_rejected():
    with pytest.raises(InvalidMessage, match="not JSON"):
        parse("{oops")


def test_valid_trade_routes_to_raw_topic_untouched_and_keyed_by_product():
    raw = message()
    r = route(raw, SETTINGS, NOW)
    assert r is not None
    assert (r.topic, r.key, r.value) == ("raw", b"ETH-USD", raw.encode())
    assert ("contract", b"coinbase.matches.v1") in r.headers


def test_invalid_trade_routes_to_dlq_with_reason_and_original():
    raw = message(side="long")
    r = route(raw, SETTINGS, NOW)
    assert r is not None
    assert r.topic == "dlq"
    body = json.loads(r.value)
    assert body["raw"] == raw
    assert "buy or sell" in body["error"]


def test_control_message_is_dropped():
    assert route(json.dumps({"type": "subscriptions"}), SETTINGS, NOW) is None


def test_settings_require_kafka_coordinates():
    with pytest.raises(ValueError, match="KAFKA_BOOTSTRAP"):
        Settings.from_env({"TOPIC_RAW": "raw", "TOPIC_DLQ": "dlq"})


def test_settings_defaults():
    assert SETTINGS.kafka_auth is KafkaAuth.GOOGLE
    assert "BTC-USD" in SETTINGS.products


def test_health_goes_red_when_deliveries_stop(monkeypatch: pytest.MonkeyPatch):
    stats = Stats()
    assert stats.healthy(stale_after_seconds=60)
    monkeypatch.setattr("ingest.app.time.monotonic", lambda: stats.last_delivery + 61)
    assert not stats.healthy(stale_after_seconds=60)


def test_heartbeat_counters_reset():
    stats = Stats(published=5, rejected=1)
    assert stats.snapshot_and_reset()["published"] == 5
    assert stats.published == 0


def test_kafka_token_has_google_jwt_shape():
    expiry = datetime(2026, 12, 10, 1, tzinfo=UTC)
    token = build_token("ya29.secret", "sa@p.iam.gserviceaccount.com", expiry, NOW)
    header, claims, access = (base64.urlsafe_b64decode(part + "==").decode() for part in token.split("."))
    assert json.loads(header) == {"typ": "JWT", "alg": "GOOG_OAUTH2_TOKEN"}
    assert json.loads(claims)["sub"] == "sa@p.iam.gserviceaccount.com"
    assert json.loads(claims)["exp"] == expiry.timestamp()
    assert access == "ya29.secret"


def test_published_counts_only_trades_kafka_acknowledged():
    stats = Stats()
    on_delivery = delivery_callback(stats, "raw")

    on_delivery(None, Message(topic="raw"))
    on_delivery(None, Message(topic="dlq"))
    on_delivery(KafkaError(KafkaError._MSG_TIMED_OUT), Message(topic="raw"))

    assert (stats.published, stats.delivery_failures) == (1, 1)
