"""Coinbase websocket -> Kafka.

Valid trades go to the raw topic with the payload byte-for-byte as received (bronze keeps the original);
contract violations go to the dead-letter topic with the reason. Delivery is at-least-once: reconnects
replay the last trade, and the lakehouse dedupes on (product_id, trade_id).
"""

import asyncio
import json
import os
import signal
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import websockets
from confluent_kafka import KafkaError, Message, Producer

from ingest.config import KafkaAuth, Settings
from ingest.events import InvalidMessage, parse

WS_URL = "wss://ws-feed.exchange.coinbase.com"
HEARTBEAT_SECONDS = 60


def log(event: str, fields: Mapping[str, object] | None = None, severity: str = "INFO") -> None:
    """One JSON object per line: Cloud Logging turns it into a structured, queryable entry."""
    print(json.dumps({"severity": severity, "event": event, **(fields or {})}, default=str), flush=True)


@dataclass
class Stats:
    """Counters since the last heartbeat, plus the time of the last successful delivery."""

    published: int = 0
    replayed: int = 0
    rejected: int = 0
    delivery_failures: int = 0
    reconnects: int = 0
    last_delivery: float = field(default_factory=time.monotonic)

    def snapshot_and_reset(self) -> dict[str, int]:
        counts = {
            "published": self.published,
            "replayed": self.replayed,
            "rejected": self.rejected,
            "delivery_failures": self.delivery_failures,
            "reconnects": self.reconnects,
        }
        self.published = self.replayed = self.rejected = self.delivery_failures = self.reconnects = 0
        return counts

    def healthy(self, stale_after_seconds: float) -> bool:
        return time.monotonic() - self.last_delivery < stale_after_seconds


@dataclass(frozen=True, slots=True)
class Route:
    topic: str
    key: bytes
    value: bytes
    headers: list[tuple[str, str | bytes | None]]


def route(raw: str, settings: Settings, received_at: datetime) -> Route | None:
    """Decide where one websocket message goes. None means drop (not a trade)."""
    received = received_at.isoformat().encode()
    try:
        trade = parse(raw)
    except InvalidMessage as e:
        dead_letter = json.dumps({"error": str(e), "raw": raw, "received_at": received_at.isoformat()})
        return Route(settings.topic_dlq, b"invalid", dead_letter.encode(), [("received_at", received)])
    if trade is None:
        return None
    # key by product: one product's trades stay ordered within a partition
    return Route(
        settings.topic_raw,
        trade.product_id.encode(),
        raw.encode(),
        [("received_at", received), ("contract", b"coinbase.matches.v1")],
    )


def build_producer(settings: Settings) -> Producer:
    config: dict[str, Any] = {
        "bootstrap.servers": settings.kafka_bootstrap,
        # idempotence + acks=all: broker retries never duplicate or reorder within a partition
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 50,
        "compression.type": "zstd",
        "client.id": "coinbase-ingester",
    }
    if settings.kafka_auth is KafkaAuth.GOOGLE:
        from ingest.kafka_auth import GoogleTokenProvider

        config |= {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "OAUTHBEARER",
            "oauth_cb": GoogleTokenProvider(),
        }
    return Producer(config)


async def serve_health(stats: Stats, settings: Settings) -> asyncio.Server:
    """Minimal HTTP endpoint for Cloud Run startup and liveness probes."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            writer.close()
            return
        ok = stats.healthy(settings.stale_after_seconds)
        status = b"200 OK" if ok else b"503 Service Unavailable"
        body = b"ok" if ok else b"no trade delivered recently"
        writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body)
        await writer.drain()
        writer.close()

    return await asyncio.start_server(handle, "0.0.0.0", settings.port)


async def heartbeat(stats: Stats) -> None:
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        log("heartbeat", stats.snapshot_and_reset())


def delivery_callback(stats: Stats, topic_raw: str) -> Callable[[KafkaError | None, Message], None]:
    """Count a trade as published only once Kafka acknowledges it, not when it is queued locally.

    Counting at produce() time would keep heartbeats reporting trades while the broker is unreachable
    (librdkafka buffers up to 100k messages), and the "ingester silent" alert would never fire.
    """

    def on_delivery(err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            stats.delivery_failures += 1
            log("delivery_failed", {"error": str(err)}, "ERROR")
            return
        stats.last_delivery = time.monotonic()
        stats.published += msg.topic() == topic_raw

    return on_delivery


async def pump(settings: Settings, producer: Producer, stats: Stats) -> None:
    on_delivery = delivery_callback(stats, settings.topic_raw)

    subscribe = json.dumps(
        {"type": "subscribe", "channels": [{"name": "matches", "product_ids": list(settings.products)}]}
    )
    # The connect() iterator reconnects with exponential backoff whenever the socket drops.
    async for ws in websockets.connect(WS_URL, max_size=2**20, ping_interval=20):
        try:
            await ws.send(subscribe)
            log("subscribed", {"products": list(settings.products)})
            async for raw in ws:
                text = raw if isinstance(raw, str) else raw.decode()
                decision = route(text, settings, datetime.now(UTC))
                if decision is None:
                    continue
                if decision.topic == settings.topic_dlq:
                    stats.rejected += 1
                    log("rejected", {"reason": json.loads(decision.value)["error"]}, "WARNING")
                else:
                    stats.replayed += '"last_match"' in text
                producer.produce(
                    decision.topic,
                    key=decision.key,
                    value=decision.value,
                    headers=decision.headers,
                    on_delivery=on_delivery,
                )
                producer.poll(0)
        except websockets.ConnectionClosed as e:
            stats.reconnects += 1
            log("socket_closed", {"code": e.code, "reason": e.reason}, "WARNING")


async def main() -> None:
    settings = Settings.from_env(os.environ)
    producer = build_producer(settings)
    stats = Stats()
    server = await serve_health(stats, settings)
    log("started", {"bootstrap": settings.kafka_bootstrap, "topic": settings.topic_raw})

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    tasks = [asyncio.create_task(pump(settings, producer, stats)), asyncio.create_task(heartbeat(stats))]
    await stop.wait()
    for task in tasks:
        task.cancel()
    server.close()
    # Cloud Run gives ~10s after SIGTERM: flush what is buffered so a deploy loses nothing.
    remaining = producer.flush(8)
    log("stopped", {"unflushed": remaining, **stats.snapshot_and_reset()})
    sys.exit(0 if remaining == 0 else 1)


if __name__ == "__main__":
    asyncio.run(main())
