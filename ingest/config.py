from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

DEFAULT_PRODUCTS = ("BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD")


class KafkaAuth(StrEnum):
    GOOGLE = "google"  # Managed Kafka: SASL_SSL + OAUTHBEARER with Google credentials
    NONE = "none"  # local plaintext broker


@dataclass(frozen=True, slots=True)
class Settings:
    kafka_bootstrap: str
    topic_raw: str
    topic_dlq: str
    kafka_auth: KafkaAuth
    products: tuple[str, ...]
    port: int
    # Health turns red when nothing was published for this long; Cloud Run then restarts the instance.
    stale_after_seconds: float

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        missing = [k for k in ("KAFKA_BOOTSTRAP", "TOPIC_RAW", "TOPIC_DLQ") if not env.get(k, "")]
        if missing:
            raise ValueError(f"missing required environment variables: {', '.join(missing)}")
        products = tuple(p.strip() for p in env.get("PRODUCTS", ",".join(DEFAULT_PRODUCTS)).split(",") if p.strip())
        if not products:
            raise ValueError("PRODUCTS is empty")
        return cls(
            kafka_bootstrap=env["KAFKA_BOOTSTRAP"],
            topic_raw=env["TOPIC_RAW"],
            topic_dlq=env["TOPIC_DLQ"],
            kafka_auth=KafkaAuth(env.get("KAFKA_AUTH", KafkaAuth.GOOGLE)),
            products=products,
            port=int(env.get("PORT", "8080")),
            stale_after_seconds=float(env.get("STALE_AFTER_SECONDS", "120")),
        )
