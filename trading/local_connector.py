"""Register the Debezium connector on the local Connect worker (`make cdc-up`).

The schema must exist first: the publication is created by the schema, not by the connector.
"""

import json
from pathlib import Path

import psycopg
import requests

from trading.simulator import apply_schema

LOCAL_DATABASE_URL = "postgresql://trading:local-dev-only@localhost:15432/trading"  # compose.yaml's dev-only stack
CONNECT_URL = "http://localhost:8083"
CONFIG = Path(__file__).parent.parent / "connect" / "trading-postgres.json"


def local_config() -> dict[str, str]:
    raw = json.loads(CONFIG.read_text())
    if not isinstance(raw, dict):
        raise ValueError(f"{CONFIG} must hold a JSON object")
    config = {str(k): str(v) for k, v in raw.items()}
    return config | {
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "trading",
        "database.password": "local-dev-only",
        "database.dbname": "trading",
    }


def main() -> None:
    with psycopg.connect(LOCAL_DATABASE_URL, autocommit=True) as conn:
        apply_schema(conn)
    response = requests.put(f"{CONNECT_URL}/connectors/trading/config", json=local_config(), timeout=30)
    response.raise_for_status()
    print(f"connector trading: {requests.get(f'{CONNECT_URL}/connectors/trading/status', timeout=10).json()}")


if __name__ == "__main__":
    main()
