import json
from collections.abc import Mapping


def log(event: str, fields: Mapping[str, object] | None = None, severity: str = "INFO") -> None:
    """One JSON object per line on stdout; Serverless Spark ships driver output to Cloud Logging."""
    print(json.dumps({"severity": severity, "event": event, **(fields or {})}, default=str), flush=True)
