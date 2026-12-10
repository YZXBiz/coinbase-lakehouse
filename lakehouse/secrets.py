"""Secrets for Spark jobs, read at run time from Secret Manager with the batch's own service account.

Never pass a secret as a Spark property or job argument: both are visible in the batch config and the Spark UI.
The jobs use only the standard library here (urllib + the metadata server), so nothing extra ships with them.
"""

import base64
import json
import os
import urllib.request

METADATA_TOKEN = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"  # noqa: S105 (a URL)
SECRET_ENV = "LAKEHOUSE_PII_KEY_SECRET"  # noqa: S105 (env var name); value: projects/<p>/secrets/<name>/versions/latest
LOCAL_ENV = "LAKEHOUSE_PII_KEY"  # the key itself; for local runs and tests only


def metadata_token() -> str:
    """An access token for the batch's own service account, from the metadata server."""
    request = urllib.request.Request(METADATA_TOKEN, headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 (fixed https URLs)
        return str(json.load(response)["access_token"])


def access_secret(resource: str) -> str:
    token = metadata_token()
    request = urllib.request.Request(
        f"https://secretmanager.googleapis.com/v1/{resource}:access", headers={"Authorization": f"Bearer {token}"}
    )
    with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 (fixed https URLs)
        return base64.b64decode(json.load(response)["payload"]["data"]).decode()


def pii_key() -> str:
    """The tokenization key. Fails closed: no key, no job (a default would silently weaken every token)."""
    if local := os.environ.get(LOCAL_ENV, ""):
        return local
    resource = os.environ.get(SECRET_ENV, "")
    if not resource:
        raise RuntimeError(f"set {SECRET_ENV} (or {LOCAL_ENV} locally): refusing to tokenize PII without a key")
    return access_secret(resource)
