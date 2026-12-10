# google-auth ships no usable type hints; its values are checked at runtime in __call__ instead.
"""OAUTHBEARER tokens for Google Cloud Managed Service for Apache Kafka, from Application Default Credentials.

Mirrors the token format of Google's reference auth server (googleapis/managedkafka,
kafka-auth-local-server): a JWT-shaped string whose third segment is the OAuth access token.
Doing it in-process avoids running that server as a sidecar.
"""

import base64
import json
import os
from datetime import UTC, datetime

import google.auth
import google.auth.transport.requests
from google.auth.credentials import Credentials

_SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]
_HEADER = json.dumps({"typ": "JWT", "alg": "GOOG_OAUTH2_TOKEN"})


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


def build_token(access_token: str, principal: str, expiry: datetime, now: datetime) -> str:
    claims = json.dumps({"exp": expiry.timestamp(), "iss": "Google", "iat": now.timestamp(), "sub": principal})
    return ".".join([_b64(_HEADER), _b64(claims), _b64(access_token)])


class GoogleTokenProvider:
    """Callable for confluent-kafka's `oauth_cb`: returns (token, expiry as epoch seconds)."""

    def __init__(self) -> None:
        credentials = google.auth.default(scopes=_SCOPES)[0]
        if not isinstance(credentials, Credentials):
            raise TypeError(f"unexpected credentials type {type(credentials).__name__}")
        self._credentials = credentials
        self._request = google.auth.transport.requests.Request()

    def __call__(self, _config: str) -> tuple[str, float]:
        if not self._credentials.valid:
            self._credentials.refresh(self._request)
        # The library's stubs type these loosely; check at runtime before trusting them.
        expiry: object = self._credentials.expiry
        token: object = self._credentials.token
        if not isinstance(token, str) or not isinstance(expiry, datetime):
            raise RuntimeError("Google credentials returned no access token")
        expiry = expiry.replace(tzinfo=UTC)
        return build_token(token, self._principal(), expiry, datetime.now(UTC)), expiry.timestamp()

    def _principal(self) -> str:
        explicit = os.environ.get("GOOGLE_MANAGED_KAFKA_AUTH_PRINCIPAL", "")
        if explicit:
            return explicit
        email = getattr(self._credentials, "service_account_email", None)
        if not isinstance(email, str) or email == "default":
            raise RuntimeError("cannot determine Kafka principal; set GOOGLE_MANAGED_KAFKA_AUTH_PRINCIPAL")
        return email
