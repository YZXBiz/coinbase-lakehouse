"""Empty the BigLake Iceberg catalog (purge every table, drop every namespace) so Terraform can delete it.

A catalog that still holds tables refuses deletion, and the tables are created by Spark at run time, not by
Terraform, so teardown has to remove them through the Iceberg REST API first.

usage: uv run python scripts/drop_catalog.py PROJECT_ID WAREHOUSE_BUCKET
"""

import sys
from typing import Any
from urllib.parse import quote

import google.auth
import google.auth.transport.requests
import requests

BASE = "https://biglake.googleapis.com/iceberg/v1/restcatalog/v1"


def main(project: str, bucket: str) -> None:
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    credentials.refresh(google.auth.transport.requests.Request())
    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {credentials.token}", "x-goog-user-project": project})

    def call(method: str, path: str, **params: str) -> dict[str, Any]:
        response = session.request(method, f"{BASE}/{path}", params=params, timeout=60)
        if response.status_code == 404:
            return {}
        response.raise_for_status()
        body = response.json() if response.content else {}
        if not isinstance(body, dict):
            raise TypeError(f"{path}: expected a JSON object, got {type(body).__name__}")
        return body

    config = call("GET", "config", warehouse=f"gs://{bucket}")
    if not config:
        print("catalog not found; nothing to empty")
        return
    prefix = config.get("overrides", {}).get("prefix", "")
    for namespace in call("GET", f"{prefix}/namespaces").get("namespaces", []):
        ns = quote("\x1f".join(namespace), safe="")
        for table in call("GET", f"{prefix}/namespaces/{ns}/tables").get("identifiers", []):
            call("DELETE", f"{prefix}/namespaces/{ns}/tables/{quote(table['name'], safe='')}", purgeRequested="true")
            print(f"dropped {'.'.join(namespace)}.{table['name']}")
        call("DELETE", f"{prefix}/namespaces/{ns}")
        print(f"dropped namespace {'.'.join(namespace)}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
