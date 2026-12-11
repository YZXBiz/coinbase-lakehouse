"""Lake tables as Airflow Assets: a DAG that publishes a table declares it, a DAG that reads it can wait for it.

One naming rule for both sides, so a producer's outlet and a consumer's schedule always refer to the same asset.
"""

from airflow.sdk import Asset


def asset(table: str) -> Asset:
    """namespace.table -> the Asset that is updated whenever that table's main branch is published."""
    return Asset(name=table, uri=f"iceberg://lakehouse/{table.replace('.', '/')}")
