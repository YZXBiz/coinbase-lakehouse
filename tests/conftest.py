import logging
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from lakehouse.tables import Tables

# py4j logs from __del__ at interpreter exit, after pytest has closed its capture streams.
logging.getLogger("py4j").setLevel(logging.WARNING)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator["SparkSession"]:
    from lakehouse.local import KAFKA_PACKAGE, POSTGRES_PACKAGE, local_session

    session = local_session(
        str(tmp_path_factory.mktemp("warehouse")), "tests", extra_packages=(KAFKA_PACKAGE, POSTGRES_PACKAGE)
    )
    yield session
    session.stop()


@pytest.fixture
def lake(spark: "SparkSession", tmp_path: Path) -> tuple["SparkSession", "Tables", str]:
    """Fresh tables and checkpoints for every test."""
    from lakehouse.tables import Tables, ensure_tables

    tables = Tables("lake")
    for ns in ("bronze", "silver", "gold", "ops"):
        for row in spark.sql(f"SHOW TABLES IN lake.{ns}").collect() if _exists(spark, ns) else []:
            spark.sql(f"DROP TABLE lake.{ns}.{row['tableName']} PURGE")
    ensure_tables(spark, tables)
    return spark, tables, str(tmp_path / "checkpoints")


def _exists(spark: "SparkSession", namespace: str) -> bool:
    return any(r[0] == namespace for r in spark.sql("SHOW NAMESPACES IN lake").collect())
