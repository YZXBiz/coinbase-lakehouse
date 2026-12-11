"""A local Spark session with an Iceberg catalog on disk: the stand-in for BigLake, used by the tests.

Production gets the same catalog name ("lake") from Spark properties in the Airflow batch spec, so every job
runs unchanged against either.
"""

from pyspark.sql import SparkSession

# shortcut: pyspark 4.1 locally vs Spark 4.2 on the serverless 4.0 runtime, because Iceberg publishes
# no Spark 4.2 runtime jar yet; bump both when it does.
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"  # matches the local pyspark
POSTGRES_PACKAGE = "org.postgresql:postgresql:42.7.15"  # source reconciliation reads the trading database


def local_session(
    warehouse: str, app_name: str = "local", extra_packages: tuple[str, ...] = (), cores: int = 2
) -> SparkSession:
    session = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName(app_name)
        .config("spark.jars.packages", ",".join((ICEBERG_PACKAGE, *extra_packages)))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", warehouse)
        # Spark's built-in catalog would otherwise create ./spark-warehouse wherever the session starts.
        .config("spark.sql.warehouse.dir", f"{warehouse}/spark-catalog")
        # Same as production: streaming foreachBatch runs in a cloned session with its own catalog instance,
        # so a cached table in the parent session would serve stale snapshots.
        .config("spark.sql.catalog.lake.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.log.level", "ERROR")
        .getOrCreate()
    )
    return session
