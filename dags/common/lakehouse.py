"""How every DAG submits Spark work: one batch spec builder, one submit-and-wait helper.

Deployment facts come from a JSON object Terraform writes to GCS (its location is the `lakehouse_config_uri`
Airflow Variable), and the code release from gs://<ops>/code/RELEASE (written by `make deploy`). Both are read
at run time, never at parse time.
"""

import json
import uuid
from datetime import UTC, datetime
from typing import Any

RELEASE_POINTER = "code/RELEASE"
REST_CATALOG_URI = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
# The auth handler declares Confluent's schema-registry client (not on Maven Central, and unused here) and its
# own Jackson; exclude both so Spark resolves cleanly and keeps the Jackson it ships with.
KAFKA_EXCLUDES = ",".join(
    [
        "io.confluent:kafka-schema-registry-client",
        "com.fasterxml.jackson.core:jackson-databind",
        "com.fasterxml.jackson.core:jackson-core",
        "com.fasterxml.jackson.core:jackson-annotations",
    ]
)
KAFKA_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0",  # must match the runtime's Spark version
        "com.google.cloud.hosted.kafka:managed-kafka-auth-login-handler:1.0.6",
    ]
)

# Smallest serverless shape: 4-core driver + the 2-executor minimum, standard tier and memory.
SMALL = {
    "dataproc.tier": "standard",
    "spark.driver.cores": "4",
    "spark.executor.cores": "4",
    "spark.executor.instances": "2",
    "spark.dynamicAllocation.maxExecutors": "2",
    "spark.dataproc.driver.memory.shape": "standard",
    "spark.dataproc.executor.memory.shape": "standard",
}


def kafka_properties() -> dict[str, str]:
    return {"spark.jars.packages": KAFKA_PACKAGES, "spark.jars.excludes": KAFKA_EXCLUDES}


# Reconciliation reads the trading database: the JDBC driver plus Cloud SQL's socket factory (IAM login).
SOURCE_PACKAGES = "org.postgresql:postgresql:42.7.15,com.google.cloud.sql:postgres-socket-factory:1.31.2"


def pipeline_properties(cfg: dict[str, Any]) -> dict[str, str]:
    """The pipeline's driver gets the PII key's secret *name* (never the key), where to report lineage, and with
    CDC on, the JDBC jars."""
    props: dict[str, str] = {
        "spark.dataproc.driverEnv.LAKEHOUSE_PII_KEY_SECRET": cfg["pii_key_secret"],
        "spark.dataproc.driverEnv.LAKEHOUSE_LINEAGE_PARENT": cfg["lineage_parent"],
    }
    if cfg["source_jdbc_url"]:
        props["spark.jars.packages"] = SOURCE_PACKAGES
    return props


def catalog_properties(cfg: dict[str, Any]) -> dict[str, str]:
    prefix = "spark.sql.catalog.lake"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": REST_CATALOG_URI,
        f"{prefix}.warehouse": cfg["warehouse"],
        f"{prefix}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
        f"{prefix}.header.x-goog-user-project": cfg["project_id"],
        f"{prefix}.rest.auth.type": "org.apache.iceberg.gcp.auth.GoogleAuthManager",
        # foreachBatch runs in a cloned session with its own catalog; a cache would serve stale snapshots
        f"{prefix}.cache-enabled": "false",
        "spark.sql.session.timeZone": "UTC",
    }


def batch_id(job: str, now: datetime | None = None) -> str:
    """Unique per attempt, so an Airflow retry submits a fresh batch instead of colliding."""
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%d-%H%M%S")
    return f"{job.replace('_', '-')}-{stamp}-{uuid.uuid4().hex[:6]}"


def batch_spec(
    cfg: dict[str, Any],
    release: str,
    job: str,
    args: list[str],
    *,
    ttl_seconds: int,
    extra_properties: dict[str, str] | None = None,
    container_image: str = "",
) -> dict[str, Any]:
    code = f"gs://{cfg['ops_bucket']}/code/{release}"
    runtime: dict[str, Any] = {
        "version": cfg["spark_runtime_version"],
        "properties": {**SMALL, **catalog_properties(cfg), **(extra_properties or {})},
    }
    if container_image:  # a job whose Python dependencies the stock runtime lacks (the dbt marts)
        runtime["container_image"] = container_image
    return {
        "pyspark_batch": {
            "main_python_file_uri": f"{code}/jobs/{job}.py",
            "python_file_uris": [f"{code}/lakehouse.zip"],
            "args": ["--catalog", "lake", "--checkpoint-root", f"gs://{cfg['ops_bucket']}/checkpoints", *args],
        },
        "runtime_config": runtime,
        "environment_config": {
            "execution_config": {
                "service_account": cfg["spark_service_account"],
                "subnetwork_uri": cfg["subnet"],
                # Runtime 4.0 defaults to 1h; every batch states its own maximum lifetime.
                "ttl": {"seconds": ttl_seconds},
            }
        },
        "labels": {"app": "coinbase-lakehouse", "job": job.replace("_", "-"), "release": release.lower()[:63]},
    }


def load_config() -> dict[str, Any]:
    from airflow.providers.google.cloud.hooks.gcs import GCSHook
    from airflow.sdk import Variable

    bucket, _, name = Variable.get("lakehouse_config_uri").removeprefix("gs://").partition("/")
    data = GCSHook().download(bucket_name=bucket, object_name=name)
    return json.loads(data)


def current_release(cfg: dict[str, Any]) -> str:
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    data = GCSHook().download(bucket_name=cfg["ops_bucket"], object_name=RELEASE_POINTER)
    return data.decode().strip()


def run_spark(
    job: str,
    args: list[str],
    ttl_seconds: int,
    *,
    wait: bool = True,
    extra: dict[str, str] | None = None,
    image: str = "",
) -> str:
    """Submit one serverless Spark batch; with wait=True, fail the task unless the batch SUCCEEDED."""
    from airflow.providers.google.cloud.hooks.dataproc import DataprocHook
    from google.cloud.dataproc_v1 import Batch

    cfg = load_config()
    release = current_release(cfg)
    hook = DataprocHook()
    bid = batch_id(job)
    spec = batch_spec(cfg, release, job, args, ttl_seconds=ttl_seconds, extra_properties=extra, container_image=image)
    print(f"submitting {bid} release={release}")
    operation = hook.create_batch(region=cfg["region"], project_id=cfg["project_id"], batch=spec, batch_id=bid)
    if not wait:
        return bid
    operation.result()  # blocks until the batch finishes
    batch = hook.get_batch(batch_id=bid, region=cfg["region"], project_id=cfg["project_id"])
    if batch.state != Batch.State.SUCCEEDED:
        raise RuntimeError(f"batch {bid} ended {batch.state.name}: {batch.state_message}")
    return bid
