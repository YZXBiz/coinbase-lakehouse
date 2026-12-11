"""DAG integrity: every DAG parses, has the expected shape, and builds valid Spark batch specs."""

import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

DAGS = Path(__file__).parent.parent / "dags"
sys.path.insert(0, str(DAGS))  # Composer puts the dags folder on sys.path; mirror that for `common`

from common.lakehouse import batch_id, batch_spec, kafka_properties, pipeline_properties  # noqa: E402

CFG = {
    "project_id": "p",
    "region": "us-central1",
    "warehouse": "gs://p-lake-warehouse",
    "ops_bucket": "p-lake-ops",
    "subnet": "projects/p/regions/us-central1/subnetworks/lake-subnet",
    "spark_service_account": "lake-spark@p.iam.gserviceaccount.com",
    "spark_runtime_version": "4.0",
}


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS))


def test_all_dags_import_cleanly(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {
        "lakehouse_stream_supervisor",
        "lakehouse_incremental",
        "lakehouse_maintenance",
        "lakehouse_backfill",
        "lakehouse_dim_products",
        "lakehouse_reprocess",
        "lakehouse_marts",
        "product_market_volatility",  # generated from governance/contracts/market-volatility.odcs.yaml
    }


def test_product_dags_come_from_their_contracts(dagbag):
    dag = dagbag.dags["product_market_volatility"]
    (build,) = dag.tasks
    assert build.task_id == "build_gold_volatility_1h"
    assert [a.name for a in build.outlets] == ["gold.volatility_1h"]  # products can build on products
    assert "market-volatility" in dag.tags


def test_event_scheduled_products_wait_for_what_the_pipeline_publishes(dagbag):
    # scheduler: event in the contract -> the DAG runs when an input its SQL reads is published
    triggers = {a.name for a in dagbag.dags["product_market_volatility"].timetable.asset_condition.objects}
    (pipeline,) = dagbag.dags["lakehouse_incremental"].tasks
    assert triggers == {"gold.ohlcv_1m"}
    assert triggers <= {a.name for a in pipeline.outlets}


def test_incremental_dag_never_overlaps(dagbag):
    dag = dagbag.dags["lakehouse_incremental"]
    assert dag.max_active_runs == 1
    assert not dag.catchup


def test_batch_spec_points_at_released_code_and_catalog():
    spec = batch_spec(CFG, "abc123", "pipeline", ["--window-hours", "3"], ttl_seconds=600)
    assert spec["pyspark_batch"]["main_python_file_uri"] == "gs://p-lake-ops/code/abc123/jobs/pipeline.py"
    assert spec["pyspark_batch"]["args"][:4] == [
        "--catalog",
        "lake",
        "--checkpoint-root",
        "gs://p-lake-ops/checkpoints",
    ]
    props = spec["runtime_config"]["properties"]
    assert props["spark.sql.catalog.lake.warehouse"] == CFG["warehouse"]
    assert props["spark.sql.catalog.lake.cache-enabled"] == "false"
    assert props["dataproc.tier"] == "standard"
    assert spec["environment_config"]["execution_config"]["ttl"] == {"seconds": 600}
    assert spec["labels"]["job"] == "pipeline"


def test_stream_spec_carries_kafka_packages():
    spec = batch_spec(CFG, "r", "stream_bronze", [], ttl_seconds=3600, extra_properties=kafka_properties())
    props = spec["runtime_config"]["properties"]
    assert "spark-sql-kafka" in props["spark.jars.packages"]
    assert "io.confluent:kafka-schema-registry-client" in props["spark.jars.excludes"]


def test_marts_run_when_the_pipeline_publishes_what_dbt_reads(dagbag):
    triggers = {a.name for a in dagbag.dags["lakehouse_marts"].timetable.asset_condition.objects}
    (pipeline,) = dagbag.dags["lakehouse_incremental"].tasks
    assert triggers == {"gold.ohlcv_1m", "gold.fills_execution"}  # the dbt sources (analytics/models/staging)
    assert triggers <= {a.name for a in pipeline.outlets}


def test_only_jobs_that_need_it_run_in_a_custom_image():
    stock = batch_spec(CFG, "r", "pipeline", [], ttl_seconds=60)
    marts = batch_spec(CFG, "r", "marts", [], ttl_seconds=60, container_image="us-central1-docker.pkg.dev/p/i/marts:1")
    assert "container_image" not in stock["runtime_config"]
    assert marts["runtime_config"]["container_image"] == "us-central1-docker.pkg.dev/p/i/marts:1"
    assert marts["runtime_config"]["version"] == CFG["spark_runtime_version"]


def test_batch_ids_are_valid_and_unique():
    now = datetime(2026, 12, 10, 7, 30, tzinfo=UTC)
    a, b = batch_id("stream_bronze", now), batch_id("stream_bronze", now)
    assert a != b
    assert a.startswith("stream-bronze-20261210-073000-")
    assert len(a) <= 63
    assert a == a.lower()


def test_pipeline_gets_the_pii_secret_name_and_jdbc_jars_only_with_cdc():
    secret = "projects/p/secrets/lake-pii-key/versions/latest"
    cfg = {"pii_key_secret": secret, "lineage_parent": "projects/p/locations/us-central1", "source_jdbc_url": ""}
    off = pipeline_properties(cfg)
    assert off == {
        "spark.dataproc.driverEnv.LAKEHOUSE_PII_KEY_SECRET": secret,
        "spark.dataproc.driverEnv.LAKEHOUSE_LINEAGE_PARENT": "projects/p/locations/us-central1",
    }
    on = pipeline_properties(cfg | {"source_jdbc_url": "jdbc:postgresql:///trading?x"})
    assert "postgres-socket-factory" in on["spark.jars.packages"]
