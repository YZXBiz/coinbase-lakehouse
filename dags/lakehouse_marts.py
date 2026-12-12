"""dbt analyst marts, rebuilt whenever the pipeline publishes the gold tables they read.

The batch runs in the marts container image (analytics/Dockerfile): the stock Spark runtime has no dbt. The
marts publish as a set or not at all (lakehouse/marts.py), so a failed dbt test leaves yesterday's marts live.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.sdk.definitions.asset import AssetAll
from airflow.sdk.exceptions import AirflowSkipException
from common.assets import asset


@dag(
    # Both are outlets of the same pipeline task, so they are published together: one run per publish.
    schedule=AssetAll(asset("gold.ohlcv_1m"), asset("gold.fills_execution")),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "analytics"],
)
def lakehouse_marts() -> None:
    @task(retries=1, retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=30))
    def build_marts() -> str:
        from common.lakehouse import load_config, run_spark

        cfg = load_config()
        if not cfg.get("marts_image"):
            raise AirflowSkipException("no marts image deployed (make marts-image)")
        return run_spark("marts", ["--project", "/opt/analytics"], ttl_seconds=1800, image=cfg["marts_image"])

    build_marts()


lakehouse_marts()
