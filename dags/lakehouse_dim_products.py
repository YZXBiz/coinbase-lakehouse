"""Daily snapshot of Coinbase's product catalogue into the SCD2 product dimension (silver.dim_products).

Re-running a day is harmless: an unchanged catalogue produces no new versions.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    schedule="30 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "modeling"],
)
def lakehouse_dim_products() -> None:
    @task(retries=2, retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=30))
    def snapshot_products() -> str:
        from common.lakehouse import run_spark

        return run_spark("dim_products", [], ttl_seconds=1800)

    snapshot_products()


lakehouse_dim_products()
