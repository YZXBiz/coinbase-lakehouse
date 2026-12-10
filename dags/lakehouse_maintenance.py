"""Daily Iceberg maintenance: compaction, manifest rewrite, snapshot expiry, orphan cleanup, bronze retention."""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    schedule="0 3 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "maintenance"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
)
def lakehouse_maintenance() -> None:
    @task(execution_timeout=timedelta(hours=1))
    def maintain() -> str:
        from common.lakehouse import run_spark

        return run_spark("maintenance", ["--snapshot-days", "3", "--bronze-days", "30"], ttl_seconds=3600)

    maintain()


lakehouse_maintenance()
