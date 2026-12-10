"""bronze -> silver -> gold (audit branch) -> data quality -> publish to main, every 30 minutes.

One Spark batch runs all three stages (see lakehouse/pipeline.py for why). The task fails, and the
Composer alert fires, when the batch fails or a blocking DQ check keeps gold from publishing.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    schedule=timedelta(minutes=30),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,  # incremental stages share checkpoints: two concurrent runs would race
    tags=["lakehouse", "batch"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    dagrun_timeout=timedelta(minutes=45),
)
def lakehouse_incremental() -> None:
    @task(execution_timeout=timedelta(minutes=40))
    def run_pipeline() -> str:
        from common.lakehouse import run_spark

        return run_spark("pipeline", ["--window-hours", "3", "--max-lag-minutes", "40"], ttl_seconds=40 * 60)

    run_pipeline()


lakehouse_incremental()
