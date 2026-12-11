"""bronze -> silver -> gold (audit branch) -> data quality -> publish to main, every 30 minutes.

One Spark batch runs all three stages (see lakehouse/pipeline.py for why). The task fails, and the
Composer alert fires, when the batch fails or a blocking DQ check keeps gold from publishing. On success it
updates the published gold tables as Airflow Assets, which is what event-scheduled data products wait for.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from common.assets import asset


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
    # Outlets are emitted only when the task succeeds, i.e. when both products published.
    @task(execution_timeout=timedelta(minutes=40), outlets=[asset("gold.ohlcv_1m"), asset("gold.fills_execution")])
    def run_pipeline() -> str:
        from common.lakehouse import load_config, pipeline_properties, run_spark

        cfg = load_config()
        args = ["--window-hours", "3", "--max-lag-minutes", "40"]
        if cfg["source_jdbc_url"]:  # empty unless the trading source is deployed (cdc_enabled)
            args += ["--source-jdbc-url", cfg["source_jdbc_url"]]
        return run_spark("pipeline", args, ttl_seconds=40 * 60, extra=pipeline_properties(cfg))

    run_pipeline()


lakehouse_incremental()
