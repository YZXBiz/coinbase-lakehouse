"""Manual only: rebuild silver and gold for a date range from bronze, after a transform logic fix.

Trigger with params, e.g. {"start": "2026-12-08", "end": "2026-12-10"} (end exclusive). Gold main is
republished only if the data quality checks pass over the rebuilt range. Pause lakehouse_incremental while
this runs if the range includes today, so the two do not race on the same rows.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, task

DATE = r"^\d{4}-\d{2}-\d{2}$"


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "recovery"],
    params={
        "start": Param("2026-01-01", type="string", pattern=DATE, description="First day (inclusive)"),
        "end": Param("2026-01-02", type="string", pattern=DATE, description="Last day (exclusive)"),
    },
)
def lakehouse_reprocess() -> None:
    @task(execution_timeout=timedelta(hours=2))
    def reprocess(params: dict[str, str] | None = None) -> str:
        from common.lakehouse import run_spark

        p = params or {}
        return run_spark("reprocess", ["--start", p["start"], "--end", p["end"]], ttl_seconds=7200)

    reprocess()


lakehouse_reprocess()
