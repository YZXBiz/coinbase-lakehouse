"""Self-healing: fill trade_id gaps from Coinbase's REST API, hourly (also triggerable by hand).

Gaps are routine, not exceptional: the live run lost trades on a websocket reconnect and again during a
Cloud Run revision rollout (the old instance stopped before the new one subscribed). The job is idempotent
and writes nothing when there are no gaps, so running it on a schedule turns recovery into a non-event.
The next lakehouse_incremental run carries the rows through silver and gold, and the reconciliation check
confirms the bars include them.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, task


@dag(
    schedule=timedelta(hours=1),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "recovery"],
    params={"hours": Param(3, type="integer", minimum=1, maximum=168, description="How far back to look for gaps")},
)
def lakehouse_backfill() -> None:
    @task(execution_timeout=timedelta(hours=1))
    def backfill(params: dict[str, int] | None = None) -> str:
        from common.lakehouse import run_spark

        hours = (params or {}).get("hours", 3)
        return run_spark("backfill", ["--hours", str(hours)], ttl_seconds=3600)

    backfill()


lakehouse_backfill()
