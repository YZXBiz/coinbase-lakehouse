"""Data quality checks, then publish: the "audit" and "publish" of write-audit-publish.

Every check result is appended to ops.dq_results (history) and logged (alerting). If any error-severity
check fails, gold's main branch is left on its last good snapshot and the job exits non-zero.
"""

import argparse
import json
import sys
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from pyspark.sql import Row, SparkSession

from lakehouse import cli
from lakehouse.log import log
from lakehouse.tables import AUDIT_BRANCH, Tables


class Severity(StrEnum):
    ERROR = "error"  # blocks publishing
    WARN = "warn"  # alerts only


@dataclass(frozen=True, slots=True)
class CheckResult:
    check_name: str
    table_name: str
    severity: Severity
    passed: bool
    observed: float | None
    threshold: float | None
    details: dict[str, object]


@dataclass(frozen=True, slots=True)
class Window:
    """Checks look at recent data only: bars are complete once their minute is `settle` old."""

    start: datetime
    settled: datetime
    now: datetime

    @classmethod
    def ending_now(cls, hours: int, settle_minutes: int = 5) -> "Window":
        now = datetime.now(UTC).replace(tzinfo=None, second=0, microsecond=0)
        return cls(start=now - timedelta(hours=hours), settled=now - timedelta(minutes=settle_minutes), now=now)

    def sql(self, column: str) -> str:
        return f"{column} >= TIMESTAMP '{self.start}' AND {column} < TIMESTAMP '{self.settled}'"


def _one(spark: SparkSession, query: str) -> Row:
    row = spark.sql(query).first()
    if row is None:
        raise RuntimeError(f"query returned no rows: {query}")
    return row


def freshness(spark: SparkSession, t: Tables, w: Window, max_lag_minutes: float) -> CheckResult:
    row = _one(spark, f"SELECT max(ingested_at) AS latest FROM {t.silver}")
    if row["latest"] is None:
        # Cold start: a brand-new stack has no data until the stream's first commit. Warn rather than block;
        # an ingester that never delivers is caught by the "ingester silent" alert instead.
        return CheckResult(
            "silver_freshness", t.silver, Severity.WARN, False, None, max_lag_minutes, {"reason": "no data yet"}
        )
    # The real clock, not w.now: the window is truncated to the minute, which would make the lag negative.
    lag = (datetime.now(UTC).replace(tzinfo=None) - row["latest"]).total_seconds() / 60
    return CheckResult(
        "silver_freshness", t.silver, Severity.ERROR, lag <= max_lag_minutes, lag, max_lag_minutes,
        {"latest_ingested_at": row["latest"]},
    )  # fmt: skip


def unique_trades(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    row = _one(
        spark,
        f"""
        SELECT count(*) AS dupes FROM (
            SELECT product_id, trade_id FROM {t.silver} WHERE {w.sql("traded_at")}
            GROUP BY 1, 2 HAVING count(*) > 1)
    """,
    )
    return CheckResult("silver_unique_trade", t.silver, Severity.ERROR, row["dupes"] == 0, row["dupes"], 0, {})


def trade_id_continuity(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    """Coinbase trade_ids are sequential per product, so missing ids are trades we never received."""
    rows = spark.sql(f"""
        SELECT product_id, max(trade_id) - min(trade_id) + 1 - count(DISTINCT trade_id) AS missing
        FROM {t.silver} WHERE {w.sql("traded_at")} GROUP BY 1
    """).collect()
    missing = {r["product_id"]: r["missing"] for r in rows if r["missing"] > 0}
    total = sum(missing.values())
    return CheckResult(
        "silver_trade_id_continuity", t.silver, Severity.WARN, total == 0, total, 0,
        {"missing_by_product": missing, "remedy": "trigger the lakehouse_backfill DAG"},
    )  # fmt: skip


def gold_reconciles(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    """Every settled trade is counted in exactly one bar, and volumes add up to the trade sizes."""
    row = _one(
        spark,
        f"""
        SELECT s.n AS silver_trades, g.n AS gold_trades, s.v AS silver_volume, g.v AS gold_volume
        FROM (SELECT count(*) AS n, coalesce(sum(size), 0) AS v FROM {t.silver} WHERE {w.sql("traded_at")}) s
        CROSS JOIN (
            SELECT coalesce(sum(trade_count), 0) AS n, coalesce(sum(volume), 0) AS v
            FROM {t.gold} VERSION AS OF '{AUDIT_BRANCH}' WHERE {w.sql("minute")}) g
    """,
    )
    diff = abs(row["silver_trades"] - row["gold_trades"])
    ok = diff == 0 and row["silver_volume"] == row["gold_volume"]
    return CheckResult(
        "gold_reconciles_silver", t.gold, Severity.ERROR, ok, diff, 0,
        {k: str(row[k]) for k in ("silver_trades", "gold_trades", "silver_volume", "gold_volume")},
    )  # fmt: skip


def bar_sanity(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    row = _one(
        spark,
        f"""
        SELECT count(*) AS bad FROM {t.gold} VERSION AS OF '{AUDIT_BRANCH}'
        WHERE {w.sql("minute")}
          AND NOT (low <= least(open, close) AND high >= greatest(open, close) AND volume > 0 AND trade_count > 0
                   AND vwap BETWEEN low AND high)
    """,
    )
    return CheckResult("gold_bar_sanity", t.gold, Severity.ERROR, row["bad"] == 0, row["bad"], 0, {})


def quarantine_rate(spark: SparkSession, t: Tables, w: Window, max_rate: float) -> CheckResult:
    row = _one(
        spark,
        f"""
        SELECT (SELECT count(*) FROM {t.quarantine} WHERE {w.sql("ingested_at")}) AS bad,
               (SELECT count(*) FROM {t.silver} WHERE {w.sql("ingested_at")}) AS good
    """,
    )
    total = row["bad"] + row["good"]
    rate = row["bad"] / total if total else 0.0
    return CheckResult("silver_quarantine_rate", t.quarantine, Severity.WARN, rate <= max_rate, rate, max_rate, {})


def run_checks(spark: SparkSession, t: Tables, w: Window, max_lag_minutes: float) -> list[CheckResult]:
    checks: list[Callable[[], CheckResult]] = [
        lambda: freshness(spark, t, w, max_lag_minutes),
        lambda: unique_trades(spark, t, w),
        lambda: trade_id_continuity(spark, t, w),
        lambda: gold_reconciles(spark, t, w),
        lambda: bar_sanity(spark, t, w),
        lambda: quarantine_rate(spark, t, w, max_rate=0.01),
    ]
    return [check() for check in checks]


def record(spark: SparkSession, t: Tables, run_id: str, results: list[CheckResult]) -> None:
    checked_at = datetime.now(UTC).replace(tzinfo=None)
    for r in results:
        log(
            "dq_check",
            # "severity" is reserved for the log entry's own level, so the check's severity gets its own key
            {"run_id": run_id, "check": r.check_name, "check_severity": r.severity.value, "passed": r.passed,
             "observed": r.observed, "threshold": r.threshold, "details": r.details},
            "INFO" if r.passed else ("ERROR" if r.severity is Severity.ERROR else "WARNING"),
        )  # fmt: skip
    rows = [
        (run_id, checked_at, r.check_name, r.table_name, r.severity.value, r.passed,
         None if r.observed is None else float(r.observed),
         None if r.threshold is None else float(r.threshold), json.dumps(r.details, default=str))
        for r in results
    ]  # fmt: skip
    spark.createDataFrame(rows, spark.table(t.dq_results).schema).writeTo(t.dq_results).append()


def publish(spark: SparkSession, t: Tables, table: str | None = None) -> str | None:
    """Fast-forward main to the audited branch (gold bars unless another WAP table is named).
    Returns the published snapshot id, None if there was nothing new."""
    table = table or t.gold
    refs = {r["name"]: r["snapshot_id"] for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()}
    if refs.get("main") == refs[AUDIT_BRANCH]:
        return None
    spark.sql(f"CALL {t.catalog}.system.fast_forward('{t.short(table)}', 'main', '{AUDIT_BRANCH}')")
    return str(refs[AUDIT_BRANCH])


def run(spark: SparkSession, t: Tables, window_hours: int, max_lag_minutes: float) -> bool:
    return audit_and_publish(spark, t, [Window.ending_now(window_hours)], max_lag_minutes)


def audit_and_publish(spark: SparkSession, t: Tables, windows: list[Window], max_lag_minutes: float) -> bool:
    """Check every window on the audit branch; fast-forward gold main only if no blocking check failed.

    Publishing moves *all* of audit to main, so the windows must cover everything that is unpublished:
    a reprocess passes its own range plus the regular recent window.
    """
    run_id = str(uuid.uuid4())
    results = [r for w in windows for r in run_checks(spark, t, w, max_lag_minutes)]
    record(spark, t, run_id, results)
    blocking = [r.check_name for r in results if not r.passed and r.severity is Severity.ERROR]
    if blocking:
        log("publish_blocked", {"run_id": run_id, "failed_checks": blocking}, "ERROR")
        return False
    log("published", {"run_id": run_id, "snapshot_id": publish(spark, t)})
    return True


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--window-hours", type=int, default=3)
        p.add_argument("--max-lag-minutes", type=float, default=20)

    args = cli.parse(configure=configure)
    spark, tables = cli.session("dq_publish", args.catalog)
    ok = run(spark, tables, args.extra.window_hours, args.extra.max_lag_minutes)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
