"""Service level objectives for the data products, with error budgets and multi-window burn-rate alerts.

The SLIs come from ops.dq_results, which records every check of every run: a run is good for an SLO when all of
that SLO's checks passed in it. Each pipeline run evaluates every SLO over the last 7 days, appends the result to
ops.slo_status and logs it; Cloud Monitoring alerts on the logged alert level.

Burn rate = the window's bad-run fraction / the error budget (1 - target). At burn rate 1 the budget runs out
exactly at the end of the 7-day window; at 6 it is gone in 28 hours. An alert needs a long and a short window
over the threshold: the long window proves it is sustained, the short one that it is still happening, so an alert
clears soon after the cause is fixed. The pipeline runs every 30 minutes, so the shortest window is an hour.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.log import log
from lakehouse.tables import COMMON_PROPERTIES, Tables

WINDOW = timedelta(days=7)


class Alert(StrEnum):
    PAGE = "page"  # someone acts now
    TICKET = "ticket"  # someone acts this week


@dataclass(frozen=True, slots=True)
class BurnRule:
    alert: Alert
    long: timedelta
    short: timedelta
    burn_rate: float


RULES = (
    BurnRule(Alert.PAGE, long=timedelta(hours=6), short=timedelta(hours=1), burn_rate=6),
    BurnRule(Alert.TICKET, long=timedelta(days=3), short=timedelta(hours=6), burn_rate=1),
)


@dataclass(frozen=True, slots=True)
class Slo:
    name: str
    data_product: str
    target: float  # fraction of runs that must be good
    checks: tuple[str, ...]  # DQ checks that must all pass in a run for it to count as good
    description: str
    runs: str = ""  # only runs whose run_id starts with this; products share rule names when copied


SLOS = (
    Slo("market_freshness", "market-data", 0.95, ("silver_freshness",),
        "Trades reach silver within the run's lag threshold."),
    Slo("market_correctness", "market-data", 0.98, ("silver_unique_trade", "gold_bar_sanity", "gold_reconciles_silver"),
        "Bars are publishable: unique trades, sane bars, gold reconciles with silver."),
    Slo("trading_reconciliation", "trading", 0.98,
        ("cdc_accounts_missing_or_stale", "cdc_orders_missing_or_stale", "cdc_fills_missing_or_stale"),
        "Silver holds every settled source row at its latest version."),
    Slo("privacy", "trading", 0.999, ("pii_leak", "erasure_overdue"),
        "No personal data in published tables, no erasure past its deadline. Any failure pages."),
)  # fmt: skip


@dataclass(frozen=True, slots=True)
class Run:
    finished_at: datetime
    good: bool


@dataclass(frozen=True, slots=True)
class Status:
    slo: Slo
    evaluated_at: datetime
    runs: int
    bad_runs: int
    sli: float | None  # None: no runs in the window, which is unknown, not 100%
    budget_remaining: float | None  # 1 = untouched, 0 = spent, negative = overspent
    burn_rates: dict[timedelta, float | None]
    alert: Alert | None


def burn_rate(runs: Sequence[Run], slo: Slo, now: datetime, window: timedelta) -> float | None:
    recent = [r for r in runs if now - window < r.finished_at <= now]
    if not recent:
        return None
    return sum(not r.good for r in recent) / len(recent) / (1 - slo.target)


def evaluate(slo: Slo, runs: Sequence[Run], now: datetime) -> Status:
    """Pure: the SLI, budget, burn rates and alert of one SLO at `now`, from its runs."""
    in_window = [r for r in runs if now - WINDOW < r.finished_at <= now]
    bad = sum(not r.good for r in in_window)
    windows = sorted({w for rule in RULES for w in (rule.long, rule.short)})
    rates = {w: burn_rate(runs, slo, now, w) for w in windows}

    def fires(rule: BurnRule) -> bool:
        long, short = rates[rule.long], rates[rule.short]
        return long is not None and short is not None and long >= rule.burn_rate and short >= rule.burn_rate

    alert = next((rule.alert for rule in RULES if fires(rule)), None)
    if not in_window:
        return Status(slo, now, 0, 0, None, None, rates, alert)
    return Status(slo, now, len(in_window), bad, 1 - bad / len(in_window),
                  1 - (bad / len(in_window)) / (1 - slo.target), rates, alert)  # fmt: skip


def runs_of(spark: SparkSession, t: Tables, slo: Slo, now: datetime) -> list[Run]:
    """One row per pipeline run that recorded any of the SLO's checks: good when they all passed."""
    rows = (
        spark.table(t.dq_results)
        .where(F.col("check_name").isin(*slo.checks) & (F.col("checked_at") > F.lit(now - WINDOW)))
        .where(F.col("run_id").startswith(slo.runs))
        .groupBy("run_id")
        .agg(F.max("checked_at").alias("finished_at"), F.min(F.col("passed").cast("int")).alias("good"))
        .collect()
    )
    return [Run(r["finished_at"], bool(r["good"])) for r in rows]


def ensure_slo_status(spark: SparkSession, t: Tables) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.slo_status} (
            evaluated_at     TIMESTAMP NOT NULL,
            slo              STRING    NOT NULL,
            data_product     STRING    NOT NULL,
            target           DOUBLE    NOT NULL,
            window_runs      BIGINT    NOT NULL COMMENT 'runs in the 7-day window',
            bad_runs         BIGINT    NOT NULL,
            sli              DOUBLE             COMMENT 'good fraction; null when the window has no runs',
            budget_remaining DOUBLE             COMMENT '1 untouched, 0 spent, negative overspent',
            burn_rate_1h     DOUBLE,
            burn_rate_6h     DOUBLE,
            burn_rate_3d     DOUBLE,
            alert            STRING             COMMENT 'page, ticket or null'
        ) USING iceberg
        PARTITIONED BY (days(evaluated_at))
        COMMENT 'Every SLO evaluation: SLI, error budget, burn rates, alert.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)


def record(spark: SparkSession, t: Tables, statuses: Iterable[Status]) -> None:
    rows = []
    for s in statuses:
        rates = {f"burn_rate_{_label(w)}": r for w, r in s.burn_rates.items()}
        fields = {"slo": s.slo.name, "data_product": s.slo.data_product, "target": s.slo.target, "runs": s.runs,
                  "bad_runs": s.bad_runs, "sli": s.sli, "budget_remaining": s.budget_remaining, **rates,
                  "alert": None if s.alert is None else s.alert.value}  # fmt: skip
        log("slo_status", fields, {Alert.PAGE: "ERROR", Alert.TICKET: "WARNING", None: "INFO"}[s.alert])
        rows.append((s.evaluated_at, s.slo.name, s.slo.data_product, s.slo.target, s.runs, s.bad_runs, s.sli,
                     s.budget_remaining, rates["burn_rate_1h"], rates["burn_rate_6h"], rates["burn_rate_3d"],
                     fields["alert"]))  # fmt: skip
    spark.createDataFrame(rows, spark.table(t.slo_status).schema).writeTo(t.slo_status).append()


def _label(window: timedelta) -> str:
    hours = int(window.total_seconds() // 3600)
    return f"{hours // 24}d" if hours % 24 == 0 else f"{hours}h"


def run(spark: SparkSession, t: Tables, now: datetime) -> list[Status]:
    statuses = [evaluate(slo, runs_of(spark, t, slo, now), now) for slo in SLOS]
    record(spark, t, statuses)
    return statuses
