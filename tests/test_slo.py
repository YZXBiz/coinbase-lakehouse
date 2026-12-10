"""SLOs: error budgets and multi-window burn-rate alerts, from the DQ history."""

from datetime import UTC, datetime, timedelta

import pytest
from pyspark.sql import SparkSession

from lakehouse import dq, slo
from lakehouse.dq import CheckResult, Severity
from lakehouse.slo import Alert, Run, Slo
from lakehouse.tables import Tables

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC).replace(tzinfo=None)  # the lake stores naive UTC
FRESHNESS = Slo("freshness", "market-data", 0.95, ("silver_freshness",), "test")
PRIVACY = Slo("privacy", "trading", 0.999, ("pii_leak",), "test")


def history(bad_at_hours_ago: set[float], hours: float = 7 * 24) -> list[Run]:
    """A run every 30 minutes for `hours`, bad at the given ages."""
    ages = [i / 2 for i in range(int(hours * 2))]
    return [Run(NOW - timedelta(hours=a), a not in bad_at_hours_ago) for a in ages]


def test_a_clean_week_leaves_the_budget_untouched():
    status = slo.evaluate(FRESHNESS, history(set()), NOW)
    assert (status.runs, status.bad_runs, status.sli, status.budget_remaining, status.alert) == (336, 0, 1.0, 1.0, None)


def test_one_bad_run_spends_a_little_budget_and_alerts_nobody():
    status = slo.evaluate(FRESHNESS, history({30}), NOW)
    assert status.bad_runs == 1
    assert status.budget_remaining == pytest.approx(1 - (1 / 336) / 0.05)  # 0.94: 6% of the week's budget
    assert status.alert is None


def test_a_sustained_outage_pages():
    # 3 hours bad, still bad now: 6 of 12 runs in 6h (burn 10), 2 of 2 in the last hour (burn 20).
    status = slo.evaluate(FRESHNESS, history({a / 2 for a in range(6)}), NOW)
    rates = status.burn_rates
    assert rates[timedelta(hours=6)] == pytest.approx(10)
    assert rates[timedelta(hours=1)] == pytest.approx(20)
    assert status.alert is Alert.PAGE


def test_a_fixed_outage_stops_paging_though_the_long_window_still_burns():
    # The same 3 bad hours, but they ended 2 hours ago: the 6h window still burns, the 1h window is clean.
    status = slo.evaluate(FRESHNESS, history({2 + a / 2 for a in range(6)}), NOW)
    assert status.burn_rates[timedelta(hours=6)] == pytest.approx(10)
    assert status.burn_rates[timedelta(hours=1)] == 0
    assert status.burn_rates[timedelta(days=3)] == pytest.approx(6 / 144 / 0.05)  # 0.83: not on track to run out
    assert status.alert is None


def test_a_slow_leak_files_a_ticket_not_a_page():
    # One bad run every 6 hours for 3 days, the latest 3 hours ago: 12 of 144 runs in 3d (burn 1.67), 1 of 12 in 6h.
    status = slo.evaluate(FRESHNESS, history({3 + 6 * k for k in range(12)}), NOW)
    assert status.burn_rates[timedelta(days=3)] == pytest.approx(12 / 144 / 0.05)
    assert status.alert is Alert.TICKET


def test_a_single_privacy_failure_pages():
    status = slo.evaluate(PRIVACY, history({0}), NOW)
    assert status.alert is Alert.PAGE


def test_no_runs_is_unknown_not_perfect():
    status = slo.evaluate(FRESHNESS, [], NOW)
    assert (status.runs, status.sli, status.budget_remaining, status.alert) == (0, None, None, None)


@pytest.mark.spark
def test_slis_come_from_dq_history_and_every_evaluation_is_recorded(lake: tuple[SparkSession, Tables, str]):
    spark, t, _ = lake
    fresh = CheckResult("silver_freshness", t.silver, Severity.ERROR, True, 1.0, 20.0, {})
    stale = CheckResult("silver_freshness", t.silver, Severity.ERROR, False, 90.0, 20.0, {})
    unrelated = CheckResult("silver_unique_trade", t.silver, Severity.ERROR, False, 1.0, 0.0, {})
    for run_id, results in (("r1", [fresh]), ("r2", [stale, unrelated]), ("r3", [fresh, unrelated])):
        dq.record(spark, t, run_id, results)

    latest = spark.sql(f"SELECT max(checked_at) FROM {t.dq_results}").first()
    assert latest is not None
    now = latest[0] + timedelta(seconds=1)
    statuses = {s.slo.name: s for s in slo.run(spark, t, now)}

    assert (statuses["market_freshness"].runs, statuses["market_freshness"].bad_runs) == (3, 1)
    assert (statuses["market_correctness"].runs, statuses["market_correctness"].bad_runs) == (2, 2)
    assert statuses["trading_reconciliation"].runs == 0  # no run recorded its checks: unknown
    recorded = spark.table(t.slo_status).collect()
    assert sorted(r["slo"] for r in recorded) == sorted(s.name for s in slo.SLOS)


def test_every_slo_is_documented_with_its_target():
    from pathlib import Path

    doc = (Path(__file__).parent.parent / "docs" / "slos.md").read_text()
    for s in slo.SLOS:
        assert f"| `{s.name}` | {s.data_product} | {s.target * 100:g}% |" in doc, s.name
