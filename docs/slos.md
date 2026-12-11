# Service level objectives

What each data product promises, how much failure that leaves room for, and when someone is told. Defined in
`lakehouse/slo.py`; evaluated at the end of every pipeline run; history in `ops.slo_status`
([`queries/slo_status.sql`](queries/slo_status.sql) shows the current state).

## The SLOs

The SLIs are measured per pipeline run from `ops.dq_results`: a run is good for an SLO when every check listed
passed in it. Window: the last 7 days (about 336 runs at one every 30 minutes).

| SLO | Data product | Target | Good run: these checks all passed | Error budget per week |
|---|---|---|---|---|
| `market_freshness` | market-data | 95% | `silver_freshness` | ~17 runs |
| `market_correctness` | market-data | 98% | `silver_unique_trade`, `gold_bar_sanity`, `gold_reconciles_silver` | ~7 runs |
| `trading_reconciliation` | trading | 98% | `cdc_{accounts,orders,fills}_missing_or_stale` | ~7 runs |
| `privacy` | trading | 99.9% | `pii_leak`, `erasure_overdue` | none: any failure pages |

The targets follow from what a failure costs. A stale run delays bars by 30 minutes and heals on its own; a
correctness failure blocks publishing, so consumers keep the last good data; a privacy failure is never acceptable.

## Error budgets and alerts

Burn rate = the bad-run fraction in a window / the error budget (1 − target). At 1 the budget lasts exactly the
7 days; at 6 it is gone in about 28 hours.

| Alert | Fires when | Means |
|---|---|---|
| page | burn rate ≥ 6 over the last 6 hours **and** the last hour | sustained and still happening: act now |
| ticket | burn rate ≥ 1 over the last 3 days **and** the last 6 hours | the budget will not last the week: act this week |

Two windows per alert: the long one proves the problem is sustained (one bad run in a quiet week does not page),
the short one proves it is still happening, so the alert clears soon after the fix instead of hours later. With
a run every 30 minutes, an hour is the shortest window that holds more than one run.

Every evaluation is logged as an `slo_status` event; a log-based metric counts those with an alert, and two
Cloud Monitoring policies (`infra/monitoring.tf`) notify. **A null SLI is not good news:** it means no run
recorded the SLO's checks for 7 days: either the pipeline is down (the Airflow failure alert covers that) or
the checks are not configured. `trading_reconciliation` is always null on a stack without the trading source
(`CDC=false`), because reconciliation runs only when the pipeline gets `--source-jdbc-url`.

## Limits

- Run-based SLIs count runs, not minutes: a run that is stale for 25 of its 30 minutes and then catches up counts
  as good. Finer freshness would need a probe outside the pipeline.
- The SLIs reuse the DQ checks, so an SLO is only as strict as its checks' thresholds.
