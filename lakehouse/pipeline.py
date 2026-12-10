"""The incremental pipeline in one Spark batch: both data products, each audited and published on its own.

  market:  bronze trades -> silver trades -> gold bars (audit) -> DQ -> publish bars
  trading: bronze CDC -> silver trading tables -> erasure -> gold fills_execution (audit, joins the audited bars)
           -> DQ incl. reconciliation against the trading database -> publish fills
  then:    SLO evaluation of every data product from the DQ history (error budgets, burn-rate alerts)

Each serverless batch pays ~1-2 minutes of startup and a one-minute billing minimum, so running every stage in
one session is far cheaper than a batch per stage. The stages stay separate modules, so splitting them into
separate Airflow tasks later is a DAG change only. A failed audit blocks only its own data product.
"""

import argparse
import sys
from contextlib import AbstractContextManager
from datetime import UTC, datetime

from lakehouse import cdc, cli, dq, erasure, gold, lineage, silver, slo, trading_dq, trading_gold
from lakehouse.dq import Window
from lakehouse.log import log
from lakehouse.secrets import pii_key


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--window-hours", type=int, default=3)
        p.add_argument("--max-lag-minutes", type=float, default=20)
        p.add_argument("--source-jdbc-url", default="", help="trading database, for reconciliation; empty skips it")

    args = cli.parse(configure=configure)
    e = args.extra
    spark, tables = cli.session("incremental_pipeline", args.catalog)

    def tracked(job: str) -> AbstractContextManager[None]:
        return lineage.tracked(spark, tables, job)

    with tracked("silver"):
        silver.run(spark, tables, args.checkpoint_root)
    with tracked("silver_cdc"):
        cdc.run(spark, tables, args.checkpoint_root, pii_key())
    with tracked("erasure"):
        erasure.run(spark, tables)  # after the CDC apply, so its reader has consumed what is deleted
    with tracked("gold"):
        gold.run(spark, tables, args.checkpoint_root)
    with tracked("market_dq"):
        market_ok = dq.run(spark, tables, e.window_hours, e.max_lag_minutes)
    log("stage_done", {"stage": "market", "published": market_ok})

    with tracked("trading_gold"):
        trading_gold.run(spark, tables)
    with tracked("trading_dq"):
        source = trading_dq.jdbc_source(spark, e.source_jdbc_url) if e.source_jdbc_url else None
        trading_ok = trading_dq.audit_and_publish(
            spark, tables, Window.ending_now(e.window_hours), source, e.max_lag_minutes
        )
    log("stage_done", {"stage": "trading", "published": trading_ok})

    with tracked("slo"):  # also after a blocked publish: that run is exactly what the error budget counts
        slo.run(spark, tables, datetime.now(UTC).replace(tzinfo=None))
    sys.exit(0 if market_ok and trading_ok else 1)


if __name__ == "__main__":
    main()
