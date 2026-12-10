"""The incremental pipeline in one Spark batch: both data products, each audited and published on its own.

  market:  bronze trades -> silver trades -> gold bars (audit) -> DQ -> publish bars
  trading: bronze CDC -> silver trading tables -> erasure -> gold fills_execution (audit, joins the audited bars)
           -> DQ incl. reconciliation against the trading database -> publish fills

Each serverless batch pays ~1-2 minutes of startup and a one-minute billing minimum, so running every stage in
one session is far cheaper than a batch per stage. The stages stay separate modules, so splitting them into
separate Airflow tasks later is a DAG change only. A failed audit blocks only its own data product.
"""

import argparse
import os
import sys

from lakehouse import cdc, cli, dq, erasure, gold, silver, trading_dq, trading_gold
from lakehouse.dq import Window
from lakehouse.log import log
from lakehouse.secrets import access_secret, pii_key

SOURCE_PASSWORD_SECRET_ENV = "LAKEHOUSE_SOURCE_PASSWORD_SECRET"  # noqa: S105 (env var name)


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--window-hours", type=int, default=3)
        p.add_argument("--max-lag-minutes", type=float, default=20)
        p.add_argument("--source-jdbc-url", default="", help="trading database, for reconciliation; empty skips it")
        p.add_argument("--source-user", default="lakehouse_reader")

    args = cli.parse(configure=configure)
    e = args.extra
    spark, tables = cli.session("incremental_pipeline", args.catalog)

    silver.run(spark, tables, args.checkpoint_root)
    cdc.run(spark, tables, args.checkpoint_root, pii_key())
    erasure.run(spark, tables)  # after the CDC apply, so its reader has consumed what is deleted
    gold.run(spark, tables, args.checkpoint_root)
    market_ok = dq.run(spark, tables, e.window_hours, e.max_lag_minutes)
    log("stage_done", {"stage": "market", "published": market_ok})

    trading_gold.run(spark, tables)
    source = None
    if e.source_jdbc_url:
        password = access_secret(os.environ[SOURCE_PASSWORD_SECRET_ENV])
        source = trading_dq.jdbc_source(spark, e.source_jdbc_url, e.source_user, password)
    trading_ok = trading_dq.audit_and_publish(
        spark, tables, Window.ending_now(e.window_hours), source, e.max_lag_minutes
    )
    log("stage_done", {"stage": "trading", "published": trading_ok})
    sys.exit(0 if market_ok and trading_ok else 1)


if __name__ == "__main__":
    main()
