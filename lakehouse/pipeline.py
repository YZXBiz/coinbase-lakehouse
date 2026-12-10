"""silver -> gold -> DQ/publish in one Spark batch.

Each serverless batch pays ~1-2 minutes of startup and a one-minute billing minimum, so running the three
incremental stages in one session costs a third of three separate batches. The stages stay separate modules,
so splitting them into separate Airflow tasks later is a DAG change only.
"""

import argparse
import sys

from lakehouse import cli, dq, gold, silver
from lakehouse.log import log


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--window-hours", type=int, default=3)
        p.add_argument("--max-lag-minutes", type=float, default=20)

    args = cli.parse(configure=configure)
    spark, tables = cli.session("incremental_pipeline", args.catalog)
    silver.run(spark, tables, args.checkpoint_root)
    log("stage_done", {"stage": "silver"})
    gold.run(spark, tables, args.checkpoint_root)
    log("stage_done", {"stage": "gold"})
    ok = dq.run(spark, tables, args.extra.window_hours, args.extra.max_lag_minutes)
    log("stage_done", {"stage": "dq_publish", "published": ok})
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
