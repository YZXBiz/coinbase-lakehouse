"""Rebuild silver and gold for a date range from bronze, e.g. after fixing a bug in the transform logic.

Incremental jobs only ever see *new* data, so a logic change needs a separate path that recomputes history.
Because bronze keeps the raw payloads, any day still inside bronze retention (30 days) can be rebuilt:

  1. re-parse every bronze row ingested since the range began (a backfill can land trades days later)
  2. refuse to continue if silver holds trades in the range that bronze can no longer produce (retention
     expired, or bronze was edited): rebuilding would silently delete them
  3. atomically replace exactly the rows of the range in silver (one Iceberg commit: delete + insert)
  4. recompute the range's bars onto gold's audit branch the same way
  5. run the data quality checks over the range *and* the regular recent window (publishing moves all of
     audit to main, including anything the regular pipeline left unpublished), and publish only if both pass

Silver's commit is an "overwrite" snapshot, which the incremental gold reader is configured to skip, so the
regular pipeline does not re-process what this job rewrote. (If the range held no rows before, Iceberg
records the commit as an "append" and gold re-reads it, which is harmless: gold recomputes whole minutes
from silver, so the result is the same.)
"""

import argparse
import sys
from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import cli, dq
from lakehouse.log import log
from lakehouse.tables import AUDIT_BRANCH, Tables
from lakehouse.transforms import first_copy_per_trade, minute_bars, parse_trades


class UnrebuildableRange(RuntimeError):
    """Silver has trades in the range that bronze cannot reproduce; overwriting would lose them."""


def run(
    spark: SparkSession, t: Tables, start: date, end: date, *, max_lag_minutes: float, recent_hours: int = 3
) -> bool:
    lo = datetime.combine(start, datetime.min.time())
    hi = datetime.combine(end, datetime.min.time())
    in_range = (F.col("traded_at") >= F.lit(lo)) & (F.col("traded_at") < F.lit(hi))

    # No upper bound on ingestion: a trade can only be ingested after it happened, but arbitrarily later.
    valid, _ = parse_trades(spark.table(t.bronze).where(F.col("ingested_at") >= F.lit(lo)))
    trades = first_copy_per_trade(valid.where(in_range)).cache()

    key = ["product_id", "trade_id"]
    lost = spark.table(t.silver).where(in_range).select(*key).join(trades.select(*key), key, "left_anti").count()
    if lost:
        trades.unpersist()
        raise UnrebuildableRange(
            f"{lost} silver trades between {start} and {end} are not in bronze (retention or edits); "
            "rebuilding would delete them. Narrow the range, or restore bronze first."
        )
    # overwrite(condition): one atomic commit that deletes every silver row matching it and appends `trades`.
    trades.writeTo(t.silver).overwrite(in_range)

    spark.conf.set("spark.wap.branch", AUDIT_BRANCH)
    try:
        bars = minute_bars(spark.table(t.silver).where(in_range))
        bars.writeTo(t.gold).overwrite((F.col("minute") >= F.lit(lo)) & (F.col("minute") < F.lit(hi)))
    finally:
        spark.conf.unset("spark.wap.branch")
    log("reprocessed", {"start": start, "end": end, "silver_rows": trades.count()})
    trades.unpersist()

    recent = dq.Window.ending_now(recent_hours)
    reprocessed = dq.Window(start=lo, settled=min(hi, recent.settled), now=recent.now)
    return dq.audit_and_publish(spark, t, [reprocessed, recent], max_lag_minutes)


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--start", type=date.fromisoformat, required=True, help="first day, YYYY-MM-DD (inclusive)")
        p.add_argument("--end", type=date.fromisoformat, required=True, help="last day, YYYY-MM-DD (exclusive)")
        p.add_argument("--max-lag-minutes", type=float, default=40)

    args = cli.parse(configure=configure)
    e = args.extra
    if e.end <= e.start:
        sys.exit("--end must be after --start")
    spark, tables = cli.session("reprocess", args.catalog)
    sys.exit(0 if run(spark, tables, e.start, e.end, max_lag_minutes=e.max_lag_minutes) else 1)


if __name__ == "__main__":
    main()
