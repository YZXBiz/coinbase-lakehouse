"""silver -> gold 1-minute bars, written to the `audit` branch (write-audit-publish).

Readers of `main` (BigQuery, dashboards) never see unaudited bars: the DQ job checks the audit branch
and fast-forwards `main` only when every blocking check passes.

Incremental: only minutes touched by newly arrived trades are recomputed, and they are recomputed from
all of silver for that minute, so late trades correct an already-published bar.
"""

from datetime import timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import cli
from lakehouse.incremental import catch_up
from lakehouse.log import log
from lakehouse.tables import AUDIT_BRANCH, Tables, has_snapshot
from lakehouse.transforms import minute_bars


def merge_batch(tables: Tables, new_trades: DataFrame, batch_id: int) -> None:
    # foreachBatch hands over a DataFrame bound to a cloned session; temp views must live in that one.
    spark = new_trades.sparkSession
    touched = new_trades.select("product_id", F.date_trunc("minute", "traded_at").alias("minute")).distinct().cache()
    bounds = touched.agg(F.min("minute").alias("lo"), F.max("minute").alias("hi"), F.count(F.lit(1)).alias("n")).first()
    if bounds is None or bounds["n"] == 0:
        touched.unpersist()
        return
    lo, hi = bounds["lo"], bounds["hi"] + timedelta(minutes=1)
    window = spark.table(tables.silver).where((F.col("traded_at") >= lo) & (F.col("traded_at") < hi))
    affected = window.join(
        touched,
        (window["product_id"] == touched["product_id"])
        & (F.date_trunc("minute", window["traded_at"]) == touched["minute"]),
    ).select(window["*"])
    bars = minute_bars(affected)
    target = F.col(f"{tables.gold}.minute")
    (
        # DataFrame merge API: no temp view, so the source plan (which reads silver) is merged directly.
        bars.mergeInto(
            tables.gold,
            # literal bounds on the target let Iceberg prune to the touched days
            target.between(F.lit(lo), F.lit(hi))
            & (F.col(f"{tables.gold}.product_id") == bars["product_id"])
            & (target == bars["minute"]),
        )
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()
    )
    log("gold_batch", {"batch_id": batch_id, "minutes_recomputed": bounds["n"]})
    touched.unpersist()


def run(spark: SparkSession, tables: Tables, checkpoint_root: str) -> None:
    if not has_snapshot(spark, tables.silver):
        log("gold_skipped", {"reason": "silver has no data yet"})
        return
    # Every write to a WAP-enabled table in this session lands on the audit branch, not main.
    spark.conf.set("spark.wap.branch", AUDIT_BRANCH)
    source = (
        spark.readStream.format("iceberg")
        .option("streaming-skip-delete-snapshots", "true")
        .option("streaming-skip-overwrite-snapshots", "true")
        .load(tables.silver)
    )
    query = (
        catch_up(source.writeStream)
        .foreachBatch(lambda df, i: merge_batch(tables, df, i))
        .option("checkpointLocation", f"{checkpoint_root}/gold_ohlcv_1m")
        .start()
    )
    query.awaitTermination()
    spark.conf.unset("spark.wap.branch")


def main() -> None:
    args = cli.parse()
    spark, tables = cli.session("gold_ohlcv_1m", args.catalog)
    run(spark, tables, args.checkpoint_root)


if __name__ == "__main__":
    main()
