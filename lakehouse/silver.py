"""bronze -> silver, incrementally.

Incremental processing uses an Iceberg streaming read with `availableNow`: it processes exactly the bronze
snapshots appended since the last run (tracked in the checkpoint), then stops, so it is scheduled like a
batch job. Each micro-batch is merged insert-only on (product_id, trade_id), which makes reprocessing a
batch harmless: at-least-once input plus an idempotent sink gives exactly-once results.
"""

from datetime import timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import cli
from lakehouse.log import log
from lakehouse.tables import Tables, has_snapshot
from lakehouse.transforms import first_copy_per_trade, parse_trades


def merge_batch(tables: Tables, batch: DataFrame, batch_id: int) -> None:
    # foreachBatch hands over a DataFrame bound to a cloned session; temp views must live in that one.
    spark = batch.sparkSession
    valid, quarantined = parse_trades(batch)
    trades = first_copy_per_trade(valid).cache()
    bounds = trades.agg(F.min("traded_at").alias("lo"), F.count(F.lit(1)).alias("n")).first()
    if bounds is not None and bounds["n"] > 0:
        # Literal lower bound on the target lets Iceberg prune partitions instead of scanning all of silver.
        lo = bounds["lo"] - timedelta(hours=1)
        trades.createOrReplaceTempView("silver_batch")
        spark.sql(f"""
            MERGE INTO {tables.silver} t
            USING silver_batch s
            ON  t.traded_at >= TIMESTAMP '{lo.isoformat(sep=" ")}'
            AND t.product_id = s.product_id AND t.trade_id = s.trade_id
            WHEN NOT MATCHED THEN INSERT *
        """)
    # shortcut: a replayed micro-batch appends its quarantined rows twice; fine for an inspection table,
    # MERGE on (kafka_partition, kafka_offset) if it ever feeds anything automated.
    rejected = quarantined.count()
    if rejected:
        quarantined.writeTo(tables.quarantine).append()
    log(
        "silver_batch",
        {"batch_id": batch_id, "trades": bounds["n"] if bounds is not None else 0, "quarantined": rejected},
    )
    trades.unpersist()


def run(spark: SparkSession, tables: Tables, checkpoint_root: str) -> None:
    if not has_snapshot(spark, tables.bronze):
        # Cold start: an Iceberg availableNow read of a table with no snapshot fails, and there is nothing to do.
        log("silver_skipped", {"reason": "bronze has no data yet"})
        return
    source = (
        spark.readStream.format("iceberg")
        # Compaction and retention deletes on bronze rewrite files without adding trades: skip those snapshots.
        .option("streaming-skip-delete-snapshots", "true")
        .option("streaming-skip-overwrite-snapshots", "true")
        .load(tables.bronze)
    )
    query = (
        source.writeStream.foreachBatch(lambda df, i: merge_batch(tables, df, i))
        .option("checkpointLocation", f"{checkpoint_root}/silver_trades")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def main() -> None:
    args = cli.parse()
    spark, tables = cli.session("silver_trades", args.catalog)
    run(spark, tables, args.checkpoint_root)


if __name__ == "__main__":
    main()
