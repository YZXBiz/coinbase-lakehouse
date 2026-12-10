"""Pure DataFrame transformations: no I/O, so they are unit-tested on tiny local frames."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Parse every field as a string first: a type mismatch then becomes a null we can name in `reason`,
# instead of an exception that kills the batch.
_PAYLOAD = StructType(
    [StructField(n, StringType()) for n in ("type", "product_id", "trade_id", "side", "price", "size", "time")]
)
_PRICE = "decimal(28,10)"


def parse_trades(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split bronze rows into (valid typed trades, quarantined rows with a reason)."""
    p = F.from_json("payload", _PAYLOAD)
    parsed = bronze.select(
        "*",
        p["type"].alias("_type"),
        p["product_id"].alias("_product_id"),
        p["trade_id"].try_cast("bigint").alias("_trade_id"),
        F.lower(p["side"]).alias("_side"),
        p["price"].try_cast(_PRICE).alias("_price"),
        p["size"].try_cast(_PRICE).alias("_size"),
        F.try_to_timestamp(p["time"]).alias("_traded_at"),
    )
    checks: list[tuple[Column, str]] = [
        (p.isNull() | F.try_parse_json("payload").isNull(), "payload is not a JSON object"),
        (~F.col("_type").isin("match", "last_match"), "not a trade message"),
        (F.col("_product_id").isNull(), "missing product_id"),
        (F.col("_trade_id").isNull() | (F.col("_trade_id") <= 0), "trade_id missing or not a positive integer"),
        (~F.col("_side").isin("buy", "sell") | F.col("_side").isNull(), "side is not buy or sell"),
        (F.col("_price").isNull() | (F.col("_price") <= 0), "price missing or not positive"),
        (F.col("_size").isNull() | (F.col("_size") <= 0), "size missing or not positive"),
        (F.col("_traded_at").isNull(), "time missing or not a timestamp"),
    ]
    reason = F.lit(None).cast("string")
    for failed, why in reversed(checks):  # first failing check wins
        reason = F.when(failed, F.lit(why)).otherwise(reason)
    flagged = parsed.withColumn("_reason", reason)

    valid = flagged.where(F.col("_reason").isNull()).select(
        F.col("_product_id").alias("product_id"),
        F.col("_trade_id").alias("trade_id"),
        F.col("_side").alias("side"),
        F.col("_price").alias("price"),
        F.col("_size").alias("size"),
        F.col("_traded_at").alias("traded_at"),
        "source",
        "ingested_at",
        "kafka_partition",
        "kafka_offset",
    )
    quarantined = flagged.where(F.col("_reason").isNotNull()).select(
        F.col("_reason").alias("reason"), "payload", "source", "kafka_partition", "kafka_offset", "ingested_at"
    )
    return valid, quarantined


def first_copy_per_trade(trades: DataFrame) -> DataFrame:
    """At-least-once delivery means repeats: keep the earliest-ingested copy of each trade."""
    w = Window.partitionBy("product_id", "trade_id").orderBy(
        F.col("ingested_at").asc(), F.col("kafka_partition").asc_nulls_last(), F.col("kafka_offset").asc_nulls_last()
    )
    return trades.withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n")


def minute_bars(trades: DataFrame) -> DataFrame:
    """1-minute OHLCV + VWAP per product. Open/close are ordered by trade_id, which is the exchange sequence."""
    by_id = F.struct("trade_id", "price")
    return (
        trades.groupBy("product_id", F.date_trunc("minute", "traded_at").alias("minute"))
        .agg(
            F.min_by("price", "trade_id").alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max(by_id)["price"].alias("close"),
            F.sum("size").cast("decimal(38,10)").alias("volume"),
            (F.sum(F.col("price") * F.col("size")) / F.sum("size")).cast("decimal(38,10)").alias("vwap"),
            F.count(F.lit(1)).alias("trade_count"),
        )
        .withColumn("updated_at", F.current_timestamp())
    )
