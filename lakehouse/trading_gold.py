"""silver trading tables + gold bars -> gold.fills_execution, on the `audit` branch (write-audit-publish).

One row per fill with its order, account and the market at that minute: how far the fill landed from the
minute's VWAP (slippage, in basis points, positive = worse for the trader). Fills join the bars on the audit
branch, the same bars this run will publish, so the two data products never disagree about the market.

Recomputed for a trailing window each run, so a bar that arrives late (or is corrected by a backfill or a
reprocess) fixes the fills of its minute on the next run.
"""

from datetime import UTC, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import cdc
from lakehouse.log import log
from lakehouse.tables import AUDIT_BRANCH, COMMON_PROPERTIES, Tables, ensure_audit_branch, has_snapshot


def ensure_fills_execution(spark: SparkSession, t: Tables) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.fills_execution} (
            fill_id        BIGINT         NOT NULL,
            order_id       BIGINT         NOT NULL,
            account_id     BIGINT         COMMENT 'pseudonymous; null if the order has not arrived yet',
            product_id     STRING,
            side           STRING,
            quantity       DECIMAL(28,10) NOT NULL,
            price          DECIMAL(28,10) NOT NULL,
            fee            DECIMAL(28,10) NOT NULL,
            notional       DECIMAL(38,10) NOT NULL COMMENT 'price * quantity',
            limit_price    DECIMAL(28,10),
            filled_at      TIMESTAMP      NOT NULL,
            bar_vwap       DECIMAL(38,10)          COMMENT 'VWAP of the fill minute; null if no bar yet',
            slippage_bps   DOUBLE                  COMMENT 'vs bar_vwap, positive = worse for the trader',
            updated_at     TIMESTAMP      NOT NULL
        ) USING iceberg
        PARTITIONED BY (days(filled_at))
        COMMENT 'Fills with execution quality. main holds only audited data (write-audit-publish).'
        TBLPROPERTIES ({COMMON_PROPERTIES}, 'write.wap.enabled' = 'true')
    """)
    ensure_audit_branch(spark, t.fills_execution)


def build(spark: SparkSession, t: Tables, since: datetime) -> DataFrame:
    fills = spark.table(cdc.target_name(t, cdc.FILLS)).where(~F.col("cdc_deleted") & (F.col("filled_at") >= since))
    orders = spark.table(cdc.target_name(t, cdc.ORDERS)).where(~F.col("cdc_deleted"))
    bars = spark.sql(f"SELECT product_id, minute, vwap FROM {t.gold} VERSION AS OF '{AUDIT_BRANCH}'").where(
        F.col("minute") >= F.lit(since) - F.expr("INTERVAL 1 MINUTE")
    )
    f, o, b = fills.alias("f"), orders.alias("o"), bars.alias("b")
    joined = f.join(o, F.col("f.order_id") == F.col("o.order_id"), "left").join(
        b,
        (F.col("b.product_id") == F.col("o.product_id")) & (F.col("b.minute") == F.date_trunc("minute", "f.filled_at")),
        "left",
    )
    # In double: decimal division caps the result's scale and would round slippage to 2 decimals.
    price, vwap = F.col("f.price").cast("double"), F.col("b.vwap").cast("double")
    vs_vwap = (price - vwap) / vwap * 10_000
    return joined.select(
        F.col("f.fill_id"),
        F.col("f.order_id"),
        F.col("o.account_id"),
        F.col("o.product_id"),
        F.col("o.side"),
        F.col("f.quantity"),
        F.col("f.price"),
        F.col("f.fee"),
        (F.col("f.price") * F.col("f.quantity")).cast("decimal(38,10)").alias("notional"),
        F.col("o.limit_price"),
        F.col("f.filled_at"),
        F.col("b.vwap").alias("bar_vwap"),
        F.when(F.col("o.side") == "buy", vs_vwap).otherwise(-vs_vwap).alias("slippage_bps"),
        F.current_timestamp().alias("updated_at"),
    )


def run(spark: SparkSession, t: Tables, lookback_hours: int = 6) -> None:
    if not has_snapshot(spark, cdc.target_name(t, cdc.FILLS)):
        log("fills_execution_skipped", {"reason": "no fills yet"})
        return
    # Time zone aware on purpose: PySpark reads a naive datetime literal as the machine's local time.
    since = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(hours=lookback_hours)
    rows = build(spark, t, since)
    target = F.col(f"{t.fills_execution}.filled_at")
    spark.conf.set("spark.wap.branch", AUDIT_BRANCH)
    try:
        (
            rows.mergeInto(
                t.fills_execution,
                (target >= F.lit(since)) & (F.col(f"{t.fills_execution}.fill_id") == rows["fill_id"]),
            )
            .whenMatched()
            .updateAll()
            .whenNotMatched()
            .insertAll()
            .merge()
        )
    finally:
        spark.conf.unset("spark.wap.branch")
    log("fills_execution_done", {"since": since})
