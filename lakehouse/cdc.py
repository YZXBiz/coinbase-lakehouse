"""Change data capture: Debezium change events (bronze.cdc_events) -> current-state silver tables.

Debezium streams every committed insert, update and delete of the trading database's tables to Kafka; the
always-on stream lands them unchanged in bronze. This job applies them to silver incrementally:

1. Reduce each micro-batch to the latest change per primary key, ordered by Postgres LSN (Kafka offset breaks
   ties: same key -> same partition -> offsets follow commit order).
2. MERGE with an LSN guard: a change applies only if it is newer than what the row already holds, so replayed
   batches and late-arriving older changes are no-ops, whatever order they arrive in.
3. Deletes become tombstones (key + LSN, every other column null) rather than disappearing: without the LSN
   kept on the row, a replayed older update would resurrect a deleted row. Consumers filter `cdc_deleted`.
4. Postgres sends unchanged TOASTed values as a placeholder; those columns keep their current value.

PII never reaches silver in the clear: email becomes a keyed hash (stable, joinable, not reversible without the
key, which comes from Secret Manager and never appears in a query plan) and full_name is not carried at all.
"""

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from pyspark.errors import StreamingQueryException
from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType

from lakehouse import cli
from lakehouse.incremental import catch_up, position_expired, reset_checkpoint
from lakehouse.log import log
from lakehouse.tables import COMMON_PROPERTIES, Tables, has_snapshot

UNAVAILABLE = "__debezium_unavailable_value"
TOPIC_PREFIX = "trading.public."


class Transform(StrEnum):
    COPY = "copy"
    # keyed sha-256 of the lower-cased value: pseudonymous, joinable, irreversible without the key
    TOKEN = "token"  # noqa: S105 (a transform name, not a credential)


@dataclass(frozen=True, slots=True)
class Col:
    name: str
    sql_type: str
    source: str = ""  # source column, when it differs from `name`
    transform: Transform = Transform.COPY

    @property
    def source_name(self) -> str:
        return self.source or self.name


@dataclass(frozen=True, slots=True)
class CdcTable:
    source_table: str
    target: str  # silver table name, without namespace
    key: tuple[Col, ...]
    columns: tuple[Col, ...]
    comment: str

    @property
    def topic(self) -> str:
        return TOPIC_PREFIX + self.source_table


ACCOUNTS = CdcTable(
    source_table="accounts",
    target="trading_accounts",
    key=(Col("account_id", "BIGINT"),),
    columns=(
        Col("email_token", "STRING", source="email", transform=Transform.TOKEN),
        Col("country", "STRING"),
        Col("status", "STRING"),
        Col("created_at", "TIMESTAMP"),
        Col("updated_at", "TIMESTAMP"),
    ),
    comment="Trading accounts, current state from CDC. email is tokenized; full_name is not carried.",
)
ORDERS = CdcTable(
    source_table="orders",
    target="trading_orders",
    key=(Col("order_id", "BIGINT"),),
    columns=(
        Col("account_id", "BIGINT"),
        Col("product_id", "STRING"),
        Col("side", "STRING"),
        Col("quantity", "DECIMAL(28,10)"),
        Col("limit_price", "DECIMAL(28,10)"),
        Col("status", "STRING"),
        Col("created_at", "TIMESTAMP"),
        Col("updated_at", "TIMESTAMP"),
    ),
    comment="Limit orders, current state from CDC.",
)
FILLS = CdcTable(
    source_table="fills",
    target="trading_fills",
    key=(Col("fill_id", "BIGINT"),),
    columns=(
        Col("order_id", "BIGINT"),
        Col("price", "DECIMAL(28,10)"),
        Col("quantity", "DECIMAL(28,10)"),
        Col("fee", "DECIMAL(28,10)"),
        Col("filled_at", "TIMESTAMP"),
    ),
    comment="Order executions from CDC (insert-only at the source).",
)
TABLES = (ACCOUNTS, ORDERS, FILLS)

ENVELOPE = StructType(
    [
        StructField("before", MapType(StringType(), StringType())),
        StructField("after", MapType(StringType(), StringType())),
        StructField("op", StringType()),
        StructField(
            "source",
            StructType(
                [
                    StructField("lsn", LongType()),
                    StructField("txId", LongType()),
                    StructField("ts_ms", LongType()),
                    StructField("snapshot", StringType()),
                ]
            ),
        ),
    ]
)
# Prefixed: Iceberg reserves _deleted (and other _names) for its metadata columns.
META_DDL = """
    cdc_deleted    BOOLEAN   NOT NULL COMMENT 'tombstone: deleted at the source; non-key columns are null',
    cdc_lsn        BIGINT    NOT NULL COMMENT 'Postgres LSN of the change this row reflects; guards ordering',
    cdc_op         STRING    NOT NULL COMMENT 'c, u, d or r (snapshot read)',
    cdc_source_ts  TIMESTAMP NOT NULL COMMENT 'commit time at the source',
    cdc_applied_at TIMESTAMP NOT NULL COMMENT 'when this change reached silver'
"""


def target_name(t: Tables, spec: CdcTable) -> str:
    return f"{t.catalog}.silver.{spec.target}"


def ensure_cdc_tables(spark: SparkSession, t: Tables) -> None:
    # Nullable like every raw column: Spark's Kafka source declares them so, and Iceberg refuses to write a
    # nullable column into a required one.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.bronze_cdc} (
            topic           STRING             COMMENT 'trading.public.<table>',
            kafka_partition INT,
            kafka_offset    BIGINT,
            kafka_ts        TIMESTAMP,
            record_key      STRING             COMMENT 'primary key as JSON',
            payload         STRING             COMMENT 'Debezium envelope as received; null for Kafka tombstones',
            ingested_at     TIMESTAMP NOT NULL
        ) USING iceberg
        PARTITIONED BY (topic, days(ingested_at))
        COMMENT 'Raw Debezium change events from the trading database. Holds PII: restricted, erasure applies.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)
    for spec in TABLES:
        cols = ",\n".join(
            f"{c.name} {c.sql_type}{' NOT NULL' if c in spec.key else ''}" for c in spec.key + spec.columns
        )
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {target_name(t, spec)} ({cols}, {META_DDL})
            USING iceberg
            COMMENT '{spec.comment}'
            TBLPROPERTIES ({COMMON_PROPERTIES})
        """)


def tokenizer(pii_key: str) -> Callable[[SparkColumn], SparkColumn]:
    """Keyed sha-256 of the lower-cased value, as a Python UDF on purpose: a key passed as a SQL literal would be
    printed in query plans, the Spark UI and event logs. Inside the function it ships only as serialized code."""

    def token(value: str | None) -> str | None:
        if value is None:
            return None
        return hashlib.sha256((pii_key + value.lower()).encode()).hexdigest()

    return F.udf(token, StringType(), useArrow=False)


def _value(image: SparkColumn, col: Col, token: Callable[[SparkColumn], SparkColumn]) -> SparkColumn:
    raw = image[col.source_name]
    raw = F.when(raw == UNAVAILABLE, F.lit(None)).otherwise(raw)
    if col.transform is Transform.TOKEN:
        return token(raw)
    return raw.cast(col.sql_type)


def changes(events: DataFrame, spec: CdcTable, pii_key: str) -> DataFrame:
    """One row per primary key: the latest change in this batch, typed, with its CDC metadata."""
    parsed = events.where((F.col("topic") == spec.topic) & F.col("payload").isNotNull()).select(
        F.col("kafka_offset"), F.from_json("payload", ENVELOPE).alias("e")
    )
    # Truncates (t) and logical messages (m) carry no row; schema changes arrive as ordinary events.
    parsed = parsed.where(F.col("e.op").isin("c", "u", "d", "r"))
    token = tokenizer(pii_key)
    after, before = F.col("e.after"), F.col("e.before")
    deleted = F.col("e.op") == "d"
    selected = [F.coalesce(after[k.name], before[k.name]).cast(k.sql_type).alias(k.name) for k in spec.key]
    selected += [F.when(deleted, F.lit(None)).otherwise(_value(after, c, token)).alias(c.name) for c in spec.columns]
    selected += [(after[c.source_name] == UNAVAILABLE).alias(f"_unavailable_{c.name}") for c in spec.columns]
    selected += [
        deleted.alias("cdc_deleted"),
        F.col("e.source.lsn").alias("cdc_lsn"),
        F.col("e.op").alias("cdc_op"),
        F.timestamp_millis(F.col("e.source.ts_ms")).alias("cdc_source_ts"),
        F.col("kafka_offset"),
    ]
    rows = parsed.select(*selected)
    latest = Window.partitionBy(*[k.name for k in spec.key]).orderBy(F.desc("cdc_lsn"), F.desc("kafka_offset"))
    return rows.withColumn("_rank", F.row_number().over(latest)).where("_rank = 1").drop("_rank", "kafka_offset")


def merge_sql(target: str, spec: CdcTable, view: str) -> str:
    on = " AND ".join(f"t.{k.name} = s.{k.name}" for k in spec.key)
    meta = (
        "cdc_lsn = s.cdc_lsn, cdc_op = s.cdc_op, cdc_source_ts = s.cdc_source_ts, cdc_applied_at = current_timestamp()"
    )
    tombstone = ", ".join(f"{c.name} = NULL" for c in spec.columns)
    update = ", ".join(
        f"{c.name} = CASE WHEN s._unavailable_{c.name} THEN t.{c.name} ELSE s.{c.name} END" for c in spec.columns
    )
    names = [c.name for c in spec.key + spec.columns]
    values = ", ".join(f"s.{n}" for n in names)
    return f"""
        MERGE INTO {target} t
        USING {view} s
        ON {on}
        WHEN MATCHED AND s.cdc_lsn > t.cdc_lsn AND s.cdc_deleted THEN
            UPDATE SET {tombstone}, cdc_deleted = true, {meta}
        WHEN MATCHED AND s.cdc_lsn > t.cdc_lsn THEN
            UPDATE SET {update}, cdc_deleted = false, {meta}
        WHEN NOT MATCHED THEN
            INSERT ({", ".join(names)}, cdc_deleted, cdc_lsn, cdc_op, cdc_source_ts, cdc_applied_at)
            VALUES ({values}, s.cdc_deleted, s.cdc_lsn, s.cdc_op, s.cdc_source_ts, current_timestamp())
    """


def apply_batch(t: Tables, events: DataFrame, batch_id: int, pii_key: str) -> None:
    spark = events.sparkSession
    events = events.cache()
    counts: dict[str, int] = {}
    for spec in TABLES:
        batch = changes(events, spec, pii_key)
        n = batch.count()
        if n:
            view = f"cdc_{spec.target}"
            batch.createOrReplaceTempView(view)
            spark.sql(merge_sql(target_name(t, spec), spec, view))
        counts[spec.target] = n
    log("cdc_batch", {"batch_id": batch_id, "changes": counts})
    events.unpersist()


def run(spark: SparkSession, t: Tables, checkpoint_root: str, pii_key: str) -> None:
    if not has_snapshot(spark, t.bronze_cdc):
        log("cdc_skipped", {"reason": "bronze cdc_events has no data yet"})
        return
    checkpoint = f"{checkpoint_root}/silver_cdc"
    try:
        _apply_new_changes(spark, t, checkpoint, pii_key)
    except StreamingQueryException as e:
        if not position_expired(e):
            raise
        # bronze.cdc_events keeps no spare snapshots (so erasure completes on time); after a quiet spell longer
        # than retention, the snapshot this reader stopped at is gone. Re-applying all of bronze is safe: the LSN
        # guard turns every change silver already has into a no-op.
        log("cdc_checkpoint_reset", {"checkpoint": checkpoint, "reason": "position expired"}, "WARNING")
        reset_checkpoint(spark, checkpoint)
        _apply_new_changes(spark, t, checkpoint, pii_key)


def _apply_new_changes(spark: SparkSession, t: Tables, checkpoint: str, pii_key: str) -> None:
    source = (
        spark.readStream.format("iceberg")
        # Retention and erasure delete from bronze; neither adds change events, so their snapshots are skipped.
        .option("streaming-skip-delete-snapshots", "true")
        .option("streaming-skip-overwrite-snapshots", "true")
        .load(t.bronze_cdc)
    )
    query = (
        catch_up(source.writeStream)
        .foreachBatch(lambda df, i: apply_batch(t, df, i, pii_key))
        .option("checkpointLocation", checkpoint)
        .start()
    )
    query.awaitTermination()


def main() -> None:
    args = cli.parse()
    spark, tables = cli.session("silver_cdc", args.catalog)
    from lakehouse.secrets import pii_key

    run(spark, tables, args.checkpoint_root, pii_key())


if __name__ == "__main__":
    main()
