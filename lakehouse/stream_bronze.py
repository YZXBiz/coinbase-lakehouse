"""Kafka -> bronze, continuously. The only always-on Spark job.

Two streaming queries share one session (one always-on batch, not two): Coinbase trades into
bronze.trades_raw, and the trading database's Debezium change events into bronze.cdc_events.

Exactly-once into Iceberg: the checkpoint records Kafka offsets and each micro-batch is one Iceberg commit,
so a restart resumes from the last committed offsets without gaps or duplicates.
"""

import argparse
from typing import override

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)

from lakehouse import cli
from lakehouse.log import log
from lakehouse.tables import Tables


class ProgressLogger(StreamingQueryListener):
    """Turns every micro-batch's progress into a structured log line (and so a log-based metric)."""

    @override
    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        log("stream_started", {"query_id": str(event.id), "run_id": str(event.runId)})

    @override
    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        p = event.progress
        log(
            "stream_progress",
            {
                "batch_id": p.batchId,
                "input_rows": p.numInputRows,
                "input_rows_per_second": p.inputRowsPerSecond,
                "processed_rows_per_second": p.processedRowsPerSecond,
                "trigger_ms": p.durationMs.get("triggerExecution"),
            },
        )

    @override
    def onQueryIdle(self, event: QueryIdleEvent) -> None:
        pass

    @override
    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        log("stream_terminated", {"exception": event.exception}, "ERROR" if event.exception is not None else "INFO")


def kafka_options(bootstrap: str, auth: str) -> dict[str, str]:
    options = {
        "kafka.bootstrap.servers": bootstrap,
        "startingOffsets": "earliest",
        # Bound catch-up after downtime: a 7-day backlog becomes many modest commits, not one giant one.
        "maxOffsetsPerTrigger": "200000",
        # If Kafka expired offsets we never read (outage longer than retention), keep going instead of
        # halting: the trade_id continuity check reports the hole and the backfill job repairs it.
        "failOnDataLoss": "false",
    }
    if auth == "google":
        options |= {
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "OAUTHBEARER",
            "kafka.sasl.login.callback.handler.class": "com.google.cloud.hosted.kafka.auth.GcpLoginCallbackHandler",
            "kafka.sasl.jaas.config": "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;",
        }
    return options


def _triggered(writer: DataStreamWriter, trigger_seconds: int | None) -> DataStreamWriter:
    """Every trigger is one Iceberg commit: shorter means fresher data and more small files (compaction cleans up).
    None drains what Kafka holds now and stops (tests, catch-up runs)."""
    if trigger_seconds is None:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=f"{trigger_seconds} seconds")


def trades_query(
    spark: SparkSession,
    tables: Tables,
    checkpoint_root: str,
    options: dict[str, str],
    *,
    topic: str,
    trigger_seconds: int | None,
) -> StreamingQuery:
    rows = (
        spark.readStream.format("kafka")
        .options(**options)
        .option("subscribe", topic)
        .load()
        .select(
            F.lit("kafka").alias("source"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("key").cast("string").alias("product_id"),
            F.col("value").cast("string").alias("payload"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    writer = _triggered(rows.writeStream, trigger_seconds)
    return (
        writer.format("iceberg")
        .queryName("bronze_trades")
        .outputMode("append")
        .option("fanout-enabled", "true")
        .option("checkpointLocation", f"{checkpoint_root}/bronze_trades")
        .toTable(tables.bronze)
    )


def cdc_query(
    spark: SparkSession,
    tables: Tables,
    checkpoint_root: str,
    options: dict[str, str],
    *,
    pattern: str,
    trigger_seconds: int | None,
) -> StreamingQuery:
    rows = (
        spark.readStream.format("kafka")
        .options(**options)
        # A pattern, so a table added to the publication starts landing without a code change.
        .option("subscribePattern", pattern)
        .load()
        .select(
            F.col("topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("key").cast("string").alias("record_key"),
            F.col("value").cast("string").alias("payload"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    writer = _triggered(rows.writeStream, trigger_seconds)
    return (
        writer.format("iceberg")
        .queryName("bronze_cdc")
        .outputMode("append")
        .option("fanout-enabled", "true")
        .option("checkpointLocation", f"{checkpoint_root}/bronze_cdc")
        .toTable(tables.bronze_cdc)
    )


def run(
    spark: SparkSession,
    tables: Tables,
    checkpoint_root: str,
    options: dict[str, str],
    *,
    topic: str,
    cdc_pattern: str,
    trigger_seconds: int,
) -> None:
    spark.streams.addListener(ProgressLogger())
    trades_query(spark, tables, checkpoint_root, options, topic=topic, trigger_seconds=trigger_seconds)
    if cdc_pattern:
        cdc_query(spark, tables, checkpoint_root, options, pattern=cdc_pattern, trigger_seconds=trigger_seconds)
    # Either query failing ends the batch, so the supervisor restarts both from their checkpoints.
    spark.streams.awaitAnyTermination()


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--kafka-bootstrap", required=True)
        p.add_argument("--topic", required=True)
        p.add_argument("--cdc-topic-pattern", default="", help="regex of Debezium topics; empty disables CDC")
        p.add_argument("--kafka-auth", choices=["google", "none"], default="google")
        p.add_argument("--trigger-seconds", type=int, default=60)

    args = cli.parse(configure=configure)
    spark, tables = cli.session("stream_bronze", args.catalog)
    e = args.extra
    run(
        spark,
        tables,
        args.checkpoint_root,
        kafka_options(e.kafka_bootstrap, e.kafka_auth),
        topic=e.topic,
        cdc_pattern=e.cdc_topic_pattern,
        trigger_seconds=e.trigger_seconds,
    )


if __name__ == "__main__":
    main()
