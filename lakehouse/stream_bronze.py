"""Kafka -> bronze, continuously. The only always-on Spark job.

Exactly-once into Iceberg: the checkpoint records Kafka offsets and each micro-batch is one Iceberg commit,
so a restart resumes from the last committed offsets without gaps or duplicates.
"""

import argparse
from typing import override

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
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


def kafka_options(bootstrap: str, topic: str, auth: str) -> dict[str, str]:
    options = {
        "kafka.bootstrap.servers": bootstrap,
        "subscribe": topic,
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


def run(
    spark: SparkSession, tables: Tables, checkpoint_root: str, options: dict[str, str], trigger_seconds: int
) -> None:
    spark.streams.addListener(ProgressLogger())
    rows = (
        spark.readStream.format("kafka")
        .options(**options)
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
    query = (
        rows.writeStream.format("iceberg")
        .outputMode("append")
        # Each trigger is one commit: shorter means fresher data and more small files (compaction cleans up).
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .option("fanout-enabled", "true")
        .option("checkpointLocation", f"{checkpoint_root}/bronze_trades")
        .toTable(tables.bronze)
    )
    query.awaitTermination()


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--kafka-bootstrap", required=True)
        p.add_argument("--topic", required=True)
        p.add_argument("--kafka-auth", choices=["google", "none"], default="google")
        p.add_argument("--trigger-seconds", type=int, default=60)

    args = cli.parse(configure=configure)
    spark, tables = cli.session("stream_bronze", args.catalog)
    e = args.extra
    run(spark, tables, args.checkpoint_root, kafka_options(e.kafka_bootstrap, e.topic, e.kafka_auth), e.trigger_seconds)


if __name__ == "__main__":
    main()
