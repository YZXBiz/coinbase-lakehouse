"""Keeps exactly one Kafka -> bronze streaming batch alive.

A serverless batch has a maximum lifetime (TTL), and a streaming job can also die (bad deploy, Kafka auth).
Every 10 minutes this checks for a running stream and starts one if there is none. The checkpoint in GCS
makes a restart resume from the last committed Kafka offsets, so no data is lost or duplicated.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task

STREAM_JOB = "stream_bronze"


@dag(
    schedule=timedelta(minutes=10),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "streaming"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
)
def lakehouse_stream_supervisor() -> None:
    @task
    def ensure_stream() -> str:
        from airflow.providers.google.cloud.hooks.dataproc import DataprocHook
        from common.lakehouse import kafka_properties, load_config, run_spark

        cfg = load_config()
        live = DataprocHook().list_batches(
            region=cfg["region"],
            project_id=cfg["project_id"],
            filter=f'labels.job = "{STREAM_JOB.replace("_", "-")}" AND (state = RUNNING OR state = PENDING)',
        )
        running = [b.name for b in live]
        if running:
            return f"stream healthy: {running[0]}"
        bid = run_spark(
            STREAM_JOB,
            [
                "--kafka-bootstrap",
                cfg["kafka_bootstrap"],
                "--topic",
                cfg["topic_raw"],
                # A pattern no topic matches yet runs idle without error (checked against real Kafka); Debezium's
                # topics join when they appear. Both queries share the batch: if either fails, the batch ends and
                # this supervisor restarts both from their checkpoints.
                "--cdc-topic-pattern",
                cfg["cdc_topic_pattern"],
            ],
            ttl_seconds=int(cfg.get("stream_ttl_seconds", 4 * 3600)),
            wait=False,
            extra=kafka_properties(),
        )
        return f"started {bid}"

    ensure_stream()


lakehouse_stream_supervisor()
