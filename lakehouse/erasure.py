"""Right to erasure: when an account is deleted at the source, purge its personal data from the lake.

Where an account's PII can live, and how each copy goes:
- silver.trading_accounts: the CDC delete already turned the row into a tombstone with every PII column null.
- bronze.cdc_events: every raw change event of the account (snapshot, inserts, updates, the delete's before
  image) holds email and full_name. This job deletes them: logically erased at once, no current read sees them.
- older Iceberg snapshots of both tables still reference the pre-delete files. The daily maintenance expires
  snapshots older than the retention window, keeping no spare ones on these two tables, and expiry deletes the
  files only those snapshots referenced: physically erased within RETENTION, however quiet the table.
- Kafka: the CDC topics are compacted. After the delete's tombstone, the key's older values become eligible for
  removal within max.compaction.lag.ms (connect/trading-postgres.json), but only from closed segments: a
  partition that receives no new writes never rolls its active segment. A replay inside that window re-lands
  the events in bronze, so every run purges all deleted accounts, not only new ones.

Every erasure is logged in ops.erasure_log with the deadline for physical removal; DQ flags overdue ones.
"""

from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession

from lakehouse import cdc
from lakehouse.log import log
from lakehouse.tables import COMMON_PROPERTIES, Tables

# Matches history.expire.max-snapshot-age-ms (3 days) plus a day for the daily maintenance run.
RETENTION = timedelta(days=4)


def ensure_erasure_log(spark: SparkSession, t: Tables) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.erasure_log} (
            account_id        BIGINT    NOT NULL,
            deleted_at_source TIMESTAMP NOT NULL COMMENT 'commit time of the delete in the trading database',
            erased_at         TIMESTAMP NOT NULL COMMENT 'raw events deleted from bronze (logical erasure)',
            events_deleted    BIGINT    NOT NULL,
            physical_deadline TIMESTAMP NOT NULL COMMENT 'by when no retained snapshot may still hold the data'
        ) USING iceberg
        COMMENT 'One row per erased account: the audit trail of right-to-erasure requests.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)


def pending(spark: SparkSession, t: Tables) -> list[tuple[int, datetime]]:
    """Accounts deleted at the source (tombstones in silver) that have not been erased yet."""
    rows = spark.sql(f"""
        SELECT a.account_id, a.cdc_source_ts
        FROM {cdc.target_name(t, cdc.ACCOUNTS)} a
        LEFT ANTI JOIN {t.erasure_log} e ON a.account_id = e.account_id
        WHERE a.cdc_deleted
    """).collect()
    return [(r["account_id"], r["cdc_source_ts"]) for r in rows]


def run(spark: SparkSession, t: Tables) -> int:
    """Purge the raw events of every account deleted at the source; log first-time erasures (returned: how many).

    Silver's tombstones are the list of deleted accounts: account ids are never reused, and tombstones stay.
    """
    requests = pending(spark, t)
    deleted = f"SELECT account_id FROM {cdc.target_name(t, cdc.ACCOUNTS)} WHERE cdc_deleted"
    # The Debezium key identifies every event of the account, including deletes and Kafka tombstones.
    match = (
        f"topic = '{cdc.ACCOUNTS.topic}' AND CAST(get_json_object(record_key, '$.account_id') AS BIGINT) IN ({deleted})"
    )
    counts = {
        r["account_id"]: r["n"]
        for r in spark.sql(f"""
            SELECT CAST(get_json_object(record_key, '$.account_id') AS BIGINT) AS account_id, count(*) AS n
            FROM {t.bronze_cdc} WHERE {match} GROUP BY 1
        """).collect()
    }
    if counts:  # no commit when there is nothing to purge
        spark.sql(f"DELETE FROM {t.bronze_cdc} WHERE {match}")
    if requests:
        erased_at = datetime.now(UTC).replace(tzinfo=None)
        rows = [
            (account_id, deleted_at, erased_at, counts.get(account_id, 0), erased_at + RETENTION)
            for account_id, deleted_at in requests
        ]
        spark.createDataFrame(rows, spark.table(t.erasure_log).schema).writeTo(t.erasure_log).append()
    if counts or requests:
        log("erasure_done", {"new_accounts": len(requests), "events_deleted": sum(counts.values())})
    return len(requests)
