"""Iceberg table maintenance: what keeps a streaming lakehouse fast and its storage bill flat.

- compaction: streaming writes one small file per partition per minute; rewrite them into ~128 MB files
- manifest rewrite: keeps query planning fast as commits pile up
- snapshot expiry: drops time-travel history older than the retention window (and its files)
- orphan removal: deletes files no snapshot references (failed writes, aborted commits)
- retention: bronze keeps 30 days of raw payloads (trades and CDC events)
- erasure: expiry is what physically removes erased personal data (see lakehouse/erasure.py), so it must run
  at least daily, and the snapshot window bounds how long an erasure takes to complete
"""

import argparse
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession

from lakehouse import cdc, cli
from lakehouse.log import log
from lakehouse.tables import Tables

# Snapshots kept regardless of age, as a cushion for time travel and lagging readers. Tables holding personal
# data keep none beyond the current one: their retention must be bounded by time alone, or a quiet table would
# keep an erased person's files forever (see lakehouse/erasure.py).
RETAIN_LAST = 20
RETAIN_LAST_PII = 1


def maintain(spark: SparkSession, t: Tables, snapshot_days: int, bronze_days: int) -> None:
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    snapshot_cutoff = now - timedelta(days=snapshot_days)
    # Orphan removal must lag any in-flight write by a wide margin, or it deletes files of a running commit.
    orphan_cutoff = now - timedelta(days=max(snapshot_days, 3))
    proc = f"{t.catalog}.system"

    for raw in (t.bronze, t.bronze_cdc):
        spark.sql(f"DELETE FROM {raw} WHERE ingested_at < TIMESTAMP '{now - timedelta(days=bronze_days)}'")
    cdc_silver = tuple(cdc.target_name(t, spec) for spec in cdc.TABLES)
    personal_data = {t.bronze_cdc, cdc.target_name(t, cdc.ACCOUNTS)}  # raw events, and tombstoned account rows

    # Gold tables are excluded from compaction and manifest rewrites: those commit to main, and main must stay
    # an ancestor of the audit branch or write-audit-publish can no longer fast-forward it.
    for table in (
        t.bronze,
        t.bronze_cdc,
        t.silver,
        *cdc_silver,
        t.quarantine,
        t.dim_products,
        t.dq_results,
        t.slo_status,
    ):
        name = t.short(table)
        compacted = spark.sql(f"""
            CALL {proc}.rewrite_data_files(table => '{name}', options => map(
                'min-input-files', '5', 'target-file-size-bytes', '134217728', 'partial-progress.enabled', 'true'))
        """).first()
        spark.sql(f"CALL {proc}.rewrite_manifests('{name}')")
        log("compacted", {"table": name, "result": compacted.asDict() if compacted is not None else None})

    for table in (t.bronze, t.bronze_cdc, t.silver, *cdc_silver, t.quarantine, t.gold, t.fills_execution,
                  t.dim_products, t.dq_results, t.slo_status, t.erasure_log):  # fmt: skip
        name = t.short(table)
        retain = RETAIN_LAST_PII if table in personal_data else RETAIN_LAST
        expired = spark.sql(
            f"CALL {proc}.expire_snapshots("
            f"table => '{name}', older_than => TIMESTAMP '{snapshot_cutoff}', retain_last => {retain})"
        ).first()
        orphans = spark.sql(
            f"CALL {proc}.remove_orphan_files(table => '{name}', older_than => TIMESTAMP '{orphan_cutoff}')"
        ).count()
        log(
            "expired",
            {"table": name, "result": expired.asDict() if expired is not None else None, "orphans_removed": orphans},
        )


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        # Must exceed the longest time silver/gold incremental readers can lag, or their checkpoints
        # point at expired snapshots.
        p.add_argument("--snapshot-days", type=int, default=3)
        p.add_argument("--bronze-days", type=int, default=30)

    args = cli.parse(configure=configure)
    spark, tables = cli.session("maintenance", args.catalog)
    maintain(spark, tables, args.extra.snapshot_days, args.extra.bronze_days)


if __name__ == "__main__":
    main()
