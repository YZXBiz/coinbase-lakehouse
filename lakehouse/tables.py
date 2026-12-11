"""Every table in the lakehouse, its schema, layout and properties. Jobs call `ensure_tables` first, so a
fresh catalog is usable without a manual migration step.

Layers (medallion):
  bronze: raw payloads exactly as received, plus where they came from. Append-only, 30-day retention.
  silver: one typed, validated, deduplicated row per trade. Invalid rows go to a quarantine table.
  gold:   1-minute OHLCV bars, published through write-audit-publish (only audited data reaches `main`).
  ops:    data quality results, kept as history.
CDC tables (trading database) are declared in lakehouse/cdc.py and created here too.
"""

from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass

from pyspark.sql import SparkSession

AUDIT_BRANCH = "audit"


@dataclass(frozen=True, slots=True)
class Tables:
    catalog: str

    @property
    def bronze(self) -> str:
        return f"{self.catalog}.bronze.trades_raw"

    @property
    def bronze_cdc(self) -> str:
        return f"{self.catalog}.bronze.cdc_events"

    @property
    def silver(self) -> str:
        return f"{self.catalog}.silver.trades"

    @property
    def quarantine(self) -> str:
        return f"{self.catalog}.silver.trades_quarantine"

    @property
    def gold(self) -> str:
        return f"{self.catalog}.gold.ohlcv_1m"

    @property
    def fills_execution(self) -> str:
        return f"{self.catalog}.gold.fills_execution"

    @property
    def lineage_events(self) -> str:
        return f"{self.catalog}.ops.lineage_events"

    @property
    def erasure_log(self) -> str:
        return f"{self.catalog}.ops.erasure_log"

    @property
    def dq_results(self) -> str:
        return f"{self.catalog}.ops.dq_results"

    @property
    def slo_status(self) -> str:
        return f"{self.catalog}.ops.slo_status"

    @property
    def dim_products(self) -> str:
        return f"{self.catalog}.silver.dim_products"

    @property
    def marts(self) -> tuple[str, ...]:
        """Built by dbt (analytics/), not created here."""
        return (f"{self.catalog}.marts.market_daily", f"{self.catalog}.marts.execution_quality_daily")

    def short(self, table: str) -> str:
        """Name without the catalog, as Iceberg procedures expect it."""
        return table.removeprefix(f"{self.catalog}.")


# Shared by every table: v2 format, zstd Parquet, and merge-on-read off (copy-on-write keeps reads
# simple for BigQuery). Metadata files are cleaned up as commits accumulate.
@contextmanager
def in_catalog(spark: SparkSession, catalog: str) -> Generator[None]:
    """Resolve unqualified schema.table names in the lake catalog, for the duration of the block only."""
    previous = spark.catalog.currentCatalog()
    spark.catalog.setCurrentCatalog(catalog)
    try:
        yield
    finally:
        spark.catalog.setCurrentCatalog(previous)


# Every namespace in the lake; marts holds dbt's output.
NAMESPACES = ("bronze", "silver", "gold", "ops", "marts")

COMMON_PROPERTIES = """
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '50',
    'history.expire.max-snapshot-age-ms' = '259200000'
"""


def ensure_tables(spark: SparkSession, t: Tables) -> None:
    for namespace in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {t.catalog}.{namespace}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.bronze} (
            source          STRING    NOT NULL COMMENT 'kafka or rest_backfill',
            kafka_partition INT                COMMENT 'null for backfilled rows',
            kafka_offset    BIGINT             COMMENT 'null for backfilled rows',
            kafka_ts        TIMESTAMP          COMMENT 'broker append time',
            product_id      STRING             COMMENT 'Kafka message key',
            payload         STRING             COMMENT 'message exactly as received; null for Kafka tombstones',
            ingested_at     TIMESTAMP NOT NULL COMMENT 'when the row was written to the lake'
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        COMMENT 'Raw Coinbase trade messages. Append-only; source of truth for replays.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)

    # DDL below commits only when something changes: every job runs this at start, often several at once and
    # alongside the stream's per-minute commits, and needless metadata commits collide with them.
    silver_is_new = not spark.catalog.tableExists(t.silver)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.silver} (
            product_id      STRING         NOT NULL,
            trade_id        BIGINT         NOT NULL COMMENT 'sequential per product; gaps mean lost trades',
            side            STRING         NOT NULL COMMENT 'maker order side: buy or sell',
            price           DECIMAL(28,10) NOT NULL,
            size            DECIMAL(28,10) NOT NULL,
            traded_at       TIMESTAMP      NOT NULL COMMENT 'exchange time',
            source          STRING         NOT NULL,
            ingested_at     TIMESTAMP      NOT NULL COMMENT 'bronze ingestion time, for freshness',
            kafka_partition INT,
            kafka_offset    BIGINT
        ) USING iceberg
        PARTITIONED BY (days(traded_at))
        COMMENT 'One row per executed trade, unique on (product_id, trade_id).'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)
    if silver_is_new:
        # Sorted files make the per-product range scans of DQ and gold read far fewer row groups.
        spark.sql(f"ALTER TABLE {t.silver} WRITE ORDERED BY product_id, trade_id")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.quarantine} (
            reason          STRING    NOT NULL,
            payload         STRING,
            source          STRING    NOT NULL,
            kafka_partition INT,
            kafka_offset    BIGINT,
            ingested_at     TIMESTAMP NOT NULL
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        COMMENT 'Bronze rows that failed silver validation, with the reason.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.gold} (
            product_id  STRING         NOT NULL,
            minute      TIMESTAMP      NOT NULL,
            open        DECIMAL(28,10) NOT NULL,
            high        DECIMAL(28,10) NOT NULL,
            low         DECIMAL(28,10) NOT NULL,
            close       DECIMAL(28,10) NOT NULL,
            volume      DECIMAL(38,10) NOT NULL,
            vwap        DECIMAL(38,10) NOT NULL,
            trade_count BIGINT         NOT NULL,
            updated_at  TIMESTAMP      NOT NULL
        ) USING iceberg
        PARTITIONED BY (days(minute))
        COMMENT '1-minute OHLCV bars. main holds only audited data (write-audit-publish).'
        TBLPROPERTIES ({COMMON_PROPERTIES}, 'write.wap.enabled' = 'true')
    """)
    ensure_audit_branch(spark, t.gold)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.dim_products} (
            product_id       STRING    NOT NULL COMMENT 'natural key, e.g. BTC-USD',
            base_currency    STRING    NOT NULL,
            quote_currency   STRING    NOT NULL,
            status           STRING    NOT NULL COMMENT 'online, offline, delisted, ...',
            trading_disabled BOOLEAN   NOT NULL,
            cancel_only      BOOLEAN   NOT NULL,
            post_only        BOOLEAN   NOT NULL,
            limit_only       BOOLEAN   NOT NULL,
            min_market_funds STRING    NOT NULL COMMENT 'kept as the exchange sends it',
            row_hash         STRING    NOT NULL COMMENT 'sha256 of the tracked attributes',
            valid_from       TIMESTAMP NOT NULL COMMENT 'inclusive',
            valid_to         TIMESTAMP          COMMENT 'exclusive; null while current',
            is_current       BOOLEAN   NOT NULL
        ) USING iceberg
        COMMENT 'Coinbase products, SCD Type 2: one row per version, valid over [valid_from, valid_to).'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {t.dq_results} (
            run_id     STRING    NOT NULL,
            checked_at TIMESTAMP NOT NULL,
            check_name STRING    NOT NULL,
            table_name STRING    NOT NULL,
            severity   STRING    NOT NULL COMMENT 'error blocks publishing; warn only alerts',
            passed     BOOLEAN   NOT NULL,
            observed   DOUBLE,
            threshold  DOUBLE,
            details    STRING
        ) USING iceberg
        PARTITIONED BY (days(checked_at))
        COMMENT 'History of every data quality check run.'
        TBLPROPERTIES ({COMMON_PROPERTIES})
    """)

    from lakehouse.cdc import ensure_cdc_tables  # these build on this module's Tables
    from lakehouse.erasure import ensure_erasure_log
    from lakehouse.lineage import ensure_lineage_events
    from lakehouse.slo import ensure_slo_status
    from lakehouse.trading_gold import ensure_fills_execution

    ensure_cdc_tables(spark, t)
    ensure_fills_execution(spark, t)
    ensure_erasure_log(spark, t)
    ensure_lineage_events(spark, t)
    ensure_slo_status(spark, t)


# Schema changes to tables that already exist, checked on every start and applied only where still needed.
# v2: the raw layer accepts whatever Kafka delivers, including null values; silver quarantines them.
NULLABLE_COLUMNS = (("bronze", "payload"), ("quarantine", "payload"))


def migrate(spark: SparkSession, t: Tables) -> None:
    for table_attr, column in NULLABLE_COLUMNS:
        table = getattr(t, table_attr)
        if not spark.table(table).schema[column].nullable:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} DROP NOT NULL")


def ensure_audit_branch(spark: SparkSession, table: str) -> None:
    """Write-audit-publish needs an `audit` branch, and readers need a `main` to read before the first publish
    (an empty table, not an error). Both are created once, so start-up commits nothing after that."""

    def refs() -> dict[str, int]:
        return {r["name"]: r["snapshot_id"] for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()}

    if AUDIT_BRANCH not in refs():
        # A branch needs a snapshot to point at; on a brand-new table this commits an empty one.
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH IF NOT EXISTS {AUDIT_BRANCH}")
    current = refs()
    if "main" not in current:
        catalog, short = table.split(".", 1)
        spark.sql(
            f"CALL {catalog}.system.set_current_snapshot(table => '{short}', snapshot_id => {current[AUDIT_BRANCH]})"
        )


def has_snapshot(spark: SparkSession, table: str) -> bool:
    """False for a table nothing has been written to yet (incremental reads cannot start from it)."""
    return spark.sql(f"SELECT 1 FROM {table}.snapshots LIMIT 1").first() is not None
