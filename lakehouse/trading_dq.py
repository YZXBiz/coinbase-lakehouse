"""Audit and publish the trading data product (gold.fills_execution), independently of the market bars.

Checks, on settled data only (changes still in flight through CDC are not failures):
- source reconciliation: every settled source row is in silver with the same version (ERROR: data loss), and
  silver holds nothing the source deleted (WARN: usually a delete still in flight; persistent means lost)
- referential integrity: every fill has its order (ERROR); every filled order has a fill (WARN: a torn
  transaction across topics)
- gold completeness: every settled fill is in fills_execution (ERROR)
- slippage sanity: no fill more than 5% from its minute's VWAP (ERROR), fills without a bar (WARN)
- erasure overdue: an erased account's data is still in a retained snapshot after its deadline (ERROR: a
  compliance breach; maintenance has not expired old snapshots)
- PII leak: no email address in any string column of what consumers read (ERROR: personal data escaped
  tokenization; contracts classify these tables at most confidential)
- CDC freshness: the newest change applied is recent (WARN: the simulator trades constantly, so silence means
  Debezium, Kafka or the stream stopped)
"""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Final

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import cdc
from lakehouse.dq import CheckResult, Severity, Window, _one, publish, record
from lakehouse.log import log
from lakehouse.tables import AUDIT_BRANCH, Tables

# The column that says when a source row last changed, per table: settled = older than the window's cutoff.
VERSION_COLUMN: Final = {"accounts": "updated_at", "orders": "updated_at", "fills": "filled_at"}
SOURCE_QUERIES: Final = {
    name: f"SELECT {spec.key[0].name}, {VERSION_COLUMN[name]} FROM {name}"
    for name, spec in ((s.source_table, s) for s in cdc.TABLES)
}
MAX_SLIPPAGE_BPS = 500.0


def jdbc_source(spark: SparkSession, url: str) -> dict[str, DataFrame]:
    """Each table's (key, version) straight from the trading database.

    The URL carries the authentication. In the cloud that is IAM: the Cloud SQL socket factory logs in as the
    batch's service account with a short-lived token (`enableIamAuth=true`), so no password exists to leak.
    """
    return {
        # Named explicitly: --packages jars load in a child classloader that java.sql.DriverManager cannot see.
        name: spark.read.format("jdbc")
        .option("driver", "org.postgresql.Driver")
        .option("url", url)
        .option("query", sql)
        .load()
        for name, sql in SOURCE_QUERIES.items()
    }


def reconcile(spark: SparkSession, t: Tables, spec: cdc.CdcTable, source: DataFrame, w: Window) -> list[CheckResult]:
    key, version = spec.key[0].name, VERSION_COLUMN[spec.source_table]
    target = cdc.target_name(t, spec)
    silver = spark.table(target).where(~F.col("cdc_deleted")).select(key, version)
    cutoff = F.expr(f"TIMESTAMP '{w.settled}'")  # session time zone (UTC), like every other check
    settled = source.where(F.col(version) < cutoff)
    missing = settled.join(silver, [key, version], "left_anti").count()
    extra = silver.where(F.col(version) < cutoff).join(source.select(key), key, "left_anti").count()
    return [
        CheckResult(
            f"cdc_{spec.source_table}_missing_or_stale", target, Severity.ERROR, missing == 0, missing, 0,
            {"meaning": "settled source rows silver lacks or holds an older version of"},
        ),
        CheckResult(
            f"cdc_{spec.source_table}_deleted_at_source", target, Severity.WARN, extra == 0, extra, 0,
            {"meaning": "rows alive in silver that the source no longer has"},
        ),
    ]  # fmt: skip


def fills_have_orders(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    fills, orders = cdc.target_name(t, cdc.FILLS), cdc.target_name(t, cdc.ORDERS)
    row = _one(spark, f"""
        SELECT count(*) AS orphans FROM {fills} f
        LEFT ANTI JOIN (SELECT order_id FROM {orders} WHERE NOT cdc_deleted) o ON f.order_id = o.order_id
        WHERE NOT f.cdc_deleted AND {w.sql("f.filled_at")}
    """)  # fmt: skip
    return CheckResult("fills_have_orders", fills, Severity.ERROR, row["orphans"] == 0, row["orphans"], 0, {})


def filled_orders_have_fills(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    fills, orders = cdc.target_name(t, cdc.FILLS), cdc.target_name(t, cdc.ORDERS)
    row = _one(spark, f"""
        SELECT count(*) AS torn FROM {orders} o
        LEFT ANTI JOIN (SELECT order_id FROM {fills} WHERE NOT cdc_deleted) f ON o.order_id = f.order_id
        WHERE NOT o.cdc_deleted AND o.status = 'filled' AND {w.sql("o.updated_at")}
    """)  # fmt: skip
    return CheckResult("filled_orders_have_fills", orders, Severity.WARN, row["torn"] == 0, row["torn"], 0, {})


def fills_execution_complete(spark: SparkSession, t: Tables, w: Window) -> CheckResult:
    fills = cdc.target_name(t, cdc.FILLS)
    row = _one(spark, f"""
        SELECT (SELECT count(*) FROM {fills} WHERE NOT cdc_deleted AND {w.sql("filled_at")}) AS silver,
               (SELECT count(*) FROM {t.fills_execution} VERSION AS OF '{AUDIT_BRANCH}' WHERE {w.sql("filled_at")})
                   AS gold
    """)  # fmt: skip
    diff = abs(row["silver"] - row["gold"])
    return CheckResult(
        "fills_execution_complete", t.fills_execution, Severity.ERROR, diff == 0, diff, 0,
        {"silver": row["silver"], "gold": row["gold"]},
    )  # fmt: skip


def slippage(spark: SparkSession, t: Tables, w: Window) -> list[CheckResult]:
    row = _one(spark, f"""
        SELECT count_if(abs(slippage_bps) > {MAX_SLIPPAGE_BPS}) AS extreme, count_if(bar_vwap IS NULL) AS no_bar
        FROM {t.fills_execution} VERSION AS OF '{AUDIT_BRANCH}' WHERE {w.sql("filled_at")}
    """)  # fmt: skip
    return [
        CheckResult("fills_slippage_sanity", t.fills_execution, Severity.ERROR, row["extreme"] == 0,
                    row["extreme"], MAX_SLIPPAGE_BPS, {}),
        CheckResult("fills_without_bar", t.fills_execution, Severity.WARN, row["no_bar"] == 0, row["no_bar"], 0,
                    {"remedy": "a missing bar heals on the next run once the market data arrives"}),
    ]  # fmt: skip


def cdc_freshness(spark: SparkSession, t: Tables, max_lag_minutes: float) -> CheckResult:
    latest = max(
        (r for r in (_one(spark, f"SELECT max(cdc_source_ts) AS ts FROM {cdc.target_name(t, s)}")["ts"]
                     for s in cdc.TABLES) if r is not None),
        default=None,
    )  # fmt: skip
    if latest is None:
        return CheckResult("cdc_freshness", t.bronze_cdc, Severity.WARN, False, None, max_lag_minutes,
                           {"reason": "no change applied yet"})  # fmt: skip
    lag = (datetime.now(UTC).replace(tzinfo=None) - latest).total_seconds() / 60
    return CheckResult("cdc_freshness", t.bronze_cdc, Severity.WARN, lag <= max_lag_minutes, lag, max_lag_minutes,
                       {"latest_source_change": latest})  # fmt: skip


def erasure_overdue(spark: SparkSession, t: Tables) -> CheckResult:
    """Overdue = deadline passed while a snapshot from before the erasure is still retained, in either table.

    The current snapshot never counts: bronze's is from after the purge, silver's from after the tombstone.
    """
    oldest = {
        table: _one(spark, f"""
            SELECT min(committed_at) AS ts FROM {table}.snapshots
            WHERE snapshot_id <> (SELECT snapshot_id FROM {table}.refs WHERE name = 'main')
        """)["ts"]
        for table in (t.bronze_cdc, cdc.target_name(t, cdc.ACCOUNTS))
    }  # fmt: skip
    rows = spark.sql(f"SELECT account_id, erased_at FROM {t.erasure_log} WHERE physical_deadline < current_timestamp()")
    overdue = [
        r["account_id"] for r in rows.collect() if any(ts is not None and ts < r["erased_at"] for ts in oldest.values())
    ]
    return CheckResult(
        "erasure_overdue", t.erasure_log, Severity.ERROR, not overdue, len(overdue), 0,
        {"accounts": overdue[:20], "remedy": "run lakehouse_maintenance (snapshot expiry deletes the old files)"},
    )  # fmt: skip


# Deliberately loose: a false alarm costs a look, a miss costs a breach.
EMAIL_PATTERN: Final = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"


def pii_leak(spark: SparkSession, t: Tables) -> CheckResult:
    """Scan every string column of the consumer-facing trading tables (fills_execution as about to be published)."""
    tables = {f"{t.fills_execution} VERSION AS OF '{AUDIT_BRANCH}'": t.fills_execution} | {
        cdc.target_name(t, spec): cdc.target_name(t, spec) for spec in cdc.TABLES
    }
    hits: dict[str, int] = {}
    for scan, name in tables.items():
        df = spark.sql(f"SELECT * FROM {scan}")
        strings = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
        if not strings:
            continue
        leaked = df.where(" OR ".join(f"`{c}` RLIKE '{EMAIL_PATTERN}'" for c in strings)).count()
        if leaked:
            hits[name] = leaked
    return CheckResult(
        "pii_leak", t.fills_execution, Severity.ERROR, not hits, sum(hits.values()), 0,
        {"rows_with_email_by_table": hits},
    )  # fmt: skip


def run_checks(
    spark: SparkSession, t: Tables, w: Window, source: Mapping[str, DataFrame] | None, max_lag_minutes: float
) -> list[CheckResult]:
    checks: list[Callable[[], list[CheckResult]]] = [
        lambda: [fills_have_orders(spark, t, w)],
        lambda: [filled_orders_have_fills(spark, t, w)],
        lambda: [fills_execution_complete(spark, t, w)],
        lambda: slippage(spark, t, w),
        lambda: [cdc_freshness(spark, t, max_lag_minutes)],
        lambda: [erasure_overdue(spark, t)],
        lambda: [pii_leak(spark, t)],
    ]
    if source is not None:
        checks += [lambda s=s: reconcile(spark, t, s, source[s.source_table], w) for s in cdc.TABLES]
    return [r for check in checks for r in check()]


def audit_and_publish(
    spark: SparkSession, t: Tables, w: Window, source: Mapping[str, DataFrame] | None, max_lag_minutes: float
) -> bool:
    run_id = f"trading-{datetime.now(UTC):%Y%m%dT%H%M%S}"
    results = run_checks(spark, t, w, source, max_lag_minutes)
    record(spark, t, run_id, results)
    blocking = [r.check_name for r in results if not r.passed and r.severity is Severity.ERROR]
    if blocking:
        log("trading_publish_blocked", {"run_id": run_id, "failed_checks": blocking}, "ERROR")
        return False
    log("trading_published", {"run_id": run_id, "snapshot_id": publish(spark, t, t.fills_execution)})
    return True
