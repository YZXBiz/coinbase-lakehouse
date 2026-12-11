"""Benchmark the pipeline's design choices on a local Iceberg warehouse; writes docs/benchmark.md.

Each scenario answers a question the design makes a claim about:
  scale        how the one-batch pipeline (silver -> gold -> DQ) grows with volume
  incremental  what a 1% top-up costs against rebuilding the day from bronze
  small files  what stream-sized commits do to reads and to the pipeline, and what compaction buys back

Everything runs the real job code (lakehouse/*) on synthetic Coinbase messages that go through the real parser.
Absolute numbers are this machine's; the ratios are the point. Run with `make bench`.
"""

import argparse
import os
import platform
import shutil
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import dq, gold, maintenance, reprocess, silver
from lakehouse.local import ICEBERG_PACKAGE, local_session
from lakehouse.tables import NAMESPACES, Tables, ensure_tables

OUT = Path(__file__).resolve().parent.parent / "docs" / "benchmark.md"
PRODUCTS = ("BTC-USD", "ETH-USD")
# Bronze lands as stream micro-batches. One append is one file here, and one file is one read task: landing
# everything in one commit would time a single core.
BATCHES = 10

# Measured in GCP on 2026-12-10 from Dataproc's own usage accounting (runtimeInfo.approximateUsage of the batches
# named), at list price: $0.06 per standard DCU-hour, $0.000054795 per GiB-hour of shuffle storage.
CLOUD_COST = """
## Cost per million events (measured in GCP)

From the batches of the 2026-12-10 cloud run, using Dataproc's own usage accounting
(`runtimeInfo.approximateUsage`) at list price from the Cloud Billing catalog for us-central1 (SKUs "Data
Compute Unit (milli) Hours - Dataproc Serverless Batch", $0.00006 per milli-DCU-hour = $0.06 per DCU-hour, and
"Dataproc Serverless Shuffle Storage GB-Months", $0.04 per GiB-month):

| Workload | Batch | Usage | Cost | Events | Per million events |
|---|---|---|---:|---:|---:|
| Kafka → bronze stream (market trades + CDC) | `stream-bronze-20261210-214254-45f87a`, 8.7 min | 0.52 DCU-h, 46.9 GiB-h shuffle | $0.034 | 47,337 | $0.72 |
| Incremental pipeline run (both products) | `pipeline-20261210-214521-3bb07b` | 0.27 DCU-h, 24.1 GiB-h shuffle | $0.017 | one run | ≈ $0.80 per day at 48 runs |

Read the $0.72 as an upper bound, not a unit cost: the stream ran 8.7 minutes at about 90 events/s, so it is
mostly the 12-DCU minimum billed while executors wait. A serverless batch bills its executors whatever flows
through them, so the cost per event falls as volume grows until they are busy. The local `scale` rows (throughput
rising from 100k to 1M trades) show the same amortization.
"""


@dataclass(frozen=True, slots=True)
class Result:
    scenario: str
    step: str
    rows: int
    seconds: float
    note: str = ""


def timed(fn: Callable[[], object]) -> float:
    start = time.perf_counter()
    fn()
    return time.perf_counter() - start


def best_of(fn: Callable[[], object], n: int = 3) -> float:
    return min(timed(fn) for _ in range(n))


def reset(spark: SparkSession, t: Tables) -> None:
    ensure_tables(spark, t)  # creates the namespaces on a fresh warehouse
    for ns in NAMESPACES:
        for row in spark.sql(f"SHOW TABLES IN {t.catalog}.{ns}").collect():
            spark.sql(f"DROP TABLE {t.catalog}.{ns}.{row['tableName']} PURGE")
    ensure_tables(spark, t)


def land(spark: SparkSession, t: Tables, first_id: int, n: int, *, end: datetime, commits: int = BATCHES) -> None:
    """n trades as Coinbase messages in bronze, spread over the 2 hours before `end`, in `commits` appends."""
    span = timedelta(hours=2).total_seconds()
    per = -(-n // commits)
    for c in range(commits):
        lo, hi = first_id + c * per, min(first_id + (c + 1) * per, first_id + n)
        if lo >= hi:
            break
        traded = F.lit(end) - F.make_dt_interval(secs=F.lit(span) * (F.lit(first_id + n) - F.col("id")) / F.lit(n))
        product = F.when(F.col("id") % 2 == 0, PRODUCTS[0]).otherwise(PRODUCTS[1])
        payload = F.to_json(F.struct(
            F.lit("match").alias("type"),
            (F.floor(F.col("id") / 2) + 1).alias("trade_id"),  # contiguous per product: continuity holds
            product.alias("product_id"),
            F.when(F.col("id") % 3 == 0, "sell").otherwise("buy").alias("side"),
            (F.lit(50_000) + (F.col("id") % 1000) / 10).cast("decimal(12,2)").cast("string").alias("price"),
            ((F.col("id") % 97 + 1) / 1000).cast("decimal(8,4)").cast("string").alias("size"),
            F.date_format(traded, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("time"),
        ))  # fmt: skip
        rows = spark.range(lo, hi).select(
            F.lit("kafka").alias("source"), (F.col("id") % 3).cast("int").alias("kafka_partition"),
            F.col("id").alias("kafka_offset"), traded.alias("kafka_ts"), product.alias("product_id"),
            payload.alias("payload"),
            F.lit(end).alias("ingested_at"),
        )  # fmt: skip
        rows.writeTo(t.bronze).append()


def data_files(spark: SparkSession, table: str) -> int:
    row = spark.sql(f"SELECT count(*) FROM {table}.files").first()
    assert row is not None
    return int(row[0])


def pipeline(spark: SparkSession, t: Tables, checkpoints: str) -> dict[str, float]:
    return {
        "silver": timed(lambda: silver.run(spark, t, checkpoints)),
        "gold": timed(lambda: gold.run(spark, t, checkpoints)),
        "dq + publish": timed(lambda: dq.run(spark, t, window_hours=3, max_lag_minutes=60)),
    }


def scale(spark: SparkSession, t: Tables, scratch: Path, sizes: tuple[int, ...]) -> list[Result]:
    results: list[Result] = []
    for n in sizes:
        reset(spark, t)
        land(spark, t, 0, n, end=datetime.now(UTC).replace(tzinfo=None))
        stages = pipeline(spark, t, str(scratch / f"scale-{n}"))
        landed = spark.table(t.silver).count()
        if landed != n:  # a benchmark of rejected rows measures nothing
            raise RuntimeError(f"{n} synthetic trades in, {landed} in silver: the generator broke the contract")
        total = sum(stages.values())
        results += [Result("scale", step, n, s) for step, s in stages.items()]
        results.append(Result("scale", "total", n, total, f"{n / total:,.0f} trades/s"))
    return results


def incremental(spark: SparkSession, t: Tables, scratch: Path, base: int) -> list[Result]:
    reset(spark, t)
    now = datetime.now(UTC).replace(tzinfo=None)
    checkpoints = str(scratch / "incremental")
    land(spark, t, 0, base, end=now - timedelta(minutes=5))
    pipeline(spark, t, checkpoints)
    top_up = base // 100
    land(spark, t, base, top_up, end=now)
    stages = pipeline(spark, t, checkpoints)
    today = now.date()
    rebuild = timed(lambda: reprocess.run(spark, t, today - timedelta(days=1), today + timedelta(days=1),
                                          max_lag_minutes=60))  # fmt: skip
    inc = sum(stages.values())
    return [
        Result("incremental", "1% top-up, incremental", top_up, inc),
        Result(
            "incremental", "same day, rebuilt from bronze", base + top_up, rebuild, f"{rebuild / inc:.1f}x the top-up"
        ),
    ]


def small_files(spark: SparkSession, t: Tables, n: int, commits: int) -> list[Result]:
    reset(spark, t)
    now = datetime.now(UTC).replace(tzinfo=None)
    land(spark, t, 0, n, end=now, commits=commits)
    # A consumer that reads every payload, as an audit or a rebuild does (counting one column would not).
    scan = lambda: spark.sql(f'SELECT count(*) FROM {t.bronze} WHERE payload LIKE \'%"side":"sell"%\'').collect()  # noqa: E731
    today = now.date()
    rebuild = lambda: reprocess.run(spark, t, today - timedelta(days=1), today + timedelta(days=1), max_lag_minutes=60)  # noqa: E731
    files_before, scan_before, rebuild_before = data_files(spark, t.bronze), best_of(scan), best_of(rebuild, 2)
    maintenance.maintain(spark, t, snapshot_days=3, bronze_days=30)
    files_after, scan_after, rebuild_after = data_files(spark, t.bronze), best_of(scan), best_of(rebuild, 2)
    return [
        Result("small files", f"bronze payload scan, {files_before} files", n, scan_before),
        Result("small files", f"bronze payload scan, {files_after} files after compaction", n, scan_after,
               f"{scan_before / scan_after:.1f}x"),
        Result("small files", f"day rebuild from bronze, {files_before} files", n, rebuild_before),
        Result("small files", f"day rebuild from bronze, {files_after} files", n, rebuild_after,
               f"{rebuild_before / rebuild_after:.1f}x"),
    ]  # fmt: skip


def render(results: list[Result], cores: int, started: datetime, elapsed: float) -> str:
    machine = f"{platform.system()} {platform.machine()}, {os.cpu_count()} CPUs; Spark local[{cores}]"
    stack = f"PySpark {version('pyspark')}, Iceberg {ICEBERG_PACKAGE.rsplit(':', 1)[1]}"
    lines = [
        "# Benchmark",
        "",
        f"Generated by `make bench` (scripts/benchmark.py) on {started:%Y-%m-%d}: "
        f"{machine}; {stack}; {elapsed / 60:.0f} minutes in all.",
        "Absolute numbers are this machine's; the ratios are the point. Stages run once (they change the tables);",
        "reads are the best of three. What the numbers mean: "
        "[architecture.md](architecture.md#what-the-benchmark-found).",
        "",
        "| Scenario | Step | Rows | Seconds | |",
        "|---|---|---:|---:|---|",
    ]
    lines += [f"| {r.scenario} | {r.step} | {r.rows:,} | {r.seconds:.2f} | {r.note} |" for r in results]
    lines += ["", CLOUD_COST.strip(), ""]
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--sizes", type=int, nargs="+", default=[100_000, 1_000_000])
    parser.add_argument("--commits", type=int, default=300, help="appends for the small-files scenario")
    parser.add_argument("--cores", type=int, default=os.cpu_count() or 2)
    args = parser.parse_args()

    started = datetime.now(UTC)
    scratch = Path(tempfile.mkdtemp(prefix="lakehouse-bench-"))
    spark = local_session(str(scratch / "warehouse"), "benchmark", cores=args.cores)
    t = Tables("lake")
    try:
        reset(spark, t)
        land(spark, t, 0, 10_000, end=datetime.now(UTC).replace(tzinfo=None))  # JVM and planner warm-up, not measured
        pipeline(spark, t, str(scratch / "warmup"))
        results = scale(spark, t, scratch, tuple(args.sizes))
        results += incremental(spark, t, scratch, max(args.sizes))
        results += small_files(spark, t, max(args.sizes), args.commits)
    finally:
        spark.stop()
        shutil.rmtree(scratch, ignore_errors=True)
    elapsed = (datetime.now(UTC) - started).total_seconds()
    OUT.write_text(render(results, args.cores, started, elapsed))
    print(OUT.read_text())


if __name__ == "__main__":
    main()
