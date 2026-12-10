"""Analyst marts: `dbt build` of analytics/ in this Spark session, published as a set or not at all.

dbt replaces each mart table before running its tests, so on its own a failing test would leave a bad mart live.
Iceberg closes that gap: every mart's snapshot is recorded first, and if any model or test fails, all marts go
back to those snapshots (or are dropped, if this run created them). Readers see the previous good set throughout.
"""

import argparse
import tempfile
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse import cli, lineage
from lakehouse.log import log
from lakehouse.tables import Tables

PROJECT = Path(__file__).resolve().parent.parent / "analytics"
KEEP_SNAPSHOTS = 5  # at least 2: a failed run restores the previous one
OK = ("success", "pass")  # dbt's node statuses for a built model and a passing test


class MartsFailed(RuntimeError):
    """dbt could not build or verify the marts; they were restored to the previous good set."""


def current_snapshot(spark: SparkSession, table: str) -> int | None:
    if not spark.catalog.tableExists(table):
        return None
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return None if row is None else int(row[0])


@contextmanager
def current_catalog(spark: SparkSession, catalog: str) -> Generator[None]:
    """dbt names tables schema.table; resolve them in the lake catalog for the duration of the build only."""
    previous = spark.catalog.currentCatalog()
    spark.catalog.setCurrentCatalog(catalog)
    try:
        yield
    finally:
        spark.catalog.setCurrentCatalog(previous)


def restore(spark: SparkSession, t: Tables, before: Mapping[str, int | None]) -> None:
    for table, snapshot in before.items():
        if snapshot is None:
            spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        elif current_snapshot(spark, table) != snapshot:
            # set_current_snapshot, not rollback: a replaced table's new snapshot does not descend from the old one.
            spark.sql(f"CALL {t.catalog}.system.set_current_snapshot('{t.short(table)}', {snapshot})")
        log("mart_restored", {"table": table, "snapshot_id": snapshot}, "WARNING")


def build(spark: SparkSession, t: Tables, project: Path = PROJECT) -> None:
    from dbt.cli.main import dbtRunner  # the analytics dependency group; only this job needs it

    before = {table: current_snapshot(spark, table) for table in t.marts}
    with tempfile.TemporaryDirectory() as scratch, current_catalog(spark, t.catalog):
        result = dbtRunner().invoke([
            "build", "--project-dir", str(project), "--profiles-dir", str(project),
            "--target-path", f"{scratch}/target", "--log-path", f"{scratch}/logs", "--log-level", "warn",
        ])  # fmt: skip
    nodes = getattr(result.result, "results", None) or []
    failed = [n.node.unique_id for n in nodes if str(n.status) not in OK]
    for node in nodes:
        fields = {"node": node.node.unique_id, "status": str(node.status), "seconds": node.execution_time}
        log("dbt_node", fields | {"message": node.message}, "INFO" if str(node.status) in OK else "ERROR")
    if not result.success:
        restore(spark, t, before)
        raise MartsFailed(f"dbt build failed ({failed or result.exception}); marts restored to the previous set")
    for table in t.marts:
        spark.sql(
            f"CALL {t.catalog}.system.expire_snapshots(table => '{t.short(table)}', retain_last => {KEEP_SNAPSHOTS})"
        )
    log("marts_published", {"tables": list(t.marts)})


def run(spark: SparkSession, t: Tables, project: Path = PROJECT) -> None:
    with lineage.tracked(spark, t, "marts"):
        build(spark, t, project)


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--project", type=Path, default=PROJECT, help="the dbt project (analytics/)")

    args = cli.parse(configure=configure)
    spark, t = cli.session("marts", args.catalog)
    run(spark, t, args.extra.project)


if __name__ == "__main__":
    main()
