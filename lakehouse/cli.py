"""Shared entry-point plumbing: every job takes the catalog and checkpoint root on the command line."""

import argparse
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import SparkSession

from lakehouse.tables import Tables, ensure_tables, migrate


@dataclass(frozen=True, slots=True)
class JobArgs:
    catalog: str
    checkpoint_root: str
    extra: argparse.Namespace


def parse(argv: list[str] | None = None, configure: Callable[[argparse.ArgumentParser], None] | None = None) -> JobArgs:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lake")
    parser.add_argument("--checkpoint-root", required=True, help="gs://bucket/checkpoints")
    if configure is not None:
        configure(parser)
    ns = parser.parse_args(argv)
    return JobArgs(catalog=ns.catalog, checkpoint_root=ns.checkpoint_root.rstrip("/"), extra=ns)


def session(app_name: str, catalog: str) -> tuple[SparkSession, Tables]:
    # Catalog connection settings arrive as Spark properties from the Airflow batch spec,
    # so the same code runs against the BigLake REST catalog in GCP and a local catalog in tests.
    spark = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    tables = Tables(catalog)
    ensure_tables(spark, tables)
    migrate(spark, tables)
    return spark, tables
