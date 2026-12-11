"""The self-service control plane: a data product declared in one ODCS contract, built by the platform.

A contract table with a `transform` custom property is declarative. From that one file the platform:
  - creates the Iceberg table (columns, types, nullability, partitioning) with an audit branch;
  - rebuilds it from the SQL onto the audit branch, keeping `retention` days of rows;
  - measures the contract's quality rules (ODCS library metrics and sql), records them like every DQ check
    (ops.dq_results, `dq_check` log events, so the existing DQ alert covers them), and fast-forwards main only
    when no error-severity rule failed;
  - derives lineage from the tables the SQL reads, and refuses SQL that reads a table without a contract;
  - evaluates the product's SLO from its `errorRate` SLA (ops.slo_status, so the existing SLO alerts cover it);
  - schedules it: dags/lakehouse_products.py makes one DAG per declarative contract from its `frequency` SLA.

Adding a product is adding a contract file. Nothing in this module names a product.
"""

import argparse
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import sqlglot
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sqlglot import exp

from governance import contracts
from governance.contracts import Contract, Metric, Rule, TableSpec
from lakehouse import cli, dq, lineage, slo
from lakehouse.dq import CheckResult, Severity
from lakehouse.log import log
from lakehouse.tables import AUDIT_BRANCH, COMMON_PROPERTIES, Tables, ensure_audit_branch, in_catalog

KEEP_SNAPSHOTS = 20


class ProductError(ValueError):
    """A declarative product the platform refuses to build: it would break a platform guarantee."""


@dataclass(frozen=True, slots=True)
class Declared:
    contract: Contract
    table: TableSpec

    @property
    def job(self) -> str:
        return f"product:{self.table.physical_name}"

    @property
    def transform(self) -> str:
        assert self.table.pipeline is not None  # declared() only yields tables with one
        return self.table.pipeline.transform

    @property
    def inputs(self) -> tuple[str, ...]:
        """The lake tables the SQL reads (namespace.table), found by parsing it, CTE names excluded."""
        tree = sqlglot.parse_one(self.transform, read="spark")
        ctes = {cte.alias_or_name for cte in tree.find_all(exp.CTE)}
        return tuple(sorted({f"{t.db}.{t.name}" for t in tree.find_all(exp.Table) if t.name not in ctes}))

    @property
    def objective(self) -> slo.Slo | None:
        sla = self.contract.sla("errorRate")
        if sla is None:
            return None
        assert self.table.pipeline is not None
        blocking = tuple(r.name for r in self.table.pipeline.rules if r.severity == "error")
        name = f"{self.contract.data_product.replace('-', '_')}_quality"  # [a-z_]: the alert metric's label pattern
        purpose = f"Runs where every blocking rule of {self.table.physical_name} passed."
        return slo.Slo(name, self.contract.data_product, 1 - float(sla.value), blocking, purpose)


def declared(all_contracts: Mapping[str, Contract]) -> list[Declared]:
    """Every declarative table, checked against what the platform guarantees: it reads only contracted tables."""
    known = set(contracts.tables(all_contracts))
    found = [Declared(c, t) for c in all_contracts.values() for t in c.tables if t.pipeline is not None]
    for d in found:
        if unknown := [i for i in d.inputs if i not in known]:
            raise ProductError(f"{d.table.physical_name} reads {unknown}, which no contract describes")
    return found


def find(all_contracts: Mapping[str, Contract], physical_name: str) -> Declared:
    for d in declared(all_contracts):
        if d.table.physical_name == physical_name:
            return d
    raise ProductError(f"no declarative table {physical_name}")


def ensure(spark: SparkSession, t: Tables, d: Declared) -> str:
    """Create the table as its contract describes it; returns its full name."""
    assert d.table.pipeline is not None
    table = f"{t.catalog}.{d.table.physical_name}"
    columns = ",\n".join(f"{c.name} {c.physical_type}{' NOT NULL' if c.required else ''}" for c in d.table.columns)
    partition = f"PARTITIONED BY ({', '.join(d.table.pipeline.partition_by)})" if d.table.pipeline.partition_by else ""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {t.catalog}.{d.table.physical_name.split('.')[0]}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg {partition}
        COMMENT '{d.table.description.replace("'", "")}'
        TBLPROPERTIES ({COMMON_PROPERTIES}, 'write.wap.enabled' = 'true')
    """)
    ensure_audit_branch(spark, table)
    return table


def measure(spark: SparkSession, source: str, rule: Rule) -> float:
    """The rule's measured value on `source` (a table reference), as ODCS defines the metric."""
    if rule.query is not None:
        query, params = rule.query.replace("${table}", source), {}
    else:
        args, col = rule.arguments or {}, rule.column
        match rule.metric:
            case Metric.ROW_COUNT:
                query, params = f"SELECT count(*) FROM {source}", {}
            case Metric.NULL_VALUES:
                query, params = f"SELECT count(*) FROM {source} WHERE {col} IS NULL", {}
            case Metric.DUPLICATE_VALUES:
                key_columns = list(args.get("properties", [])) or ([col] if col is not None else [])
                if not key_columns:
                    raise ProductError(f"rule {rule.name}: duplicateValues needs a column or arguments.properties")
                keys = ", ".join(key_columns)
                query = f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) AS n FROM {source} GROUP BY {keys})"
                params = {}
            case Metric.INVALID_VALUES if "pattern" in args:
                query = f"SELECT count(*) FROM {source} WHERE {col} IS NOT NULL AND NOT CAST({col} AS STRING) RLIKE :p"
                params = {"p": args["pattern"]}
            case Metric.INVALID_VALUES:
                valid = list(args.get("validValues", []))
                markers = ", ".join(f":v{i}" for i in range(len(valid))) or "NULL"
                query = f"SELECT count(*) FROM {source} WHERE {col} IS NOT NULL AND {col} NOT IN ({markers})"
                params = {f"v{i}": v for i, v in enumerate(valid)}
            case _:
                raise ProductError(f"rule {rule.name}: no metric")
    row = spark.sql(query, args=params).first()
    return float(row[0]) if row is not None and row[0] is not None else 0.0


def check(spark: SparkSession, table: str, d: Declared) -> list[CheckResult]:
    """Every rule of the contract, measured on the audit branch (what would be published)."""
    assert d.table.pipeline is not None
    source = f"{table} VERSION AS OF '{AUDIT_BRANCH}'"
    results = []
    for rule in d.table.pipeline.rules:
        value = measure(spark, source, rule)
        threshold = rule.threshold if isinstance(rule.threshold, float) else None
        results.append(CheckResult(
            rule.name, d.table.physical_name, Severity.ERROR if rule.severity == "error" else Severity.WARN,
            rule.operator.holds(value, rule.threshold), value, threshold,
            {"operator": rule.operator.value, "threshold": rule.threshold, "metric": rule.metric or "sql"},
        ))  # fmt: skip
    return results


def build(spark: SparkSession, t: Tables, d: Declared, now: datetime) -> bool:
    """Rebuild, audit and (if it passes) publish one declarative table; returns whether it was published."""
    table = ensure(spark, t, d)
    with in_catalog(spark, t.catalog):
        rows = spark.sql(d.transform)
    rows = rows.select(*(F.col(c.name).cast(c.physical_type).alias(c.name) for c in d.table.columns))
    retention = d.contract.sla("retention")
    if retention is not None and retention.element.startswith(f"{d.table.name}."):  # element: table.column
        column = retention.element.split(".", 1)[1]
        rows = rows.where(F.col(column) >= F.lit(now - timedelta(days=float(retention.value))))
    rows.writeTo(f"{table}.branch_{AUDIT_BRANCH}").overwrite(F.lit(True))

    results = check(spark, table, d)
    dq.record(spark, t, f"{d.job}:{uuid.uuid4()}", results)
    ok = all(r.passed or r.severity is not Severity.ERROR for r in results)
    if ok:
        dq.publish(spark, t, table)
    log("product_built", {"table": d.table.physical_name, "published": ok, "rows": spark.table(table).count()})

    cutoff = now - timedelta(days=3)
    spark.sql(f"CALL {t.catalog}.system.expire_snapshots(table => '{d.table.physical_name}', "
              f"older_than => TIMESTAMP '{cutoff}', retain_last => {KEEP_SNAPSHOTS})")  # fmt: skip
    if (objective := d.objective) is not None:
        evaluated = datetime.now(UTC).replace(tzinfo=None)  # after this run's checks were recorded, so it counts
        slo.record(spark, t, [slo.evaluate(objective, slo.runs_of(spark, t, objective, evaluated), evaluated)])
    return ok


def run(spark: SparkSession, t: Tables, d: Declared) -> bool:
    io = lineage.Io(d.inputs, (d.table.physical_name,))
    with lineage.tracked(spark, t, d.job, io):
        return build(spark, t, d, datetime.now(UTC).replace(tzinfo=None))


def main() -> None:
    def configure(p: argparse.ArgumentParser) -> None:
        p.add_argument("--table", required=True, help="the declarative table to build, e.g. gold.volatility_1h")

    args = cli.parse(configure=configure)
    spark, t = cli.session("product", args.catalog)
    if not run(spark, t, find(contracts.load(), args.extra.table)):
        raise SystemExit(1)  # a blocked publish fails the task, like the pipeline


if __name__ == "__main__":
    main()
