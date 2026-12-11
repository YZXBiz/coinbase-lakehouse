"""Data contracts (ODCS) as the source of truth for every lake table, and the checks that keep them true.

The YAML is validated against the ODCS JSON schema and parsed into typed, immutable objects once, at load. An
unknown classification or a missing layer fails there, so the checks below work on facts, not on dictionaries:

- drift: a table's real schema vs its contract (columns, types, nullability), both directions
- breaking changes: a change consumers would notice needs a new major version
- classification: cleartext personal data (`restricted`) stays in bronze
- catalog: a readable index of datasets, owners and SLAs, generated from the contracts
"""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from functools import cache
from importlib import resources
from importlib.resources.abc import Traversable
from typing import Any

import jsonschema
import jsonschema.protocols
import yaml

# Through importlib.resources, not __file__: in Spark the package is imported from the code zip.
ROOT = resources.files("governance")
CONTRACTS = ROOT / "contracts"
ODCS_SCHEMA = ROOT / "odcs-json-schema-v3.2.0.json"
CATALOG = ROOT / "CATALOG.md"


class Classification(StrEnum):
    """Declared from least to most sensitive: the order is the sensitivity ranking."""

    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"  # pseudonymous personal data: account ids, email tokens, trading activity
    RESTRICTED = "restricted"  # cleartext personal data

    @property
    def rank(self) -> int:
        return list(Classification).index(self)


class Layer(StrEnum):
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"
    OPS = "ops"
    MARTS = "marts"


# Restricted data lives only in raw landing tables, which the pipeline alone reads; downstream gets tokens or nothing.
ALLOWED_LAYERS: dict[Classification, frozenset[Layer]] = {
    Classification.PUBLIC: frozenset(Layer),
    Classification.INTERNAL: frozenset(Layer),
    Classification.CONFIDENTIAL: frozenset(Layer),
    Classification.RESTRICTED: frozenset({Layer.BRONZE}),
}


class ContractError(ValueError):
    """A contract file that is not valid ODCS, or breaks this repository's conventions."""


@dataclass(frozen=True, slots=True)
class Column:
    """A column as the table really has it."""

    name: str
    physical_type: str
    required: bool


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    """A column as the contract promises it."""

    name: str
    physical_type: str
    required: bool
    classification: Classification


class Engine(StrEnum):
    """What enforces a quality check: the pipeline's own DQ code, or a dbt test in analytics/."""

    LAKEHOUSE_DQ = "lakehouse-dq"
    DBT = "dbt"


@dataclass(frozen=True, slots=True)
class QualityCheck:
    engine: Engine
    name: str  # the check's name in its engine: a CheckResult name, or a dbt test's explicit name


class Operator(StrEnum):
    """ODCS comparison operators: the rule passes when the measured value satisfies it."""

    MUST_BE = "mustBe"
    MUST_NOT_BE = "mustNotBe"
    MUST_BE_GREATER_THAN = "mustBeGreaterThan"
    MUST_BE_GREATER_OR_EQUAL_TO = "mustBeGreaterOrEqualTo"
    MUST_BE_LESS_THAN = "mustBeLessThan"
    MUST_BE_LESS_OR_EQUAL_TO = "mustBeLessOrEqualTo"
    MUST_BE_BETWEEN = "mustBeBetween"
    MUST_NOT_BE_BETWEEN = "mustNotBeBetween"

    def holds(self, value: float, threshold: float | tuple[float, float]) -> bool:
        if isinstance(threshold, tuple):
            low, high = threshold
            inside = low <= value <= high
            return inside if self is Operator.MUST_BE_BETWEEN else not inside
        return {
            Operator.MUST_BE: value == threshold,
            Operator.MUST_NOT_BE: value != threshold,
            Operator.MUST_BE_GREATER_THAN: value > threshold,
            Operator.MUST_BE_GREATER_OR_EQUAL_TO: value >= threshold,
            Operator.MUST_BE_LESS_THAN: value < threshold,
            Operator.MUST_BE_LESS_OR_EQUAL_TO: value <= threshold,
        }[self]


class Metric(StrEnum):
    """The ODCS library metrics the platform measures. Each yields a count of rows."""

    NULL_VALUES = "nullValues"  # rows where the column is null
    DUPLICATE_VALUES = "duplicateValues"  # rows beyond the first per key (column, or arguments.properties)
    ROW_COUNT = "rowCount"
    INVALID_VALUES = "invalidValues"  # rows outside arguments.validValues or not matching arguments.pattern


@dataclass(frozen=True, slots=True)
class Rule:
    """A quality rule the platform executes itself (ODCS type library or sql), for declarative tables."""

    name: str
    severity: str  # error blocks publishing; anything else only alerts
    operator: Operator
    threshold: float | tuple[float, float]
    metric: Metric | None = None
    column: str | None = None
    arguments: Mapping[str, Any] | None = None
    query: str | None = None  # type sql: a scalar query over ${table}


@dataclass(frozen=True, slots=True)
class Pipeline:
    """How the platform builds a declarative table: everything comes from its contract."""

    transform: str  # Spark SQL over published (main) lake tables; the table is rebuilt from it each run
    partition_by: tuple[str, ...]  # Iceberg partition transforms, e.g. days(hour)
    rules: tuple[Rule, ...]

    @property
    def inputs(self) -> tuple[str, ...]:
        """The lake tables the SQL reads (namespace.table), parsed from it; CTE names are not tables."""
        import sqlglot  # only the platform's jobs and DAGs need it, not every contract reader
        from sqlglot import exp

        tree = sqlglot.parse_one(self.transform, read="spark")
        ctes = {cte.alias_or_name for cte in tree.find_all(exp.CTE)}
        return tuple(sorted({f"{t.db}.{t.name}" for t in tree.find_all(exp.Table) if t.name not in ctes}))


@dataclass(frozen=True, slots=True)
class TableSpec:
    name: str
    physical_name: str  # namespace.table, e.g. gold.ohlcv_1m
    layer: Layer
    description: str
    granularity: str
    columns: tuple[ColumnSpec, ...]
    quality_checks: tuple[QualityCheck, ...]  # enforced by code (custom); rules of declarative tables are in pipeline
    pipeline: Pipeline | None = None  # set for declarative tables: the platform builds them from the contract

    @property
    def sensitivity(self) -> Classification:
        return max((c.classification for c in self.columns), key=lambda c: c.rank)


@dataclass(frozen=True, slots=True)
class Sla:
    property: str
    value: float
    unit: str
    element: str
    schedule: str = ""  # cron, for a frequency SLA
    scheduler: str = ""  # cron, or event (run when an input is published)


@dataclass(frozen=True, slots=True)
class Contract:
    id: str
    version: str
    data_product: str
    owners: tuple[str, ...]
    tables: tuple[TableSpec, ...]
    slas: tuple[Sla, ...]

    def sla(self, prop: str) -> Sla | None:
        return next((s for s in self.slas if s.property == prop), None)

    @property
    def major(self) -> int:
        return int(self.version.split(".", maxsplit=1)[0])


@cache
def _validator() -> jsonschema.protocols.Validator:
    return jsonschema.Draft201909Validator(json.loads(ODCS_SCHEMA.read_text()))


def odcs_errors(document: Mapping[str, Any]) -> list[str]:
    """Where a raw contract document breaks the ODCS JSON schema; empty means valid."""
    return [f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}" for e in _validator().iter_errors(document)]


def _layer(obj: Mapping[str, Any]) -> Layer:
    tags = [str(t).removeprefix("layer:") for t in obj.get("tags", []) if str(t).startswith("layer:")]
    if len(tags) != 1 or tags[0] not in Layer:
        raise ContractError(
            f"{obj['physicalName']}: needs exactly one layer tag, one of {[f'layer:{x}' for x in Layer]}"
        )
    return Layer(tags[0])


def _column(table: str, p: Mapping[str, Any]) -> ColumnSpec:
    cls = p.get("classification")
    if cls not in Classification:
        raise ContractError(
            f"{table}.{p['name']}: classification {cls!r} is not one of {[c.value for c in Classification]}"
        )
    return ColumnSpec(p["name"], p["physicalType"], bool(p.get("required", False)), Classification(cls))


def _quality(table: str, q: Mapping[str, Any]) -> QualityCheck:
    engine = q.get("engine")
    if engine not in Engine:
        raise ContractError(f"{table}: quality engine {engine!r} is not one of {[e.value for e in Engine]}")
    return QualityCheck(Engine(engine), q["implementation"])


def _rule(table: str, q: Mapping[str, Any], column: str | None) -> Rule:
    where = f"{table if column is None else f'{table}.{column}'} rule {q.get('name')!r}"
    if "name" not in q:
        raise ContractError(f"{where}: a declarative rule needs a name (it is the check's name in ops.dq_results)")
    operators = [op for op in Operator if op.value in q]
    if len(operators) != 1:
        raise ContractError(f"{where}: needs exactly one operator, one of {[o.value for o in Operator]}")
    op = operators[0]
    raw = q[op.value]
    threshold = (float(raw[0]), float(raw[1])) if isinstance(raw, list) else float(raw)
    if isinstance(threshold, tuple) != (op in (Operator.MUST_BE_BETWEEN, Operator.MUST_NOT_BE_BETWEEN)):
        raise ContractError(
            f"{where}: {op.value} takes {'[low, high]' if isinstance(threshold, float) else 'one value'}"
        )
    severity = q.get("severity", "error")
    if q.get("type") == "sql":
        return Rule(q["name"], severity, op, threshold, query=q["query"])
    metric = q.get("metric")
    if q.get("type") != "library" or metric not in Metric:
        raise ContractError(f"{where}: declarative rules are type sql or library with a metric in {list(Metric)}")
    return Rule(q["name"], severity, op, threshold, Metric(metric), column, q.get("arguments"))


def _custom(obj: Mapping[str, Any]) -> dict[str, Any]:
    return {c["property"]: c["value"] for c in obj.get("customProperties", [])}


def _pipeline(obj: Mapping[str, Any]) -> Pipeline | None:
    custom = _custom(obj)
    if "transform" not in custom:
        return None
    table = obj["physicalName"]
    rules = [_rule(table, q, None) for q in obj.get("quality", [])]
    rules += [_rule(table, q, p["name"]) for p in obj["properties"] for q in p.get("quality", [])]
    return Pipeline(str(custom["transform"]), tuple(custom.get("partitionBy", ())), tuple(rules))


def parse(document: Mapping[str, Any]) -> Contract:
    """The only door from YAML into the typed model: ODCS-valid and complete, or ContractError."""
    if errors := odcs_errors(document):
        raise ContractError(f"{document.get('id', '<no id>')} is not valid ODCS: {errors}")
    tables = tuple(
        TableSpec(
            name=obj["name"],
            physical_name=obj["physicalName"],
            layer=_layer(obj),
            description=obj["description"],
            granularity=obj["dataGranularityDescription"],
            columns=tuple(_column(obj["physicalName"], p) for p in obj["properties"]),
            # A declarative table's quality entries are rules the platform runs; elsewhere they name code checks.
            quality_checks=()
            if "transform" in _custom(obj)
            else tuple(_quality(obj["physicalName"], q) for q in obj.get("quality", [])),
            pipeline=_pipeline(obj),
        )
        for obj in document.get("schema", [])
    )
    return Contract(
        id=document["id"],
        version=document["version"],
        data_product=document["dataProduct"],
        owners=tuple(m["username"] for m in document["team"]["members"] if m.get("role") == "owner"),
        tables=tables,
        slas=tuple(
            Sla(
                s["property"],
                s["value"],
                s.get("unit", ""),
                s.get("element", ""),
                s.get("schedule", ""),
                s.get("scheduler", ""),
            )
            for s in document.get("slaProperties", [])
        ),
    )


def read(path: Traversable) -> dict[str, Any]:
    return yaml.safe_load(path.read_text())


def load(directory: Traversable = CONTRACTS) -> dict[str, Contract]:
    """Every contract, by file name."""
    files = sorted((p for p in directory.iterdir() if p.name.endswith(".odcs.yaml")), key=lambda p: p.name)
    return {p.name: parse(read(p)) for p in files}


def tables(contracts: Mapping[str, Contract]) -> dict[str, tuple[Contract, TableSpec]]:
    """Each table (by physical name) with its contract. A table in two contracts is an error."""
    found: dict[str, tuple[Contract, TableSpec]] = {}
    for contract in contracts.values():
        for table in contract.tables:
            if table.physical_name in found:
                other = found[table.physical_name][0].id
                raise ContractError(f"{table.physical_name} is in two contracts: {other} and {contract.id}")
            found[table.physical_name] = (contract, table)
    return found


def drift(spec: TableSpec, actual: Iterable[Column]) -> list[str]:
    """Differences between a table and its contract; empty means they agree."""
    expected = {c.name: c for c in spec.columns}
    real = {c.name: c for c in actual}
    name = spec.physical_name
    problems = [f"{name}.{n}: in the table, not in the contract" for n in real.keys() - expected.keys()]
    problems += [f"{name}.{n}: in the contract, not in the table" for n in expected.keys() - real.keys()]
    for col in sorted(expected.keys() & real.keys()):
        promised, has = expected[col], real[col]
        if promised.physical_type != has.physical_type:
            problems.append(f"{name}.{col}: contract says {promised.physical_type}, table has {has.physical_type}")
        if promised.required != has.required:
            problems.append(f"{name}.{col}: contract required={promised.required}, table {has.required}")
    return sorted(problems)


def classification_problems(contracts: Mapping[str, Contract]) -> list[str]:
    return [
        f"{name}.{c.name}: {c.classification} data may not live in the {spec.layer} layer"
        for name, (_, spec) in tables(contracts).items()
        for c in spec.columns
        if spec.layer not in ALLOWED_LAYERS[c.classification]
    ]


def breaking_changes(old: Contract, new: Contract) -> list[str]:
    """What would break a consumer of `old`: a table or column gone, a type changed, a column newly required."""
    changes = []
    after_tables = {t.name: t for t in new.tables}
    for before in old.tables:
        after = after_tables.get(before.name)
        if after is None:
            changes.append(f"table {before.name} removed")
            continue
        after_columns = {c.name: c for c in after.columns}
        for col in before.columns:
            now = after_columns.get(col.name)
            if now is None:
                changes.append(f"{before.name}.{col.name} removed")
            elif now.physical_type != col.physical_type:
                changes.append(f"{before.name}.{col.name} type {col.physical_type} -> {now.physical_type}")
            elif now.required and not col.required:
                changes.append(f"{before.name}.{col.name} became required")
    return changes


def version_problem(old: Contract, new: Contract) -> str | None:
    """A breaking change without a major version bump is the one thing the gate refuses."""
    changes = breaking_changes(old, new)
    if changes and new.major <= old.major:
        return f"{new.id}: breaking changes need a major version bump ({old.version} -> ?): {changes}"
    return None


def quality_checks(contracts: Mapping[str, Contract], engine: Engine) -> dict[str, str]:
    """Every check of one engine that a contract promises, with its table."""
    return {
        check.name: name
        for name, (_, spec) in tables(contracts).items()
        for check in spec.quality_checks
        if check.engine is engine
    }


def render_catalog(contracts: Mapping[str, Contract]) -> str:
    lines = [
        "# Data catalog",
        "",
        "Generated from `governance/contracts/` by `make catalog`; do not edit by hand.",
        "",
        "| Table | Data product | Owner | Sensitivity | Grain | Description |",
        "|---|---|---|---|---|---|",
    ]
    for name, (contract, spec) in sorted(tables(contracts).items()):
        lines.append(
            f"| `{name}` | {contract.data_product} v{contract.version} | {', '.join(contract.owners)} | "
            f"{spec.sensitivity} | {spec.granularity} | {spec.description} |"
        )
    lines += ["", "## Service levels", "", "| Data product | Property | Value | Element |", "|---|---|---|---|"]
    for contract in contracts.values():
        for sla in contract.slas:
            lines.append(f"| {contract.data_product} | {sla.property} | {sla.value} {sla.unit} | `{sla.element}` |")
    return "\n".join(lines) + "\n"
