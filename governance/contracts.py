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
from pathlib import Path
from typing import Any

import jsonschema
import jsonschema.protocols
import yaml

ROOT = Path(__file__).parent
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


@dataclass(frozen=True, slots=True)
class TableSpec:
    name: str
    physical_name: str  # namespace.table, e.g. gold.ohlcv_1m
    layer: Layer
    description: str
    granularity: str
    columns: tuple[ColumnSpec, ...]
    quality_checks: tuple[QualityCheck, ...]

    @property
    def sensitivity(self) -> Classification:
        return max((c.classification for c in self.columns), key=lambda c: c.rank)


@dataclass(frozen=True, slots=True)
class Sla:
    property: str
    value: float
    unit: str
    element: str


@dataclass(frozen=True, slots=True)
class Contract:
    id: str
    version: str
    data_product: str
    owners: tuple[str, ...]
    tables: tuple[TableSpec, ...]
    slas: tuple[Sla, ...]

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
            quality_checks=tuple(_quality(obj["physicalName"], q) for q in obj.get("quality", [])),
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
            Sla(s["property"], s["value"], s.get("unit", ""), s.get("element", ""))
            for s in document.get("slaProperties", [])
        ),
    )


def read(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text())


def load(directory: Path = CONTRACTS) -> dict[str, Contract]:
    """Every contract, by file name."""
    return {p.name: parse(read(p)) for p in sorted(directory.glob("*.odcs.yaml"))}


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
