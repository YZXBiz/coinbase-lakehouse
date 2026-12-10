"""Data contracts (ODCS) as the source of truth for every lake table, and the checks that keep them true.

- drift: a table's real schema vs its contract (columns, types, nullability), both directions
- breaking changes: a change consumers would notice needs a new major version
- classification: every column is classified, and cleartext personal data (`restricted`) stays in bronze
- catalog: a readable index of datasets, owners and SLAs, generated from the contracts
"""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jsonschema
import yaml

ROOT = Path(__file__).parent
CONTRACTS = ROOT / "contracts"
ODCS_SCHEMA = ROOT / "odcs-json-schema-v3.2.0.json"
CATALOG = ROOT / "CATALOG.md"

# Ordered from least to most sensitive.
CLASSIFICATIONS = ("public", "internal", "confidential", "restricted")
# Where each classification may live. Restricted = cleartext personal data: only raw landing tables hold it,
# readable by the pipeline alone; everything downstream gets tokens or nothing.
ALLOWED_LAYERS = {
    "public": {"bronze", "silver", "gold", "ops"},
    "internal": {"bronze", "silver", "gold", "ops"},
    "confidential": {"bronze", "silver", "gold", "ops"},
    "restricted": {"bronze"},
}

Contract = dict[str, Any]


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    physical_type: str
    required: bool


def load(directory: Path = CONTRACTS) -> dict[str, Contract]:
    """Every contract, by file name."""
    return {p.name: yaml.safe_load(p.read_text()) for p in sorted(directory.glob("*.odcs.yaml"))}


def odcs_errors(contract: Contract) -> list[str]:
    validator = jsonschema.Draft201909Validator(json.loads(ODCS_SCHEMA.read_text()))
    return [f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}" for e in validator.iter_errors(contract)]


def objects(contracts: Mapping[str, Contract]) -> dict[str, tuple[Contract, dict[str, Any]]]:
    """Each table (physicalName, e.g. gold.ohlcv_1m) with its contract and schema object. Fails on duplicates."""
    found: dict[str, tuple[Contract, dict[str, Any]]] = {}
    for contract in contracts.values():
        for obj in contract.get("schema", []):
            table = obj["physicalName"]
            if table in found:
                raise ValueError(f"{table} is in two contracts: {found[table][0]['id']} and {contract['id']}")
            found[table] = (contract, obj)
    return found


def layer(obj: Mapping[str, Any]) -> str:
    tags = [str(t).removeprefix("layer:") for t in obj.get("tags", []) if str(t).startswith("layer:")]
    if len(tags) != 1:
        raise ValueError(f"{obj['physicalName']} needs exactly one layer:<name> tag")
    return tags[0]


def drift(obj: Mapping[str, Any], actual: Iterable[Column]) -> list[str]:
    """Differences between a table and its contract; empty means they agree."""
    table = obj["physicalName"]
    expected = {p["name"]: p for p in obj["properties"]}
    real = {c.name: c for c in actual}
    problems = [f"{table}.{n}: in the table, not in the contract" for n in real.keys() - expected.keys()]
    problems += [f"{table}.{n}: in the contract, not in the table" for n in expected.keys() - real.keys()]
    for name in sorted(expected.keys() & real.keys()):
        p, c = expected[name], real[name]
        if p["physicalType"] != c.physical_type:
            problems.append(f"{table}.{name}: contract says {p['physicalType']}, table has {c.physical_type}")
        if bool(p.get("required", False)) != c.required:
            problems.append(f"{table}.{name}: contract required={p.get('required', False)}, table {c.required}")
    return sorted(problems)


def classification_problems(contracts: Mapping[str, Contract]) -> list[str]:
    problems = []
    for table, (_, obj) in objects(contracts).items():
        where = layer(obj)
        for p in obj["properties"]:
            cls = p.get("classification")
            if cls not in CLASSIFICATIONS:
                problems.append(f"{table}.{p['name']}: classification {cls!r} is not one of {CLASSIFICATIONS}")
            elif where not in ALLOWED_LAYERS[cls]:
                problems.append(f"{table}.{p['name']}: {cls} data may not live in the {where} layer")
    return problems


def breaking_changes(old: Contract, new: Contract) -> list[str]:
    """What would break a consumer of `old`: a table or column gone, a type changed, a column newly required."""
    changes = []
    old_objects = {o["name"]: o for o in old.get("schema", [])}
    new_objects = {o["name"]: o for o in new.get("schema", [])}
    for name, obj in old_objects.items():
        if name not in new_objects:
            changes.append(f"table {name} removed")
            continue
        before = {p["name"]: p for p in obj["properties"]}
        after = {p["name"]: p for p in new_objects[name]["properties"]}
        for col, p in before.items():
            if col not in after:
                changes.append(f"{name}.{col} removed")
            elif after[col]["physicalType"] != p["physicalType"]:
                changes.append(f"{name}.{col} type {p['physicalType']} -> {after[col]['physicalType']}")
            elif after[col].get("required", False) and not p.get("required", False):
                changes.append(f"{name}.{col} became required")
    return changes


def major(version: str) -> int:
    return int(version.split(".", maxsplit=1)[0])


def version_problem(old: Contract, new: Contract) -> str | None:
    """A breaking change without a major version bump is the one thing the gate refuses."""
    changes = breaking_changes(old, new)
    if changes and major(new["version"]) <= major(old["version"]):
        return f"{new['id']}: breaking changes need a major version bump ({old['version']} -> ?): {changes}"
    return None


def quality_implementations(contracts: Mapping[str, Contract]) -> dict[str, str]:
    """Every DQ check a contract promises, with its table."""
    return {
        q["implementation"]: table for table, (_, obj) in objects(contracts).items() for q in obj.get("quality", [])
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
    for table, (contract, obj) in sorted(objects(contracts).items()):
        owners = ", ".join(m["username"] for m in contract["team"]["members"] if m.get("role") == "owner")
        highest = max((p["classification"] for p in obj["properties"]), key=CLASSIFICATIONS.index)
        lines.append(
            f"| `{table}` | {contract['dataProduct']} v{contract['version']} | {owners} | {highest} | "
            f"{obj['dataGranularityDescription']} | {obj['description']} |"
        )
    lines += ["", "## Service levels", "", "| Data product | Property | Value | Element |", "|---|---|---|---|"]
    for contract in contracts.values():
        for sla in contract.get("slaProperties", []):
            lines.append(
                f"| {contract['dataProduct']} | {sla['property']} | {sla['value']} {sla.get('unit', '')} | "
                f"`{sla.get('element', '')}` |"
            )
    return "\n".join(lines) + "\n"
