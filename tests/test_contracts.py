"""Data contracts: valid ODCS, true to the tables, classified, and guarded against breaking changes."""

import re
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession

from governance import contracts
from governance.contracts import Classification, Column, ColumnSpec, ContractError, Engine
from lakehouse import cdc, marts, products
from lakehouse.tables import NAMESPACES, Tables

Lake = tuple[SparkSession, Tables, str]
CONTRACTS = contracts.load()
LAKEHOUSE = Path(__file__).parent.parent / "lakehouse"
ANALYTICS = Path(__file__).parent.parent / "analytics" / "models"


def raw(name: str) -> dict[str, Any]:
    return contracts.read(contracts.CONTRACTS / name)


def test_every_contract_is_valid_odcs():
    assert set(CONTRACTS) == {
        "market-data.odcs.yaml",
        "trading.odcs.yaml",
        "operations.odcs.yaml",
        "analytics.odcs.yaml",
        "market-volatility.odcs.yaml",
    }
    for name in CONTRACTS:
        assert contracts.odcs_errors(raw(name)) == [], name


def test_invalid_contracts_are_refused_at_load():
    broken = raw("trading.odcs.yaml") | {"apiVersion": "v9.9.9"}
    del broken["id"]
    assert len(contracts.odcs_errors(broken)) == 2
    with pytest.raises(ContractError, match="not valid ODCS"):
        contracts.parse(broken)

    unknown = raw("trading.odcs.yaml")
    unknown["schema"][0]["properties"][0]["classification"] = "secret"  # valid ODCS, not our vocabulary
    with pytest.raises(ContractError, match="classification 'secret'"):
        contracts.parse(unknown)

    untagged = raw("trading.odcs.yaml")
    untagged["schema"][0]["tags"] = []
    with pytest.raises(ContractError, match="layer tag"):
        contracts.parse(untagged)


@pytest.mark.spark
def test_every_table_matches_exactly_one_contract(lake: Lake):
    spark, t, _ = lake
    marts.build(spark, t)  # dbt's output is checked against its contract like every other table
    for d in products.declared(CONTRACTS):  # and so are the tables the platform builds from contracts
        products.ensure(spark, t, d)
    described = contracts.tables(CONTRACTS)
    tables = {f"{ns}.{r['tableName']}" for ns in NAMESPACES for r in spark.sql(f"SHOW TABLES IN lake.{ns}").collect()}
    assert tables == set(described)  # no table without a contract, no contract for a table that is gone
    problems = []
    for name, (_, spec) in described.items():
        actual = [Column(f.name, f.dataType.simpleString(), not f.nullable) for f in spark.table(f"lake.{name}").schema]
        problems += contracts.drift(spec, actual)
    assert problems == []


def test_drift_is_reported_both_ways():
    bars = contracts.tables(CONTRACTS)["gold.ohlcv_1m"][1]
    spec = replace(bars, columns=(
        ColumnSpec("a", "bigint", True, Classification.PUBLIC),
        ColumnSpec("b", "string", False, Classification.PUBLIC),
    ))  # fmt: skip
    actual = [Column("a", "int", True), Column("c", "string", False)]
    assert contracts.drift(spec, actual) == [
        "gold.ohlcv_1m.a: contract says bigint, table has int",
        "gold.ohlcv_1m.b: in the contract, not in the table",
        "gold.ohlcv_1m.c: in the table, not in the contract",
    ]


def test_cleartext_pii_stays_in_bronze():
    assert contracts.classification_problems(CONTRACTS) == []
    trading = CONTRACTS["trading.odcs.yaml"]
    accounts = next(t for t in trading.tables if t.name == "trading_accounts")
    leaked_columns = tuple(
        replace(c, classification=Classification.RESTRICTED) if c.name == "email_token" else c for c in accounts.columns
    )
    leaked = replace(trading, tables=(replace(accounts, columns=leaked_columns),))
    assert contracts.classification_problems({"t": leaked}) == [
        "silver.trading_accounts.email_token: restricted data may not live in the silver layer"
    ]


def test_every_promised_quality_check_exists():
    source = "".join(p.read_text() for p in (LAKEHOUSE / "dq.py", LAKEHOUSE / "trading_dq.py"))
    literal = set(re.findall(r'CheckResult\(\s*"([a-z_]+)"', source))
    reconciled = {
        f"cdc_{s.source_table}_{kind}" for s in cdc.TABLES for kind in ("missing_or_stale", "deleted_at_source")
    }
    assert set(contracts.quality_checks(CONTRACTS, Engine.LAKEHOUSE_DQ)) - (literal | reconciled) == set()

    dbt_tests = {
        test[kind]["name"]
        for path in ANALYTICS.rglob("*.yml")
        for model in (yaml.safe_load(path.read_text()) or {}).get("models", [])
        for test in [
            *model.get("data_tests", []),
            *(t for c in model.get("columns", []) for t in c.get("data_tests", [])),
        ]
        for kind in test
    }
    assert set(contracts.quality_checks(CONTRACTS, Engine.DBT)) - dbt_tests == set()


def test_breaking_changes_need_a_major_version():
    old = CONTRACTS["market-data.odcs.yaml"]
    bars = next(t for t in old.tables if t.name == "ohlcv_1m")
    without_vwap = replace(bars, columns=tuple(c for c in bars.columns if c.name != "vwap"))
    new = replace(old, tables=tuple(without_vwap if t is bars else t for t in old.tables))
    assert contracts.breaking_changes(old, new) == ["ohlcv_1m.vwap removed"]
    assert contracts.version_problem(old, new) is not None
    assert contracts.version_problem(old, replace(new, version="2.0.0")) is None

    spread = ColumnSpec("spread", "double", False, Classification.PUBLIC)
    with_spread = replace(bars, columns=(*bars.columns, spread))
    additive = replace(old, tables=tuple(with_spread if t is bars else t for t in old.tables))
    assert contracts.breaking_changes(old, additive) == []  # a new optional column breaks nobody


def test_the_catalog_is_generated_from_the_contracts():
    assert contracts.CATALOG.read_text() == contracts.render_catalog(CONTRACTS), "run `make catalog`"


def test_contracts_load_from_the_code_zip(tmp_path):
    """Spark imports governance from lakehouse.zip, where there is no directory to glob (scripts/deploy.sh)."""
    import subprocess
    import sys
    import zipfile

    root = Path(contracts.__file__).parent
    with zipfile.ZipFile(tmp_path / "code.zip", "w") as z:
        for f in root.rglob("*"):
            if f.is_file() and "__pycache__" not in f.parts:
                z.write(f, f.relative_to(root.parent))
    code = "import sys; sys.path.insert(0, 'code.zip'); from governance import contracts; print(len(contracts.load()))"
    out = subprocess.run([sys.executable, "-I", "-c", code], cwd=tmp_path, capture_output=True, text=True, check=True)
    assert int(out.stdout) == len(CONTRACTS)
