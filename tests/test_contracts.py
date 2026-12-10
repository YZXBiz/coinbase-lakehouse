"""Data contracts: valid ODCS, true to the tables, classified, and guarded against breaking changes."""

import copy
import re
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from governance import contracts
from lakehouse import cdc
from lakehouse.tables import Tables

Lake = tuple[SparkSession, Tables, str]
CONTRACTS = contracts.load()
LAKEHOUSE = Path(__file__).parent.parent / "lakehouse"


def test_every_contract_is_valid_odcs():
    assert set(CONTRACTS) == {"market-data.odcs.yaml", "trading.odcs.yaml", "operations.odcs.yaml"}
    for name, contract in CONTRACTS.items():
        assert contracts.odcs_errors(contract) == [], name


def test_the_odcs_validation_is_not_vacuous():
    broken = copy.deepcopy(CONTRACTS["trading.odcs.yaml"])
    broken["apiVersion"] = "v9.9.9"
    del broken["id"]
    assert len(contracts.odcs_errors(broken)) == 2


@pytest.mark.spark
def test_every_table_matches_exactly_one_contract(lake: Lake):
    spark, _, _ = lake
    described = contracts.objects(CONTRACTS)
    tables = {
        f"{ns}.{r['tableName']}"
        for ns in ("bronze", "silver", "gold", "ops")
        for r in spark.sql(f"SHOW TABLES IN lake.{ns}").collect()
    }
    assert tables == set(described)  # no table without a contract, no contract for a table that is gone
    problems = []
    for table, (_, obj) in described.items():
        actual = [
            contracts.Column(f.name, f.dataType.simpleString(), not f.nullable)
            for f in spark.table(f"lake.{table}").schema.fields
        ]
        problems += contracts.drift(obj, actual)
    assert problems == []


def test_drift_is_reported_both_ways():
    obj = {"physicalName": "gold.t", "properties": [
        {"name": "a", "physicalType": "bigint", "required": True},
        {"name": "b", "physicalType": "string"},
    ]}  # fmt: skip
    actual = [contracts.Column("a", "int", True), contracts.Column("c", "string", False)]
    assert contracts.drift(obj, actual) == [
        "gold.t.a: contract says bigint, table has int",
        "gold.t.b: in the contract, not in the table",
        "gold.t.c: in the table, not in the contract",
    ]


def test_every_column_is_classified_and_cleartext_pii_stays_in_bronze():
    assert contracts.classification_problems(CONTRACTS) == []
    leaked = copy.deepcopy(CONTRACTS["trading.odcs.yaml"])
    accounts = next(o for o in leaked["schema"] if o["name"] == "trading_accounts")
    accounts["properties"][1]["classification"] = "restricted"  # say email_token held the email in clear
    assert contracts.classification_problems({"t": leaked}) == [
        "silver.trading_accounts.email_token: restricted data may not live in the silver layer"
    ]


def test_every_promised_quality_check_exists():
    source = "".join(p.read_text() for p in (LAKEHOUSE / "dq.py", LAKEHOUSE / "trading_dq.py"))
    literal = set(re.findall(r'CheckResult\(\s*"([a-z_]+)"', source))
    reconciled = {
        f"cdc_{s.source_table}_{kind}" for s in cdc.TABLES for kind in ("missing_or_stale", "deleted_at_source")
    }
    promised = contracts.quality_implementations(CONTRACTS)
    assert set(promised) - (literal | reconciled) == set()


def test_breaking_changes_need_a_major_version():
    old = CONTRACTS["market-data.odcs.yaml"]
    new = copy.deepcopy(old)
    bars = next(o for o in new["schema"] if o["name"] == "ohlcv_1m")
    bars["properties"] = [p for p in bars["properties"] if p["name"] != "vwap"]
    assert contracts.breaking_changes(old, new) == ["ohlcv_1m.vwap removed"]
    assert contracts.version_problem(old, new) is not None
    new["version"] = "2.0.0"
    assert contracts.version_problem(old, new) is None

    additive = copy.deepcopy(old)
    next(o for o in additive["schema"] if o["name"] == "ohlcv_1m")["properties"].append(
        {"name": "spread", "physicalType": "double", "logicalType": "number", "classification": "public"}
    )
    assert contracts.breaking_changes(old, additive) == []  # a new optional column breaks nobody


def test_the_catalog_is_generated_from_the_contracts():
    assert contracts.CATALOG.read_text() == contracts.render_catalog(CONTRACTS), "run `make catalog`"
