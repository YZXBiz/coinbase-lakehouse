"""One DAG per declarative data product, generated from its contract (the self-service control plane).

A contract with declarative tables (a `transform` custom property) gets a DAG named after its data product,
with one task per table in contract order. Its `frequency` SLA decides when it runs: `scheduler: cron` on its
`schedule`, or `scheduler: event` whenever any table its SQL reads is published (Airflow Assets). Each task
publishes its own table as an Asset, so products can build on products. The task runs the generic product
job (lakehouse/products.py), which builds, audits and publishes the table from the same contract. Adding a
product adds a DAG here without touching this file.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG, task
from airflow.sdk.definitions.asset import AssetAny
from common.assets import asset

from governance import contracts  # deployed next to the DAGs (scripts/deploy.sh)


def schedule(contract: contracts.Contract, declarative: list[contracts.TableSpec]) -> str | AssetAny:
    frequency = contract.sla("frequency")
    if frequency is not None and frequency.scheduler == "event":
        # The product's own tables are not its triggers: a task publishing one would re-trigger the DAG.
        own = {t.physical_name for t in declarative}
        reads = sorted({i for t in declarative if t.pipeline is not None for i in t.pipeline.inputs} - own)
        return AssetAny(*(asset(table) for table in reads))
    if frequency is None or not frequency.schedule:
        raise contracts.ContractError(f"{contract.id}: a declarative product needs a frequency SLA, cron or event")
    return frequency.schedule


def product_dag(contract: contracts.Contract) -> DAG | None:
    declarative = [t for t in contract.tables if t.pipeline is not None]
    if not declarative:
        return None
    tables = [t.physical_name for t in declarative]
    with DAG(
        dag_id=f"product_{contract.data_product.replace('-', '_')}",
        schedule=schedule(contract, declarative),
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        # shortcut: paused until the Spark runtime image carries PyYAML, jsonschema and sqlglot; unpause then
        is_paused_upon_creation=True,
        tags=["lakehouse", "product", contract.data_product],
        doc_md=f"{contract.data_product} v{contract.version}, owned by {', '.join(contract.owners)}. Generated from "
        f"its contract `{contract.id}`.",
    ) as generated:
        previous = None
        for table in tables:

            @task(task_id=f"build_{table.replace('.', '_')}", retries=2, retry_delay=timedelta(minutes=5),
                  execution_timeout=timedelta(minutes=30), outlets=[asset(table)])  # fmt: skip
            def build(table: str = table) -> str:
                from common.lakehouse import run_spark

                return run_spark("products", ["--table", table], ttl_seconds=1800)

            current = build()
            if previous is not None:
                previous >> current
            previous = current
    return generated


for _contract in contracts.load().values():
    if (_dag := product_dag(_contract)) is not None:
        globals()[_dag.dag_id] = _dag
