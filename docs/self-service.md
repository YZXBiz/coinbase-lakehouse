# Self-service data products

A new data product is one file: an ODCS contract in `governance/contracts/`. The platform reads it and does the
rest. Nothing in the platform code names a product; [`market-volatility.odcs.yaml`](../governance/contracts/market-volatility.odcs.yaml)
is the working example (hourly realized volatility from the published 1-minute bars).

## What the contract declares, and what the platform does with it

| In the contract (ODCS v3.2.0) | The platform | Where |
|---|---|---|
| `schema[].properties`: columns, types, `required` | creates the Iceberg table, with an `audit` branch; CI checks it never drifts | `lakehouse/products.py` `ensure` |
| `customProperties.partitionBy` | partitions it | `ensure` |
| `customProperties.transform`: Spark SQL | rebuilds the table from it every run, onto the audit branch | `build` |
| the tables the SQL reads | lineage (`ops.lineage_events`, Dataplex), and a refusal if any has no contract | `Declared.inputs`, `declared` |
| `quality`: ODCS `library` metrics (`nullValues`, `duplicateValues`, `rowCount`, `invalidValues`) and `sql` rules | measures them on the audit branch, records them in `ops.dq_results`, publishes only if no `error` rule failed; failures alert through the existing DQ alert | `check`, `measure` |
| `slaProperties.errorRate` | an SLO (target = 1 − errorRate) over the blocking rules, in `ops.slo_status`, alerting through the SLO policies | `Declared.objective` |
| `slaProperties.retention` (+ `element`) | keeps only that many days of rows | `build` |
| `slaProperties.frequency` | an Airflow DAG, one task per declarative table: `scheduler: cron` runs on `schedule`; `scheduler: event` runs whenever a table its SQL reads is published (Airflow Assets, emitted by the pipeline on a successful publish), and each task publishes its own table as an Asset | `dags/lakehouse_products.py`, `dags/common/assets.py` |
| `team`, `description`, classification | the data catalog entry and the classification rules every contract gets | `governance/` |

## Adding a product

1. Copy `market-volatility.odcs.yaml`, change the id, the data product, the table and its SQL.
2. `make catalog` (regenerates `governance/CATALOG.md`) and `make ci`. CI fails if the file is not valid ODCS,
   if a rule is not one the platform can measure, if the SQL reads a table without a contract, or if the
   built table does not match the declared columns.
3. Deploy: `scripts/deploy.sh` ships the contracts with the code and the DAGs; the new DAG appears on its own.

## Guarantees and limits

- **Audited before anyone reads it:** the same write-audit-publish as the hand-built products. A failing blocking
  rule leaves `main` on the previous good build (tested).
- **Full rebuilds.** Every run recomputes the table from its SQL. Right for derived aggregates over published
  data; a product that must be incremental (large inputs, its own checkpoints) is still hand-built.
- **Reads published data only.** Plain table names in Spark SQL read `main`, so unaudited data cannot leak in.
- **Runs on the stock Spark runtime, no custom image.** A probe batch on runtime 4.0 (2026-12-10) found PyYAML
  6.0.4 and jsonschema 4.26.0 already installed and sqlglot missing. sqlglot is pure Python, so `deploy.sh` puts the
  locked version in the code zip, and the contracts are read through `importlib.resources`, which works inside the
  zip (tested). Composer gets sqlglot through Terraform. Not yet run end to end in the cloud.
- **CI runs every declared product** on an empty lake, so a contract whose SQL does not run, or does not produce
  its declared columns, fails CI before it ships.
