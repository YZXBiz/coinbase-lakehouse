# Governance

**Contracts are the source of truth.** `governance/contracts/*.odcs.yaml` describe every lake table in the
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/latest/standard) v3.2.0:
columns and types, keys, owner, classification, SLAs, and the DQ checks that enforce them. CI checks that:

- each contract validates against the official ODCS JSON schema (vendored in `governance/`);
- every table matches exactly one contract, column for column, type for type, nullability included;
- a declarative contract's SQL reads only contracted tables, and its rules are ones the platform can measure;
- every quality check a contract promises exists in its engine: the pipeline's DQ code, or a named dbt test in `analytics/`;
- a change that breaks consumers (a table or column removed, a type changed, a column made required) carries
  a new major version (`scripts/contract_gate.py`, against the previous commit);
- `governance/CATALOG.md`, the readable index of datasets, owners and SLAs, is regenerated (`make catalog`).

**Classification and personal data.** Each column is `public`, `internal`, `confidential` (pseudonymous:
account ids, email tokens, trading activity) or `restricted` (cleartext personal data). Restricted may live only
in bronze, which only the pipeline reads; silver keeps a keyed token of the email and drops the name. A blocking
`pii_leak` check scans the published trading tables for email addresses before each publish, for the case
tokenization cannot see: personal data typed into a field that should not hold it.

**Lineage.** Dataproc's automatic lineage skips Spark streaming reads, which every incremental job here uses,
so the jobs declare their inputs and outputs (`lakehouse/lineage.py`) and emit OpenLineage START / COMPLETE /
FAIL events to `ops.lineage_events` and, in the cloud, to Dataplex through the Data Lineage API.
[`queries/lineage.sql`](queries/lineage.sql) shows the latest run of every job.

**Schema registry: not used, on purpose.** Managed Kafka's registry is in preview and supports Avro and Protobuf,
not JSON. The market feed is validated at the edge (`ingest/events.py`) and the CDC envelope by the contract
tests; moving to Avro with a registry is the step for when producers outside this repository appear.
