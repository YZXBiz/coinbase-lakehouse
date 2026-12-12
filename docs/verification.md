# What is proven, and where

Three levels of evidence. **Unit/Spark tests** (`make ci`): local Spark 4.1 + Iceberg 1.12 on disk, no network.
**End to end** (`make test-e2e`): real Postgres, Kafka, Debezium and Flink in Docker. **Cloud**: the stack applied
to GCP and run on live Coinbase data, last on 2026-12-12. CI runs the first two on every push.

| Capability | Tests | End to end | Cloud |
|---|---|---|---|
| Ingester: parse, acknowledged-only counts | ✓ | | ✓ |
| Ingester: DLQ, silver quarantine | ✓ | | no invalid message occurred |
| Ingester: websocket reconnect | | | ✓ (gaps it left were caught and refetched) |
| Kafka → bronze stream, restart from checkpoint | | ✓ | ✓ |
| Silver/gold incremental, idempotent replays | ✓ | | ✓ |
| Write-audit-publish (blocking DQ holds `main`) | ✓ | | passing path only |
| Gap → backfill → continuity back to 0 | ✓ | | ✓ (746 trades refetched) |
| SCD2 product dimension | ✓ | | ✓ |
| Reprocessing a date range | ✓ | | |
| CDC: snapshot, updates, deletes, transactions, full replay | ✓ | ✓ | ✓ (Managed Kafka Connect, IAM auth) |
| Source reconciliation over JDBC | ✓ | ✓ (read-only role) | ✓ (IAM login, 1,008 fills) |
| Erasure: purge, overdue check | ✓ | | ✓ (17 accounts, 55 events) |
| Erasure: physical removal by snapshot expiry | ✓ | | |
| PII: keyed tokens, classification | ✓ | | ✓ |
| PII leak guard blocks a publish | ✓ | | passing path only |
| Contracts: ODCS validity, drift, breaking-change gate | ✓ | | n/a (CI) |
| Lineage to `ops.lineage_events` and Dataplex | ✓ | | ✓ (`fills_execution` → 3 inputs) |
| Flink real-time slippage, savepoint restart | | ✓ | |
| dbt marts, all-or-nothing publish | ✓ | | ✓ (own Serverless Spark image, triggered by gold; `market_daily` 2 rows; `execution_quality_daily` needs CDC) |
| SLOs: burn rates, page / ticket, recorded status | ✓ | | |
| Self-service products: table, rules, publish gate, lineage, SLO, DAG from one contract | ✓ | | ✓ (24/24 builds on the stock runtime) |
| Event-driven scheduling: products triggered by published inputs (Assets) | ✓ (DAG structure) | | ✓ (each of 24 pipeline runs triggered the product and marts DAGs) |
| Alerts | | | defined, never seen firing |
| Teardown leaves nothing billable | | | ✓ (`make down` lists leftovers) |

Tests that were checked against a mutation they must catch:

- **Flink e2e:** no source idle timeout leaves every bar empty; resuming without the savepoint re-emits every row;
  Postgres's default replica identity leaves a deleted fill in the output.
- **Expiry:** `availableNow` in place of `once` fails after snapshot expiry.
- **SLOs:** an alert without its short window keeps firing after the fix.
- **Marts:** without the restore, a failed dbt test leaves the bad set live.
- **Self-service products:** publishing despite a failed blocking rule moves `main` (the test catches it).
- **Erasure:** keeping 20 snapshots of personal data instead of 1 fails `erasure_overdue`.

## Known limits

- **Flink is not deployed to GCP.** It would need a Flink cluster on GKE or Dataproc. Its output is a Kafka topic,
  outside the contract model, so it has no ODCS contract or lineage events. A fill whose order or bar arrives more
  than 2 hours late (the state TTL) stays unjoined in the stream; the batch still covers it.
- **Self-service products have not run end to end in the cloud.** Their dependencies were probed on the Spark
  runtime (PyYAML and jsonschema present; sqlglot shipped in the code zip) and loading from the zip is tested.
- **dbt marts run in their own image, not yet proven in the cloud:** the stock runtime has no dbt (probed), so
  `make marts-image` builds `analytics/Dockerfile` (dbt + the project, Spark mounted by the host) and the
  `lakehouse_marts` DAG runs the job in it when gold publishes. The image is checked locally (dbt imports, runs as
  uid 1099, no PySpark of its own).
- **The cloud CDC run submitted batches directly**, with the DAGs' own spec builder, not through Composer. The DAG
  wiring is proven by unit tests (`tests/test_dags.py`).
- **Runtime versions differ:** local Spark 4.1 + Iceberg 1.12; the serverless 4.0 runtime is Google's Spark 4.2
  build (Iceberg publishes no 4.2 runtime jar yet). A probe found the `availableNow` expiry bug only in OSS 4.1;
  `once` is correct on both, so every job uses it.
- **First batches on a fresh network can fail** with Dataproc's `ALREADY_EXISTS` firewall-policy race when several
  start at once; Airflow's retries and the stream supervisor recover them within ~10 minutes.
- **No notification channel** is configured by default: pass `-var alert_email=...`.
- **A replayed silver micro-batch can append its quarantined rows twice.** It is an inspection table only.
- **The Spark stream's checkpoint must not lag the 3-day snapshot retention**, or incremental readers lose their
  position (the CDC reader resets and replays bronze on its own; the market readers do not).
- **Erasure is physically complete only after snapshot expiry** (≤ 4 days); until then the data is gone from
  current tables but still in retained snapshots, which `erasure_overdue` watches.
- **Shared GCP project:**
  - `CDC=true` binds two Cloud SQL roles to the project's Managed Kafka service agent, and `make down` removes
    them for any other stack using it.
  - `lake-deployer` holds a conditional project-IAM-admin binding, so `gcloud projects add-iam-policy-binding`
    on this project needs an explicit `--condition`.
- **Provider gap:** Kafka Connect's `secret_paths` is not in a provider release yet. Nothing here needs it (IAM auth).
