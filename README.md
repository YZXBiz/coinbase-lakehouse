# Coinbase streaming lakehouse on GCP

A streaming data platform with two data products. **Market data:** live trades stream from Coinbase through
Kafka and Spark into Apache Iceberg tables. **Trading:** a paper-trading database is captured with CDC
(Debezium) into the same lake, joined with the market data, and audited against its source. A Flink job computes
the same execution quality in real time from the same topics. Airflow orchestrates the pipeline, data quality
gates publishing, and BigQuery serves the results. All of it is Terraform, tested, monitored, and can be torn
down and replayed with one command each.

```
Coinbase websocket ──► Cloud Run ingester ──► Managed Kafka ──► Spark Structured Streaming ──► bronze (Iceberg)
   (public, free)      validate at the       raw topic + DLQ    serverless, always on           raw payloads
                       trust boundary                                                              │
                                                                   Airflow (Composer 3) ───────────┤ every 30 min
                                                                                                   ▼
                                       BigQuery ◄── gold.ohlcv_1m (main) ◄── DQ gate ◄── gold (audit branch) ◄── silver
                                       analysts      published bars        write-audit-publish   1-min bars      typed, deduped

trading simulator ──► Postgres ──► Debezium (Kafka Connect) ──► trading.public.* (compacted) ──► bronze.cdc_events
(paper trades vs      accounts,     logical decoding,             one topic per table              raw change events
 the live ticker)     orders, fills initial snapshot                                                     │
                          ▲                                                                              ▼
                          └──── reconciliation (JDBC) ──── DQ gate ◄── gold.fills_execution ◄── silver.trading_*
                                                                       slippage vs audited bars   latest row per key,
                                                                                                  deletes, PII tokenized

coinbase.trades.raw + trading.public.{orders,fills} ──► Flink SQL ──► trading.fills.slippage (upsert by fill_id)
                                                        1-min VWAP in event time, changelog joins   seconds after a fill;
                                                                                                     provisional
```

| Concern | How it is handled here | Where |
|---|---|---|
| Ingestion | Websocket client with reconnect/backoff, idempotent Kafka producer, at-least-once | `ingest/app.py` |
| Data contract | Every message parsed into a typed `Trade` or rejected with a reason to a dead-letter topic | `ingest/events.py` |
| Streaming | Spark Structured Streaming Kafka → Iceberg, exactly-once via checkpointed offsets | `lakehouse/stream_bronze.py` |
| Incremental batch | Iceberg streaming reads that catch up and stop: each run processes only new snapshots | `lakehouse/incremental.py` |
| Real time | Flink SQL: event-time VWAP (watermarks, idle partitions), changelog joins on CDC, upsert sink, savepoint restarts | `flink/` |
| Change data capture | Debezium (pgoutput) → Kafka → bronze; silver applies the latest change per key with an LSN guard, deletes as tombstones | `lakehouse/cdc.py` |
| PII | Email tokenized with a keyed hash (key in Secret Manager, never in a query plan); names dropped | `lakehouse/cdc.py`, `secrets.py` |
| Right to erasure | Deleted accounts' raw events purged from bronze, snapshot expiry completes it, overdue erasures fail DQ | `lakehouse/erasure.py` |
| Source reconciliation | Silver compared with the trading database over JDBC (IAM auth): settled rows missing or stale block publishing | `lakehouse/trading_dq.py` |
| Idempotency | Insert-only `MERGE` on the natural key; replaying input changes nothing | `lakehouse/silver.py` |
| Late data | Gold recomputes every minute touched by new trades, from all of silver | `lakehouse/gold.py` |
| Lakehouse | Iceberg v2 on GCS, BigLake REST catalog, readable by Spark and BigQuery | `infra/catalog.tf` |
| Data quality | Freshness, uniqueness, completeness (trade_id gaps), reconciliation, sanity, quarantine rate | `lakehouse/dq.py` |
| Write-audit-publish | Gold writes to an `audit` branch; `main` fast-forwards only when blocking checks pass | `lakehouse/dq.py` |
| Recovery | Gap detection + hourly REST backfill into bronze, absorbed idempotently downstream | `lakehouse/backfill.py` |
| Reprocessing | Rebuild silver + gold for a date range from bronze in one atomic commit each, republish through DQ | `lakehouse/reprocess.py` |
| Dimensional modeling | Product catalogue as an SCD Type 2 dimension (one `MERGE`), as-of joins from trades | `lakehouse/dim_products.py` |
| Table maintenance | Compaction, manifest rewrite, snapshot expiry, orphan removal, retention | `lakehouse/maintenance.py` |
| Data contracts | ODCS v3.2.0 contract per data product: schema, owner, classification, SLAs, quality; CI fails on drift or an unversioned breaking change | `governance/` |
| Classification | Every column public / internal / confidential / restricted; cleartext personal data may only live in bronze | `governance/contracts.py` |
| PII leak guard | Published trading tables scanned for email addresses before every publish (blocking) | `lakehouse/trading_dq.py` |
| Lineage | Every stage emits OpenLineage run events to `ops.lineage_events` and Dataplex (Data Lineage API) | `lakehouse/lineage.py` |
| Orchestration | Airflow 3 on Composer 3: stream supervisor, incremental, maintenance, backfill, dimension, reprocess DAGs | `dags/` |
| Observability | Structured logs → log-based metrics → alert policies + dashboard | `infra/monitoring.tf` |
| Infrastructure | Terraform, isolated VPC, per-workload service accounts, remote state | `infra/` |
| CI/CD | Lint, types (ty), tests (incl. Spark + Iceberg), tf validate; keyless deploys | `.github/workflows/` |

## Operating it

Prerequisites: `gcloud` (logged in, project set), `terraform` ≥ 1.11, `uv`, Java 21 (for the Spark tests),
Docker (for the CDC end-to-end test).

```bash
make ci       # lint, types, terraform validate, all tests (local Spark + Iceberg, no cloud)
make up       # bootstrap state, infra (~25 min), ingester image + service, deploy code and DAGs
make verify   # ~15 min later: counts, freshness, latest bars and DQ results via BigQuery
make down     # destroy everything and print any leftovers (should be none)

make cdc-up      # local CDC stack: Postgres + Kafka + Debezium (compose.yaml)
make trading     # run the simulator against it
make flink-up    # the same stack plus Flink, with the real-time slippage job (UI on localhost:8081)
make test-e2e    # in Docker: CDC through Spark to silver (replay, reconciliation); Flink incl. a savepoint restart
CDC=true make up && make trading-image && CDC=true make infra   # cloud trading source; the image needs the registry first
```

**Cost.** Roughly $1.5–2/hour while up: Managed Kafka (3 vCPU minimum) ≈ $0.34/h, Composer 3 small ≈ $0.3–0.5/h,
the streaming Spark batch ≈ $0.7/h, plus small amounts for Cloud Run, NAT and each 30-minute pipeline batch.
`CDC=true` adds Cloud SQL (db-f1-micro ≈ $0.01/h) and a Managed Kafka Connect cluster (≈ $0.36/h at 3 vCPU),
so it is off by default. The stack is ephemeral by design: bring it up, run it, `make down`. Volume is deliberately small: two products (`var.products`), a few
trades per second. The design does not change at scale; only sizes do.

## Layers and tables

| Table | Grain | Notes |
|---|---|---|
| `bronze.trades_raw` | one Kafka record (or backfilled REST trade) | raw payload + Kafka coordinates, 30-day retention |
| `silver.trades` | one trade, unique on `(product_id, trade_id)` | typed decimals, partitioned by day, sorted by product/trade |
| `silver.trades_quarantine` | one rejected bronze row | reason + original payload |
| `gold.ohlcv_1m` | one product-minute | open/high/low/close/volume/VWAP; `main` = audited, `audit` = latest |
| `silver.dim_products` | one version of one product | SCD2 over `[valid_from, valid_to)`; daily catalogue snapshot |
| `bronze.cdc_events` | one Debezium change event | raw envelope + Kafka coordinates, per topic and day |
| `silver.trading_accounts` / `_orders` / `_fills` | one source row (latest version) | deleted rows kept as tombstones (`cdc_deleted`), `cdc_lsn` orders changes |
| `gold.fills_execution` | one fill | joined to its order and the audited bar of its minute; slippage in bps vs VWAP; own WAP branch |
| `ops.erasure_log` | one erased account | when the raw data went, and the deadline for its physical removal |
| `ops.dq_results` | one check result per run | full history of data quality |

Query from BigQuery (catalog name = warehouse bucket name):

```sql
SELECT * FROM `PROJECT.PROJECT-lake-warehouse.gold.ohlcv_1m` ORDER BY minute DESC LIMIT 20;
```

## Governance

**Contracts are the source of truth.** `governance/contracts/*.odcs.yaml` describe every lake table in the
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/latest/standard) v3.2.0:
columns and types, keys, owner, classification, SLAs, and the DQ checks that enforce them. CI checks that:

- each contract validates against the official ODCS JSON schema (vendored in `governance/`);
- every table matches exactly one contract, column for column, type for type, nullability included;
- every quality check a contract promises exists in the DQ code;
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
`sql/ops/lineage.sql` shows the latest run of every job.

**Schema registry: not used, on purpose.** Managed Kafka's registry is in preview and supports Avro and Protobuf,
not JSON. The market feed is validated at the edge (`ingest/events.py`) and the CDC envelope by the contract
tests; moving to Avro with a registry is the step for when producers outside this repository appear.

## Delivery guarantees, end to end

1. **Coinbase → Kafka: at-least-once.** Reconnects replay the last trade, and the producer retries. Duplicates are expected.
2. **Kafka → bronze: exactly-once per record.** Offsets live in the Spark checkpoint, committed with each Iceberg snapshot.
3. **bronze → silver: effectively exactly-once.** Incremental reads may replay a micro-batch after a failure, but the insert-only merge on `(product_id, trade_id)` makes replays no-ops, and it also absorbs step 1's duplicates.
4. **silver → gold: deterministic recompute** of every touched minute, so reruns converge to the same bars.
5. **Postgres → silver (CDC): converges to the source.** Debezium is at-least-once; silver keeps the change with
   the highest LSN per key, so duplicates and out-of-order replays are no-ops. The e2e test replays every topic
   from offset zero and checks nothing changes.
6. **Kafka → Flink → `trading.fills.slippage`: effectively exactly-once per fill.** Source offsets live in Flink's
   checkpoints; the sink upserts by `fill_id`, so a replay after a failure rewrites the same rows. The e2e test stops
   the job with a savepoint, changes the source while it is down, resumes, and checks nothing is emitted twice.
   The stream is **provisional**: a trade that arrives after its minute closed (5 s watermark) is dropped there, and
   only the batch, which recomputes touched minutes, includes it. `gold.fills_execution` is the audited truth.

## Runbook

| Symptom | Diagnose | Fix |
|---|---|---|
| Alert *ingester published nothing for 10 minutes* | `make logs-ingester`; check `KAFKA_BOOTSTRAP` on the service and the Kafka cluster state | `make ingester` redeploys. The trades missed meanwhile are refetched by the hourly `lakehouse_backfill`; the next continuity check should read 0 |
| DQ continuity warning (missing `trade_id`s) | `ops.dq_results` for the product and count; usually a socket reconnect or an ingester redeploy | none needed if `lakehouse_backfill` fills it within the hour; trigger it by hand to heal sooner |
| Bronze stops growing, stream batch not `RUNNING` | `gcloud dataproc batches list --region us-central1`, then `make logs-spark` | `lakehouse_stream_supervisor` restarts it from the checkpoint within 10 min; trigger it to restart sooner. No gap or duplicate results |
| Alert *ingester rejecting messages* | read `coinbase.trades.dlq`: each message carries its rejection reason | upstream changed the contract: update `ingest/events.py`; the DLQ keeps the raw messages and the backfill can refetch the trades |
| Quarantine-rate warning | `silver.trades_quarantine` grouped by `reason` | fix the producer of the bad rows (ingester or backfill); quarantined rows keep their original payload |
| Alert *data quality check failed*, gold `main` not moving | `sql/ops/pending_publish.sql` shows what is held; `ops.dq_results` shows which check failed | `main` keeps serving the last good bars. Fix the transform, deploy, then `lakehouse_reprocess` over the affected days |
| Alert *Airflow DAG run failed* | the task log in the Composer UI, then `make logs-spark` for the Spark side | most failures are transient and the next scheduled run recovers; otherwise follow the matching row here |
| A release is bad | `gs://<ops>/code/RELEASE` names the release every DAG runs | point `RELEASE` at the previous release; the next DAG run uses it |
| History is wrong after a logic fix | `sql/ops/snapshot_history.sql` to find when it changed | deploy the fix, trigger `lakehouse_reprocess` with `start`/`end`; silver and gold for those days are rebuilt from bronze in one commit each, and `main` moves only if DQ passes |
| Many small files, slow queries | `sql/ops/file_layout.sql` | check the `lakehouse_maintenance` DAG ran; it compacts and expires snapshots |
| Trading DQ: `cdc_*_missing_or_stale` blocks `fills_execution` | `ops.dq_results` details; is the connector `RUNNING`? (`gcloud managed-kafka connectors describe trading-postgres --connect-cluster lake-connect --location us-central1`) | a stopped connector resumes from its replication slot without loss; if the slot was dropped, delete the connector's offsets and let it re-snapshot (silver absorbs the snapshot idempotently) |
| Cloud SQL disk growing | `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots` | an inactive slot retains WAL forever: restart the connector, or drop the slot if the connector is gone for good |
| DQ `erasure_overdue` | `ops.erasure_log` and the table's `.snapshots`: a snapshot older than the erasure is still retained | run `lakehouse_maintenance`; snapshot expiry deletes the files only those snapshots referenced |
| Flink job `RESTARTING` | the job's exceptions in the Flink UI (`localhost:8081`) | a missing topic heals once Debezium creates it. A parse error on a CDC topic means the message format changed: fix the job's table definitions first, since the job stops instead of dropping data |
| A changed Flink job will not resume from its savepoint | the restore error names the operator whose state no longer matches | new SQL means a new operator graph: `job.sh stop`, then `job.sh start` with no savepoint. It re-reads from the earliest offsets, and the upsert sink makes that replay idempotent |
| `make down` exits non-zero | it prints what survived; usually the subnet, held by Cloud Run's egress IP or by a network attachment Kafka Connect left behind | wait a few minutes and run `make down` again; it deletes orphaned attachments on its own subnet |

The first row's backfill has been exercised in the cloud: four gaps (746 trades) left by ingester redeploys were
refetched and continuity returned to 0. The alert itself has not been seen firing.

## Incident notes

Found in live runs, not by tests:

- **Websocket feeds lose data.** The continuity check caught 34 missing trades after a socket reconnect, and 373
  during an ingester redeploy: the old Cloud Run instance stopped about 30 seconds before the new one had
  subscribed. The backfill DAG recovered them from REST, and the reconciliation check confirmed the gold bars
  then included every trade. That is why backfill now runs hourly instead of on demand.
- **The Terraform provider returns the Kafka bootstrap address without a port.** The Python producer
  (librdkafka) defaulted to 9092 and worked; Spark's Java client rejected it. A stream restart exposed
  it, and `infra/main.tf` now normalises the address.
- **A null Kafka value broke the stream** because bronze declared `payload NOT NULL`. The raw layer must accept
  anything, so it is fixed by an idempotent schema migration (`lakehouse/tables.py`, `migrate`).
- **Spark driver output reaches Cloud Logging as a string** in `jsonPayload.message`, so log-based metrics
  regex-extract fields from it.
- **Iceberg's catalog cache plus `foreachBatch`'s cloned session served stale snapshots**, so the cache is off.
- **Cold start, found by a from-zero `make up`:** the first pipeline run hit an empty bronze table, and the cloud
  runtime's Iceberg throws on an `availableNow` read of a table with no snapshot (the local Iceberg does not).
  Every job also re-ran `ALTER TABLE` at start, and four jobs starting together plus the stream's per-minute
  commits collided (`CommitFailedException`). Airflow's retry recovered it; the fixes are skip-when-empty and
  start-up DDL that commits only when something changes (tested by checking table metadata versions).
- **The ingester's `published` count measured the wrong thing**, found in review of the ingester's failure path: it
  counted trades handed to the Kafka client, which buffers while the broker is unreachable, so the
  silent-ingester alert could not fire. It now counts acknowledged deliveries only.
- **The first CI deploys uploaded the runner's credentials file to Cloud Build.** `google-github-actions/auth`
  writes `gha-creds-*.json` into the checkout, and `gcloud builds submit .` sends everything `.gcloudignore`
  does not exclude. Found because every CI release was named `-dirty`. With keyless auth the file holds a
  token that dies with the job, not a key, and the image was clean (the Dockerfile copies only `ingest/`).
  The two archives were deleted, both ignore files now exclude the pattern, and `deploy.sh` prints what
  makes a release dirty. The same runs showed two plan problems, both fixed: no linux hashes in the
  provider lock file, and permanent dashboard drift.
- **A fresh network makes concurrent Spark batches fail once.** On the first CI deploy, four batches started
  together and three failed with "Failed to associate Dataproc firewall policy"; Airflow's retries started all
  of them within ten minutes. Self-healing, so it stays a known first-run effect rather than serialised startup.
- **Dataplex rejects OpenLineage datasets it has no namespace for.** Every lineage event got 400 with
  `iceberg://` names; Dataplex knows nothing of Iceberg tables in a BigLake REST catalog, but accepts the
  documented `custom` namespace. A lineage outage never failed a job (by design), so this showed only as warnings.
- **Deleting the VPC took 92 minutes** on Google's side after Cloud Run direct egress, with nothing attached, and
  blocked the next `make up` on the network's name. Networks now get a per-stack suffix: a replay never waits
  for the previous teardown.
- **An apply died with its client** (the machine's session ended mid-apply). Google finished creating the Connect
  cluster, but Terraform never recorded it, and the GCS state lock stayed held. Recovery:
  `terraform force-unlock <generation of default.tflock>`, since the GCS backend's lock id is the object
  generation, not the id inside the file. Then `terraform import` the orphan and apply again. Nothing was
  created twice.
- **Teardown is not one command's worth of guarantees:** the catalog refuses deletion while Spark-created
  tables exist (`scripts/drop_catalog.py` empties it), and Cloud Run's VPC egress holds a subnet IP for a while
  after the service is gone, so `make down` retries and exits non-zero if anything survives.

## Design decisions

- **Iceberg + REST catalog instead of native BigQuery tables:** an open table format, readable by Spark and BigQuery without copies, with branches and time travel. Iceberg branches are what make write-audit-publish possible without copying data.
- **Streaming into bronze, incremental batch after it:** low-latency capture with cheap, debuggable transforms. Silver and gold use streaming *reads* that catch up and stop, so there are no hand-rolled watermark tables and no always-on cost.
- **`trigger(once=True)`, not `availableNow`:** Iceberg 1.12 plans every `availableNow` run from the stream's *first* offset, so once maintenance expired that snapshot (3 days), every incremental job failed. `once` plans from the last committed offset. Found while testing erasure; a regression test fails on `availableNow`. (A cloud probe showed the serverless runtime's Spark 4.2 build is not affected; `once` is correct on both.)
- **CDC lands raw in bronze, applied in batch:** Debezium topics stream into `bronze.cdc_events` like the market data, and the pipeline applies them with one `MERGE` per table. Bronze keeps every change, so silver can be rebuilt and erasure has one place to purge.
- **IAM database auth, no shared passwords:** Debezium and Spark log in to Cloud SQL as their service accounts through the Cloud SQL connector; only the simulator, which owns the tables, has a password, generated write-only so it never enters Terraform state.
- **Public IP with connector enforcement instead of private IP:** the instance accepts only Cloud SQL connector connections (IAM + TLS). Private IP needs VPC peering, whose teardown is known to fail and hold the VPC.
- **One Spark batch for silver→gold→DQ:** serverless batches pay startup and a billing minimum each, so three stages in one session cost a third as much. The stages stay separate modules.
- **Gold excluded from compaction:** compaction commits to `main`, which would stop `main` from being an ancestor of `audit` and break fast-forward publishing.
- **Iceberg catalog cache disabled:** `foreachBatch` runs in a cloned session with its own catalog instance, so a cached table in the parent serves stale snapshots. The tests caught this.
- **Flink SQL, not a Java or PyFlink job:** the job is two windowed aggregations and two joins, which SQL says in
  sixty lines, and the planner checks for state and correctness problems Java would leave to review. A Java UDF is
  the escape hatch if SQL runs out.
- **Batch and stream compute the same numbers, and the batch wins:** same minute buckets, side sign and double
  arithmetic. The stream answers "how are fills executing right now"; reports read the audited batch table.
- **A trade counts once in the stream too:** a reconnect replays the last trade, so the job collapses each
  `trade_id` in its minute before aggregating (a cascading window), as silver's unique merge does for the batch.
- **`ON CONFLICT DO DEDUPLICATE` at the sink:** the joins shuffle by `order_id` and product, not `fill_id`, so one
  fill's changes can arrive at the sink out of order; Flink 2.3 refuses such a job until you choose. Deduplicating
  restores per-fill order, and the state TTL (2 h) bounds its state.
- **Full before-images for orders and fills (`REPLICA IDENTITY FULL`):** found by the e2e test, where a deleted fill
  stayed in the output. Postgres's default delete event carries only the primary key, so the join, keyed by
  `order_id`, could not find the row to retract. Accounts keep the default, so cleartext email never rides in a
  delete event.
- **Validation at the edge, quarantine downstream:** the ingester rejects contract breaks with a reason (DLQ), and silver re-validates because bronze also accepts REST backfills.

## Layout

```
ingest/      websocket → Kafka service (Dockerfile, Cloud Build)
trading/     paper-trading simulator (schema, Dockerfile) and the local connector registration
connect/     the Debezium connector config, shared by compose and Terraform
flink/       the real-time slippage job (Flink SQL), its image, and job.sh (start, or stop with a savepoint)
lakehouse/   Spark jobs: stream_bronze, silver, gold, dq, pipeline, maintenance, backfill, reprocess,
             dim_products; local.py is the on-disk Iceberg session used by tests
dags/        Airflow DAGs + common/lakehouse.py (batch spec builder)
infra/       Terraform: network, Kafka, catalog, buckets, IAM, Composer, Cloud Run, monitoring
governance/  data contracts (ODCS), the contract checks, the generated catalog
sql/ops/     runbook queries (tested against real tables, so they work when needed)
scripts/     deploy / verify / down / drop_catalog
tests/       ingester unit tests, DAG integrity, Spark + Iceberg end-to-end tests, modeling, runbook SQL
```

## CI/CD

- `ci.yml`, on every pull request and push to `main`: lint, `ty`, all tests (including Spark + Iceberg),
  `terraform validate`, and an ingester image build.
- `deploy.yml`: `terraform plan` posted as a comment on pull requests that touch `infra/`; the full deploy
  (`bootstrap → infra → image → ingester → deploy`) only when started by hand, behind the `production`
  environment.

Authentication is keyless (Workload Identity Federation). One-time setup, which also sets the repository
variables the workflow reads:

```bash
scripts/github_oidc.sh OWNER/REPO
```

It creates the `lake-github` pool, restricted to that one repository, and the `lake-deployer` service account.
That account can grant only the workload roles in `infra/iam.tf`, never owner. Both survive `make down` and cost
nothing.

## Known limits

- **Flink runs locally and in CI only.** It is proven against real Postgres, Debezium and Kafka in Docker, not
  deployed to GCP (it would need a Flink cluster on GKE or Dataproc, and a budget this project does not have).
  Its output is a Kafka topic, so it has no ODCS contract or lineage events yet; Kafka topics are not in the
  contract model. A fill whose order or bar arrives more than 2 hours late (the state TTL) stays unjoined there.

- **CDC verified in the cloud (2026-12-10), without Composer:** batches were submitted with the DAGs' own spec
  builder, so the DAG wiring itself is proven by unit tests only. The run proved:
  - the simulator's grants to IAM users on Cloud SQL;
  - Debezium on Managed Kafka Connect at 3 vCPU / 3 GiB, logging in by IAM through NAT, with compacted topics;
  - the stream into bronze, and the pipeline's IAM JDBC login: reconciliation passed, 1,008 fills published;
  - erasure on real closures: 17 accounts, 55 events purged;
  - lineage in Dataplex: `fills_execution` traces to its three inputs.
  Not seen: an alert firing, and reprocessing in the cloud.
- **Provider gap:** the Connect cluster's `secret_paths` is merged upstream but not in a provider release yet; this
  design does not need it (IAM auth), so nothing waits on it.
- **The `once=True` fix, checked in the cloud:** a probe on the serverless 4.0 runtime (Iceberg 1.12.0 on
  Google's Spark 4.2 build) found that `availableNow` survives the expiry there too, so the bug is in the OSS
  Spark 4.1 integration used locally. `once` works on both, so all jobs use it.
- **Verified locally only, not yet in the cloud:** reprocessing (`lakehouse_reprocess`). The SCD2 dimension,
  acknowledged-only `published` counts, and gap → backfill → continuity 0 have all run in the cloud, deployed
  by `deploy.yml`.
- **Deployer IAM changed:** re-run `scripts/github_oidc.sh` before the next CI deploy. It adds `secretmanager.admin`
  (conditioned to `lake-` secrets) and the Cloud SQL roles to what the deployer may grant.
- **`CDC=true` binds roles on a shared principal:** the Managed Kafka service agent is per project; its two
  Cloud SQL bindings are added member by member, but `make down` removes them for any other stack using them.
- **Shared project:** `lake-deployer` holds `roles/editor` on the project, and its conditional project-IAM-admin
  binding means `gcloud projects add-iam-policy-binding` calls on this project now need an explicit
  `--condition` (Terraform is unaffected).

- Alert policies exist but none has been seen firing, and no notification channel is set: pass `-var alert_email=...` to get emails.
- The DLQ topic, silver quarantine and the publish-blocking DQ path are tested locally; in the cloud no invalid message or blocking failure occurred.
- Local tests run Spark 4.1 + Iceberg 1.12; the serverless 4.0 runtime runs Spark 4.2 (Iceberg publishes no 4.2 runtime jar yet).
- A replayed silver micro-batch can append its quarantined rows twice (inspection table only).
- The Spark stream's checkpoint must not lag the 3-day snapshot retention, or the incremental readers lose their position.
- Erasure is physically complete only after snapshot expiry (≤ 4 days); until then the data is unreadable from
  current tables but still in retained snapshots, which `erasure_overdue` watches.
