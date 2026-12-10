# Coinbase streaming lakehouse on GCP

A streaming data platform for Coinbase market data. Live trades stream from
Coinbase through Kafka and Spark into Apache Iceberg tables. Airflow orchestrates the pipeline, data quality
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
```

| Concern | How it is handled here | Where |
|---|---|---|
| Ingestion | Websocket client with reconnect/backoff, idempotent Kafka producer, at-least-once | `ingest/app.py` |
| Data contract | Every message parsed into a typed `Trade` or rejected with a reason to a dead-letter topic | `ingest/events.py` |
| Streaming | Spark Structured Streaming Kafka → Iceberg, exactly-once via checkpointed offsets | `lakehouse/stream_bronze.py` |
| Incremental batch | Iceberg streaming reads with `availableNow`: each run processes only new snapshots | `lakehouse/silver.py`, `gold.py` |
| Idempotency | Insert-only `MERGE` on the natural key; replaying input changes nothing | `lakehouse/silver.py` |
| Late data | Gold recomputes every minute touched by new trades, from all of silver | `lakehouse/gold.py` |
| Lakehouse | Iceberg v2 on GCS, BigLake REST catalog, readable by Spark and BigQuery | `infra/catalog.tf` |
| Data quality | Freshness, uniqueness, completeness (trade_id gaps), reconciliation, sanity, quarantine rate | `lakehouse/dq.py` |
| Write-audit-publish | Gold writes to an `audit` branch; `main` fast-forwards only when blocking checks pass | `lakehouse/dq.py` |
| Recovery | Gap detection + hourly REST backfill into bronze, absorbed idempotently downstream | `lakehouse/backfill.py` |
| Reprocessing | Rebuild silver + gold for a date range from bronze in one atomic commit each, republish through DQ | `lakehouse/reprocess.py` |
| Dimensional modeling | Product catalogue as an SCD Type 2 dimension (one `MERGE`), as-of joins from trades | `lakehouse/dim_products.py` |
| Table maintenance | Compaction, manifest rewrite, snapshot expiry, orphan removal, retention | `lakehouse/maintenance.py` |
| Orchestration | Airflow 3 on Composer 3: stream supervisor, incremental, maintenance, backfill, dimension, reprocess DAGs | `dags/` |
| Observability | Structured logs → log-based metrics → alert policies + dashboard | `infra/monitoring.tf` |
| Infrastructure | Terraform, isolated VPC, per-workload service accounts, remote state | `infra/` |
| CI/CD | Lint, types (ty), tests (incl. Spark + Iceberg), tf validate; keyless deploys | `.github/workflows/` |

## Operating it

Prerequisites: `gcloud` (logged in, project set), `terraform` ≥ 1.9, `uv`, Java 21 (for the Spark tests).

```bash
make ci       # lint, types, terraform validate, all tests (local Spark + Iceberg, no cloud)
make up       # bootstrap state, infra (~25 min), ingester image + service, deploy code and DAGs
make verify   # ~15 min later: counts, freshness, latest bars and DQ results via BigQuery
make down     # destroy everything and print any leftovers (should be none)
```

**Cost.** Roughly $1.5–2/hour while up: Managed Kafka (3 vCPU minimum) ≈ $0.34/h, Composer 3 small ≈ $0.3–0.5/h,
the streaming Spark batch ≈ $0.7/h, plus small amounts for Cloud Run, NAT and each 30-minute pipeline batch.
The stack is ephemeral by design: bring it up, run it, `make down`. Volume is deliberately small: two products (`var.products`), a few
trades per second. The design does not change at scale; only sizes do.

## Layers and tables

| Table | Grain | Notes |
|---|---|---|
| `bronze.trades_raw` | one Kafka record (or backfilled REST trade) | raw payload + Kafka coordinates, 30-day retention |
| `silver.trades` | one trade, unique on `(product_id, trade_id)` | typed decimals, partitioned by day, sorted by product/trade |
| `silver.trades_quarantine` | one rejected bronze row | reason + original payload |
| `gold.ohlcv_1m` | one product-minute | open/high/low/close/volume/VWAP; `main` = audited, `audit` = latest |
| `silver.dim_products` | one version of one product | SCD2 over `[valid_from, valid_to)`; daily catalogue snapshot |
| `ops.dq_results` | one check result per run | full history of data quality |

Query from BigQuery (catalog name = warehouse bucket name):

```sql
SELECT * FROM `PROJECT.PROJECT-lake-warehouse.gold.ohlcv_1m` ORDER BY minute DESC LIMIT 20;
```

## Delivery guarantees, end to end

1. **Coinbase → Kafka: at-least-once.** Reconnects replay the last trade, and the producer retries. Duplicates are expected.
2. **Kafka → bronze: exactly-once per record.** Offsets live in the Spark checkpoint, committed with each Iceberg snapshot.
3. **bronze → silver: effectively exactly-once.** Incremental reads may replay a micro-batch after a failure, but the insert-only merge on `(product_id, trade_id)` makes replays no-ops, and it also absorbs step 1's duplicates.
4. **silver → gold: deterministic recompute** of every touched minute, so reruns converge to the same bars.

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
| `make down` exits non-zero | it prints what survived; usually the subnet, held by Cloud Run's egress IP | wait a few minutes and run `make down` again |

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
- **Teardown is not one command's worth of guarantees:** the catalog refuses deletion while Spark-created
  tables exist (`scripts/drop_catalog.py` empties it), and Cloud Run's VPC egress holds a subnet IP for a while
  after the service is gone, so `make down` retries and exits non-zero if anything survives.

## Design decisions

- **Iceberg + REST catalog instead of native BigQuery tables:** an open table format, readable by Spark and BigQuery without copies, with branches and time travel. Iceberg branches are what make write-audit-publish possible without copying data.
- **Streaming into bronze, incremental batch after it:** low-latency capture with cheap, debuggable transforms. Silver and gold use streaming *reads* with `availableNow`, so there are no hand-rolled watermark tables and no always-on cost.
- **One Spark batch for silver→gold→DQ:** serverless batches pay startup and a billing minimum each, so three stages in one session cost a third as much. The stages stay separate modules.
- **Gold excluded from compaction:** compaction commits to `main`, which would stop `main` from being an ancestor of `audit` and break fast-forward publishing.
- **Iceberg catalog cache disabled:** `foreachBatch` runs in a cloned session with its own catalog instance, so a cached table in the parent serves stale snapshots. The tests caught this.
- **Validation at the edge, quarantine downstream:** the ingester rejects contract breaks with a reason (DLQ), and silver re-validates because bronze also accepts REST backfills.

## Layout

```
ingest/      websocket → Kafka service (Dockerfile, Cloud Build)
lakehouse/   Spark jobs: stream_bronze, silver, gold, dq, pipeline, maintenance, backfill, reprocess,
             dim_products; local.py is the on-disk Iceberg session used by tests
dags/        Airflow DAGs + common/lakehouse.py (batch spec builder)
infra/       Terraform: network, Kafka, catalog, buckets, IAM, Composer, Cloud Run, monitoring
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

- **Verified locally only, not yet in the cloud:** reprocessing (`lakehouse_reprocess`). The SCD2 dimension,
  acknowledged-only `published` counts, and gap → backfill → continuity 0 have all run in the cloud, deployed
  by `deploy.yml`.
- **Shared project:** `lake-deployer` holds `roles/editor` on the project, and its conditional project-IAM-admin
  binding means `gcloud projects add-iam-policy-binding` calls on this project now need an explicit
  `--condition` (Terraform is unaffected).

- Alert policies exist but none has been seen firing, and no notification channel is set: pass `-var alert_email=...` to get emails.
- The DLQ topic, silver quarantine and the publish-blocking DQ path are tested locally; in the cloud no invalid message or blocking failure occurred.
- Local tests run Spark 4.1 + Iceberg 1.12; the serverless 4.0 runtime runs Spark 4.2 (Iceberg publishes no 4.2 runtime jar yet).
- A replayed silver micro-batch can append its quarantined rows twice (inspection table only).
- The Spark stream's checkpoint must not lag the 3-day snapshot retention, or the incremental readers lose their position.
