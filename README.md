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
| Analytics engineering | dbt marts (daily market, execution quality) built in the pipeline's Spark session from published gold; dbt tests gate them, Iceberg snapshots make them publish as a set | `analytics/`, `lakehouse/marts.py` |
| Dimensional modeling | Product catalogue as an SCD Type 2 dimension (one `MERGE`), as-of joins from trades | `lakehouse/dim_products.py` |
| Table maintenance | Compaction, manifest rewrite, snapshot expiry, orphan removal, retention | `lakehouse/maintenance.py` |
| Self-service products | A new data product is one ODCS contract: the platform builds the table, audits it with the contract's rules, publishes, schedules it, derives lineage and tracks its SLO | `lakehouse/products.py`, [docs/self-service.md](docs/self-service.md) |
| Data contracts | ODCS v3.2.0 contract per data product: schema, owner, classification, SLAs, quality; CI fails on drift or an unversioned breaking change | `governance/` |
| Classification | Every column public / internal / confidential / restricted; cleartext personal data may only live in bronze | `governance/contracts.py` |
| PII leak guard | Published trading tables scanned for email addresses before every publish (blocking) | `lakehouse/trading_dq.py` |
| Lineage | Every stage emits OpenLineage run events to `ops.lineage_events` and Dataplex (Data Lineage API) | `lakehouse/lineage.py` |
| Orchestration | Airflow 3 on Composer 3: stream supervisor, incremental, maintenance, backfill, dimension, reprocess DAGs; data products run on events (Airflow Assets) when their inputs are published | `dags/` |
| SLOs | Per-product SLOs from the DQ history: error budgets, multi-window burn-rate alerts (page / ticket) | `lakehouse/slo.py`, [docs/slos.md](docs/slos.md) |
| Observability | Structured logs → log-based metrics → alert policies + dashboard | `infra/monitoring.tf` |
| Infrastructure | Terraform, isolated VPC, per-workload service accounts, remote state | `infra/` |
| CI/CD | Lint, types (ty), tests (incl. Spark + Iceberg), tf validate; keyless deploys | `.github/workflows/` |

## Quick start

Prerequisites: `gcloud` (logged in, project set), `terraform` ≥ 1.11, `uv`, Java 21 (for the Spark tests),
Docker (for the end-to-end tests and the local streaming stack).

```bash
make ci          # lint, types, terraform validate, every test (local Spark + Iceberg, no cloud)
make test-e2e    # in Docker: CDC through Spark to silver (replay, reconciliation); Flink incl. a savepoint restart

make flink-up       # local Postgres + Debezium + Kafka + Flink, slippage job running (Flink UI on localhost:8081)
make ingest-local   # live Coinbase trades into the local Kafka (second terminal)
make trading        # paper trades against the local database (third terminal)
make cdc-down    # stop it and delete its data

make up          # GCP: state, infra (~25 min), ingester image and service, code and DAGs
make verify      # ~15 min later: counts, freshness, latest bars and DQ results via BigQuery
make down        # destroy everything and list any leftovers (should be none)
CDC=true make up && make trading-image && CDC=true make infra   # add the cloud trading source
```

`make help` lists every target.

**Cost.** About $1.5–2/hour while up: Managed Kafka (3 vCPU minimum) ≈ $0.34/h, Composer 3 small ≈ $0.3–0.5/h,
the streaming Spark batch ≈ $0.7/h, plus small amounts for Cloud Run, NAT and each 30-minute pipeline batch.
`CDC=true` adds Cloud SQL (db-f1-micro ≈ $0.01/h) and a Kafka Connect cluster (≈ $0.36/h), so it is off by
default. The stack is ephemeral by design: bring it up, run it, `make down`. Volume is deliberately small (two
products, a few trades per second); the design does not change at scale, only sizes do.

## Repository layout

```
ingest/       Coinbase websocket → Kafka service: typed contract, DLQ, Cloud Run image
trading/      paper-trading simulator, its Postgres schema (the CDC source), the Debezium connector config
              (debezium.json, shared by compose.yaml and Terraform)
lakehouse/    Spark jobs (each runnable module is a Dataproc batch entry point) and their shared code:
                stream_bronze      Kafka → bronze, market trades and CDC events
                pipeline           one batch: silver → gold → DQ → publish, for both data products
                silver, gold, dq, transforms              market data
                cdc, trading_gold, trading_dq, erasure    trading (CDC) data
                marts              dbt build of analytics/, published as a set
                slo                error budgets and burn-rate alerts from the DQ history
                products           the self-service runtime: builds declarative products from their contracts
                backfill, reprocess, dim_products, maintenance
                tables, incremental, lineage, secrets, log, cli, local   shared platform code
flink/        real-time slippage job (Flink SQL), its image, job.sh (start / stop with savepoint)
dags/         Airflow DAGs; common/lakehouse.py builds every Spark batch spec
infra/        Terraform: network, Kafka, catalog, storage, IAM, Composer, Cloud Run, trading source, monitoring
analytics/    dbt project: ephemeral staging over published gold, marts, named tests
governance/   ODCS data contracts, their checks, the generated catalog (CATALOG.md)
scripts/      deploy, verify, down, drop_catalog, contract_gate, github_oidc, benchmark
tests/        one module per area; Spark tests marked `spark`, Docker tests marked `e2e`
docs/         architecture, governance, self-service, SLOs, runbook (+ queries/, tested), incidents, benchmark,
              verification
```

## Documentation

| Document | What it answers |
|---|---|
| [Architecture](docs/architecture.md) | the tables and their grain, delivery guarantees end to end, and why each design choice was made |
| [Governance](docs/governance.md) | data contracts, classification and personal data, lineage |
| [Self-service products](docs/self-service.md) | how a data product is declared in one contract file, and what the platform derives from it |
| [Benchmark](docs/benchmark.md) | throughput, incremental vs rebuild, small files, and cost per million events measured in GCP |
| [SLOs](docs/slos.md) | what each data product promises, its error budget, and when someone is paged |
| [Runbook](docs/runbook.md) | every alert and known failure: how to diagnose it, how to fix it |
| [Incident notes](docs/incidents.md) | what live runs found that tests did not, and what changed because of it |
| [Verification](docs/verification.md) | what is proven by tests, end to end and in the cloud, and the known limits |
| [Data catalog](governance/CATALOG.md) | every table with its owner, sensitivity, grain and SLA (generated) |

## CI/CD

- `ci.yml`, on every pull request and push to `main`: lint, `ty`, every Spark + Iceberg test, the contract breaking-change gate,
  `terraform validate`, an ingester image build, and the Docker end-to-end tests (CDC and Flink) as their own job.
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