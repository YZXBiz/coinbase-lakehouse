# Architecture

The tables and their grain, what each hop guarantees, and why the system is built the way it is.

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
| `marts.market_daily` | one product-day | OHLCV and VWAP rolled up from published bars (dbt) |
| `marts.execution_quality_daily` | one product, side and day | fills, notional, weighted and percentile slippage; no account ids (dbt) |

Query from BigQuery (catalog name = warehouse bucket name):

```sql
SELECT * FROM `PROJECT.PROJECT-lake-warehouse.gold.ohlcv_1m` ORDER BY minute DESC LIMIT 20;
```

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
- **dbt runs inside the Spark job, not against a warehouse:** the `session` method executes dbt's SQL in the
  job's own Spark session, so marts live in the same Iceberg catalog with the same IAM, and CI tests them against
  the same local lake as everything else. Staging is ephemeral (CTEs) because neither Iceberg catalog here has views.
- **Marts publish as a set:** dbt replaces a table before testing it, so a failing test would otherwise leave a bad
  mart live. `lakehouse/marts.py` records every mart's snapshot first and, if any model or test fails, puts all of
  them back (or drops them after a failed first build). The tests include a mutation check of that restore.
- **Marts read `main` only:** a plain read of a gold table is its published branch, so data still on `audit`
  cannot reach an analyst. A test writes to the audit branch and checks the mart never sees it.
- **Validation at the edge, quarantine downstream:** the ingester rejects contract breaks with a reason (DLQ), and silver re-validates because bronze also accepts REST backfills.

## What the benchmark found

From [`benchmark.md`](benchmark.md) (local, 10 cores, 1M trades landed as 10 micro-batches; `make bench`):

- **Silver's `MERGE` is the pipeline's cost:** about 90% of a 1M-trade run (42 s of 47 s); gold and DQ take a few
  seconds at any size measured. Throughput rises with volume (12.7k → 21.4k trades/s) as fixed costs amortize.
- **Incremental wins for small top-ups, rebuilds win for catch-up:**
  - A 1% top-up runs incrementally in 5.3 s against 14.9 s to rebuild the same day: 2.8x, far less than 100x,
    because each run's fixed cost (planning, commits, checkpoints) dominates a small batch.
  - Loading the full 1M through the incremental `MERGE` took 42 s; rebuilding the same day with an overwrite took
    15 s. A large backlog is cheaper to reprocess than to replay, which is why backfill and reprocessing are their
    own DAGs rather than a long incremental run.
- **Compaction is not free, and it does not help the incremental path:**
  - Silver's incremental reader replays each append snapshot's own files, so compaction (a replace snapshot)
    never changes what it reads.
  - For full scans, compacting 300 small files into one *slowed* the day rebuild from 11.2 s to 28.9 s. The
    compacted table is one file under Iceberg's split size, which Spark reads as one task (measured: 1 input
    partition), so 9 of 10 cores idled.
  - On GCS each small file also costs a request, which a local disk cannot show. File size trades request
    overhead against read parallelism, so the target size should follow a day's volume, not a constant.
- **Cloud cost at this volume is mostly the idle minimum:** $0.72 per million events through an 8.7-minute,
  ~90 events/s stream, priced from the Cloud Billing catalog. That is an upper bound; per-event cost falls as
  volume fills the 12-DCU minimum.
