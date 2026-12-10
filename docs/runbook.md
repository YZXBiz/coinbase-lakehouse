# Runbook

Every alert and every known failure, with how to diagnose it and how to fix it.

| Symptom | Diagnose | Fix |
|---|---|---|
| Alert *ingester published nothing for 10 minutes* | `make logs-ingester`; check `KAFKA_BOOTSTRAP` on the service and the Kafka cluster state | `make ingester` redeploys. The trades missed meanwhile are refetched by the hourly `lakehouse_backfill`; the next continuity check should read 0 |
| DQ continuity warning (missing `trade_id`s) | `ops.dq_results` for the product and count; usually a socket reconnect or an ingester redeploy | none needed if `lakehouse_backfill` fills it within the hour; trigger it by hand to heal sooner |
| Bronze stops growing, stream batch not `RUNNING` | `gcloud dataproc batches list --region us-central1`, then `make logs-spark` | `lakehouse_stream_supervisor` restarts it from the checkpoint within 10 min; trigger it to restart sooner. No gap or duplicate results |
| Alert *ingester rejecting messages* | read `coinbase.trades.dlq`: each message carries its rejection reason | upstream changed the contract: update `ingest/events.py`; the DLQ keeps the raw messages and the backfill can refetch the trades |
| Quarantine-rate warning | `silver.trades_quarantine` grouped by `reason` | fix the producer of the bad rows (ingester or backfill); quarantined rows keep their original payload |
| Alert *data quality check failed*, gold `main` not moving | [`queries/pending_publish.sql`](queries/pending_publish.sql) shows what is held; `ops.dq_results` shows which check failed | `main` keeps serving the last good bars. Fix the transform, deploy, then `lakehouse_reprocess` over the affected days |
| Alert *Airflow DAG run failed* | the task log in the Composer UI, then `make logs-spark` for the Spark side | most failures are transient and the next scheduled run recovers; otherwise follow the matching row here |
| A release is bad | `gs://<ops>/code/RELEASE` names the release every DAG runs | point `RELEASE` at the previous release; the next DAG run uses it |
| History is wrong after a logic fix | [`queries/snapshot_history.sql`](queries/snapshot_history.sql) to find when it changed | deploy the fix, trigger `lakehouse_reprocess` with `start`/`end`; silver and gold for those days are rebuilt from bronze in one commit each, and `main` moves only if DQ passes |
| Many small files, slow queries | [`queries/file_layout.sql`](queries/file_layout.sql) | check the `lakehouse_maintenance` DAG ran; it compacts and expires snapshots |
| Trading DQ: `cdc_*_missing_or_stale` blocks `fills_execution` | `ops.dq_results` details; is the connector `RUNNING`? (`gcloud managed-kafka connectors describe trading-postgres --connect-cluster lake-connect --location us-central1`) | a stopped connector resumes from its replication slot without loss; if the slot was dropped, delete the connector's offsets and let it re-snapshot (silver absorbs the snapshot idempotently) |
| Cloud SQL disk growing | `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots` | an inactive slot retains WAL forever: restart the connector, or drop the slot if the connector is gone for good |
| DQ `erasure_overdue` | `ops.erasure_log` and the table's `.snapshots`: a snapshot older than the erasure is still retained | run `lakehouse_maintenance`; snapshot expiry deletes the files only those snapshots referenced |
| Alert *SLO page* | [`queries/slo_status.sql`](queries/slo_status.sql): which SLO, its burn rates; then `ops.dq_results` for the failing check | follow the row for that check (freshness → the stream rows, correctness → the DQ row, reconciliation → the CDC row, privacy → stop publishing and find the leak first). The page clears within an hour of the fix |
| Alert *SLO ticket* | the same query: a budget that will not last the week | find the recurring failure in `ops.dq_results` over 3 days; it is usually a threshold or a flaky source, not an outage |
| Flink job `RESTARTING` | the job's exceptions in the Flink UI (`localhost:8081`) | a missing topic heals once Debezium creates it. A parse error on a CDC topic means the message format changed: fix the job's table definitions first, since the job stops instead of dropping data |
| A changed Flink job will not resume from its savepoint | the restore error names the operator whose state no longer matches | new SQL means a new operator graph: `job.sh stop`, then `job.sh start` with no savepoint. It re-reads from the earliest offsets, and the upsert sink makes that replay idempotent, except that fills older than the raw topic's 7-day retention lose their bar (the batch table keeps it) |
| `make down` exits non-zero | it prints what survived; usually the subnet, held by Cloud Run's egress IP or by a network attachment Kafka Connect left behind | wait a few minutes and run `make down` again; it deletes orphaned attachments on its own subnet |

The first row's backfill has been exercised in the cloud: four gaps (746 trades) left by ingester redeploys were
refetched and continuity returned to 0. The alert itself has not been seen firing.
