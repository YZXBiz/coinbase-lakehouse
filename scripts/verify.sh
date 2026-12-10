#!/usr/bin/env bash
# End-to-end check of a running deployment, through the same door analysts use: BigQuery over the Iceberg catalog.
set -euo pipefail
cd "$(dirname "$0")/.."

read -r PROJECT CATALOG < <(terraform -chdir=infra output -json runtime_config |
  python3 -c "import sys, json; c = json.load(sys.stdin); print(c['project_id'], c['catalog'])")
q() { bq query --quiet --use_legacy_sql=false --format=pretty "$1"; }
T="\`$PROJECT.$CATALOG"

echo "== ingester: last heartbeats"
gcloud logging read 'resource.type="cloud_run_revision" AND resource.labels.service_name="lake-ingester" AND jsonPayload.event="heartbeat"' \
  --limit=3 --freshness=15m --format='value(timestamp,jsonPayload.published,jsonPayload.rejected,jsonPayload.reconnects)'

echo "== Spark batches"
gcloud dataproc batches list --region=us-central1 --filter='labels.app=coinbase-lakehouse' --limit=8 \
  --format='table(name.basename(),labels.job,state,createTime.date(tz=UTC))'

echo "== row counts and freshness (BigQuery reading Iceberg)"
q "SELECT 'bronze' AS layer, count(*) AS row_count, max(ingested_at) AS latest FROM $T.bronze.trades_raw\`
   UNION ALL SELECT 'silver', count(*), max(ingested_at) FROM $T.silver.trades\`
   UNION ALL SELECT 'quarantine', count(*), max(ingested_at) FROM $T.silver.trades_quarantine\`
   UNION ALL SELECT 'gold (main, audited)', count(*), max(updated_at) FROM $T.gold.ohlcv_1m\`"

echo "== latest gold bars"
q "SELECT product_id, minute, open, high, low, close, volume, trade_count FROM $T.gold.ohlcv_1m\`
   ORDER BY minute DESC, product_id LIMIT 6"

echo "== latest data quality run"
q "SELECT check_name, severity, passed, observed, threshold FROM $T.ops.dq_results\`
   WHERE checked_at = (SELECT max(checked_at) FROM $T.ops.dq_results\`) ORDER BY check_name"
