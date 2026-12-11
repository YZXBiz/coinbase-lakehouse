#!/usr/bin/env bash
# Tear everything down and prove nothing is left. Safe to re-run; exits non-zero if anything survives.
set -uo pipefail
cd "$(dirname "$0")/.."
PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
REGION=us-central1
WAREHOUSE="$PROJECT-lake-warehouse"

echo "== cancelling running Spark batches (the stream would otherwise keep billing)"
for b in $(gcloud dataproc batches list --region=$REGION --filter='labels.app=coinbase-lakehouse AND (state=RUNNING OR state=PENDING)' --format='value(name.basename())'); do
  gcloud dataproc batches cancel "$b" --region=$REGION --quiet
done

# Composer creates its own bucket and does not delete it with the environment.
COMPOSER_BUCKET=$(terraform -chdir=infra output -raw composer_bucket 2>/dev/null || true)

echo "== emptying the Iceberg catalog (Spark created the tables, so Terraform cannot delete them)"
uv run python scripts/drop_catalog.py "$PROJECT" "$WAREHOUSE"

# Cloud Run's direct VPC egress holds an IP in the subnet for a while after the service is deleted, so the
# subnet (and only the subnet) can need several attempts.
destroyed=false
for attempt in 1 2 3 4 5 6; do
  echo "== terraform destroy (attempt $attempt)"
  if terraform -chdir=infra destroy -auto-approve -input=false -var project_id="$PROJECT" -var ingester_image=unused; then
    destroyed=true
    break
  fi
  echo "destroy incomplete; remaining: $(terraform -chdir=infra state list | grep -v google_project_service | tr '\n' ' ')"
  # Kafka Connect creates a network attachment in our subnet and can leave it behind when the cluster is gone,
  # which blocks the subnet forever. Only attachments on this stack's subnet are touched.
  for na in $(gcloud compute network-attachments list --regions=$REGION --format='value(name,subnetworks.list())' 2>/dev/null | awk '$2 ~ /\/subnetworks\/lake-subnet(-[0-9a-f]+)?$/ {print $1}'); do
    gcloud managed-kafka connect-clusters list --location=$REGION --format='value(name)' 2>/dev/null | grep -q '/lake-' && break
    echo "deleting orphaned network attachment $na"
    gcloud compute network-attachments delete "$na" --region=$REGION --quiet
  done
  sleep 300
done

if [[ -n "$COMPOSER_BUCKET" ]] && gcloud storage buckets describe "gs://$COMPOSER_BUCKET" >/dev/null 2>&1; then
  echo "== deleting Composer bucket $COMPOSER_BUCKET"
  gcloud storage rm --recursive --quiet "gs://$COMPOSER_BUCKET"
fi

echo "== leftovers (each line should be empty)"
left=""
check() { printf '%-9s %s\n' "$1:" "$2"; [[ -n "$2" ]] && left="$left $1"; }
check kafka "$(gcloud managed-kafka clusters list --location=$REGION --format='value(name.basename())' 2>/dev/null | grep '^lake-')"
check composer "$(gcloud composer environments list --locations=$REGION --format='value(name.basename())' 2>/dev/null | grep '^lake-')"
check run "$(gcloud run services list --region=$REGION --format='value(metadata.name)' 2>/dev/null | grep '^lake-')"
check batches "$(gcloud dataproc batches list --region=$REGION --filter='labels.app=coinbase-lakehouse AND state=RUNNING' --format='value(name.basename())' 2>/dev/null)"
check buckets "$(gcloud storage buckets list --format='value(name)' 2>/dev/null | grep -E -- '-lake-(warehouse|ops)$|^us-central1-lake-airflow')"
check vpc "$(gcloud compute networks list --format='value(name)' 2>/dev/null | grep '^lake-')"
check sql "$(gcloud sql instances list --format='value(name)' 2>/dev/null | grep '^lake-')"
check connect "$(gcloud managed-kafka connect-clusters list --location=$REGION --format='value(name.basename())' 2>/dev/null | grep '^lake-')"
check worker-pools "$(gcloud run worker-pools list --region=$REGION --format='value(metadata.name)' 2>/dev/null | grep '^lake-')"
echo "(the Terraform state bucket $PROJECT-lake-tfstate is kept on purpose: it holds no resources and costs nothing)"

if [[ "$destroyed" != true || -n "$left" ]]; then
  echo "NOT CLEAN:$left. Re-run 'make down' in a few minutes." >&2
  exit 1
fi
# The images lived in the registry that was just destroyed; a stale tag would break the next `make up`.
rm -f .cache/ingester-image .cache/trading-image .cache/marts-image
echo "clean"
