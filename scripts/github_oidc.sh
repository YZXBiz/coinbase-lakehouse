#!/usr/bin/env bash
# One-time: let GitHub Actions in one repository deploy this stack with no stored keys (Workload Identity
# Federation), and set the repository variables deploy.yml reads. Idempotent; safe to re-run.
#
# usage: scripts/github_oidc.sh OWNER/REPO
#
# Kept outside Terraform on purpose: it is what lets Terraform run in CI, and it survives `make down`
# (it costs nothing), like the state bucket.
set -euo pipefail
REPO=${1:?usage: scripts/github_oidc.sh OWNER/REPO}
PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
NUMBER=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
POOL=lake-github
SA=lake-deployer@$PROJECT.iam.gserviceaccount.com

gcloud services enable iamcredentials.googleapis.com sts.googleapis.com --project "$PROJECT"

gcloud iam workload-identity-pools describe $POOL --location=global --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud iam workload-identity-pools create $POOL --location=global --project "$PROJECT" \
    --display-name="GitHub Actions (lakehouse)"
gcloud iam workload-identity-pools providers describe github --location=global --workload-identity-pool=$POOL \
  --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud iam workload-identity-pools providers create-oidc github --location=global --workload-identity-pool=$POOL \
    --project "$PROJECT" --issuer-uri=https://token.actions.githubusercontent.com \
    --attribute-mapping=google.subject=assertion.sub,attribute.repository=assertion.repository \
    --attribute-condition="assertion.repository=='$REPO'"

gcloud iam service-accounts describe "$SA" --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud iam service-accounts create lake-deployer --project "$PROJECT" --display-name="Terraform deployer (GitHub)"

# Terraform creates resources (editor) and grants IAM on service accounts and buckets.
for role in roles/editor roles/iam.serviceAccountAdmin roles/storage.admin; do
  gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" --role=$role \
    --condition=None --quiet >/dev/null
done
# Secret IAM (who may read a secret) is not in editor. Granted on this stack's secrets only: the project is
# shared, and a deployer federated from a public repository must not reach other stacks' secrets.
SECRETS_CONDITION=$(mktemp)
cat >"$SECRETS_CONDITION" <<YAML
title: lakehouse-secrets-only
expression: "resource.name.startsWith('projects/$NUMBER/secrets/lake-')"
YAML
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" --role=roles/secretmanager.admin \
  --condition-from-file="$SECRETS_CONDITION" --quiet >/dev/null
rm -f "$SECRETS_CONDITION"
# Project IAM admin, but able to grant only the workload roles infra/iam.tf uses: the project is shared, so the
# deployer must not be able to grant itself (or anyone) owner. Keep this list in step with infra/iam.tf and
# infra/trading.tf.
GRANTABLE=(
  roles/managedkafka.client roles/logging.logWriter roles/monitoring.metricWriter roles/dataproc.worker
  roles/biglake.editor roles/serviceusage.serviceUsageConsumer roles/bigquery.dataEditor roles/bigquery.jobUser
  roles/composer.worker roles/dataproc.editor roles/cloudsql.client roles/cloudsql.instanceUser
  roles/datalineage.producer
)
# IAM conditions allow at most 10 elements per hasOnly(), so the list is split into OR'd chunks. Terraform grants
# one role per policy change, so each change matches one chunk.
clauses=()
for ((i = 0; i < ${#GRANTABLE[@]}; i += 10)); do
  chunk=$(printf "'%s', " "${GRANTABLE[@]:i:10}")
  clauses+=("api.getAttribute('iam.googleapis.com/modifiedGrantsByRole', []).hasOnly([${chunk%, }])")
done
EXPRESSION=$(printf '%s || ' "${clauses[@]}")
CONDITION=$(mktemp)
trap 'rm -f "$CONDITION"' EXIT
cat >"$CONDITION" <<YAML
title: lakehouse-workload-roles-only
expression: "${EXPRESSION% || }"
YAML
# Replace, not add: a changed list would otherwise leave the old conditional binding granting the old roles.
gcloud projects remove-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" \
  --role=roles/resourcemanager.projectIamAdmin --all --quiet >/dev/null 2>&1 || true
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" \
  --role=roles/resourcemanager.projectIamAdmin --condition-from-file="$CONDITION" --quiet >/dev/null

gcloud iam service-accounts add-iam-policy-binding "$SA" --project "$PROJECT" --role=roles/iam.workloadIdentityUser \
  --member="principalSet://iam.googleapis.com/projects/$NUMBER/locations/global/workloadIdentityPools/$POOL/attribute.repository/$REPO" \
  --quiet >/dev/null

gh variable set GCP_PROJECT_ID --repo "$REPO" --body "$PROJECT"
gh variable set GCP_WIF_PROVIDER --repo "$REPO" \
  --body "projects/$NUMBER/locations/global/workloadIdentityPools/$POOL/providers/github"
gh variable set GCP_DEPLOY_SA --repo "$REPO" --body "$SA"
echo "GitHub Actions in $REPO can now deploy as $SA"
