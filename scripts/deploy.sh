#!/usr/bin/env bash
# Ship the Spark code and DAGs. Code is immutable per release (gs://<ops>/code/<release>/); DAGs pick up the
# new release through the code/RELEASE pointer, so a rollback is re-pointing it at an older release.
set -euo pipefail
cd "$(dirname "$0")/.."

tf() { terraform -chdir=infra output -raw "$1"; }
OPS=$(terraform -chdir=infra output -json runtime_config | python3 -c "import sys, json; print(json.load(sys.stdin)['ops_bucket'])")
DAGS=$(tf composer_dag_prefix)
RELEASE="$(git rev-parse --short HEAD 2>/dev/null || echo nogit)-$(date -u +%Y%m%d%H%M%S)"
DIRTY=$(git status --porcelain 2>/dev/null)
if [[ -n "$DIRTY" ]]; then
  RELEASE="$RELEASE-dirty"
  printf 'release is dirty; uncommitted files:\n%s\n' "$DIRTY" >&2
fi

build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT
# governance/ travels with the code: declarative products are built from their contracts at run time.
zip -qr "$build/lakehouse.zip" lakehouse governance -x '*__pycache__*'
# The Spark runtime has PyYAML and jsonschema but not sqlglot (probed on runtime 4.0, 2026-12-10). It is pure
# Python, so the locked version from the venv rides in the zip; dbt is not, which is why the marts need an image.
site=$(uv run python -c "import sqlglot, pathlib; print(pathlib.Path(sqlglot.__file__).parent.parent)")
(cd "$site" && zip -qr "$build/lakehouse.zip" sqlglot -x '*__pycache__*')
gcloud storage cp --quiet "$build/lakehouse.zip" "gs://$OPS/code/$RELEASE/lakehouse.zip"
gcloud storage cp --quiet lakehouse/*.py "gs://$OPS/code/$RELEASE/jobs/"
echo "$RELEASE" | gcloud storage cp --quiet - "gs://$OPS/code/RELEASE"

# Copy, never mirror: Composer keeps its own airflow_monitoring.py in the same folder.
gcloud storage cp --quiet dags/*.py dags/.airflowignore "$DAGS/"
gcloud storage cp --quiet dags/common/*.py "$DAGS/common/"
# The product DAGs are generated from the contracts, so the contracts deploy with the DAGs.
gcloud storage cp --quiet --recursive governance "$DAGS/"
echo "deployed release $RELEASE"
