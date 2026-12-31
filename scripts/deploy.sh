#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

: "${PROJECT_ID:?Set the ID of your personal billing-enabled GCP project}"
: "${BILLING_ACCOUNT:?Set the billing account ID shown by gcloud billing accounts list}"
: "${ALERT_EMAIL:?Set the email that will receive Monitoring incidents}"
region="${REGION:-us-central1}"
zone="${ZONE:-us-central1-a}"
budget_currency="${BUDGET_CURRENCY:-USD}"
budget_units="${BUDGET_UNITS:-50}"

command -v terraform >/dev/null
command -v gcloud >/dev/null
billing_enabled="$(gcloud billing projects describe "$PROJECT_ID" --format='value(billingEnabled)')"
[[ "${billing_enabled,,}" == true ]] || {
  printf 'Link billing in Cloud Console before deploying to %s.\n' "$PROJECT_ID" >&2
  exit 1
}

# These API endpoints are needed for Terraform to establish the budget before runtime resources.
gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
  cloudbilling.googleapis.com billingbudgets.googleapis.com --project "$PROJECT_ID"

mkdir -p .deploy
export DEPLOY_REGION="$region" DEPLOY_ZONE="$zone" DEPLOY_BUDGET_CURRENCY="$budget_currency"
export DEPLOY_BUDGET_UNITS="$budget_units"
export DEPLOY_TAG="${IMAGE_TAG:-$(git rev-parse --short HEAD)}"
deployer="$(gcloud config get-value account 2>/dev/null)"
case "$deployer" in
  *.gserviceaccount.com) export DEPLOY_BUILD_SUBMITTER="serviceAccount:$deployer" ;;
  *@*) export DEPLOY_BUILD_SUBMITTER="user:$deployer" ;;
  *) printf 'Select an authenticated account with gcloud before deployment.\n' >&2; exit 1 ;;
esac
python3 - <<'PY'
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

env = os.environ
project = env["PROJECT_ID"]
home = Path(".deploy")
bootstrap = {
    "project_id": project, "region": env["DEPLOY_REGION"], "billing_account": env["BILLING_ACCOUNT"],
    "budget_currency": env["DEPLOY_BUDGET_CURRENCY"], "budget_units": int(env["DEPLOY_BUDGET_UNITS"]),
    "build_submitter": env["DEPLOY_BUILD_SUBMITTER"],
}
file = home / "platform.auto.tfvars.json"
prior = json.loads(file.read_text()) if file.exists() else {}
if prior and prior["project_id"] != project:
    raise SystemExit("Use a separate checkout for a different Terraform project.")
start = (datetime.now(timezone.utc).date() - timedelta(days=60)).isoformat()
platform = {
    "project_id": project, "region": env["DEPLOY_REGION"], "zone": env["DEPLOY_ZONE"],
    "alert_email": env["ALERT_EMAIL"], "image_tag": env["DEPLOY_TAG"],
    "history_start": env.get("HISTORY_START", prior.get("history_start", start)),
    "support_members": [member.strip() for member in env.get("SUPPORT_MEMBERS", "").split(",") if member.strip()],
    "analyst_members": [member.strip() for member in env.get("ANALYST_MEMBERS", "").split(",") if member.strip()],
    "schedules_enabled": env.get("SCHEDULES_ENABLED", "false") == "true",
}
(home / "bootstrap.auto.tfvars.json").write_text(json.dumps(bootstrap))
file.write_text(json.dumps(platform))
PY
repo="$PWD"
terraform -chdir=infra/bootstrap init -input=false
terraform -chdir=infra/bootstrap apply -input=false -auto-approve \
  -var-file="$repo/.deploy/bootstrap.auto.tfvars.json"

for secret in orders-token token-key postgres-password airflow-fernet airflow-admin-password; do
  enabled="$(gcloud secrets versions list "$secret" --project "$PROJECT_ID" \
    --filter='state=ENABLED' --limit=1 --format='value(name)')"
  if [[ -z "$enabled" ]]; then
    python3 - "$secret" <<'PY' | gcloud secrets versions add "$secret" --project "$PROJECT_ID" --data-file=- >/dev/null
import base64
import secrets
import sys

if sys.argv[1] == "airflow-fernet":
    print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(), end="")
else:
    print(secrets.token_hex(32), end="")
PY
  fi
done

registry="$(terraform -chdir=infra/bootstrap output -raw registry)"
builder="$(terraform -chdir=infra/bootstrap output -raw build_account)"
bucket="$(terraform -chdir=infra/bootstrap output -raw build_bucket)"
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  gcloud builds submit . --project "$PROJECT_ID" --region "$region" --config infra/cloudbuild.yaml \
    --service-account="$builder" --gcs-source-staging-dir="gs://$bucket/cloudbuild" \
    --substitutions="_REGISTRY=$registry,_TAG=$DEPLOY_TAG"
fi

cp spark/run.py .deploy/spark-run.py
python3 - <<'PY'
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

with ZipFile(".deploy/spark-package.zip", "w", ZIP_DEFLATED) as archive:
    for folder in ("spark", "services"):
        for path in sorted(Path(folder).glob("*.py")):
            archive.write(path, path.as_posix())
PY

terraform -chdir=infra/platform init -input=false
terraform -chdir=infra/platform validate
terraform -chdir=infra/platform apply -input=false -auto-approve -parallelism=2 \
  -var-file="$repo/.deploy/platform.auto.tfvars.json"
python3 scripts/view_governance.py "$PROJECT_ID" > .deploy/view-governance.sql
bq --project_id="$PROJECT_ID" --location="$region" query --use_legacy_sql=false < .deploy/view-governance.sql
terraform -chdir=infra/platform output
