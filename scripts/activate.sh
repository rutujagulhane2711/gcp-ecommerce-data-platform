#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${PROJECT_ID:?Set your personal GCP project ID}"
for dag in commerce_orders_hourly commerce_files_daily commerce_catalog_weekly commerce_publish commerce_freshness commerce_backfill; do
  ./airflow.sh dags unpause "$dag"
done
gcloud scheduler jobs resume commerce-file-generator --location "${REGION:-us-central1}" --project "$PROJECT_ID"
