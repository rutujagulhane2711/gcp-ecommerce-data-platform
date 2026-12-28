#!/usr/bin/env bash
set -euo pipefail
: "${PROJECT_ID:?Set the personal GCP project ID}"
printf -v remote '%q ' "$@"
gcloud compute ssh commerce-airflow --project "$PROJECT_ID" --zone "${ZONE:-us-central1-a}" \
  --tunnel-through-iap --quiet --command="sudo docker exec commerce-scheduler airflow $remote"
