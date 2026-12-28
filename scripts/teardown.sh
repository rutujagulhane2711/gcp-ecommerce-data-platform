#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
repo="$PWD"
terraform -chdir=infra/platform destroy -input=false -var-file="$repo/.deploy/platform.auto.tfvars.json"
terraform -chdir=infra/bootstrap destroy -input=false -var-file="$repo/.deploy/bootstrap.auto.tfvars.json"
