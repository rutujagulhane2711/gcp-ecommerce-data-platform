#!/usr/bin/env bash
set -euo pipefail

: "${PROJECT_ID:?Set PROJECT_ID to the deployed assessment project}"
region="${REGION:-us-central1}"
demo_day="${DEMO_DAY:-2026-09-01}"
bucket="gs://${PROJECT_ID}-commerce-raw"
window="$(python3 - "$demo_day" <<'PY'
from datetime import date
from hashlib import sha256
import sys

day = date.fromisoformat(sys.argv[1]).isoformat()
start, end = (f"{day}T{hour}:00:00.000000Z" for hour in ("00", "01"))
key = sha256((start + end).encode()).hexdigest()[:24]
print(start, end, f"orders/windows/{day}/{key}")
PY
)"
read -r start end prefix <<< "$window"
tag="demo01-${demo_day//-/}"

cloud_run() {
  gcloud run "$@" --project="$PROJECT_ID" --region="$region" --quiet
}

storage() {
  gcloud storage "$@" --project="$PROJECT_ID" --quiet
}

scratch="$(mktemp -d)"
restore_chaos=false
cleanup() {
  local status=$?
  if [[ "$restore_chaos" == true ]]; then
    if [[ "$previous_chaos" == unset ]]; then
      cloud_run services update orders-api --remove-env-vars=CHAOS_ON >&2 || status=1
    else
      cloud_run services update orders-api --update-env-vars="CHAOS_ON=$previous_chaos" >&2 || status=1
    fi
  fi
  rm -rf -- "$scratch"
  exit "$status"
}
trap cleanup EXIT

run_rehearsal() {
  local existing page_count completion_count extract_args
  if ! existing="$(storage objects list "$bucket/$prefix/**" --limit=1 --format='value(name)' \
    2> "$scratch/list-error.txt")"; then
    if ! grep -Eiq 'matched no objects|matched no URLs|no URLs matched' "$scratch/list-error.txt"; then
      cat "$scratch/list-error.txt" >&2
      exit 1
    fi
  fi
  if [[ -n "$existing" ]]; then
    printf 'This test window already has objects. Set DEMO_DAY to an unused date outside the history seed.\n' >&2
    exit 1
  fi

  previous_chaos="$(cloud_run services describe orders-api --format=json | python3 -c '
import json
import sys

containers = json.load(sys.stdin)["spec"]["template"]["spec"]["containers"]
setting = next((entry for entry in containers[0].get("env", []) if entry["name"] == "CHAOS_ON"), None)
print("unset" if setting is None else setting["value"])
')"
  if [[ "$previous_chaos" != false ]]; then
    restore_chaos=true
    cloud_run services update orders-api --update-env-vars=CHAOS_ON=false >&2
  fi

  echo "Scenario 1 · Interrupted extraction · $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "UTC window $start to $end"
  cloud_run jobs execute file-generator --wait --args="-m,services.generator,demo-pages,--at,$start"
  extract_args="-m,services.extractor,--start,$start,--end,$end,--page-size,500"

  if cloud_run jobs execute orders-extractor --wait --args="$extract_args,--run-id,$tag-kill,--kill-after,50"; then
    printf 'The forced interruption unexpectedly exited successfully.\n' >&2
    exit 1
  fi

  storage objects list "$bucket/$prefix/**" --format='value(name)' > "$scratch/interrupted.txt"
  read -r page_count completion_count <<< "$(awk '
    /\/rows\/[0-9]+\.jsonl$/ {pages++}
    /\/(_SUCCESS|manifest)\.json$/ {completions++}
    END {print pages+0, completions+0}
  ' "$scratch/interrupted.txt")"
  if [[ "$page_count" != 50 || "$completion_count" != 0 ]]; then
    printf 'Interruption proof failed. Found %s row pages and %s completion objects.\n' \
      "$page_count" "$completion_count" >&2
    exit 1
  fi
  echo "Interrupted run $tag-kill wrote 50 pages. Both the window marker and manifest were absent."

  cloud_run jobs execute orders-extractor --wait --args="$extract_args,--run-id,$tag-recovered"
  cloud_run jobs execute orders-extractor --wait --args="$extract_args,--run-id,$tag-clean,--refresh"
}

case "${1:-}" in
  "") run_rehearsal ;;
  --compare-only) ;;
  *) printf 'Usage: %s [--compare-only]\n' "$0" >&2; exit 2 ;;
esac

python3 -u - "$scratch" "$bucket" "$PROJECT_ID" "${demo_day//-/}" "$prefix" <<'PY'
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

scratch, bucket, project_id, date_key, prefix = sys.argv[1:]
gcloud = ["gcloud", f"--project={project_id}", "storage"]
objects = subprocess.check_output(
    [*gcloud, "objects", "list", f"{bucket}/{prefix}/attempts/**", "--format=value(name)"],
    text=True,
)
manifests = {}
for name in objects.splitlines():
    if name.endswith("/manifest.json"):
        manifest = json.loads(subprocess.check_output([*gcloud, "cat", f"{bucket}/{name}"]))
        manifests[manifest["run_id"]] = manifest

expected_keys = {f"ORD-{date_key}-X{index:05d}" for index in range(37_500)}
digests, attempts = [], []
for case in ("recovered", "clean"):
    run_id = f"demo01-{date_key}-{case}"
    manifest = manifests.get(run_id)
    if not manifest or len(manifest["pages"]) != 75 or manifest["row_count"] != 37_500:
        raise SystemExit(f"Missing or unexpected manifest for {run_id}")
    attempt = manifest["attempt"]
    folder = Path(scratch) / case
    folder.mkdir()
    print(f"Downloading the 75 {case} page objects in parallel")
    subprocess.run([*gcloud, "cp", f"{bucket}/{attempt}/rows/*.jsonl", str(folder)], check=True)
    page_files = sorted(folder.glob("*.jsonl"))
    if len(page_files) != 75:
        raise SystemExit(f"Unexpected number of saved pages for {case}: {len(page_files)}")
    rows = [json.loads(line) for page in page_files for line in page.read_bytes().splitlines()]
    keys = {row["order_id"] for row in rows}
    if keys != expected_keys or len(rows) != len(keys):
        raise SystemExit(f"Missing, extra or duplicate order IDs in {case}")
    canon = sorted(json.dumps(row, sort_keys=True, separators=(",", ":")) for row in rows)
    digest = sha256("\n".join(canon).encode()).hexdigest()
    digests.append(digest)
    attempts.append(attempt)
    print(f"{case} ({run_id}): 75 pages, {len(rows):,} rows, {len(keys):,} distinct keys, SHA-256 {digest}")

if len(set(attempts)) != 2 or len(set(digests)) != 1:
    raise SystemExit("Recovered and clean results did not match as separate attempts")
print("PASS · The clean and recovered orders are identical with no gaps or duplicates.")
PY
