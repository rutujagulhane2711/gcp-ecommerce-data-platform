#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
start="${1:?Supply a start date in YYYY-MM-DD}"
end="${2:?Supply an exclusive end date in YYYY-MM-DD}"
configuration="$(python3 - "$start" "$end" <<'PY'
from datetime import date
import json
import sys

start, end = map(date.fromisoformat, sys.argv[1:])
if end <= start:
    raise SystemExit("End must be after start")
print(json.dumps({"start": str(start), "end": str(end)}))
PY
)"
./airflow.sh dags trigger commerce_publish --conf "$configuration"
