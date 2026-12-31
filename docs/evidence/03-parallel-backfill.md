# Scenario 3 · Parallel backfill

The Cloud Run history seed `file-generator-xclv9` succeeded. Airflow run `backfill14-2026-11-02` extracted `[2026-11-02T00:00:00Z, 2026-11-16T00:00:00Z)` as 14 mapped daily windows. Airflow reported `success` for the DAG and all **14 of 14** extraction tasks on December 31, 2026 UTC.

| Map index | Start UTC | End UTC | State |
| ---: | --- | --- | --- |
| 0 | 06:43:46.205669 | 06:45:06.789401 | success |
| 1 | 06:43:46.403387 | 06:45:31.583798 | success |
| 2 | 06:43:46.428675 | 06:45:08.600047 | success |
| 3 | 06:43:46.200431 | 06:45:04.952355 | success |
| 4 | 06:45:07.047155 | 06:46:24.443280 | success |
| 5 | 06:45:09.110454 | 06:46:47.268886 | success |
| 6 | 06:45:11.140424 | 06:46:22.269141 | success |
| 7 | 06:45:33.760955 | 06:48:05.368119 | success |
| 8 | 06:46:24.179056 | 06:47:56.976522 | success |
| 9 | 06:46:26.352331 | 06:47:48.587682 | success |
| 10 | 06:46:49.541577 | 06:47:55.813299 | success |
| 11 | 06:47:51.261174 | 06:49:00.045375 | success |
| 12 | 06:47:58.267481 | 06:48:59.854992 | success |
| 13 | 06:47:59.515527 | 06:48:59.429590 | success |

The first four tasks started within a quarter of a second. The mapped tasks took about 5 minutes and 14 seconds from first start to last end. Airflow then unpaused `commerce_publish` and accepted manual run `publish14-2026-11-02` at 06:49:40 UTC. A dataset-triggered run can claim the same ready sources first. Use the committed `run_id` in BigQuery to identify the actual writer.

## Capture the publication result

```bash
./scripts/airflow.sh dags list-runs -d commerce_publish
bq --project_id="$PROJECT_ID" --location="${REGION:-us-central1}" \
  query --use_legacy_sql=false \
  --parameter=start_day:DATE:2026-11-02 --parameter=end_day:DATE:2026-11-16 \
  < docs/evidence/03-parallel-backfill-check.sql \
  | tee docs/evidence/03-parallel-backfill-bigquery.txt
```

The UTC date spine returns all 14 dates even before publication. Look for order totals equal to distinct order IDs, published mart rows and a status run ID for every date. Capture the observed API hard-limit rejections separately from injected 429s, compare the result with an independent daily replay, and record the non-overlapping warehouse writer times before closing the scenario.
