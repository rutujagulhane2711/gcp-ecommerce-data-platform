# Section 9 scenario worksheet

The [one-day GCP verification](00-gcp-one-day.md) records the working Cloud Run, Airflow, Dataproc and BigQuery path. Keep each Section 9 receipt as `01-...txt` through `12-...txt` or a clearly named screenshot. Include the UTC timestamp, interval, run ID, expected result and observed result. Keep the public evidence limited to redacted logs and synthetic, non-contact data.

## Evidence status

Last recorded update: 2026-12-31. The table reflects saved evidence, not current resource status.

| Scenario | Evidence available | Evidence to capture in GCP |
| --- | --- | --- |
| 1. Interrupted extraction | [Passed in GCP](01-interrupted-extraction.md). Page 50 interruption left no commit. Recovery and clean runs matched exactly at 37,500 distinct orders. | Complete |
| 2. API throttling and failures | [Two successful GCP runs; 130 API requests, 40 simulated 429s and six simulated 5xx responses](02-api-chaos-recovery.md) | Sustained workload, exact global admission-rate evidence and alert delivery if a run fails |
| 3. Parallel backfill | [All 14 mapped windows succeeded and BigQuery published 233,338 distinct orders](03-parallel-backfill.md). Airflow ran the scheduled and manual publishers in sequence. | Compare with independent daily runs and capture the API rate evidence |
| 4. Old order refund | Replay command | Before and after fact, mart and status results |
| 5. Late and corrected files | Status and correction procedures | Provisional and final receipts for D and a refreshed D-4 |
| 6. Inferred members | Synthetic unknown-key fixture commands | Customer and product inferred rows and subsequent resolution |
| 7. Region change | Local Spark point-in-time test | Historical and current region results from the live mart |
| 8. Malformed rows | GCP smoke run quarantined 19 of 33,334 item records and published | 5% rejection, stable prior publish ID and delivered alert |
| 9. Schema drift | Local optional-field and removed-column tests | Live additive flow and precise breaking-change rejection |
| 10. Duplicate run | Writer lease and exact-window lock | Two live triggers, writer ownership and uniqueness result |
| 11. Analyst and support access | IAM and audited lookup configuration | Live mart success, vault denial, support call and audit record |
| 12. Deletion | Erasure procedure and a local CSV filter test | Active-layer verification and replay with the customer still absent |

| # | Trigger | Record this result |
| --- | --- | --- |
| 1 | Seed 37,500 orders on a UTC day outside the seeded history. Disable source chaos. Extract the hour with page size 500 and `--kill-after,50`, then rerun the same window without the flag. | The failed attempt has 50 page objects and no window marker. The successful manifest has 75 pages and 37,500 rows. Compare distinct keys and a sorted row digest with a clean run. |
| 2 | Set Orders API chaos to 30% 429 and 10% 5xx for one hour. Trigger hourly-sized extracts through Airflow. | Retry-After, bounded retries, no five-admissions-per-second violations, and either completion or clean failure with a delivered alert. Log hard-limit and injected responses separately. |
| 3 | Run a 14-day backfill with `hours:24` and four mapped workers. Compare with the same interval covered by daily runs or an isolated replay. | Equal distinct-order counts and deterministic digest. Show mapped run overlap for different windows and a safe global request rate. |
| 4 | Pick a completed baseline order from 20 days earlier. Use the generator `inject` mode to set it refunded with a fresh UTC update. Extract that update interval. | The old date’s fact and affected marts reflect the refund. Its partition status has a new run ID. |
| 5 | Keep D’s item file absent at 06:00, then publish it at 07:00, five hours after its due time. Generate a higher item revision for D-4. | D is provisional, then final when controls permit. A new run ID and reconciliation appear for D-4. Capture the two status responses. |
| 6 | Inject `ORD-YYYYMMDD-U1` with `CUST-DEMO`. Publish its items before generating the matching customer and product fixtures. Add a customer snapshot and catalog with `--demo-region,US`. | Inferred customer and `PDEMO` product rows appear, then real SCD rows and enriched facts replace the inferred attributes. |
| 7 | Add demo customer snapshots on two dates mid-month with `--demo-region,US` then `--demo-region,UK`. Generate completed orders on both sides. | Query 6 attributes each order to its temporal region and aggregates both against the customer’s current region. |
| 8 | Generate item revisions with `--malformed,0.0005` then `--malformed,0.05` for a substantial partition. | The first continues and records quarantine counts. The second fails its Spark gate and leaves the previous consumer run ID in place. Capture the email alert. |
| 9 | Add `loyalty_tier` with `--drift,additive`. Generate an item file with `--drift,breaking` at a higher revision. | Customer field flows to the marketing mart for a consented customer. The item contract alert names missing `unit_price` and unexpected `price`. Capture unchanged public facts. |
| 10 | Trigger two simultaneous publisher runs with the same date range. Trigger the same exact extractor window twice if also demonstrating ingestion exclusivity. | One publisher runs at a time. A competing extractor exits without publishing. Query uniqueness and count checks. |
| 11 | With the restricted analyst identity, query the authorized marts, then attempt the vault. Invoke the PII endpoint from the support identity. | The marts succeed, vault access is denied, support lookup succeeds, and a vault audit event records the caller subject, UTC time and customer token. |
| 12 | Execute the drained deletion procedure for a synthetic customer previously seen in raw, processed, facts and vault. Replay its former source window. | Active-store evidence for every layer. Support lookup returns 404 and the customer does not reappear. Record any controlled provider retention. |

## Commands for the live rehearsal

Use the shell `job` helper from the README, with `REGION` and `PROJECT_ID` set. Choose an isolated date outside the history for scenario 1 and avoid conflicting test runs for destructive scenarios. Files use increasing revisions and immutable arrival markers.

For scenario 1, run [`scripts/rehearse-pagination.sh`](../../scripts/rehearse-pagination.sh) to seed the fixture, require failure at page 50, verify the absent marker and compare two complete attempts. It restores the previous Orders API chaos setting on exit. For a comparison of the saved data alone, use `./scripts/rehearse-pagination.sh --compare-only`. Set `DEMO_DAY` to a different unused UTC day outside the seed when repeating the full rehearsal.

```bash
export DEMO_START=2026-09-01T00:00:00Z
export DEMO_END=2026-09-01T01:00:00Z
gcloud run services update orders-api --region "$REGION" --update-env-vars=CHAOS_ON=false
job file-generator "-m,services.generator,demo-pages,--at,$DEMO_START"
job orders-extractor "-m,services.extractor,--start,$DEMO_START,--end,$DEMO_END,--run-id,demo01-kill,--kill-after,50"
job orders-extractor "-m,services.extractor,--start,$DEMO_START,--end,$DEMO_END,--run-id,demo01-recovered"
job orders-extractor "-m,services.extractor,--start,$DEMO_START,--end,$DEMO_END,--run-id,demo01-clean,--refresh"
```

The middle command is expected to exit nonzero. Capture the recovered marker and its attempt path before the clean refresh updates the pointer. Compare the sorted rows for both saved manifests. For fault logs, use a 1-hour absolute UTC date with `CHAOS_UNTIL` and set `CHAOS_ON=true,CHAOS_429=0.30,CHAOS_5XX=0.10`. Restore the defaults after capturing evidence.

```bash
./scripts/airflow.sh dags trigger commerce_backfill \
  --conf '{"start":"2026-12-01T00:00:00Z","end":"2026-12-15T00:00:00Z","hours":24}'
job file-generator '-m,services.generator,inject,--order-id,ORD-20261201-U1,--customer-id,CUST-DEMO,--at,2026-12-01T06:30:00Z'
job file-generator '-m,services.generator,file,--source,customers,--date,2026-12-02,--revision,2,--demo-region,US'
job file-generator '-m,services.generator,file,--source,products,--date,2026-12-02,--revision,2,--demo-region,US'
job file-generator '-m,services.generator,file,--source,items,--date,2026-12-01,--revision,2,--malformed,0.0005'
job file-generator '-m,services.generator,file,--source,items,--date,2026-12-01,--revision,3,--malformed,0.05'
job file-generator '-m,services.generator,file,--source,items,--date,2026-12-01,--revision,4,--drift,breaking'
job file-generator '-m,services.generator,file,--source,items,--date,2026-12-01,--revision,5'
```

Run publisher and capture each observed case before creating the next revision. For seeded API windows that are already committed, re-extract the applicable window with refresh. For a fast scenario 5 rehearsal, use an isolated partition with verified orders, customer and FX inputs, then trigger `commerce_publish` with `{"demo_now":"2026-12-02T06:00:00Z"}` before the item file and `{"demo_now":"2026-12-02T07:00:00Z"}` after it. Pause automatic publication during the rehearsal. Mark the resulting timestamps as simulated clock evidence. Keep a real scheduler-based receipt for automatic discovery.

```bash
LOOKUP_URL="$(gcloud run services describe pii-lookup --region "$REGION" --format='value(status.url)')"
curl -fsS -X POST -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $(gcloud auth print-identity-token --account SUPPORT_ACCOUNT)" \
  -d '{"customer_id":"CUST-DEMO"}' "$LOOKUP_URL/v1/customers:lookup"
```

Log the lookup response code and request reference. Query `vault.lookup_audit` with the separate operator role and redact the actor identifier for public evidence. See [the runbook](../runbook.md) for deletion. Use the documented UTC cutoff and take particular care with any mapped runs that can pick up the same ready change during a rehearsal.
