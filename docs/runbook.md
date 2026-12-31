# Operations runbook

## Find a run

1. Open Airflow through the Terraform SSH tunnel or use `./scripts/airflow.sh dags list-runs -d commerce_publish`.
2. Open Cloud Logging and filter `jsonPayload.run_id` to the affected correlation ID. In Airflow look at the task around that timestamp. For Spark use its Dataproc job details, then look for `spark_quality` and the run ID.
3. Inspect `ops.pipeline_runs`, `ops.dq_results` and `ops.partition_status`. Use the run ID to trace affected dates and source manifests. Spark quarantine contains file reference and reason, with payloads kept in the restricted raw bucket.
4. Confirm what consumers see. An authenticated analyst in the permitted group can call the status service as shown below.

```bash
STATUS_URL="$(gcloud run services describe status-api --region "$REGION" --format='value(status.url)')"
curl -fsS -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  "$STATUS_URL/v1/datasets/daily_sales/partitions/2026-12-01"
curl -fsS -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  "$STATUS_URL/v1/datasets/operations/freshness"
```

## Rerun, backfill and replay

| Situation | Action | Pass check |
| --- | --- | --- |
| One failed Airflow task | Fix the root cause and clear the task using the Airflow UI. For a failed publish, trigger a new publisher run after confirming the previous run has finished. | Committed manifest plus successful transaction. |
| Missing API interval | Trigger `commerce_backfill` with `start` and exclusive `end` ISO UTC timestamps. Use `hours: 1` for an hourly gap. | Window coverage has no gap. |
| Source corrected an already extracted interval | Run the backfill with `refresh: true` for the exact previously extracted window. | New complete attempt is selected, and older record timestamps cannot displace newer ones. |
| Replay date range from raw | Run `./scripts/replay.sh YYYY-MM-DD YYYY-MM-DD` with an exclusive end. Use the full history range for a full replay. | Run records affected dates and accepted snapshots. Reconcile facts and consumer queries. |
| Reprocess quarantined lines | Review the reason and original data as an authorized engineer. Ask the source to write a corrected complete file with a higher revision, then trigger `commerce_publish`. | Lower bad-row rate, no silent mutation of the source audit trail. |
| Stale warehouse lease | Find the owning run ID in Firestore `commerce-control/locks/warehouse_writer`. Confirm the owning airflow run and Dataproc job have terminated. Delete the stale lock document in the Firestore console, then retry. | One writer owns the new run and earlier evidence stays available. |

Backfill maps distinct windows to up to four parallel Airflow tasks. A shared client limiter and API-side hard limiter use Firestore. The Cloud Run task clears its exact-window lock on normal completion and on the page-50 test exit. If a process is externally killed, its lock expires just after the Cloud Run job timeout. Inspect the owning execution before clearing it early.

## Late or breaking files

- **Late items.** At 06:00 UTC finance sees a provisional partition if any required file or coverage is missing. A new success marker is picked up by the readiness poll. Verify that the partition becomes final only after the file, FX and warehouse reconciliation are complete. An out-of-tolerance difference can reopen it.
- **Breaking schema.** Read the `quality_alert` structured event for the source, date, missing and unexpected columns. Keep the submitted version immutable. Obtain a corrected version with a higher revision and trigger a new publisher.
- **Missing FX.** Confirm that the correct date and currency are absent from the FX source. Revenue stays unknown. A corrected FX file for D triggers a rebuild of D and advances status only when all other conditions pass.
- **Volume spike.** Review the threshold summary in Spark and the warehouse volume gate. Distinguish a complete change in source volume from truncated data. Replay the verified source version.

## Rotate credentials and keys

1. **Orders token.** Pause the hourly and backfill DAGs and wait for active extractors. Add a new version to `orders-token` in Secret Manager from secure standard input. Roll the orders API revision so its running processes resolve the new secret. Cloud Run Jobs resolve it on new executions. Test an authorized extraction and an invalid bearer, then resume. Keep the previous version available until the smoke check passes.
2. **HMAC key.** Key versions change tokens. Pause ingestion and publication, take a governed migration checkpoint, and build a restricted old-token-to-new-token crosswalk from authorized raw IDs and the vault. Re-key historical observations, facts, staging and deletion tombstones during the cutover. Validate coverage for inferred keys and delete the crosswalk after verification. Deploy a new Spark and service key version together before resuming. The trial code uses one active key, so this is a controlled migration rather than an online rotation.

## Erase one synthetic customer

1. Before the request, record a sanitized count across raw, curated and vault using authorized roles. Record a request reference in the operator ticket.
2. Pause the scheduler and Airflow DAGs `commerce_orders_hourly`, `commerce_backfill` and `commerce_publish`. Wait until Airflow has no writer, Dataproc has no running job or active assessment cluster and Cloud Run has no active generator or extractor. Stop ad hoc uploads during the drain.
3. Run the job with the exact customer ID. It writes a keyed tombstone, removes rows and rewrites current GCS objects, scrubs temporary BQ data and unlinks lookup audit events. Inspect the evidence rows for the request reference. Verify the customer no longer appears in `marts.marketing_audience` or in a support lookup.
4. Resume schedules. Replay a source window and confirm the tombstone prevents the record from reappearing.

```bash
gcloud scheduler jobs pause commerce-file-generator --location "$REGION"
for dag in commerce_orders_hourly commerce_backfill commerce_publish; do
  ./scripts/airflow.sh dags pause "$dag"
done
gcloud run jobs execute privacy --region "$REGION" --wait \
  --args='-m,services.privacy,--customer-id,CUST-DEMO,--request-ref,demo12,--confirm-drained,yes'
./scripts/activate.sh
```

The GCS version and soft-delete settings are off for newly created trial buckets. A warehouse update can remain in 48-hour BigQuery time travel followed by provider-managed fail-safe for seven days. Restrict historical recovery access and scrub restored copies against tombstones. The evidence covers active layers, and underlying retention is documented separately. BigQuery may retain temporary query results under its normal access controls. [GCS soft delete](https://docs.cloud.google.com/storage/docs/soft-delete) · [BigQuery retention](https://docs.cloud.google.com/bigquery/docs/time-travel)

## Operate the live demo

- Confirm the personal project, Cloud Run URLs, six DAGs, latest hourly source watermark, private IAM personas, a successful Dataproc job, and verified email alerts.
- Save relevant logs, query rows and elapsed redeploy time. Use the same date ranges and project in all evidence.
- Stop after evidence and billing are captured if the live session is complete. Run `./scripts/teardown.sh` using the same checkout and inspect remaining project resources.
