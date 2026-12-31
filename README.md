# E-commerce data platform on GCP

A GCP data engineering assessment for incremental e-commerce ingestion, historical reprocessing and reporting. The source generates synthetic orders and reference data.

## GCP verification

The GCP deployment and one-day source-to-mart verification succeeded on December 31, 2026 UTC. BigQuery returned **16,667 distinct orders and four daily sales rows** for November 1. Spark quarantined 19 malformed item rows and Airflow deleted the temporary cluster. A separate parallel backfill finished all 14 extraction windows and published **233,338 distinct orders and 56 daily sales rows** for November 2–15. All 14 dates were marked provisional. [One-day verification](docs/evidence/00-gcp-one-day.md) · [Backfill evidence](docs/evidence/03-parallel-backfill.md) · [Section 9 evidence tracker](docs/evidence/README.md)

The GCP interruption rehearsal stopped after 50 pages with no commit. Recovery produced all **37,500 distinct orders** and matched a separate clean execution by SHA-256. [Interruption and recovery evidence](docs/evidence/01-interrupted-extraction.md)

Two Airflow extraction runs also completed under API fault injection: 130 requests, including 40 simulated HTTP 429 responses and six simulated HTTP 5xx responses. Sustained testing and exact global admission-rate verification remain open. [API recovery evidence](docs/evidence/02-api-chaos-recovery.md)

These are recorded execution results, not a statement that the deployment is currently running.

## Architecture

```mermaid
flowchart TB
  API["Orders API on Cloud Run"]
  GEN["Scheduled file-generator job"]
  ING["Python extractor job"]
  RAW["GCS raw, landing and commit markers"]
  AF["Airflow readiness and writer lease"]
  SP["PySpark on ephemeral Dataproc"]
  PQ["GCS processed Parquet and quarantine"]
  BQ["BigQuery staging and curated"]
  MART["BigQuery authorized marts"]
  OPS["Ops metadata and status API"]
  VAULT["Restricted vault and audited lookup"]

  API --> ING --> RAW
  GEN --> RAW
  AF --> ING
  RAW --> AF --> SP
  RAW --> SP --> PQ --> BQ
  SP --> VAULT
  BQ --> MART
  BQ --> OPS
```

A scheduled source writes its data object, then its checksum and row-count marker. The extractor writes raw response bytes and Spark-readable rows to a per-attempt path. Only an atomic window commit marker makes a successful attempt eligible. Airflow selects ready versions, Spark validates and enriches them on a short-lived Dataproc cluster, and BigQuery commits tables and partition status together. The deployed Free Trial project reported 10 available vCPUs and rejected the 12-vCPU Serverless batch. A 4-vCPU cluster fits that quota.

## 1. Create the personal project

1. Sign in to Google Cloud with your personal account. Start or use your Free Trial, create a dedicated project, and link billing.
2. Open Cloud Shell. Confirm that `gcloud`, `bq`, `terraform`, and `git` are available. Authorize Cloud Shell when prompted. Use `gcloud auth application-default login` only if Terraform reports missing ADC.
3. Run `gcloud billing accounts list` and use the billing account’s currency. The assessment uses a 50 USD example budget. If your billing account is in INR, set an equivalent amount or a lower amount you are comfortable with.
4. Prepare separate IAM members for analyst and support. Apply ordinary user or managed group IAM member syntax. An owner account is suitable for deployment and unsuitable for the denied-access demonstration.

```bash
export PROJECT_ID=your-personal-project-id
export BILLING_ACCOUNT=000000-000000-000000
export ALERT_EMAIL=you@example.net
export BUDGET_CURRENCY=USD
export BUDGET_UNITS=50
export ANALYST_MEMBERS='user:analyst@example.net'
export SUPPORT_MEMBERS='user:support@example.net'
gcloud config set project "$PROJECT_ID"
```

## 2. Deploy with the budget first

```bash
time ./scripts/deploy.sh
```

The bootstrap Terraform stack creates the project-scoped budget before enabling runtime APIs and creating the registry, build identity and secret containers. The script puts initial secret material directly into Secret Manager and Terraform grants the active deployer Service Account User on the dedicated build account. Cloud Build publishes two images. Platform Terraform then creates the jobs, services, buckets, BigQuery datasets and tables, networking, monitoring and Airflow VM. Terraform state and deployment settings stay under the checkout and are ignored by Git.

The budget alerts at 50%, 90% and 100%. Check the alert email channel in Monitoring and follow any verification prompt. Use the live Billing report to track spend. Initial deployment can include image building and VM startup. For the existing-image redeploy, preserve the Terraform state and set `IMAGE_TAG` to the existing Artifact Registry tag before running `time env SKIP_BUILD=1 ./scripts/deploy.sh`. Time it in the personal project. The live requirement is a running project or a measured redeploy under 20 minutes.

## 3. Bring up Airflow and seed the source

Use the SSH tunnel printed by Terraform and open `http://127.0.0.1:8080`. Sign in as `admin` using the `airflow-admin-password` secret version from your own terminal. In Cloud Shell, prefer the CLI helper below because the Airflow UI and tunnel are loopback-only. Check readiness with `./scripts/airflow.sh dags list` and `./scripts/airflow.sh dags list-import-errors`. The startup script gives Docker a temporary writable configuration directory on Container-Optimized OS and removes it on exit.

```bash
export REGION="${REGION:-us-central1}"
job() {
  gcloud run jobs execute "$1" --region "$REGION" --project "$PROJECT_ID" --wait --args "$2"
}
job file-generator '-m,services.generator,history,--historical-files'
```

The history command creates at least one million orders over 60 days. It seeds a historical customer baseline, weekly product catalogs, daily FX and items. Daily customer snapshots and ongoing hourly changes follow after activation. Historical daily customer snapshots can be generated individually with the `file` mode. The seed intentionally retains one customer baseline for retrospective analysis rather than generating 60 files containing identical contact details.

## 4. Run the first backfill and publish

Choose a one-day UTC range within the deployed history and first run it end to end. Use actual dates from `.deploy/platform.auto.tfvars.json`. Turn on the six DAGs and scheduled files after you confirm the image, secrets and analyst/support members.

```bash
./scripts/activate.sh
./scripts/airflow.sh dags trigger commerce_backfill \
  --conf '{"start":"2026-12-01T00:00:00Z","end":"2026-12-02T00:00:00Z","hours":24}'
./scripts/airflow.sh dags list-runs -d commerce_backfill
./scripts/airflow.sh dags list-runs -d commerce_publish
```

Change the sample dates if they fall outside your generated history. Once the single day succeeds, choose a 14-day range and then cover the full seeded 60-day range using the backfill DAG. For finance completeness, a day needs uninterrupted extraction interval coverage, accepted items and FX and the daily customer contract. Seeded days without a daily customer snapshot may stay provisional. Daily snapshots and the weekly catalog have independent readiness sensors. Airflow dataset events trigger downstream work and a 15-minute check picks up late commits, corrections and the 06:00 finance cutoff.

```bash
bq --location="$REGION" query --use_legacy_sql=false \
  "SELECT * FROM \`$PROJECT_ID.marts.daily_sales\` ORDER BY order_date DESC LIMIT 10"
./scripts/replay.sh 2026-12-01 2026-12-02
```

A raw replay uses retained inputs for the requested range and following update windows so late order changes can still apply. It may rebuild related dates from that replay window. [Runbook](docs/runbook.md)

## 5. Verify and manage the deployment

Use the [scenario tracker](docs/evidence/README.md) to reproduce the fault tests. Record UTC timestamps, run IDs and observed results. Check the status API, Monitoring and BigQuery ops tables for freshness, reconciliation and partition readiness. The tracker distinguishes live results from local tests and outstanding checks.

For a temporary pause, stop any ad hoc trigger loops, pause `commerce-file-generator` in Cloud Scheduler and pause all six Airflow DAGs. Let active jobs and publishers finish, check that no Dataproc workloads remain, then stop `commerce-airflow`. Storage and other retained resources may still incur charges. Restart the VM and selectively resume schedules when needed.

For teardown, save evidence and billing reports before running `./scripts/teardown.sh`. This destroys the Terraform-managed infrastructure; the project and billing association remain.

## Data model and publishing guarantees

- **Operations** groups the same canonical facts by UTC date, point-in-time region and order status. Hourly API windows gauge lag by committed source watermark. The 60-minute threshold is checked every 15 minutes. Measure it on the live deployment because batch startup can erode the hourly margin.
- **Finance** uses completed orders and exact-day USD rates. At 06:00 UTC following day D, missing inputs or unresolved reconciliation leave D provisional. Valid late files can finalize it after the cutoff. A correction reopens the affected day if checks fail. Once final, the completed subset of the hourly view and finance view agree for that date and region. The revenue metric uses order totals in both.
- **Reconciliation** compares source-currency order totals to summed lines at one-cent tolerance. A full outer join retains items with no order and orders with no items. Exception views wait until 08:00 UTC the next day. Missing FX yields null USD amounts for the affected totals and a warning, and blocks finalization.
- **Reference data** stores effective-time observations that support SCD Type 2 views. Unknown keys create inferred versions. The first real observation fills the inferred history, and later region changes create distinct intervals. Consent defaults to denied for inferred customers. Marketing requires consent on the open version.
- **Processing** stages only selected source changes. Older `updated_at` values cannot replace newer orders. Full item revisions replace only their UTC day. Spark calculates which order dates to rebuild from changed facts and reference keys. The transaction checks keys, ranges, referential classification, volume and operational freshness before advancing facts and status.
- **Spark tuning** broadcasts FX and catalog intervals, shuffles item and fact joins by order ID, and sends the marketplace token through its own broadcast-backed branch. AQE targets approximately 64 MiB shuffle partitions. Parquet uses date partition paths and a 300,000-record cap. Measure actual file sizes and skew in Spark logs.
- **Governance** uses separate attached identities, private services and a BigQuery authorized mart dataset. The [machine-readable catalogue](sql/catalog.json) assigns each column a description, owner and classification. Tokenized curated history and marts are queryable without contact data. Secret Manager holds the HMAC key and API bearer. Google-managed keys are used in the trial, and CMEK would be most valuable for raw contact data, the vault and key secrets under a separate key-admin boundary.

## Table catalogue

Terraform provisions the persistent physical tables. See [column definitions](sql/catalog.json).

| Table or view | Grain | Partition | Cluster | Load |
| --- | --- | --- | --- | --- |
| `curated.customers` | one observation per customer token and effective timestamp | effective_at | customer_token | Incremental MERGE |
| `curated.dim_customer` | one row per customer SCD version | — | — | Logical view over atomically published tables |
| `curated.dim_product` | one row per product SCD version | — | — | Logical view over atomically published tables |
| `curated.fact_items` | one enriched row per order and item | order_date | order_id, product_id | Partition-scoped replacement via MERGE |
| `curated.fact_orders` | one reconciled row per order ID, including orphan line groups | order_date | order_id, customer_token | Partition-scoped replacement via MERGE |
| `curated.fx` | one rate per UTC day and currency | rate_date | currency | Incremental MERGE |
| `curated.items` | one current row per order and item | order_date | order_id, item_id | Partition-scoped replacement via MERGE |
| `curated.model_clock` | one row per reference clock | — | clock_id | MERGE |
| `curated.orders` | one current row per order | order_date | order_id | Incremental MERGE |
| `curated.products` | one observation per product and effective timestamp | effective_at | product_id | Incremental MERGE |
| `marts.daily_growth` | one row per UTC calendar date | — | — | Logical view over atomically published tables |
| `marts.daily_sales` | one row per UTC date and historical region | — | — | Logical view over atomically published tables |
| `marts.frequent_customers` | one row per qualifying token at the logical run date | — | — | Logical view over atomically published tables |
| `marts.marketing_audience` | one row per currently consented customer token | — | — | Logical view over atomically published tables |
| `marts.operations` | one row per UTC day, historical region and order status | — | — | Logical view over atomically published tables |
| `marts.reconciliation_exceptions` | one row per order after the arrival grace period | — | — | Logical view over atomically published tables |
| `marts.region_history` | one row per UTC month and region | — | — | Logical view over atomically published tables |
| `marts.repeat_purchase` | one row per anchor date and customer segment | — | — | Logical view over atomically published tables |
| `marts.top_products` | one row per ranked product and month | — | — | Logical view over atomically published tables |
| `staging.<table>_<run_id>` | same as the corresponding curated table | — | — | Per-run Parquet load with `WRITE_TRUNCATE` and 24-hour expiry |
| `ops.deletion_evidence` | one row per request and active layer | checked_at | request_ref | Append |
| `ops.dq_results` | one row per run and quality rule observation | checked_at | run_id, check_name | Append |
| `ops.ingest_commits` | one row per source commit version | committed_at | input_key | Insert-only MERGE |
| `ops.partition_status` | one row per dataset and business date | business_date | dataset | MERGE |
| `ops.pipeline_runs` | one row per publication | published_at | run_id | Insert-only MERGE |
| `vault.lookup_audit` | one audited event per lookup | occurred_at | customer_token | Append |
| `vault.people` | one current row per customer | — | customer_token | Incremental MERGE |
| `vault.people_<run_id>` | one current contact row per customer in the run | — | — | Restricted per-run Parquet load with `WRITE_TRUNCATE` and 24-hour expiry |

## Assumptions, trade-offs and limitations

- Daily items, FX and customer files for day D are due the following day at 02:00 UTC. A short finance grace policy keeps the same numbers visible as provisional while files arrive. One enabled source seed represents a single commerce client and a UTC calendar.
- The source uses deterministic synthetic IDs, including a 5% marketplace order key. The API cursor pins GCS object generations. Firestore coordinates an application-wide five-request sliding window and shared client pacing. The candidate design favors inexpensive sample traffic over large indexed API scans.
- Self-hosted Airflow on one VM provides the Scheduler, Triggerer, UI and Postgres with a small fixed cost. Airflow provisions one 4-vCPU Dataproc node per publish run and deletes it after Spark. A one-hour TTL also bounds cluster lifetime. A single Airflow VM is a single point of failure, and each run pays Spark startup latency.
- Snapshot-driven inferred backfill is an explicit business choice. A first known region is applied to prior inferred orders. Consent becomes eligible only when included in a current known snapshot.
- Raw contact files have a three-day lifecycle and temporary vault output a one-day lifecycle. BigQuery keeps tokenized customer observations for history. A full rebuild after raw PII expires needs that tokenized history or a separately governed source re-export. BigQuery time travel and fail-safe retain provider-managed historical copies temporarily.
- The sample warehouse serializes writes across dates. Privacy erasure requires scheduler pause and a drain before it scans GCS and BigQuery. The current key-rotation runbook requires a migration and cutover.
- **100× scale** would replace file-list pagination with an indexed source and durable cursor service, introduce partition-level writer fencing, adopt change logs for reference dimensions, compact Parquet toward 128–256 MiB files, and keep expiry and deletion indexes keyed by token. Use managed or highly available Airflow and precompute the rolling cohort metrics.

## Actual GCP spend

| Project/date range | Currency | Before credits | Credits | Net | Checked at |
| --- | --- | --- | --- | --- | --- |
| Assessment project, December 2026 | INR | Pending | Pending | Pending | 2026-12-31 |

The preliminary account-level credit reduction was INR 5.36 and the reported monthly net cost was INR 0.00. Neither establishes project-specific gross spend. See [billing verification](docs/evidence/00-billing-verification.md).

[Assessment analysis](docs/Assessment_Analysis.pdf) · [Runbook](docs/runbook.md) · [Scenario evidence](docs/evidence/README.md) · [OpenAPI](services/orders.openapi.yaml) · [Source contracts](contracts/)
