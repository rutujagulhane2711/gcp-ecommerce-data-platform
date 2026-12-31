# One-day GCP acceptance run

**Data partition** November 1, 2026 UTC  
**Verified** December 31, 2026 UTC

| Stage | Observed result |
| --- | --- |
| Cloud Run seed | `file-generator-hdwqp` completed successfully. |
| Airflow extraction | `smoke-2026-11-01` succeeded for both window planning and Cloud Run extraction. |
| Dataproc job | `7b9ba2df-c36b-4dcd-a676-8234b1cd82a4` reported `DONE` at 06:30:10 UTC. |
| Airflow publication | `quota-fit-20261231T062202Z` committed successfully. The `publish_transaction` task ended at 06:37:56 UTC. |
| Cluster cleanup | `delete_spark_cluster` succeeded, then Airflow released the warehouse writer lock. |
| BigQuery orders | 16,667 rows and 16,667 distinct order IDs. |
| BigQuery daily sales | Four mart rows for the verified UTC date. |

## Source quality

| Source | Observed rows | Quarantined |
| --- | ---: | ---: |
| Orders | 16,667 | 0 |
| Items | 33,334 | 19 |
| Customers | 200,001 | 0 |
| Products | 5,000 | 0 |
| FX | 4 | 0 |

The observed item quarantine rate was approximately 0.057%. Spark passed the configured 1% gate and the warehouse published the partition. This verifies the low-error portion of Section 9 scenario 8. The 5% rejection and alert receipt are tracked separately.

## Recoveries observed during deployment

- Cloud Build received a scoped Service Account User grant on the dedicated build identity.
- Airflow startup used a writable temporary Docker configuration directory to pull the registry image on Container-Optimized OS.
- Dataproc Serverless requested 12 vCPUs and the project had 10 available. The successful publish used an ephemeral 4-vCPU Dataproc cluster.
- The BigQuery task retried with a quoted `rows` alias and explicit date casts. It reused Spark's staged output and then committed.

The full history seed later completed in Cloud Run execution `file-generator-xclv9`. The follow-up extraction completed all 14 windows for November 2 through November 15 UTC. [Parallel backfill](03-parallel-backfill.md) · [Section 9 evidence tracker](README.md)
