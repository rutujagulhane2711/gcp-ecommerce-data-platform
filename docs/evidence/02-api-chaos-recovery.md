# Scenario 02 - API Throttling and Failure Recovery

## GCP Execution

Date: 2026-12-31
Region: us-central1
API revision: orders-api-00004-f5l

## Chaos Configuration

- HTTP 429 probability: 30%
- HTTP 5xx probability: 10%
- Configured start: 08:21:52 UTC
- Configured expiry: 09:21:52 UTC
- Maximum client attempts per page: 7
- Shared client pacing interval: 230 ms

## Airflow Execution Results

| Run | Status | Duration |
| --- | --- | --- |
| chaos02-20261231T082152Z | Success | 108 seconds |
| chaos02-parallel-20261231T082851Z | Success | 66 seconds |

## Observed API Results

| Metric | Value |
| --- | --- |
| Total requests | 130 |
| HTTP 200 | 84 |
| HTTP 429 | 40 |
| HTTP 500 | 3 |
| HTTP 503 | 3 |
| Observed simulated 429 rate | 30.77% |
| Observed simulated 5xx rate | 4.62% |
| Hard rate-limit rejections | 0 |
| Distinct extraction worker IDs | 5 |

## Retry Evidence

- HTTP 429 retry delay: 1 second.
- HTTP 503 retry delay: 0.451692 seconds.
- HTTP 500 retry delay: 0.762191 seconds.
- Multiple retry attempts observed.
- Both Airflow executions completed successfully.

## Validation Status

Live failure injection and successful extraction
recovery have been demonstrated in GCP.

The observed error percentages are sample outcomes,
not guaranteed exact configured probabilities.

Continuous one-hour workload and exact global
admission-rate compliance remain unverified.

No terminal failure occurred in these executions,
so failure notification delivery was not exercised.

Status: Partially validated.
