# Scenario 1 · Interrupted extraction · Passed

The test window was September 1, 2026 from 00:00 to 01:00 UTC. The rehearsal started on December 31 at 07:13:22 UTC with source chaos disabled.

| Execution | Observed result |
| --- | --- |
| `file-generator-h6kbd` | Seeded the scenario fixture successfully |
| `orders-extractor-8rdkq` | The forced interruption exited with code 137. GCS contained 50 row pages, zero manifests and zero window commit markers. |
| `orders-extractor-fr8wk` | Recovery completed with 75 pages and 37,500 distinct orders |
| `orders-extractor-p6tld` | Clean refresh completed with 75 pages and 37,500 distinct orders |

Both outputs contained every expected order ID exactly once. The verifier sorted the canonical records and matched the digests from the two saved attempts. The cleanup restored the prior Orders API settings in revision `orders-api-00003-zxz`.

```text
Interrupted run demo01-20260901-kill wrote 50 pages. Both the window marker and manifest were absent.
clean: 75 pages, 37,500 distinct orders, SHA-256 1c3ba7415dab1a6c99c52586d3e612427b4bfa5b83facbbad055420d6cc5c213
PASS: Recovered and clean outputs match exactly.
```

Run `./scripts/rehearse-pagination.sh --compare-only` to reproduce the comparison against the stored attempts.
