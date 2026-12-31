# Scenario 1 · Interrupted extraction

The test window was September 1, 2026 from 00:00 to 01:00 UTC. The rehearsal started on December 31 at 07:13:22 UTC with source chaos disabled.

| Execution | Observed result |
| --- | --- |
| `file-generator-h6kbd` | Seeded the scenario fixture successfully |
| `orders-extractor-8rdkq` | The forced interruption exited with code 137. GCS contained 50 row pages, zero manifests and zero window commit markers. |
| `orders-extractor-fr8wk` | Recovery completed successfully |
| `orders-extractor-p6tld` | Clean refresh completed successfully |

The local comparison was interrupted during page download. The recovered and clean manifests remain in their own attempt folders. Run `./scripts/rehearse-pagination.sh --compare-only` to verify the exact keys and canonical SHA-256 digests from those saved attempts. The cleanup restored the prior Orders API settings in revision `orders-api-00003-zxz`.
