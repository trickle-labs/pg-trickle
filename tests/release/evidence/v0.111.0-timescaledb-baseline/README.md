# Historical v0.111.0 TimescaleDB requalification evidence

This is a re-execution of the published v0.111.0 package, not v0.112.0 qualification. The package source commit is `23719abd376c4877346dacbae39587e046813286`; the accepted release tag commit is `ec724ccff321db9487e401afcbbb2fe47c650443`.

The successful run used the exact published linux/arm64 archive SHA-256 `6c04d181b96debad27c210b5a279e3beb65f2126465700d01359633bd63e3955`, on a Darwin/arm64 host with Linux/arm64 containers. Each `qualification.json` records the exact zero-retry command, required and observed cases, counts, image IDs, pinned base-image digests, source identities, package digests, runner, and status. `installation.json.gz` is the compressed per-test installed-payload attestation. `performance-smoke.json` retains the bounded workload details.

The successful reports passed 10/10 safety cases for each of TimescaleDB 2.31.2, 2.32.1 and 2.32.3, plus 6/6 ordinary PostgreSQL controls. No required test was skipped or retried. The native report confirms TimescaleDB extension files were absent.

All unsuccessful attempts are retained in the `attempt-*` directories. They exposed platform selection, oracle negative-control, initial-refresh accounting, report attestation/counting, report-mode initialization, and root-versus-chunk CDC inventory assumptions. Each cause was corrected and the final run re-executed the entire matrix. No assertion was suppressed.

`baseline-summary.json` combines the machine-readable results and performance data. `sha256-manifest.json` hashes every other evidence file in this directory.
