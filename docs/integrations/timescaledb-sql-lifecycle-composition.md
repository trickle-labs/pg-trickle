# Time-series SQL and lifecycle composition (PR 3C)

This report tracks the bounded composition qualification for PR 3C. It tests
the PR 4 SQL contract against lifecycle behavior from PRs 3A and 3B. It does
not add a time-series execution engine or enable hypertable TRIM, RETAIN, or
automatic delete-with-source.

## Selected matrix

The six installed-extension cases are deliberately compositional rather than
a full Cartesian product. Every case checks exact native results, and every
refresh checks the recorded action and effective mode. Differential refreshes
also require a differential apply strategy and consumer-frontier advancement.
Topology recovery cases check protected reinitialization, independent
consumers, pending CDC preservation where applicable, and later differential
maintenance.

| Case | Selected intersections | Expected execution |
|---|---|---|
| `rollups_survive_lifecycle_and_restart` | COUNT, SUM, AVG, MIN, MAX with `time_bucket`; `first`/`last`; NULL-filtered `histogram`; native dimension join, nested filter and HAVING; COPY, INSERT, UPSERT, UPDATE, DELETE; first-write chunk, rollover and late historical chunk; split, merge, aligned removal; two consumers, pending CDC through PostgreSQL restart, and a downstream stream table | Differential for captured DML and ordinary new chunks; protected FULL reinitialization after split, merge, and source removal; differential after recovery |
| `full_gapfill_tracks_late_data_and_removal` | `time_bucket_gapfill`, `locf`, and `interpolate`; AUTO and FULL; explicit DIFFERENTIAL rejection; late arrivals, update, delete, source removal, recreated historical chunk, and downstream propagation | FULL for AUTO and explicit FULL; reject explicit DIFFERENTIAL |
| `typed_bucket_boundaries_remain_differential` | DATE monthly buckets; TIMESTAMP hourly buckets with offset; TIMESTAMPTZ day and hour buckets in Europe/Oslo around both DST transitions; NULL inputs, boundary events, late inserts, UPSERT and delete | Differential with native equality |
| `storage_and_attachment_recover_aggregates` | Grouped rollup, bookends and filtered histogram through autonomous columnstore policy execution, rowstore conversion, later DML, populated attach/detach/reattach, and downstream propagation | Protected recovery after uncertain columnstore and topology changes; preserve observed rowstore behavior; differential after recovery |
| `non_aligned_removal_recovers_then_diffs` | Two 30-minute chunks intersecting one hourly bucket, protected removal of only part of the bucket, then late data recreating that historical range | Protected FULL recovery with exact current-live-source result; subsequent differential refresh |
| `autonomous_retention_recovers_rollups` | Autonomous TimescaleDB retention removes an expired historical chunk while two consumers have different CDC frontiers and a downstream consumer exists | Protected FULL recovery per consumer; pending CDC preserved; exact live-source results; subsequent differential refresh |

This selection covers each aggregate family against ordinary DML and at least
one protected lifecycle transition. The two removal cases distinguish aligned
and non-aligned group cuts. Restart is composed with a slow consumer and
committed pending CDC. PR 3B owns the broader restore and upgrade matrix; PR 3C
adds persisted time-series SQL and result/strategy checks to those witnesses
when the shared fixtures and current candidate are available.

The native PostgreSQL control remains the existing matrix control suite. The
new TimescaleDB cases are selected only for the three TimescaleDB rows.
Unsupported upstream operations remain explicitly unavailable or rejected in
the shared compatibility matrix rather than being simulated as supported.

## Execution status

No exact-package, current-candidate qualification verdict is recorded yet.
The required set is the six cases on PostgreSQL 18.7 with TimescaleDB 2.31.2,
2.32.1, and 2.32.3, on AMD64 and ARM64, plus the native PostgreSQL control
suite on both architectures. Every required case must execute with zero
failures, retries, skips, or unexplained exclusions.

Exploratory runs found a MIN/MAX mismatch when a group hidden by HAVING became
visible after protected source-removal recovery. The existing group was absent
from materialized state, so the delta merge could not use its stored extremum.
The correction seeds the new group from the full affected-group rescan. An
installed development-package run passed all six composition cases on the
local ARM64 TimescaleDB 2.32.3 image. The latest retained run passed 9/9 tests
(six installed cases and three shared oracle tests), with zero retries and
skips. Its package payload digest was
`1d7c0c1c925d43b971eafd08f08a1e4a67f08a3835041d9e6f52ba64e09569a7`; the
installed `pg_trickle.so` digest was
`917e8838754b93c51452f089b58242a650a40b42bab70e109ae1d264b50fcfce`. The
manifest and full hashes are retained with the raw report. It is exploratory
only: the source was uncommitted, and the package manifest names the base
commit rather than this dirty candidate.

The shared aggregate path also passed the complete selected native PostgreSQL
aggregate light-E2E target against this rebuilt package: 35/35 tests passed.
The runner intentionally filtered three `e2e::oracle` submodule tests from
that target. The exact HAVING-visible MIN/MAX regression passed in this run.
This used the local PostgreSQL 18.6 development harness and does not replace
the PostgreSQL 18.7 native compatibility matrix.

The final exploratory command was:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:pr3c-dev-20261228-arm64-2.32.3 \
PGS_E2E_PLATFORM=linux/arm64 \
PGT_E2E_MUTATION_PACKAGE_DIR=target/light-e2e/pg_trickle-pg18 \
scripts/run_e2e_tests.sh --run-ignored all --retries 0 --no-fail-fast \
  --test e2e_timescaledb_composition_tests --test-threads 1
```

The final package run is retained in
[`pr3c-2.32.3-arm64-final-package.log`](../../tests/release/evidence/v0.112.0-pr3c-exploratory/pr3c-2.32.3-arm64-final-package.log).
Earlier 8/8 and cached-package runs remain in the evidence directory to
preserve their first-attempt history; the README marks those package
limitations. The local image ID was
`sha256:b4a301d330ba7589a2cc1e8e1eb38dcd3c611c09843dc0f88b20987bb4ef92e5`.
The task-owned tag aliases an existing Stage B1 exploratory image without
modifying its shared tag. It is not a provenance-verified PR 3C candidate
image. All exploratory raw logs, including initial fixture failures and their
corrections, are retained in
[`v0.112.0-pr3c-exploratory`](../../tests/release/evidence/v0.112.0-pr3c-exploratory/README.md).

The final dirty-source local checks passed: `just lint`; `just test-unit`
(2,872/2,872); `just test-dvm` (100/100); `just test-integration` (155/155);
and the script suite (657 passed, one skipped). The first sandboxed unit run
failed five `metrics_server` tests because local socket binds returned
`PermissionDenied`; the host rerun passed all 2,872. The passing rerun and the
first failure are not a substitute for current-SHA hosted qualification.

| PostgreSQL | TimescaleDB | AMD64 | ARM64 |
|---|---|---|---|
| 18.7 | 2.31.2 | Pending exact candidate | Pending exact candidate |
| 18.7 | 2.32.1 | Pending exact candidate | Pending exact candidate |
| 18.7 | 2.32.3 | Pending exact candidate | Exploratory 6/6; exact candidate pending |
| 18.7 | absent | Pending native controls | Pending native controls |

Development-package results and final frozen v0.112.0 release-package results
must remain separate. Record source revision, package payload and installed
library hashes, upstream image digest, architecture, exact command, raw report,
case counts, and every first-attempt failure with each run.

## Coordination and retention boundary

PR 3B (#1884, current head `50cc0a40e78a14dee583be7656f87b095034e621`, open
and ready for review) owns general restart, backup/restore, and upgrade
mechanics. Its `test_timescaledb_logical_restore_adopts_and_reinitializes_time_bucket_consumers`
preserves a persisted rollup through capture adoption and protected baseline
promotion. Its
`test_timescaledb_pg_trickle_upgrade_from_v01100_preserves_pending_cdc` uses a
grouped `time_bucket` consumer, different consumer frontiers, pending CDC,
compressed data, exact equality, and later differential refresh. PR 3C adds
restart composition for the aggregate families above. The restore and upgrade
cases remain unqualified by this PR until PR 3B lands and both suites are
reconciled and rerun on the exact 3C candidate.

Stage B1 (#1889) owns protected source-driven TRIM reconciliation. The relevant
handoff from this matrix is the bucket-aligned and non-aligned removal pair,
late historical data, current-live-source exactness, multiple consumers, and
downstream propagation. This is ordinary source-lifecycle evidence. It does
not qualify public TRIM execution or activation. Stage B2 remains separately
gated; hypertable RETAIN, historical reconstruction, automatic delete-with-
source, and managed source removal stay disabled.

## Remaining qualification gates

- Reconcile PR 3A lifecycle dispositions and PR 3B recovery/upgrade fixtures
  against current main and preserve their required cases.
- Execute the exact six-case composition selection on all six TimescaleDB
  version/architecture combinations, and the native controls on both
  architectures, using a provenance-verified candidate package.
- Execute the relevant DVM, integration, script, documentation, and installed
  extension layers on the final candidate. Re-run affected cases after any
  runtime, test, matrix, or base revision change.
- Execute final-candidate restart/restore/upgrade composition after PR 3B is
  merged and its fixtures are reconciled.
- Obtain independent review and mandatory merge-queue qualification. Exact
  v0.112.0 release-package qualification remains a later release gate.
