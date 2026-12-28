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

## Observed SQL and lifecycle dispositions

The per-version `lifecycle_capabilities` records in the raw reports give the
same disposition for each of TimescaleDB 2.31.2, 2.32.1, and 2.32.3:

| Disposition | Executed witnesses |
|---|---|
| Supported differential | Ordinary chunk creation/rollover, late rows, bulk/direct-child DML, trigger rebuild with pending CDC, rollback, and independent consumer frontiers. Grouped `time_bucket()` COUNT/SUM/AVG/MIN/MAX, `first()`/`last()`, and filtered `histogram()` remain exact under supported DML. |
| Supported protected recovery | Autonomous chunk retention, uncertain columnstore transitions, populated attach/reattach, logical chunk removal, split/merge, and hypertable/direct-child TRUNCATE. Recovery verifies exact live-source output and then resumes differential maintenance where continuity is established. |
| Conditional | Hypertable rename and schema move, with capture reconciliation and exact result checks. |
| Verified physical-only | Qualified columnstore physical transitions that do not change logical membership. Uncertain continuity still takes protected recovery. |
| Rejected upstream | Cross-time-chunk updates and columnstore MERGE/UPDATE/DELETE operations that TimescaleDB rejects. |
| Unavailable upstream | Public `replace_chunk` and `add_recompression_policy` APIs are absent from the qualified releases. Supported split/merge and detach/reattach paths are separate; autonomous columnstore policy execution is qualified. |
| Rejected by pg_trickle | Hypertable WAL and IMMEDIATE modes under the current safety contract. |

For SQL strategy, grouped `time_bucket()` and the affected-group bookend and
filtered-histogram paths use differential execution for captured DML and
ordinary rollover. Attach/removal/split/merge and uncertain storage changes
use protected `REINITIALIZE` with effective FULL, then differential execution
resumes after the promoted baseline. `time_bucket_gapfill()`, `locf()`, and
`interpolate()` use FULL when explicitly requested or selected by AUTO, and
explicit DIFFERENTIAL is rejected. The 35-case reports retain the per-refresh
action, effective mode, strategy, exact query result, and frontier evidence.

## Exact current-main development-package qualification

Integrated candidate `8281a6c4906fbc68a7415896a5296bf1f01d5038` is based on
current `main` at `9421b2fd8fff5572fc5ff7aad6a98848343842f9`. Its exact Linux
ARM64 development package passed the complete PostgreSQL 18.7 Tier B matrix:
35/35 cases on each TimescaleDB 2.31.2, 2.32.1, and 2.32.3, plus 6/6 native
PostgreSQL controls. All 111 selected cases passed with zero failures,
skipped cases, retries, or exclusions. All 20 lifecycle capability
dispositions qualified on each TimescaleDB version. The six PR 3C composition
cases ran on every TimescaleDB version. Reports check native-query equality,
actual action/effective mode, consumer frontiers, protected recovery,
autonomous policy execution, and later differential maintenance where
supported.

The ARM64 package archive SHA-256 is
`05937216e0031234475b98bc38fc5479ac82d02a4b722fa125038cd9979b4b2e`; its
payload SHA-256 is
`1d7c0c1c925d43b971eafd08f08a1e4a67f08a3835041d9e6f52ba64e09569a7`, and its
installed `pg_trickle.so` SHA-256 is
`917e8838754b93c51452f089b58242a650a40b42bab70e109ae1d264b50fcfce`. The
package is release-profile Linux ARM64 with PostgreSQL 18.7, `pg18`, no
instrumentation, and extension version 0.111.0. It is not the frozen
v0.112.0 release package. Manifests, task-owned image IDs, exact commands,
case reports, SQL artifacts, and installation attestations are retained in
the [current-main ARM64 evidence directory](../../tests/release/evidence/v0.112.0-pr3c-current-main-arm64/README.md).

The first current-main AMD64 run
[#52322365389](https://github.com/trickle-labs/pg-trickle/actions/runs/52322365389)
used `80c0be512fc9e23bd0649fa94301cd3d57d045df`. It recorded 35/35 on 2.31.2,
34/35 on 2.32.1, 35/35 on 2.32.3, and 6/6 native; the one failure was the
overstrict effective-mode assertion documented in the AMD64 evidence. The
test-only correction at `8281a6c` accepts `APPEND_ONLY` as a valid differential
fast path while retaining the action, non-FULL strategy, no-fallback,
no-reinitialization, and exact-result checks. No runtime code changed. The
corrected hosted AMD64 Tier B run
[#52325681169](https://github.com/trickle-labs/pg-trickle/actions/runs/52325681169)
passed 35/35 on each declared TimescaleDB version and 6/6 native controls,
with zero failures, skipped cases, retries, or exclusions. All 20 lifecycle
capability dispositions qualified on each TimescaleDB version. Together with
ARM64, the current-main development-package matrix passed 222/222 cases. Its
AMD64 package archive SHA-256 is
`5b493b74e7aca8178c507b65b24751340b93d3263407fd2097e2ff66885d59a0`, its
payload SHA-256 is
`fe2b84e6bafe783e14dc043335a6d477dd00cdb6f5fa187d2cd90f88e2b02e6b`, and its
installed `pg_trickle.so` SHA-256 is
`e5b5b232a6a225d8e91aed5db5876a057aeaf3bd48297fcadeaa9a78727fdda8`. The
[AMD64 evidence directory](../../tests/release/evidence/v0.112.0-pr3c-current-main-amd64/README.md)
retains the package, image IDs, raw reports, installation attestations, exact
case lists, and logs. The first failure remains recorded; the passing rerun
does not replace it.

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

The exact integrated current-main checks passed `just fmt`, `just lint`,
`just test-unit` (2,872/2,872), `just test-dvm` (100/100),
`just test-integration` (155/155), and the script suite (657 passed, one
existing skip). The first sandboxed unit run failed five socket tests because
local socket binds returned `PermissionDenied`; the host rerun passed all
2,872. The first sandboxed script run ended with five failures and one error
because subprocess access to `ps` and `/dev/fd` was denied; the unchanged host
rerun passed. The default Python 3.9 lint attempt could not parse the
repository's Python 3.10 type syntax; `just lint` passed with Python 3.12.
These environment-limited first attempts are documented and do not replace
the passing host reruns.

| PostgreSQL | TimescaleDB | Current-main ARM64 | Current-main AMD64 |
|---|---|---|---|
| 18.7 | 2.31.2 | Tier B 35/35; zero failures/skips/retries/exclusions | Tier B 35/35; zero failures/skips/retries/exclusions |
| 18.7 | 2.32.1 | Tier B 35/35; zero failures/skips/retries/exclusions | Tier B 35/35; zero failures/skips/retries/exclusions |
| 18.7 | 2.32.3 | Tier B 35/35; zero failures/skips/retries/exclusions | Tier B 35/35; zero failures/skips/retries/exclusions |
| 18.7 | absent | Tier B 6/6; zero failures/skips/retries/exclusions | Tier B 6/6; zero failures/skips/retries/exclusions |

Current-main ARM64 and AMD64 each executed 111/111 required cases. Their
combined current-main result is 222/222. The earlier pre-merge 130b candidate
is not used to infer either architecture's current-main result.

Development-package results and final frozen v0.112.0 release-package results
must remain separate. Record source revision, package payload and installed
library hashes, upstream image digest, architecture, exact command, raw report,
case counts, and every first-attempt failure with each run.

## Coordination and retention boundary

PR 3B (#1884, current head `c00102f252f461d1e434a9ce3993b07d2e385a64`, open
and ready for review) owns general restart, backup/restore, and upgrade
mechanics. Its `test_timescaledb_logical_restore_adopts_and_reinitializes_time_bucket_consumers`
preserves a persisted rollup through capture adoption and protected baseline
promotion. Its
`test_timescaledb_pg_trickle_upgrade_from_v01100_preserves_pending_cdc` uses a
grouped `time_bucket` consumer, different consumer frontiers, pending CDC,
compressed data, exact equality, and later differential refresh. PR 3C adds
restart composition for the aggregate families above, and the existing logical
restore time-bucket witness is included in both current-main matrices. The
broader PR 3B restore and upgrade composition remains unqualified by this PR
until PR 3B lands and both suites are reconciled and rerun on the exact 3C
candidate.

Stage B1 (#1889) owns protected source-driven TRIM reconciliation. The relevant
handoff from this matrix is the bucket-aligned and non-aligned removal pair,
late historical data, current-live-source exactness, multiple consumers, and
downstream propagation. In the aligned witness, autonomous TimescaleDB
retention removes an expired one-day chunk containing a complete hourly group;
two consumers at different frontiers recover independently, pending CDC stays
available to the lagging consumer, a downstream consumer matches the native
live-source query, and later DML is differential. In the non-aligned witness,
TimescaleDB removes one of two half-hour chunks contributing to an hourly
bucket; protected recovery returns the one remaining row exactly, and a late
historical insert recreates the range and refreshes differentially. Populated
attach/detach/reattach and downstream checks are in the storage-transition
witness. These cases passed on all three qualified TimescaleDB versions on
both architectures. This is ordinary source-lifecycle evidence. It does not
qualify public TRIM execution or activation. Stage B2 remains separately
gated; hypertable RETAIN, historical reconstruction, automatic
delete-with-source, and managed source removal stay disabled.

## Remaining qualification gates

- Reconcile PR 3A lifecycle dispositions, PR 3B recovery/upgrade fixtures, and
  relevant parallel work against current main while preserving their required
  cases.
- Reconcile and execute broader PR 3B restore/upgrade composition on the final
  3C candidate after PR #1884 lands.
- Re-run affected qualification after PR 3B and relevant parallel PRs merge;
  the current cross-architecture verdict binds to `8281a6c` and its 0.111.0
  development packages, not the frozen v0.112.0 release package.
- Execute final-candidate restart/restore/upgrade composition after PR 3B is
  merged and its fixtures are reconciled.
- Obtain independent review and mandatory merge-queue qualification. Exact
  v0.112.0 release-package qualification remains a later release gate.
