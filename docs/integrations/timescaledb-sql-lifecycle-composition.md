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
committed pending CDC. PR 3B is merged; this report adds SQL composition to its
shared restart, restore, and upgrade fixtures instead of introducing a second
operational harness.

## Bounded operational composition

The matrix combines distinct failure mechanisms instead of repeating every SQL
function across every operation. The six composition tests run for each of the
three TimescaleDB versions. The logical-restore test and two PR 3B restart and
pg_trickle-upgrade tests are also selected in the shared 37-case TimescaleDB
set. A native PostgreSQL MIN/MAX/HAVING regression, two scheduler REINITIALIZE
safety witnesses, and a nested-view fail-closed witness are selected with the
seven existing native controls, for ten native cases per architecture.

| Risk mechanism | Representative persisted SQL | Required evidence |
|---|---|---|
| PostgreSQL restart and scheduler resumption | Grouped `time_bucket()` COUNT/SUM/MIN/MAX; affected-group `first()`/`last()` and filtered `histogram()`; downstream rollup | Pending committed CDC, distinct fast/slow frontiers, quiesce/resume, observed first scheduled refresh, exact results, protected recovery if needed, then ordinary and late writes |
| Logical backup and restore | Grouped rollup with native dimension join, MIN/MAX, bookends and filtered histogram; row stream; AUTO gapfill with `locf()`/`interpolate()`; downstream consumer | Supported TimescaleDB hooks, compressed and rowstore inputs, changed relation identities, preserved-but-untrusted historical frontiers, capture adoption/rebuild, persisted function owner and search path, protected reconstruction, exact results and later maintenance |
| TimescaleDB extension upgrades | Grouped bucket aggregates, affected-group aggregates, compressed input, FULL-only gapfill, and downstream consumer | Direct `2.31.2→2.32.1`, direct `2.31.2→2.32.3`, and chained `2.31.2→2.32.1→2.32.3`; actual extension versions, capture identities, protected recovery, exact results, function ownership and post-upgrade strategy |
| pg_trickle upgrade ordering | The same persisted SQL set, starting from the existing v0.110.0 upgrade witness | Both supported extension orders for all three TimescaleDB paths; exact metadata/query identity, pending CDC, independent consumers, recovery and subsequent maintenance. The published v0.106.1 direct-upgrade floor remains unchanged and is covered by the repository's existing release-upgrade gate. |
| Native aggregate behavior | Ordinary grouped MIN/MAX with a group hidden by `HAVING`, then made visible and changed again | Native exact multiset control; a paired PR 3B-base reproduction proves the original stale-extrema defect |

Full-only gapfill is selected in restore and upgrade paths, while the separate
late-data/removal composition test checks its boundaries and downstream output.
All exact-result checks compare bidirectionally with `EXCEPT ALL` at a stable
refresh boundary. Differential capability requires an explicit differential
action and a concrete strategy reported by the current runtime. The strategy
oracle recognizes `agg_fast_path`, `intersect_private_state`, `merge`,
`merge_prepared`, `hash_merge`, `delete_insert`, `explicit_dml`,
`explicit_dml_exact_join`, `explicit_dml_reconciled`, `reconciliation_delta`,
`pipeline`, `vector_agg`, `centroid_algebraic`, and
`centroid_rebase_group_rescan` with effective mode `DIFFERENTIAL`.
`APPEND_ONLY` is accepted only with effective mode `APPEND_ONLY`; the generic
`DIFFERENTIAL` fallback, NULL, unknown labels, and strategy/mode mismatches do
not prove incremental execution. Protected `REINITIALIZE/FULL` recovery is
reported separately and cannot stand in for ordinary differential maintenance.

The native PostgreSQL matrix includes the focused MIN/MAX/HAVING control.
Unsupported upstream operations remain explicitly unavailable or rejected in
the shared compatibility matrix rather than being simulated as supported.

## Prior expanded inventory (`d6f9d83`; revision-bound)

Hosted Tier B run
[52508443244](https://github.com/trickle-labs/pg-trickle/actions/runs/52508443244)
qualified runtime/test candidate `d6f9d83cba5e83f02271071b56af4c4f6698f5c1`
against base `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`, the PR 3B
integration revision. PostgreSQL 18.7 and the release-profile Linux `pg18`
development package 0.111.0 passed the complete expanded matrix on AMD64 and
ARM64. The reports bind to test-source tree SHA-256
`26744f0da306de844584d2b8cfdb4acc1881e8eac5548f85db175aa009879465`.

| Required cases | AMD64 | ARM64 | Total |
|---|---:|---:|---:|
| TimescaleDB 2.31.2, 37 each | 37/37 | 37/37 | 74/74 |
| TimescaleDB 2.32.1, 37 each | 37/37 | 37/37 | 74/74 |
| TimescaleDB 2.32.3, 37 each | 37/37 | 37/37 | 74/74 |
| Native PostgreSQL, ten each | 10/10 | 10/10 | 20/20 |
| Direct/chained upgrade paths in both extension orders | 6/6 | 6/6 | 12/12 |
| **Total** | **127/127** | **127/127** | **254/254** |

Every core report has identical required and observed case sets. All eight
core reports and both upgrade-order reports passed with zero failures, skips,
retries, or unexplained exclusions. Each TimescaleDB version retained all 20
declared lifecycle dispositions. The three added native controls cover
scheduler rejection before target mutation, successful protected
reinitialization with persisted nonpublic relation and function names, and
fail-closed rejection when a nested-view base column is outside registered
CDC capture.

Candidate package identity:

| Architecture | Package archive SHA-256 | Payload SHA-256 | Installed `pg_trickle.so` SHA-256 |
|---|---|---|---|
| AMD64 | `323be5593235bd17348bbf58f4e4b8390f98f29f70334a55bb3ce818eb40b295` | `9e072bb8d721d202b3d45e927fabe7ae9e3b03efc4ee809eaa31e9cc155d3326` | `d6d22d9c0c4f4ab741874b4095d00ef3ba29aefd11b6693a4170c260200bf667` |
| ARM64 | `8c47b4f367d82bea2aee67dabd7c9317bf5d5f10f028a171f8bb56d49d883edc` | `e5ccdbd3ea2e26f1d6163a03ef1a97ed486ed420c4a170b88fa45285e3ed2aea` | `5822e043ce49f8e68e7d18c8e6ca70669b9c3f53f72f75237a763eacda2d54dd` |

The exact per-cell image IDs and base-image digests, SQL/result and strategy
records, installed-library attestations, and the six direct/chained upgrade
transcripts per architecture are retained under
[`hosted-runs/52508443244/final`](../../tests/release/evidence/v0.112.0-pr1891-composition/hosted-runs/52508443244/final/).
The separate v0.112.0 frozen release-package gate remains required after this
development-package qualification.

## Additional exact-source manual CI

Manual CI run
[52509507891](https://github.com/trickle-labs/pg-trickle/actions/runs/52509507891)
ran on the same runtime/test candidate `d6f9d83cba5e83f02271071b56af4c4f6698f5c1`;
the later PR head `81514ae49d0dc2e3a0d1a4f0b8ef89773037161a` changes only
documentation and retained evidence. Its main E2E suite passed 2,936 tests
with 219 reported skips; the TPC-H-derived suite passed 21/21; sequential
refresh passed 145/145; and all 13 historical extension-upgrade routes passed.
These suites had zero failures and retries. The job-level reports are in the
linked GitHub run.

The workflow aggregate concluded `failure` because its supplemental macOS
ARM64 scheduled/manual unit job was cancelled before runner assignment and
executed no steps. Exact-source Darwin ARM64 `just test-unit` passed 2,874
tests locally; the hosted cancellation was preserved and not retried. The
manual-dispatch `PR correctness` and sensitive E2E gates were skipped by their
event conditions; current PR-head `PR correctness` passed separately in run
`52523607277`. The draft pgvector verdict passed, but its package and installed
tests were skipped; they remain pending ready-PR qualification. The 219 skips
in the broad suite are separate from the required Tier B inventory, where all
254 required cases passed with zero skips.

## Legacy 0.108.3 protected-recovery barrier

The legacy `source_xid` boundary from #1894 is integrated in PR #1891 runtime
commits `bd70dc82` and `02c6dd2c`; test commit
`e5a5df3ad8363e55d1bde41887fe1ea50b162779` keeps the stronger rowwise upgrade
witness and adds the migrated nullable/no-default column assertions. Protected
FULL/REINITIALIZE now includes same-transaction capture-discontinuity markers
above the earlier shared tick. Ordinary DIFFERENTIAL still uses its capped
visibility bound. No package version or upgrade floor changed.

The witness preserves a pending source update, verifies that policy ERROR
leaves the old frontier and buffer intact, then requires a completed actual
REINITIALIZE/FULL with configured DIFFERENTIAL, generation and plan identity,
exact row-image multiset equality, and subsequent explicit-DML differential
strategies and advancing frontiers. The exact focused installed upgrade test
passed 1/1 with zero retries on PostgreSQL 18.7/TimescaleDB 2.31.2. Its local
image ID is `sha256:2b41ff1d1aaf45c3108b1e1e769c06c06351ba74b095d0b0fd37b0137cbc5836`;
package and installed-library hashes are listed in the evidence README.
The supported v0.106.1→0.111.0 direct-upgrade floor passed 47/47 on both
AMD64 and ARM64 with zero skips and retries. The ARM64 image installed library
hash matches the Tier B candidate; the corrected command, image identity, and
runner IDs are recorded in the evidence README.

Independent review of exact candidate `e5a5df3` found no blocking runtime
issue. It confirmed the group rescan handles hidden HAVING rows and deleted
extrema; exact symmetric `EXCEPT ALL` and concrete strategy/effective-mode
assertions are used. The two-consumer witness observes the barrier before
recovery and after the faster consumer recovers, then checks both consumers
and subsequent differential work. The legacy post-frontier marker count can
still be vacuous after cleanup, and the two-consumer witness does not directly
exercise the current-XID-above-bound branch. Both limits remain in the
evidence report.

The old full-upgrade attempt `52509924949` remains a failed first attempt: it
stopped at an overstrict ANN index filenode assertion before the barrier
witness ran. The corrected ANN oracle already in #1891 is preserved. The prior
254/254 matrix belongs to `d6f9d83` and is historical for this follow-up. The
exact-candidate Tier B run
[52539653876](https://github.com/trickle-labs/pg-trickle/actions/runs/52539653876)
and broad manual CI run
[52540080704](https://github.com/trickle-labs/pg-trickle/actions/runs/52540080704)
are bound to `e5a5df3`. Tier B passed 254/254 across AMD64 and ARM64 with zero
failures, retries, skips, or exclusions. Broad manual CI passed its 2,936-test
main E2E suite (219 reported configured skips), TPC-H-derived 21/21,
sequential-refresh 145/145, and all 13 historical upgrade routes. The direct
v0.106.1 upgrade binary passed 47/47 on both architectures. On PR head
`3632ed59`, PR correctness, lint, docs drift, release-evidence, integration,
and selected TimescaleDB/native compatibility jobs passed. Ready-only pgvector
package/install checks and mandatory merge-group qualification remain pending
until the draft is marked ready. The pre-PR 3B 222/222 and earlier 254/254
results remain revision-bound. Frozen v0.112.0 qualification is a release
gate.

## Earlier inventories and first-attempt failures

The preceding development-package matrix passed 248/248 on candidate
`7260228fd091eb27c3ad210650b5fe5dc44cdd60` in hosted run
[52463220526](https://github.com/trickle-labs/pg-trickle/actions/runs/52463220526).
That inventory had seven native controls and did not include the three native
controls listed above; it is historical evidence, not a substitute for the
254-case `d6f9d83` candidate result. The pre-PR 3B `8281a6c` 222/222 result is
also retained with its original base and is not reused here.

The first exact-head run
[52457591710](https://github.com/trickle-labs/pg-trickle/actions/runs/52457591710)
on `c694561667cde2c47c5acf7282d53f10baec2a9e` ran 37 cases in each of the six
TimescaleDB cells and failed the same caller-session `search_path` assertion
in each (216 passed, six failed; no skips or retries). It compared separate
pool connections. The later correction holds one connection while retaining
the persisted defining-path and function-identity checks. The earlier AMD64
`APPEND_ONLY` strategy assertion failure is also preserved in the historical
failure record: it was an incorrect expectation, because valid APPEND_ONLY
execution reports effective mode `APPEND_ONLY`. The current oracle accepts
that pair and still rejects fallback, NULL, unknown, and mismatched strategies.

## Observed SQL and lifecycle dispositions

Historical per-version `lifecycle_capabilities` records in the raw reports give the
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
explicit DIFFERENTIAL is rejected. The current 37-case reports retain the per-refresh
action, effective mode, strategy, exact query result, and frontier evidence.

## Stage B1 handoff

The existing lifecycle suite supplies ordinary compatibility evidence for
bucket-aligned removal with complete groups, non-aligned removal, late
historical writes, and populated source detach/reattach. The restart and
recovery witnesses supply independent consumer frontiers, pending CDC, and
exact downstream results. The reconciled restore and upgrade witnesses add
persisted query and TimescaleDB function identity across operational recovery.
The prior 248-case exact-candidate AMD64 and ARM64 matrix passed before the
three new native controls were added. The expanded 254-case exact-candidate
matrix is the current qualification target. These results are ordinary
lifecycle/SQL compatibility evidence, not retention-specific proof that Stage
B1 state survives restart or restore. The shared restore path and TimescaleDB
hooks are reusable infrastructure; no PR 3C case executes the Stage B1
per-consumer retention baseline or action-boundary witness. PR #1889 retains
that ownership, and Stage B2 retains public admission and activation.

## Historical pre-PR 3B development-package qualification

The following `8281a6c` matrix and its original cross-architecture `222/222`
result are preserved as completed historical evidence. They used base
`9421b2fd8fff5572fc5ff7aad6a98848343842f9` and predate merged PR 3B
`2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`; they do not qualify the reconciled
PR #1891 candidate.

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
`just test-unit` (2,874/2,874), `just test-dvm` (100/100),
`just test-integration` (155/155), and the script suite (685 passed, one
skipped). The first sandboxed unit run failed five socket tests because local
socket binds returned `PermissionDenied`; the host rerun passed all 2,874.
The first sandboxed script run ended with five failures and one error because
fixture subprocess access to `ps` and `/dev/fd` was denied; the unchanged host
rerun passed. The default Python 3.9 lint attempt could not parse the
repository's Python 3.10 type syntax; `just lint` passed with Python 3.12.
These environment-limited first attempts are documented and do not replace
the passing host reruns.
the passing host reruns.

| PostgreSQL | TimescaleDB | Historical ARM64 | Historical AMD64 |
|---|---|---|---|
| 18.7 | 2.31.2 | Tier B 35/35; zero failures/skips/retries/exclusions | Tier B 35/35; zero failures/skips/retries/exclusions |
| 18.7 | 2.32.1 | Tier B 35/35; zero failures/skips/retries/exclusions | Tier B 35/35; zero failures/skips/retries/exclusions |
| 18.7 | 2.32.3 | Tier B 35/35; zero failures/skips/retries/exclusions | Tier B 35/35; zero failures/skips/retries/exclusions |
| 18.7 | absent | Tier B 6/6; zero failures/skips/retries/exclusions | Tier B 6/6; zero failures/skips/retries/exclusions |

The historical ARM64 and AMD64 candidates each executed 111/111 required cases;
their combined historical result is 222/222. Neither result qualifies the
reconciled PR #1891 candidate.

Development-package results and final frozen v0.112.0 release-package results
must remain separate. Record source revision, package payload and installed
library hashes, upstream image digest, architecture, exact command, raw report,
case counts, and every first-attempt failure with each run.

## Reconciled PR 3B/3C candidate

PR #1884 merged into main at `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`.
The PR #1891 branch integrates that base in merge commit
`4ede80479001b58b49e6e128c723908773cb7b83`; the pull request remains open.
The conflict resolution retained all six PR 3C composition cases, added the
two PR 3B scheduler and pg_trickle-upgrade cases to the TimescaleDB selection,
and preserved the protected-recovery function-identity correction and shared
APPEND_ONLY-aware assertions. The upgrade workflow now builds the supported
2.32.1 image before the 2.32.3 target for the chained path.

Focused local ARM64 evidence on the dirty worktree candidate is recorded in
the [PR #1891 composition evidence directory](../../tests/release/evidence/v0.112.0-pr1891-composition/README.md): all six composition cases plus
three shared oracle tests passed against TimescaleDB 2.32.3 (9/9); the expanded
logical-restore and scheduler-resumption witnesses each passed (1/1); and the
native MIN/MAX/HAVING control passed (1/1). The same native control fails on
the exact PR 3B base runtime with an extra `(80,80)` row and missing `(55,80)`
extrema, retained alongside the corrected pass. These local images are not
candidate-provenance attestations.

The exact-candidate Tier B run
[52539653876](https://github.com/trickle-labs/pg-trickle/actions/runs/52539653876)
passed on `e5a5df3ad8363e55d1bde41887fe1ea50b162779`, based on
`2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`. The final expected and executed
inventory is 37 cases for each of TimescaleDB 2.31.2, 2.32.1, and 2.32.3,
plus ten native PostgreSQL controls: 121 cases per architecture and 242
total. A separate installed-extension upgrade-order set has six scenarios
per architecture: direct 2.31.2→2.32.1 and 2.31.2→2.32.3, and chained
2.31.2→2.32.1→2.32.3, each in both extension upgrade orders. All expected
and observed case IDs match: 127/127 per architecture, 254/254 total, with
zero failures, skips, retries, or exclusions. The preserved 35-case TimescaleDB
baseline has no removed cases; PR 3B added its two recovery cases. Four native
controls were added for MIN/MAX/HAVING, changed-source rejection, persisted
search path, and nested-view rejection. Raw per-case results, strategies,
package/library hashes, and image IDs are under
[`hosted-runs/52539653876/`](../../tests/release/evidence/v0.112.0-pr1891-composition/hosted-runs/52539653876/).

The repository supports direct pg_trickle upgrades from v0.106.1. The shared
upgrade-order runner starts its operational SQL-composition fixture at the
existing v0.110.0 baseline and does not expand or change that floor; the
v0.106.1 path remains under the existing release-upgrade qualification gate.

## Coordination and retention boundary

Stage B1 (#1889) owns protected source-driven TRIM reconciliation, its
per-consumer retention baseline, and action-boundary protection. The handoff
from this matrix is classified as ordinary lifecycle/SQL compatibility:
bucket-aligned and non-aligned source removal, late historical data,
current-live-source exactness, multiple consumers, and downstream propagation.
In the aligned witness, autonomous TimescaleDB
retention removes an expired one-day chunk containing a complete hourly group;
two consumers at different frontiers recover independently, pending CDC stays
available to the lagging consumer, a downstream consumer matches the native
live-source query, and later DML is differential. In the non-aligned witness,
TimescaleDB removes one of two half-hour chunks contributing to an hourly
bucket; protected recovery returns the one remaining row exactly, and a late
historical insert recreates the range and refreshes differentially. Populated
attach/detach/reattach and downstream checks are in the storage-transition
witness. These cases do not prove that retention-enabled state survives
restart or restore, and they do not qualify a Stage B1 retention-specific
baseline or action boundary. They are not an actual Stage B1 TRIM witness.
Stage B2 owns public admission and activation; hypertable RETAIN, historical
reconstruction, automatic delete-with-source, and managed source removal stay
disabled.

### Stage B1 evidence handoff

The exact-candidate composition run is ordinary lifecycle/SQL compatibility
evidence. Its relevant witnesses are
`test_timescaledb_composition_rollups_survive_lifecycle_and_restart`,
`test_timescaledb_composition_non_aligned_removal_recovers_then_diffs`,
`test_timescaledb_composition_full_gapfill_tracks_late_data_and_removal`,
`test_timescaledb_composition_storage_and_attachment_recover_aggregates`,
`test_timescaledb_composition_autonomous_retention_recovers_rollups`,
`test_timescaledb_scheduler_resumes_after_restart_with_pending_cdc`, and
`test_timescaledb_independent_frontiers_survive_recovery_and_restart`.
`test_timescaledb_populated_attach_without_source_dml_reinitializes` covers
populated reattachment; `test_timescaledb_logical_restore_adopts_and_reinitializes_time_bucket_consumers`
qualifies a rowstore plus compressed-chunk restore with grouped time_bucket,
first/last, filtered histogram, a mixed native-dimension join, gapfill,
independent consumers, pending CDC, persisted search path, and downstream
results. The linked upgrade-order reports exercise persisted identities and
subsequent maintenance in both extension orders. Collectively, these are
ordinary lifecycle/SQL compatibility witnesses for aligned and non-aligned
source removal, whole-group alignment, late historical writes, pending CDC,
independent consumers, downstream propagation, attachment, restore, and
upgrade. Exact multiset and actual-strategy evidence is in run `52539653876`.

Reusable pieces for #1889 are the installed-extension suite selection,
source-removal fixtures, typed chunk ranges, live-source `EXCEPT ALL`
comparisons, and protected-recovery/frontier assertions. PR 3C did not execute
a Stage B1 TRIM witness: it does not verify the per-consumer retention
baseline or action-boundary protection, and it does not show
retention-enabled state surviving restart or restore. PR #1889 owns those
proofs; Stage B2 continues to own public admission and activation.

## Ready-stage checkpoint (historical; superseded by the merged evidence below)

- **Current PR head:** `b7ca6b777ed010bbfb80817de7e77cfde370e6e6`, based on
  `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`. The ready-stage CI tested
  synthetic integrated candidate
  `c8c035e7422ecda4f6bb10db5729443cd35d12f0` (main merged with the exact PR
  head). The source/test candidate remains `e5a5df3ad8363e55d1bde41887fe1ea50b162779`.
- Exact-candidate Tier B run
  [52539653876](https://github.com/trickle-labs/pg-trickle/actions/runs/52539653876)
  remains the full 254/254 matrix on both architectures. Current-head run
  [52564555387](https://github.com/trickle-labs/pg-trickle/actions/runs/52564555387)
  rebuilt and installed the candidate on PostgreSQL 18.7 and passed the
  selected TimescaleDB 2.32.3 and native cells: 37/37 in each TimescaleDB cell
  and 10/10 in each native cell, 94/94 total across AMD64 and ARM64, with no
  failures, skips, or retries. Its payload and installed-library hashes match
  the full Tier B candidate.
- Ready-stage CI run
  [52564555691](https://github.com/trickle-labs/pg-trickle/actions/runs/52564555691)
  passed PR correctness and all selected checks on the integrated candidate:
  Linux unit 2,893/2,893, integration 237/237, light E2E 1,461/1,461, and
  sensitive installed-extension E2E 1,102/1,102 across both shards. These had
  zero failures, retries, skips, and flaky reruns. The two failure-recovery
  repetitions also passed. CDC/WAL, checked-LSN candidate binding, shipping
  image upgrade, ASan, INTERSECT semantic mutants, and release evidence
  controls passed.
- Ready-stage pgvector compatibility run
  [52564555292](https://github.com/trickle-labs/pg-trickle/actions/runs/52564555292)
  passed package provenance and installed PostgreSQL 18 functional suites for
  pgvector 0.8.7 and 1.0.0. Fuzz smoke run
  [52564556026](https://github.com/trickle-labs/pg-trickle/actions/runs/52564556026)
  passed. Lint, docs drift, unsafe inventory, secret scanning, Semgrep, and
  the required `PR correctness` and `pgvector compatibility verdict` are
  green for the current PR head.
- Approved ARM64 S1 merge qualification
  [52564555400](https://github.com/trickle-labs/pg-trickle/actions/runs/52564555400)
  passed its exact-source 300-admission candidate run at 60.02 cases/minute,
  above the approved 35/minute merge floor. Candidate image ID is
  `sha256:eea8c4913980a9b9205351af707841a5fb780fabe97d84d4e808feb8800dec5c`;
  its installed `pg_trickle.so` hash is
  `c35c8fe0589e0f3a262ceb2bda863c968d20d81c563b3550f1ae10d1fb077305`.
- The mandatory merge queue has not yet qualified the integrated merge-group
  candidate. The PR remains open and ready until that gate passes. The frozen
  exact v0.112.0 release-package qualification remains a release gate, separate
  from this development-package PR proof.
- Reconcile relevant native-topology work in PR #1890. If it merges before
  #1891, update the base and rerun affected native, TimescaleDB, and downstream
  qualification. If #1891 merges first, hand its exact regression and test
  changes to #1890.
- Send Stage B1 (#1889) the ordinary lifecycle evidence classification and
  explicit limits above. Keep its retention baseline and action-boundary proof
  under #1889's ownership.
- Obtain independent review and mandatory merge-group qualification. The
  frozen exact v0.112.0 release-package gate remains separate from this
  development-package PR.

## Final merged qualification — PR #1891

PR #1891 merged through the mandatory squash merge queue on 2026-12-29.
Examined base: `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`. Exact PR head:
`1aa54206ddfdd539a5b8d8e869091c696ac9542a`. Integrated candidate and resulting
main: `f437d76dc7d88d138dc7aa374224337092db7961`.

The source/test candidate remains `e5a5df3ad8363e55d1bde41887fe1ea50b162779`.
Its installed-extension Tier B run [52539653876](https://github.com/trickle-labs/pg-trickle/actions/runs/52539653876)
passed 254/254: PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1 and 2.32.3
passed 37/37 on each architecture and native PostgreSQL passed 10/10 on each
architecture. Six direct/chained upgrade-order cases passed on each
architecture. The supported pg_trickle v0.106.1→0.111.0 direct upgrade passed
47/47 on AMD64 and ARM64.

On final PR head `1aa5420`, selected TimescaleDB 2.32.3 cells passed 37/37 on
AMD64 and ARM64 and native PG18.7 passed 10/10 per architecture (94/94 total).
CI [52576258142](https://github.com/trickle-labs/pg-trickle/actions/runs/52576258142)
passed unit 2,893/2,893, integration 237/237, light E2E 1,461/1,461, and
sensitive installed-extension E2E 1,102/1,102 plus two recovery repetitions.
The current-head pgvector verdict [52576258011](https://github.com/trickle-labs/pg-trickle/actions/runs/52576258011)
passed package provenance and installed PostgreSQL 18 tests for pgvector
0.8.7 and 1.0.0. The approved ARM64 S1 run [52576258085](https://github.com/trickle-labs/pg-trickle/actions/runs/52576258085)
passed its 300-admission candidate at 41.76 cases/minute against the approved
35/minute merge floor. This supersedes the earlier 60.02/minute ready-stage
run; the workflow’s paired-current-main comparison step was skipped by its
merge-mode selector.

Mandatory merge-group CI [52585179824](https://github.com/trickle-labs/pg-trickle/actions/runs/52585179824)
and pgvector compatibility [52585179659](https://github.com/trickle-labs/pg-trickle/actions/runs/52585179659)
both passed on integrated candidate `f437d76d`. Independent review found no
blocking finding. The recorded nonblocking limits remain that a legacy
post-frontier marker count can be vacuous after cleanup and the two-consumer
witness does not directly exercise the current-XID-above-bound branch.

Stage B1 receives ordinary SQL/lifecycle compatibility evidence and reusable
restore/upgrade fixtures. #1891 did not execute a retention-specific TRIM
witness and does not prove retention-enabled state survives restart or
restore. PR #1889 retains ownership of its per-consumer retention baseline
and action-boundary proof. Public hypertable retention stays disabled; Stage
B2 owns public admission and activation. The frozen exact v0.112.0 release
package remains a separate mandatory release gate. Post-merge push workflows
are tracked separately from merge-group qualification.
