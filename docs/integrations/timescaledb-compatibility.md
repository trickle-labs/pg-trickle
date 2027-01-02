# TimescaleDB compatibility qualification

TimescaleDB remains optional. The stock PostgreSQL E2E image and default
installation path do not install or start TimescaleDB. The real-extension test
matrix and its pinned image identities are declared in
[`tests/release/timescaledb-compatibility-matrix.json`](../../tests/release/timescaledb-compatibility-matrix.json).
That file is the source for image builds, test selection, and release suite
configuration IDs.

## Qualified matrix

| Configuration | PostgreSQL | TimescaleDB | Qualification role |
|---|---:|---:|---|
| `timescaledb-pg18.7-2.31.2` | 18.7 | 2.31.2 | Older PostgreSQL 18 compatibility |
| `timescaledb-pg18.7-2.32.1` | 18.7 | 2.32.1 | Intermediate 2.32 release |
| `timescaledb-pg18.7-2.32.3` | 18.7 | 2.32.3 | Existing safety baseline and newest verified upstream release available on 2026-12-26 |
| `postgres-pg18.7-no-timescaledb` | 18.7 | absent | Heap, declarative partition, statement CDC, and native-retention control |

Each row pins the upstream image index digest and the supported Linux
architecture manifest digests. The runner checks the image label, architecture,
installed PostgreSQL minor version, installed TimescaleDB version, and exact
pg_trickle package payload before executing tests. The native control also
checks that the TimescaleDB control file and shared library are absent.

TimescaleDB 2.31.2 and 2.32.1 both provide PostgreSQL 18.7 compatible images;
the latter includes later upstream fixes. Version 2.32.3 is the existing
release qualification baseline and adds fixes after 2.32.1. The matrix records
the specific capability notes and expected upstream rejections for each row.
No release newer than 2.32.3 had a PostgreSQL 18 artifact available at the
qualification date. The owner approved three releases ending at 2.32.3;
forward qualification remains blocked until upstream publishes another
compatible image.

## Running qualification

Build an approved TimescaleDB E2E image by stable configuration ID:

```sh
tests/build_e2e_timescaledb_image.sh timescaledb-pg18.7-2.32.3
```

Run one configuration or the required matrix. The runner rejects unknown IDs,
empty selections, mismatched versions or provenance, missing required tests,
skipped required tests, failed tests, and incomplete reports. Release
qualification uses zero retries and preserves the first execution log.

```sh
python3 scripts/run_release_timescaledb_suite.py \
  --configuration-id timescaledb-pg18.7-2.32.3 --report-dir qualification-logs/local
python3 scripts/run_release_timescaledb_suite.py --tier B --report-dir qualification-logs/local
python3 scripts/run_release_timescaledb_suite.py --all --report-dir qualification-logs/local
```

Tier B includes all three TimescaleDB configurations and the native PostgreSQL
control. The E2E image builder for ordinary PostgreSQL is independent and does
not include TimescaleDB.

Tier B also runs the direct 2.31.2 → 2.32.3 operational witness on both
architectures. That job builds the target image from the same verified
candidate package, stages the published v0.110.0 package with its pinned
archive digest, then executes TimescaleDB-first and pg_trickle-first update
orders against one reused PostgreSQL data directory per order. The retained
`upgrade-orders/` artifact includes the complete command log, package and image
identities, before/after source and consumer identities, persisted query
fingerprints, pending CDC counts, refresh history, and exact-result assertions.
This selected edge uses a
columnstore chunk and distinct consumer frontiers. It does not qualify other
upgrade edges or the final v0.112.0 release package.

## CI tiers

[`timescaledb-compatibility.yml`](../../.github/workflows/timescaledb-compatibility.yml)
provides the sustained real-extension workflow:

- **Tier A** runs the newest verified TimescaleDB configuration and native
  PostgreSQL controls on relevant PR paths on native AMD64 and ARM64 runners.
  It keeps unrelated PRs out of the multi-version job set.
- **Tier B** runs the complete declared matrix weekly and on manual dispatch.
  Dispatch can target one stable configuration ID. Each configuration has an
  independent job on both native architectures, zero retries, a
  machine-readable qualification report, and retained logs and package
  evidence. Artifact retention is 90 days.
- **Tier C** is prepared in the existing release qualification workflow. Its
  release rows refer to compatibility configuration IDs, build the exact
  package candidate image, and remain gated by the release version. It does
  not publish a release or declare a candidate ready.

The PR path filter is limited to TimescaleDB compatibility infrastructure,
the relevant E2E suites, and runtime CDC, topology, refresh, and DVM code.
Only PR runs cancel superseded runs. Scheduled and manual qualification runs
retain their evidence independently.

## Reusable E2E evidence

[`tests/e2e/timescaledb.rs`](../../tests/e2e/timescaledb.rs) reuses the existing
E2E database harness and shared exact oracle. It provides hypertable setup,
bidirectional `EXCEPT ALL` result comparison, exact root and logical chunk CDC
trigger inventory, pending change-buffer counts, source and consumer frontiers,
and refresh history assertions. The oracle negative control checks missing,
excess, duplicate, and NULL multiplicities. Refresh assertions require active
status, requested and effective modes, completed action, a non-FULL
differential strategy, no FULL fallback, and no pending reinitialization.
Additional helpers check refresh reason text, frontier advancement, and absence
of new unnecessary reinitializations.

The preserved safety suite covers row CDC selection, independent consumers,
trigger rebuild with outstanding CDC, rowstore and columnstore DML, chunk
drop/detach and detached writes, zero-DML topology change recovery, retention
policy behavior, WAL and IMMEDIATE admission/conversion behavior, rollback,
concurrent refresh, restart and extension installation order, and restricted
roles. The ordinary PostgreSQL control covers heap tables, declarative
partitions, statement CDC, native partition retention, and spoofed TimescaleDB
metadata without installing TimescaleDB.

## Lifecycle capability and safe recovery

The executable `timescaledb-safety-and-sql` case set runs lifecycle cases on
PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1 and 2.32.3. The split/merge
and policy/conversion witnesses use the installed APIs and exact-package
runner.

| Operation | 2.31.2 | 2.32.1 | 2.32.3 | Qualified behavior |
|---|---|---|---|---|
| Automatic chunk rollover and first write | Differential | Differential | Differential | Captured rollover avoids reinitialization. |
| Populated attach and reattach | Protected recovery | Protected recovery | Protected recovery | Membership alone does not certify prior capture. |
| `drop_chunks`, detach and retention-policy removal | Protected recovery | Protected recovery | Protected recovery | Zero-DML membership changes cannot certify stale results. |
| Native retention policy invoked with `CALL run_job(job_id)` | Protected recovery | Protected recovery | Protected recovery | Job stats and source membership are checked; old rows disappear without source DML and each consumer recovers independently. |
| UPDATE moving a row across the time dimension | Upstream unavailable | Upstream unavailable | Upstream unavailable | The installed TimescaleDB rejects the mutation and the source row remains unchanged. |
| `split_chunk` and `merge_chunks` | Protected recovery | Protected recovery | Protected recovery | Each consumer promotes its own replacement baseline; later DML is differential. |
| Columnstore policy job | Protected recovery | Protected recovery | Protected recovery | Wait for successful job status and all eligible chunks before reconciling; one recovery per consumer. |
| `convert_to_rowstore` with unchanged chunk identity | Conditional | Conditional | Conditional | May return `NO_DATA`; a slow consumer still consumes pending CDC differentially. |
| `convert_to_columnstore` changing chunk storage identity | Protected recovery | Protected recovery | Protected recovery | Each affected consumer reinitializes; stable refreshes stop reinitializing. |
| Full logical backup restore with compressed chunks and persisted time-series SQL | Protected recovery | Protected recovery | Protected recovery | Use TimescaleDB pre/post-restore hooks without parallel `pg_restore`; adopt the cloned capture instance, recreate stream tables from exported definitions, rebuild triggers, then reinitialize before differential work. |
| TimescaleDB patch upgrade on reused PostgreSQL 18.7 data directory (rowstore) | Conditional | Conditional | Conditional | The 2.31.2 → 2.32.1 → 2.32.3 chain was executed with pending CDC and differential catch-up; the 2.32.1 → 2.32.3 step is covered in that chain. |
| Direct 2.31.2 → 2.32.3 with columnstore and both extension orders | Start | Not selected | Target | Executed with pending CDC and two independent consumers in both TimescaleDB-first and pg_trickle-first orders on AMD64 and ARM64; protected recovery and subsequent differential DML passed. |

TimescaleDB's current Docker upgrade procedure says to reuse the existing data
directory with the new image, then run `ALTER EXTENSION timescaledb UPDATE` in
each database. It says patch releases should be safe and directs operators to
release notes for non-patch steps. The exact 2.31.2 → 2.32.1 → 2.32.3 rowstore
chain was re-executed by PR #1871 on a reused PostgreSQL 18.7 data directory
with pending CDC at both image switches; both catch-ups were differential and
matched native queries exactly. Its full ARM64 transcript is in the
[PR #1871 evidence record](../../tests/release/evidence/v0.112.0-pr1871-f839255f/README.md).

PR 3B Tier B [run 52252337364](https://github.com/trickle-labs/pg-trickle/actions/runs/52252337364)
then executed the direct 2.31.2 → 2.32.3 image switch and extension update on
both AMD64 and ARM64, with rowstore and compressed chunks, pending CDC,
independent consumers and persisted time-series SQL. Both supported extension
orders passed protected recovery, exact-result checks and subsequent
differential DML. The run also passed 28/28 cases on each of TimescaleDB
2.31.2, 2.32.1 and 2.32.3 for each architecture and 6/6 native controls per
architecture, with zero skips. This evidence uses the development 0.111.0
package; exact v0.112.0 release-package qualification remains pending. See the
[current TimescaleDB Docker upgrade procedure](https://docs.timescale.com/self-hosted/latest/upgrades/upgrade-docker/).

The preceding Tier B report is bound to runtime source `c5002059`, before PR
3A was integrated. On integrated candidate `c6448fc2223a5d51aebab3ac4a49d1232d876427`,
Tier A run [52271149594](https://github.com/trickle-labs/pg-trickle/actions/runs/52271149594)
passed all 31/31 TimescaleDB cases on 2.32.3 and 6/6 native controls on both
AMD64 and ARM64. Tier B run
[52271169222](https://github.com/trickle-labs/pg-trickle/actions/runs/52271169222)
passed 31/31 cases on each of 2.31.2, 2.32.1 and 2.32.3, plus 6/6 native
controls, on both architectures: 198 required cases total, with zero skips,
exclusions or retries. Reports record PostgreSQL 18.7 and bind to the
candidate package payloads (AMD64 SHA-256
`98daace67c01399c4c926385fa82d80f6129e4894fa512b2922c19ee56dd5fa0`; ARM64
`eb163add1403bb3fffc1ff4b4614923117c5ea40a9822a947834963d0e31e744`). The
integrated Tier B upgrade-order witnesses retain both complete per-architecture
command transcripts. These are development-package 0.111.0 results; exact
v0.112.0 release-package qualification remains pending.

Read-only inspection of the pinned Linux arm64 test-image layers found these
direct TimescaleDB update-script assets:

| From | To | Target image ID | Direct SQL update script | Disposition |
|---|---|---|---|---|
| 2.31.2 | 2.32.1 | `sha256:aa4e70949b4971dde5348d3d1b27d7072241e97c7ed4134a733fd5c0c18b7700` | `timescaledb--2.31.2--2.32.1.sql` | Executed on reused data directory with pending CDC; differential catch-up passed. |
| 2.31.2 | 2.32.3 | `sha256:f40ab6794166b82237997820d8d4f7bae610748e4d8f9942792066c9f1ba08eb` | `timescaledb--2.31.2--2.32.3.sql` | Direct image switch and extension update executed with compressed data, pending CDC and both extension orders on AMD64 and ARM64; exact results and later differential DML passed. |
| 2.32.1 | 2.32.3 | `sha256:f40ab6794166b82237997820d8d4f7bae610748e4d8f9942792066c9f1ba08eb` | `timescaledb--2.32.1--2.32.3.sql` | Executed on reused data directory with pending CDC; differential catch-up passed. |

The earlier file inventory was not upgrade evidence. Execution now qualifies
the documented rowstore chain and the direct 2.31.2 → 2.32.3 path with
compressed data in both extension orders, on the tested PostgreSQL 18.7
images. These dispositions apply to the tested procedures and development
0.111.0 package; they do not claim an untested downgrade or exact v0.112.0
release package.

The columnstore test records logical chunk OIDs, creation times and relation
filenodes in one combined snapshot around each conversion. It verifies that
this combined snapshot changes, but does not isolate which component changed;
the cause of the protected recovery is therefore unresolved. Compression
status alone is physical metadata and does not establish CDC continuity. Both
consumers use protected recovery, and ordinary DML after the recovered
baseline resumes differential refresh.

The dedicated autonomous-policy witness creates retention and columnstore
jobs with one-second schedules, checks that the job owner matches the
hypertable owner, and waits up to 45 seconds for a successful `job_stats`
execution and the expected source or storage change. The exact-package runner
retains job IDs, procedures, schedules, start times and statuses, owner and
session-role context, source and storage changes, consumer recovery, and later
differential execution in `autonomous-policy-evidence.json`. It does not call
`run_job`. Both policy fixtures use the default `postgres` owner;
non-superuser job ownership and privileges remain unqualified. The separate
retention continuation witness below still calls `CALL run_job(job_id)` and is
evidence for manual native job invocation only.

## PR 3A lifecycle operation contract

The PR 3A candidate expands the required TimescaleDB suite from the historical
26 cases to 29 on each declared version. The matrix's
`lifecycle_operation_contract` maps every operation disposition to required
case witnesses. Each per-version `lifecycle_dispositions` entry is an expected
contract; it is not a qualification result by itself. The exact-package runner
adds `lifecycle_capabilities` to each `qualification.json` and emits a
disposition only when the complete required suite, package attestation and all
of that operation's witnesses pass. Otherwise the observed disposition is
`unqualified` and the individual witness statuses remain visible.

The current expected disposition groups are:

| Disposition | Operations |
|---|---|
| `supported-differential` | Ordinary chunk creation and rollover; supported bulk and direct-child DML; trigger rebuild with pending CDC; rollback, savepoints and independent consumer frontiers. |
| `supported-protected-recovery` | Populated attachment and reattachment; logical removal; split, merge and concurrent merge; supported detach/reattach replacement; truncate; uncertain columnstore continuity; autonomous retention and columnstore policy effects; tracked heap conversion. |
| `verified-physical-only` | Columnstore storage transitions that preserve logical membership and create no logical CDC delta. |
| `conditionally-supported` | Hypertable rename and schema move while the relation OID remains stable and the stored stream SQL is updated before refresh resumes. |
| `rejected-upstream` | Cross-time-chunk UPDATE and columnstore MERGE UPDATE/DELETE actions, with source state unchanged after rejection. |
| `rejected-by-pg-trickle` | TimescaleDB hypertables configured for WAL CDC or IMMEDIATE refresh; admission remains contained until a supported mode is selected. |
| `unavailable-upstream` | The separate recompression policy API and `replace_chunk` API absent from all three pinned TimescaleDB versions. |

This records expected API behavior for 2.31.2, 2.32.1 and 2.32.3. Only a
passing exact-package report can qualify a row for a specific package and
architecture. Historical PR #1871 reports remain 26-case evidence for their
recorded 0.111.0 development package; they do not qualify this expanded suite
or the v0.112.0 release package.

## PR #1871 continuation witnesses

The continuation adds four real-extension witnesses to the required case set
on all three declared TimescaleDB versions:

| Witness | Executed behavior | Evidence boundary |
|---|---|---|
| Scheduled zero-DML removal | A registered native retention job removes two old chunks; two consumers at different frontiers both recover, the slow consumer's CDC remains available, exact output matches, and later DML is differential. | Job invocation is explicit through `CALL run_job`; this is not an unattended scheduler-timing test. |
| Time-bucket rollover | A first write creates a new chunk, then a late historical write creates another; the existing rollup refreshes differentially and matches the native query. | Covers the common rollup plus first-write and historical-chunk capture. |
| Abrupt restart and independent frontiers | `split_chunk` invalidates two consumers independently; source transaction and savepoint rollback publish no CDC; committed CDC survives `docker kill --signal KILL` followed by container start; the slow consumer catches up and later DML is differential. | Integrated Tier B run [52271169222](https://github.com/trickle-labs/pg-trickle/actions/runs/52271169222) passed this case on both architectures for all three TimescaleDB versions. The scheduler case separately covers graceful restart and autonomous resumption. |
| Chunk/consumer scaling | A dedicated PostgreSQL container starts with `pg_stat_statements` preloaded and measures stable-topology no-data and one-row differential refresh at 2/1, 10/2 and 30/4 logical chunk/consumer counts on each declared TimescaleDB version. | One sample per configuration; the combined workload points do not isolate chunk or consumer scaling, and filtered `pg_stat_statements` counts do not attribute lock waits. |

The time-dimension UPDATE case is expected to be rejected by upstream
TimescaleDB. The test checks that the row was unchanged after rejection; it is
not a pg_trickle rejection or capture defect.

The prior hosted Tier B reports identify their package as pg_trickle 0.111.0,
but are bound to the pre-reconciliation runtime/test source and base. Current
`main` integrates #1882 and other runtime changes, so those old reports are not
source-equivalent evidence for the reconciled candidate. Current ARM64 and
AMD64 qualification is recorded below and in the linked raw report directories.
This development package is not the exact v0.112.0 release package.

The reconciled PR 3A candidate `6fd747b76c649328842d1a48937d7faec9fc1470`
passed the 29-case required set on all three pinned TimescaleDB versions and
the six native controls on both AMD64 and ARM64. The exact zero-retry AMD64
run, ARM64 first-attempt failures, serialized ARM64 follow-up, package hashes,
autonomous policy execution records, and per-version capability results are
preserved in the [PR 3A evidence directory](../../tests/release/evidence/v0.112.0-pr3a-6fd747b/README.md).

### PR 3C SQL/lifecycle composition

The historical `8281a6c4906fbc68a7415896a5296bf1f01d5038` qualification is
preserved in the [PR 3C composition report](timescaledb-sql-lifecycle-composition.md).
It passed 222/222 on the pre-PR 3B base, but does not qualify the reconciled
candidate.

PR #1884 integrated at `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`. The prior
PR #1891 candidate `d6f9d83cba5e83f02271071b56af4c4f6698f5c1` passed the expanded
installed-extension Tier B matrix in run
[52508443244](https://github.com/trickle-labs/pg-trickle/actions/runs/52508443244),
based on that revision. Each TimescaleDB version (2.31.2, 2.32.1, 2.32.3)
passed 37/37 cases per architecture. Native PostgreSQL passed 10/10 per
architecture, including two scheduler REINITIALIZE witnesses for fail-closed
changed-source handling and persisted search-path resolution, plus a
nested-view witness that rejects an uncaptured base column. The three
direct/chained TimescaleDB paths in both pg_trickle extension orders passed
6/6 per architecture. The final inventory is 127/127 on AMD64 and 127/127 on
ARM64: 254/254 total, with zero failures, retries, skips, or exclusions.
This is historical evidence for `d6f9d83`, not qualification of the current
recovery-barrier follow-up. Reports also bind that candidate package and installed library, exact test
source tree, PostgreSQL and TimescaleDB versions, and per-cell image IDs. Raw
reports and upgrade command transcripts are retained in the
[current composition evidence](../../tests/release/evidence/v0.112.0-pr1891-composition/hosted-runs/52508443244/final/)
and summarized in the [composition report](timescaledb-sql-lifecycle-composition.md).

Supplemental manual CI run
[52509507891](https://github.com/trickle-labs/pg-trickle/actions/runs/52509507891)
passed the broad E2E suite (2,936 passed, 219 skipped), TPC-H-derived
correctness (21/21), sequential-refresh E2E (145/145) and all 13 historical
pg_trickle upgrade routes on the same runtime/test candidate. Its overall
workflow result was `failure` only because a supplemental macOS ARM64 unit
job was cancelled before runner assignment; exact-source Darwin ARM64 unit
tests passed locally. The 254-case Tier B reports remain the required matrix
evidence and contain zero skips. The detailed job disposition and the
unqualified adjacent legacy-buffer barrier boundary are recorded in the
[composition report](timescaledb-sql-lifecycle-composition.md).

This development-package result is not frozen v0.112.0 release qualification.
The preceding 248/248 run on candidate
`7260228fd091eb27c3ad210650b5fe5dc44cdd60` remains historical for its original
seven-native-control inventory and predates the source-identity preflight and
three added native cases.

#### Legacy 0.108.3 protected-recovery barrier follow-up

The `d6f9d83` 254-case matrix above remains bound to that candidate. It does
not qualify the later legacy-buffer correction. PR #1891 now includes runtime
commits `bd70dc82` and `02c6dd2c`, plus test commit
`e5a5df3ad8363e55d1bde41887fe1ea50b162779`. Barrier writers explicitly store
the current transaction ID in `source_xid`; protected FULL/REINITIALIZE may
include that transaction's T marker above the captured shared tick, while
ordinary DIFFERENTIAL continues to use its capped visibility bound.

The integrated 0.108.3→0.111.0 witness drops the legacy column default before
upgrade and checks that it remains nullable with no default. It verifies
unknown legacy source topology, pending CDC, policy-ERROR rollback without
frontier or buffer advancement, protected REINITIALIZE with actual FULL and
configured DIFFERENTIAL, generation/plan identity, exact row multisets, and
subsequent explicit-DML differential strategy and frontier advancement. The
focused installed-extension run passed 1/1 with zero retries on PostgreSQL
18.7/TimescaleDB 2.31.2. Its local upgrade image is
`sha256:2b41ff1d1aaf45c3108b1e1e769c06c06351ba74b095d0b0fd37b0137cbc5836`;
the installed 0.111.0 `.so` and SQL hashes are recorded in the composition
evidence report. On the same candidate image, the full supported v0.106.1
direct-upgrade binary passed 47/47 with zero skips and zero retries.

Independent review at exact source/test candidate `e5a5df3` found no blocking
runtime issue. The two-consumer recovery witness observes the barrier before
recovery and after the faster consumer recovers, then checks both consumers
and subsequent differential maintenance. It covers shared cleanup safety.
The legacy test's post-frontier T-marker count can still be vacuous if cleanup
removed the marker first, and the current-XID-above-bound branch is not
directly exercised by that two-consumer witness; both limits remain explicit
in the evidence report.

The old full-upgrade run `52509924949` is retained as a failed first attempt:
it stopped at an overstrict ANN index filenode assertion before reaching the
barrier witness. The corrected ANN oracle already present in #1891 was kept.
The exact-candidate Tier B run
[52539653876](https://github.com/trickle-labs/pg-trickle/actions/runs/52539653876)
passed on `e5a5df3ad8363e55d1bde41887fe1ea50b162779`: 37/37 for each of the
three TimescaleDB versions on both AMD64 and ARM64, 10/10 native controls on
each architecture, and six direct/chained upgrade-order witnesses on each
architecture. Total: 254/254 with zero failures, retries, skips, or
exclusions. The two added TimescaleDB cases cover scheduler resumption and
pending CDC across pg_trickle upgrade; the four added native controls cover
MIN/MAX/HAVING recovery, changed-source rejection, persisted search path, and
nested-view uncaptured-column rejection. Exact expected and observed IDs,
package hashes, and image IDs are in the [current composition evidence](../../tests/release/evidence/v0.112.0-pr1891-composition/hosted-runs/52539653876/).

Broad manual CI run
[52540080704](https://github.com/trickle-labs/pg-trickle/actions/runs/52540080704)
has passed its CDC crash/WAL qualification; full E2E is still running. The
pre-PR 3B 222/222 result and prior `d6f9d83` 254/254 result remain historical
and are not substituted for this candidate.

The earlier first-attempt run
[52457591710](https://github.com/trickle-labs/pg-trickle/actions/runs/52457591710)
is retained: its six TimescaleDB cells each passed 36/37 and failed the same
caller-session `search_path` assertion, because paired observations acquired
different pool connections. The fixed test holds one connection and preserves
the persisted defining-path and TimescaleDB function-identity assertions. The
prior `APPEND_ONLY` assertion failure is also retained as evidence of an
incorrect test expectation, not dropped from the history. The manual CI run
`52457589290` is an older non-candidate run and is not counted as qualification.

The reconciled branch expands the shared restore fixture with grouped
time_bucket, dimension joins, bookends, filtered histogram, AUTO gapfill,
downstream dependencies, compressed data, capture adoption, protected baseline
promotion, persisted function identity/search path, and subsequent maintenance.
The upgrade runner checks direct 2.31.2→2.32.1 and 2.31.2→2.32.3 paths plus the
2.31.2→2.32.1→2.32.3 chain in both extension orders. The runner now checks
that persisted time_bucket, first, last, and histogram resolve to TimescaleDB
after each extension boundary, alongside extension versions, capture state,
frontiers, exact results, and actual strategies.

Focused local ARM64 runs passed all six composition cases plus three shared
oracle tests (9/9), the expanded logical-restore witness (1/1), scheduler
resumption with pending CDC (1/1), and the native MIN/MAX/HAVING control (1/1).
The PR 3B base runtime fails the same native regression by returning `(80,80)`
instead of the native `(55,80)` for a group made visible after `HAVING`; both
raw reports and image/library hashes are retained in the
[local composition evidence directory](../../tests/release/evidence/v0.112.0-pr1891-composition/README.md).
These task-owned local images are not provenance-verified candidate packages.

The first AMD64 assertion failure remains historical evidence in the older
report directories. It concerned the valid `APPEND_ONLY` differential path;
the canonical helper retains that disposition. Public hypertable TRIM, RETAIN,
automatic delete-with-source, and managed source removal remain disabled.

TimescaleDB TRIM, RETAIN and automatic delete-with-source remain disabled.
Successful split, merge, compression or conversion qualification does not
establish historical retention safety.

PR #1891 merged as `f437d76dc7d88d138dc7aa374224337092db7961`, and its
documentation follow-up #1926 merged as `6c35629b5b12483951c35813137dd472082f9b5c`.
Its 254-case compatibility result and six retained SQL/lifecycle composition
cases establish general time-series SQL and recovery behavior. They do not
execute the Stage B1 per-consumer retention baseline or protected action-boundary
protocol, and ordinary recovery does not prove retention state through restart
or restore. Stage B1 retains those retention-specific obligations; Stage B2
owns public admission and activation.

The earlier B1.2a candidate passed its integrated test once on each of the six
PostgreSQL 18.7 / TimescaleDB version and architecture configurations, but only
20/35 logical cases were fully qualified. It established rollback for all ten
failure boundaries; each retry was rolled back before commit, so no per-fault
committed retry or following maintenance was qualified. The canonical A/B
polarity and four ordering cases also remained incomplete. See the
[revision-bound B1.2a evidence](../../tests/release/evidence/v0.112.0-b1.2a/RESULTS.md).

The logical restore witness backs up the entire database while a compressed
hypertable has pending CDC. Before restore it removes pg_trickle from the
destination's effective `shared_preload_libraries`, restarts PostgreSQL, and
verifies no pg_trickle worker remains; the database-level `pg_trickle.enabled`
setting is not treated as a startup-recovery fence. The witness creates
TimescaleDB in the target first and uses `timescaledb_pre_restore()` /
`timescaledb_post_restore()` with a single `pg_restore` worker while pg_trickle
remains unloaded. Only after `timescaledb_post_restore()` does it restore the
pg_trickle preload and restart PostgreSQL for identity validation and recovery.
A logical restore changes source and stream-table relation identities and is
treated as a cloned capture instance. The test records two different consumer
frontiers and pending shared-buffer rows before backup; the archive restores
those values, but they are historical clone state and do not certify
continuity. After `recover_capture_instance()`, both restored consumers have
NULL frontiers and are suspended with `needs_reinit`. An operator reads each
definition back from the restored pg_trickle catalog, recreates the stream
tables from those restored exports, rebuilds triggers, and establishes a new
exact baseline. The test verifies the restored `time_bucket()` definition,
changed relation identities, compressed data, both consumer results, and
resumed differential refresh. It does not claim that pending CDC can be
consumed as continuous history across a logical restore.

## PR 3B candidate recovery and upgrade witnesses

Two additional required cases extend the operational proof:

| Witness | Verified behavior | Evidence boundary |
|---|---|---|
| Scheduler restart with pending CDC | With `ts_sched.fast` and `ts_sched.slow` at different frontiers, pause both scheduler nodes, commit more hypertable DML, and restart PostgreSQL. The due fast consumer refreshes with `initiated_by = 'SCHEDULER'`; the slow consumer retains its CDC and catches up later. Exact results match the native query. | Integrated Tier A run [52271149594](https://github.com/trickle-labs/pg-trickle/actions/runs/52271149594) passed on 2.32.3; integrated Tier B run [52271169222](https://github.com/trickle-labs/pg-trickle/actions/runs/52271169222) passed on 2.31.2, 2.32.1 and 2.32.3, on AMD64 and ARM64. |
| pg_trickle package upgrade with TimescaleDB installed | Install the digest-verified published v0.110.0 package, create rowstore and columnstore chunks and two consumers, leave different frontiers plus pending CDC, switch to the candidate package, update the extension, rebuild capture triggers, catch up both consumers, then verify later differential DML. | Integrated Tier B run [52271169222](https://github.com/trickle-labs/pg-trickle/actions/runs/52271169222) passed on all three declared TimescaleDB versions and both architectures. The candidate package is 0.111.0; exact v0.112.0 release-package qualification remains pending. |

The compatibility runner fetches the published v0.110.0 package for the runner
architecture, verifies its pinned archive digest, and records the package
identity in the report. The candidate package must include staged upgrade SQL;
the workflow now stages those SQL files before emitting package provenance.
The actual supported operator order for this witness is: quiesce pg_trickle,
install candidate library and extension files, restart PostgreSQL, run
`ALTER EXTENSION pg_trickle UPDATE`, rebuild capture triggers, then resume
pg_trickle. The test preserves the pending buffer record count and both
consumer frontiers across package replacement; its exact multiset checks
prevent a stale frontier from certifying a missed write.

This witness covers one pg_trickle update with TimescaleDB already installed.
The Tier B runner constructs the 2.31.2 state with compressed data, pending
CDC and independent consumers, then exercises both extension orders through
2.32.3. Its successful outcome and complete per-architecture transcripts are
recorded in the immutable workflow artifacts; do not infer other upgrade
orders from the availability of update scripts or from the rowstore chain.

## Bounded rollover smoke baseline

The smoke uses the same bounded workload on each TimescaleDB version: 500
initial rows and ten batches of 500 inserts, with an update in the previous
chunk per batch; it refreshes one consumer after every batch and a second at
batches 3, 6, 9, and 10. It then performs DML on a compressed chunk. The report
records throughput, refresh latency, strategy counts, buffer growth, metadata
query time, and source and consumer frontiers. Initial FULL refreshes are
reported separately from maintenance refreshes. A final result match alone is
not treated as differential evidence.

The v0.111.0 package produced this one-run local arm64 baseline on PostgreSQL
18.7. Each run started with 500 rows, inserted 5,000 more, and observed 11
logical chunks. `merge` counts are maintenance strategies; `FULL` counts are
the two expected initial stream-table builds.

| TimescaleDB | Ingest rows/s | Total refresh ms | Median ms | p95 ms | Strategies | Maintenance FULL | REINITIALIZE | Buffer initial / peak / final | Metadata ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 2.31.2 | 16,352 | 478.3 | 28.9 | 44.5 | FULL 2, merge 16 | 0 | 0 | 1 / 2,009 / 3 | 45.8 |
| 2.32.1 | 16,666 | 496.3 | 29.9 | 45.0 | FULL 2, merge 16 | 0 | 0 | 1 / 2,009 / 3 | 49.5 |
| 2.32.3 | 18,477 | 457.3 | 27.3 | 41.1 | FULL 2, merge 16 | 0 | 0 | 1 / 2,009 / 3 | 41.0 |

These are characterization samples from one host, not a performance claim or
release budget. They show no maintenance FULL refresh or unnecessary
reinitialization in this bounded rollover workload.

## PR 2 overhead reproduction

The PR 2 report recorded a paired baseline/candidate run at 5,500 rows, 11
chunks and two consumers. Its reported baseline was 14,353 rows/s, 499.46 ms
total refresh, 28.84 ms median, 56.28 ms p95, and 111.42 ms topology/frontier
observation. The PR 2 candidate reported 13,151 rows/s, 990.01 ms total,
60.43 ms median, 72.42 ms p95, and 249.44 ms observation; it had zero ordinary
rollover reinitializations and two post-compression reinitializations.

A later single reproduction on current main `b2b49a29` used the same bounded
workload on PostgreSQL 18.7 / TimescaleDB 2.32.3, Linux arm64. Its verified
package payload was
`e6259dca46fc2d22b35d66783f26b272542e892488068c6499842adcc1303f2d`; the
TimescaleDB image index and arm64 manifest were
`sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067`
and `sha256:6707b596c7c1f8cd3bb8fad1871ba8234967b26fce9754ba1827bb05c03f403d`.
It measured 15,247 rows/s, 972.59 ms total refresh, 57.94 ms median,
90.66 ms p95 and 119.99 ms topology/frontier observation. It observed zero
ordinary rollover reinitializations, two post-compression reinitializations,
and buffer rows 1 / 2,009 / 1. Initial refreshes were two FULLs; maintenance
had zero FULLs and fourteen merge strategies.

The unrounded refresh samples and run provenance are retained in
[`tests/release/evidence/v0.112.0-timescaledb-pr3-pre-candidate/`](../../tests/release/evidence/v0.112.0-timescaledb-pr3-pre-candidate/).

This current-main run is not a paired remeasurement against the historical
baseline, and it does not attribute cost to any individual safety check.
The current-main median and total remain materially above the reported
baseline; p95 and ingest throughput do not show the same direction. No
performance budget is inferred. The three-run matched arm64 PR #1871 evidence
in the linked README reproduces the baseline/runtime/candidate workload and
records no-data, ordinary rollover and post-compression samples separately.
It still cannot attribute cost to an individual authoritative check; observer
time is test-side, lock wait was not measured, and scaling has one sample per
chunk/consumer configuration. Both post-compression recoveries remain
conservative because the combined snapshot does not distinguish logical
membership changes from physical filenode changes or prove capture continuity.

The exact PR 3 candidate package was also measured once on Linux arm64 and
Linux amd64 with the same 5,500-row, 11-chunk, two-consumer workload. Each
sample recorded two initial FULL builds, fourteen maintenance merges, zero
maintenance FULL refreshes, zero ordinary rollover reinitializations, two
conservative post-compression reinitializations, and buffer rows 1 / 2,009 / 1.

| Runner | TimescaleDB | Ingest rows/s | Total refresh ms | Median ms | p95 ms | Topology/frontier observation ms |
|---|---:|---:|---:|---:|---:|---:|
| Linux arm64 | 2.31.2 | 14,194.546 | 934.055 | 57.150 | 86.977 | 122.845 |
| Linux arm64 | 2.32.1 | 16,146.198 | 825.878 | 50.918 | 58.087 | 112.932 |
| Linux arm64 | 2.32.3 | 14,173.618 | 989.420 | 58.808 | 82.230 | 128.830 |
| Linux amd64 | 2.31.2 | 7,858.160 | 1,664.470 | 105.378 | 122.148 | 140.096 |
| Linux amd64 | 2.32.1 | 8,610.692 | 2,002.225 | 92.328 | 246.562 | 130.922 |
| Linux amd64 | 2.32.3 | 10,895.310 | 1,307.769 | 79.681 | 96.924 | 122.325 |

These are single-run samples, not paired comparisons across architectures or
versions, and do not attribute work to individual checks. The hosted Linux
amd64 reports and raw samples are retained in [Tier B run 52093272406](https://github.com/trickle-labs/pg-trickle/actions/runs/52093272406).
The earlier local ARM64 attempt reported 23/24 cases on 2.31.2 and 2.32.1 due
to container-startup failures, and 24/24 on 2.32.3 plus 6/6 native controls. Its
original temporary report and log directory is no longer present in the
current workspace; the summarized results and failures remain recorded in
[PR 1871](https://github.com/trickle-labs/pg-trickle/pull/1871), but the arm64
raw reports are not retained as repository evidence.

The re-executed v0.111.0 runtime measurements, image IDs, package and source
identities, exact commands and cases, raw execution logs, and first-attempt
failures are preserved under
[`tests/release/evidence/v0.111.0-timescaledb-baseline/`](../../tests/release/evidence/v0.111.0-timescaledb-baseline/).
These measurements are historical v0.111.0 baseline evidence, not v0.112.0
qualification. They establish no numerical performance budget; identical
workloads must be compared before proposing release thresholds.

PR #1871 reran the 5,500-row, 11-chunk, two-consumer workload three times per
package on a macOS 27.2.1 arm64 runner with linux/arm64 PostgreSQL 18.7 /
TimescaleDB 2.32.3 containers. The pooled ordinary-refresh median/p95 was
29.9/44.5 ms for the PR2 comparison baseline, 48.9/58.4 ms for the PR2 runtime
package, and 49.2/61.0 ms for the current candidate; total refresh medians were
497.8, 805.9, and 810.2 ms respectively. Current candidate ordinary refresh
median remains 65% above the paired baseline and total median 63% above. The
candidate versus PR2 runtime difference includes intervening merged changes
and is not attributed to a specific check. All nine exact-filter runs had
zero ordinary rollover reinitializations. Both PR2 runtime and current
candidate reinitialized two consumers after compression. The witness observes
a changed combined snapshot but does not distinguish logical membership from
physical filenode changes, so the recovery cause remains unresolved and
conservative recovery is retained. Exact ranges,
no-data and post-compression samples, raw JSON, image IDs and payload hashes
are in the [paired evidence report](../../tests/release/evidence/v0.112.0-pr1871-paired-arm64/README.md).
This repeated paired comparison was produced from source `f51ef328` before
current-main reconciliation. It remains historical diagnostic evidence; the
installed package and runtime source differ from the reconciled candidate
below, so it is not a current-candidate result.
The three-version chunk/consumer workload staircase has one sample per
configuration, and each refresh shows 13 calls in the filtered nested-query
set. It does not isolate either workload axis, count all metadata, establish a
scaling law, or explain the full refresh regression.

### Reconciled current-candidate qualification

Final-candidate Tier B qualification was executed from runtime and test
source `f839255fec68ba317c86e3b98fe10ca51d502411`, based on reconciled main
`3d3fcb517db87c24a5d4a54f1da6a51d56de2b5a`. Its E2E test tree SHA-256 is
`e824b18ae51f10d77184a8886dc88bb4d94aeb43a25120c90914e3fc2f7aec3e`. Both
architecture packages identify as pg_trickle 0.111.0 and contain 159 verified
files. Full package manifests, installed-file attestations, exact case
selections, image identities, native-query results, first-attempt failures
and logs are retained in the
[f839255f evidence record](../../tests/release/evidence/v0.112.0-pr1871-f839255f/README.md).

The hosted Linux AMD64 Tier B workflow is
[run 52151128566](https://github.com/trickle-labs/pg-trickle/actions/runs/52151128566).
The current-candidate ARM64 suite ran in Linux ARM64 containers from macOS
27.2.1 ARM64. Each declared TimescaleDB version selected and passed all 26
required cases on both architectures; native PostgreSQL 18.7 passed all six
controls on both. All configurations had zero failures, skips, retries and
exclusions.

| Configuration | ARM64 built image ID | AMD64 built image ID | Required / passed per architecture | Failures / skips / retries / exclusions |
|---|---|---|---:|---:|
| PostgreSQL 18.7 / TimescaleDB 2.31.2 | `sha256:57673db8e8f02f63f3cfbba81268f7b36e1ea3d88dc4cc60595e2ef6b1c658f9` | `sha256:2eec3c5e44e97182268d61651453b326c442a6c9a1ef6a8cdbcb04c06e546429` | 26 / 26 | 0 / 0 / 0 / 0 |
| PostgreSQL 18.7 / TimescaleDB 2.32.1 | `sha256:ef075cef7b7c9e00801a0c795abfc514167e65b2f805edb38f5176d61e4f4e78` | `sha256:0c3cde108e849e254ee1708e531f2b02387368023921a9b994f764eac71d6b65` | 26 / 26 | 0 / 0 / 0 / 0 |
| PostgreSQL 18.7 / TimescaleDB 2.32.3 | `sha256:f86e481b33f4f22309c72f91975e51ae67d10cee9729cf5ea4630e169498f52b` | `sha256:d46c0bebad41599aa90061ebe08da0ea93845e29285ce0e783ecd44151c70393` | 26 / 26 | 0 / 0 / 0 / 0 |
| PostgreSQL 18.7 / native controls | `sha256:a71751484643c534c369580374fd9f261c480823fa4278d7e69a50fcb4d9ad41` | `sha256:b1469df9911db9e3da86ecd790f8ed363fce92eef47593ee0990306a698949dc` | 6 / 6 | 0 / 0 / 0 / 0 |

The ARM64 package payload SHA-256 is
`74e1aa02e888d5d85356e32daed64d5579b66d2fb42fa63c663e5ee424fb3eaf`; its
installed `pg_trickle.so` SHA-256 is
`f6cae9c6740196c3292d0c694193fea9e5946d46cd2ebe3e0bf2a49478ac0972`. The
AMD64 payload SHA-256 is
`6e453a13b23d3c2a636141552ed0414291a69d512950a3e76ca6c67055e1777a`; its
installed `pg_trickle.so` SHA-256 is
`7aa39fe9d77dd6ff233645d1ffceb6f8737b7be10229d5d8560798762d910d66`.
Both packages were verified against the exact candidate commit, PG 18.7,
release profile, `pg18` feature, no instrumentation and no unsafe E2E hooks.

The exact first-attempt failures are retained alongside the reports. An
intermediate AMD64 2.32.3 run exposed an overly narrow effective-mode
assertion; the next ARM64 run exposed a scheduler race from reading latest
refresh evidence twice; the final assertion captures one evidence snapshot.
The first f839255 ARM64 attempt stopped before executing cases because system
Python 3.9 could not evaluate `str | None`; Python 3.12.14 passed the full
matrix. Older ARM64 startup/port-observation failures had no retained logs and
were not reconstructed.

The built-in current-candidate smoke is one sample per platform/version and
is characterization, not a paired architecture comparison or performance
budget:

| Runner | TimescaleDB | Ordinary-refresh median / p95 ms | Total refresh ms | Rollover reinitializations | Post-compression reinitializations |
|---|---:|---:|---:|---:|---:|
| ARM64 | 2.31.2 | 51.28 / 61.32 | 817.50 | 0 | 2 |
| ARM64 | 2.32.1 | 52.17 / 125.29 | 907.54 | 0 | 2 |
| ARM64 | 2.32.3 | 51.04 / 67.49 | 849.39 | 0 | 2 |
| AMD64 | 2.31.2 | 62.69 / 124.39 | 1102.62 | 0 | 2 |
| AMD64 | 2.32.1 | 62.14 / 75.29 | 1041.15 | 0 | 2 |
| AMD64 | 2.32.3 | 102.50 / 118.07 | 1637.27 | 0 | 2 |

The older three-run paired comparison shows material overhead relative to its
historical baseline but does not attribute the cost to a specific check. Both
platforms retain two conservative post-compression reinitializations per
version; the cause is unresolved. Independent-axis scaling and causal
performance analysis remain follow-up PR 3D work.

## Time-series SQL qualification (#1665)

The PR 3A evidence selected 29 cases on each TimescaleDB image. PR 3C adds six
compositional cases and merged PR 3B adds two recovery/upgrade cases, making
the reconciled required set 37 cases per TimescaleDB image. The native suite
has seven selected controls, including the MIN/MAX/HAVING regression. The
selection includes SQL/lifecycle and restart witnesses; the six standalone
direct/chained extension upgrade-order scenarios are reported separately. The
[`e2e_timescaledb_sql_tests`](../../tests/e2e_timescaledb_sql_tests.rs) suite
contains seven SQL cases and two retention proof cases. The stock control does
not install TimescaleDB. These are acceptance conditions for the current
implementation. A release claim requires passing reports for the exact
package, including the lifecycle combinations tracked in #1662.

| Expression or shape | FULL | DIFFERENTIAL | AUTO | Case suffix |
|---|---|---|---|---|
| Hourly `time_bucket(interval, timestamptz)` by device with count, sum, average, min and max | Native query | Delta with extrema repair | Differential | `rollups` |
| `first(v,ts)`, `last(v,ts)` with grouped extrema | Native query | Affected groups | Differential | `rollups`, `aggregate_contract` |
| `histogram(v,0,100,4) FILTER (WHERE v IS NOT NULL)` | Native query | Affected groups | Differential | `rollups`, `aggregate_contract` |
| TimescaleDB histogram without a matching column null filter, or as a window aggregate | Rejected | Rejected | Rejected | `aggregate_contract` |
| `time_bucket_gapfill`, alone or with `locf` or `interpolate` | Native GapFill plan | Rejected | Configured FULL | `gapfill` |

SQL admission uses the analyzed PostgreSQL call. The tested bucket overloads
are immutable. Gap filling and its markers are volatile on the pinned images.
The normal volatility check blocks explicit incremental modes and selects FULL
for AUTO. A change to one observation can affect several synthetic buckets.
The tests require native GapFill plans, including leading, internal and trailing
gaps, and compare every row after anchor changes. Standalone marker calls
have no qualification as gap filling.

The bookend aggregates have no inverse transition. Use distinct ordering keys
or equal result values at ties. A different winning value among tied rows can
follow a change of scan order. A selected NULL is meaningful. Compare the
native query when changing nullable ordering keys. The histogram returns
`integer[]` with underflow and overflow bins. The pinned implementation can
count NULL inputs in different bins depending on scan order. An explicit
aggregate filter on the same simple column avoids passing such inputs to
the transition function. Use it even on a NOT NULL column. This check uses
the resolved aggregate OID and extension membership. Existing definitions
should be reviewed, changed and rebuilt before relying on their results.
The same check runs for stored FULL queries and protected reinitialization.

PR 3C's bounded SQL/lifecycle composition matrix and its current evidence
status are tracked in the
[composition report](timescaledb-sql-lifecycle-composition.md). The report
keeps exact-candidate version/architecture qualification separate from
exploratory development-package runs and records the MIN/MAX/HAVING recovery
defect found during composition.

All three images reject reversed bounds with SQLSTATE `22023` and equal
bounds with `2201G`. Zero or negative bucket counts reach PostgreSQL's
`width_bucket` on 2.31.2 and 2.32.1 (`2201G`). TimescaleDB 2.32.3 rejects
them in the aggregate transition itself (`22023`).

The `boundaries` case exercises differential projections, predicates, grouping
by expression, alias and position, HAVING, a CTE and a subquery on a heap.
`joins_and_cascade` covers a dimension join, two hypertables and downstream
changes. `identity` uses TimescaleDB in a separate schema, a restricted creator,
a competing volatile overload, the captured search path and a restart.
The definition stores SQL and a search path. The test inspects resolved OIDs
within the database by analyzing that SQL again. OIDs are not portable
between installations. Keep defining schemas trusted and review dependencies
before replacing or moving extension objects.

### Reading a run

Read the configuration's `qualification.json` for package, image and exact
case results. The same artifact includes `sql-functions.json` for the
extension-owned overloads, `sql-<stream>.json` for query dependencies and
`sql-<stream>.jsonl` for refresh history and frontiers. A configured FULL
records `CONFIGURED_FULL`. A normal incremental refresh has a null reason.
The apply strategy (merge, explicit DML or pipeline) describes how changes
reach storage. Group rescans are part of differential execution. The exact
oracle compares native results in both directions with `EXCEPT ALL`, including
array elements, duplicate multiplicity and NULLs, without a numeric tolerance.

The `smoke` case writes `sql-smoke.json`. It starts with 4,096 rows over two
days, eight devices and one compressed chunk. Ten transactions alternate days.
Each inserts 16 readings, corrects a value, moves a reading to another hour
and deletes one. The three edits share a source group, so each batch affects
ten groups. Six consumers include a PostgreSQL `date_trunc` control.
The median and nearest-rank p95 cover ten client-observed refresh calls each.
Native planning and execution times come from `EXPLAIN ANALYZE` without
materialization or CDC costs. These samples establish no timing budget.

### Retention proofs and PR 5b handoff (#1663)

Hypertable TRIM, RETAIN and automatic delete-with-source remain disabled.
The [proof module](../../src/dvm/retention/hypertable.rs) has no production
caller in policy admission or execution. It describes a proposed cut in one
observation.

On the three pinned versions, `timescaledb_information.chunks` supplies
half-open logical bounds as timestamptz even for date and timestamp. The
dimensions view omits partitioning functions. The reader therefore checks
`_timescaledb_catalog.hypertable` and `_timescaledb_catalog.dimension` for
one direct open dimension. It requires extension membership, schema and
relation ownership, expected relation kinds and read privileges before
using these objects. Other versions require requalification. The source
must pass `cdc::is_timescaledb_hypertable`. Match its positive attribute
number, type and non-null constraint and check durable local relations,
direct inheritance and a one-to-one match to the supplied logical OIDs.
Storage identifiers and compressed backing relations supply no bounds.

| Dimension | Exact key | Two-argument `time_bucket(interval, key)` |
|---|---|---|
| DATE | PostgreSQL days, UTC midnight required in the view | 1 day |
| TIMESTAMP | PostgreSQL microseconds, naive fields encoded as UTC | 1 hour or 1 day |
| TIMESTAMPTZ | PostgreSQL microseconds, absolute instant | 1 hour or 1 UTC day |

Numeric epoch extraction keeps microsecond precision. Non-finite, missing,
inverted, overlapping, duplicate or inconsistent ranges fail closed.
Integer, extra space, transformed and generated dimensions are ineligible.
The key must be a single projected GROUP BY expression on the dimension.
Check the analyzed function OID, extension owner and dependency, strictness,
immutability, exact argument and return types and a non-null interval
constant. Only the literal interval field combinations above qualify.
The default Monday origin is congruent to the PostgreSQL epoch at those
widths. Reject shifts, explicit zones, calendar months, weeks, alternate
overloads, computed arguments and user lookalikes. A local day can span
23 or 25 hours. Analytical SQL support remains independent.

`Observation::normalize` sorts once. `Layout::analyze` requires the cut at
the upper endpoint of a nonempty prefix with no split chunk. Each contiguous
removed run must start and finish on a group boundary. Two half-hour chunks
can cover one hour together. Removing just the first fails. A gap cannot
supply the missing half. Since surviving intervals start at or after the
aligned cut, they cannot feed an expired group in this observation.
`AlignedPrefix` gives no permission to act on individual members or the set.

#### PR 5b Stage A: gated candidate integration

The read-only candidate adapter now reads member OIDs through the catalog
topology snapshot used by CDC reconciliation, then checks a stored stream
query under its stream owner. A test-hook witness verifies that it finds the
same logical members and aligned expired ranges as the analytical fixture.
The adapter takes no topology, writer or consumer fence and cannot authorize a
cut. The test hook exists only in builds with `e2e-unsafe-test-hooks`.

TRIM is source-driven: pg_trickle accounts for source contributions after an
independent source removal. It does not remove source data or schedule cleanup.
Ordinary current-source refresh, explicit retention-aware TRIM and historical
RETAIN remain separate contracts. A live-source FULL rebuild is exact only for
current-source state; it cannot reconstruct rows already removed from the
source and does not implement RETAIN.

`set_stream_table_partition_retention` and
`create_stream_table_with_retention` still reject every hypertable. The
validator reports the disabled capability explicitly, and negative tests
check that rejected creation leaves no stream table or retention state.
Hypertable RETAIN and automatic delete-with-source remain disabled.

#### PR 5b Stage B1: protected reconciliation infrastructure

The internal path compares an optional per-consumer topology baseline with
current logical chunk membership after PR 2's source and topology locks are
acquired. The baseline stores source, hypertable, dimension, grouping-query
and typed range identity in the existing dependency JSON; it is not a new
catalog column or a public retention setting. Missing or malformed baseline
metadata cannot authorize an incremental removal. Ordinary protected recovery
and retention certification are separate outcomes. The retention-specific
baseline is promoted in the result-state transaction only when protected
evidence is qualified; a normal FULL rebuild does not by itself certify or
replace that baseline.

Protected reads require READ COMMITTED. The reused PR 2 order pins source
roots in ACCESS SHARE, takes source-root and descendant SHARE UPDATE EXCLUSIVE
topology locks parent-first, then takes FOR SHARE locks on capture functions.
These locks remain held through refresh commit. The existing refresh path also
holds source SHARE locks: an INSERT's RowExclusive request is blocked until
commit, then its CDC row is written normally. The topology SHARE UPDATE
EXCLUSIVE mode alone is DML-compatible, but the complete refresh protocol is
not. The reader rechecks trusted TimescaleDB identity, logical member OIDs,
typed ranges, grouping identity and cutoff after the locks. A Stage A candidate
remains an observation and is not reused as an execution token.

This protocol is reused from PR 2. A new installed-extension witness adds
bounded `pg_stat_activity`/`pg_locks` barriers for one source INSERT and one
TimescaleDB `drop_chunks()` during protected action transactions. It observes
the source root holding ACCESS SHARE, SHARE and SHARE UPDATE EXCLUSIVE; the
INSERT waits on the protected backend requesting RowExclusiveLock, and one CDC
row is present after commit. A separate `drop_chunks()` waits on the protected
backend requesting AccessExclusiveLock on a catalog-named logical chunk in the
source's `pg_inherits` tree, then completes after commit. The test asserts the
lock mode and target, not just the existence of a pending lock. The protected
backend also asserts it holds the source-root ShareLock, and the blocked INSERT
asserts RowExclusiveLock on the source root or a logical chunk. This establishes
those two interleavings on the tested configurations; it is not a complete
experimental qualification of topology/capture concurrency.

The only currently selected internal strategy after logical removal is the
existing protected FULL reinitialization from surviving live source data.
The typed removed-range and complete-group proof is recorded, but it does not
select incremental deletion because source-driven removal has no pre-removal
CDC catch-up witness. Each consumer keeps its own baseline and reinitializes
independently. A rebuild from surviving rows is not generally equivalent to a
cutoff-defined TRIM result: each eligible case needs an independent oracle
that incorporates cutoff, grouping and alignment semantics. Retention baseline
promotion requires qualified protected evidence; ordinary recovery cannot
promote it. The proof is constructed in the shared
`reconcile_source_descendants` path after topology and capture-function locks,
so both manual refresh and scheduler-triggered reinitialization use the same
check. An ordinary source refresh without retention metadata continues to use
the existing topology and CDC recovery path without typed-range work.

The removed-group proof also requires every current logical range to start at
or after the cutoff. A surviving range before the cutoff could still contain
an expired contribution even when all removed ranges are individually complete
and aligned. Such a topology is reported as `ExpiredRangeRemains`; protected
FULL reconstruction may still recover the stream to live-source state, but
does not receive TRIM certification. This is conservative when a surviving
chunk is empty because range metadata alone cannot prove that. The regression
case removes only the first of three daily chunks with a March 3 cutoff and
checks the live-source result against an independent cutoff-filtered oracle.

`test_timescaledb_protected_trim_reconciliation` is a test-hook-only installed
extension witness allocated to the separate ASAN qualification lane. The
pre-reconciliation runtime source
`6257eb3c874d07e7bc48bba5e991b3325d133446` passed one selected witness on
AMD64 for PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1 and 2.32.3 (one
selected test passed and 13 tests in the file were filtered in each run).
This is historical candidate evidence, not the reconciled result.

The original witness records distinct two-member and three-member consumer
baselines, observes a candidate before independent `drop_chunks()`, then
reads previous and current typed ranges and cutoff under the protected refresh
path. The fast consumer receives an incomplete group proof and reinitializes;
the slow consumer receives a complete group proof but also reinitializes
because source-driven removal has no pre-removal CDC catch-up witness. A
consumer without prior metadata reinitializes without inferring removed
ranges. Before this reconciliation, result comparison used current live-source
equality only; that was insufficient to certify cutoff semantics.

For the reconciled candidate, runtime source is
`9a4ba317caa2d61dfaebf49b90a00a808786341d`, cutoff-oracle test source is
`67f450660666749f7899f28b01d38ebe66900866`, and the examined base is
`2e377eebfa3f510d3ffde0b08761b8f6b8f101f1` (merged PR #1884). On an ARM64
host and linux/arm64 PostgreSQL 18.7 containers, the updated test passed once
on each of TimescaleDB 2.31.2, 2.32.1 and 2.32.3. Thirteen other tests in the
binary were not selected; each selected case used zero retries. Each run used a task-scoped image and the
`e2e-unsafe-test-hooks` feature; exact image IDs, installed-library and SQL
hashes, pinned upstream image digests, nextest run IDs and raw logs are in
[the Stage B1 evidence record](../../tests/release/evidence/v0.112.0-stageb1-arm64-67f450/README.md).

The strengthened lock/DML test source is
`baee8e8b54f3af7fd85d76548845df4625cfee53`. It ran once with zero retries
on ARM64 PostgreSQL 18.7 / TimescaleDB 2.31.2, 2.32.1 and 2.32.3; one test
passed and 13 tests in the binary were not selected for each configuration.
Raw stdout includes the observed lock modes and both bounded waits in the
[lock evidence record](../../tests/release/evidence/v0.112.0-stageb1-locks-baee8e8/README.md).

The same record includes a separate normal ARM64 package build from the
runtime source with no test-hook feature. It installed and loaded on
PostgreSQL 18.7; the extension SQL had no TRIM test-hook names and pg_proc
contained zero functions with test in their names. This verifies hook
exclusion for that normal package only, not frozen release-package
qualification.

The test now freezes an independent reference table before source removal. It
groups rows at or after the declared TIMESTAMPTZ cutoff by one-hour
`time_bucket` and compares each consumer with that result as well as the
post-removal live source. For this exact fixture, the slow consumer with a
prior baseline and complete-group removed range is qualified protected
reconciliation. The fast consumer with incomplete group evidence and the
consumer without a prior baseline are protected recovery without retention
certification. The test also checks that full transaction rollback leaves
result rows and the frontier unchanged, and that a later live-range insert is
maintained differentially. Incremental TRIM is not selected. These results do
not establish equivalence for other cutoffs, query shapes, removal layouts or
late-write patterns.

The strengthened lock witness also freezes a nonempty March 3 reference and
an empty March 4 reference before their respective external removals. It
compares each protected result with the applicable cutoff reference in both
directions. This verifies the observed removals against cutoff semantics for
this fixture, including a group that must remain and a later group that must
expire.

Candidate `803bb1f0ef790fe0887531fdc8b603e5d5b70c1b` adds a regression for
retention-baseline isolation. The March 2/March 3 `ExpiredRangeRemains` case
still recovers from current source data, but its per-consumer retention
baseline is asserted unchanged. Inspection had found that protected FULL
reinitialization could otherwise promote retention metadata even when only
ordinary recovery had succeeded. Promotion now requires qualified protected
evidence. The exact candidate's installed-extension witness passed once with
zero retries on AMD64 and ARM64, PostgreSQL 18.7, and TimescaleDB 2.31.2,
2.32.1 and 2.32.3 (six selected runs, one test passed per run, 13 sibling
tests filtered in each run). The package used the test-hook feature and is a
development package, not release-package qualification. Image IDs, package
hashes, commands and raw logs are in the [B1 foundations evidence
record](../../tests/release/evidence/v0.112.0-stageb1-foundations-803bb1f/README.md).

The exact-release package workflow on current PR head
`aedb884da3dc12e971fd725e91b3a580158dd374`, run
[52472738157](https://github.com/trickle-labs/pg-trickle/actions/runs/52472738157),
also passed 31/31 selected cases for PostgreSQL 18.7 / TimescaleDB 2.32.3 on
each architecture and 6/6 native PostgreSQL controls on each architecture
(74/74 total; zero failures, skips, exclusions or retries). Its ordinary
lifecycle inventory includes attachment, split/merge, rollover, columnstore,
capture replacement and autonomous retention/columnstore policy witnesses.
The retained policy artifact shows autonomous TimescaleDB jobs succeeded,
consumer frontiers differed, and pending CDC remained for the slow consumer.
This adjacent general lifecycle evidence does not prove those operations
interleaving with B1 protected action-boundary revalidation, or exact shared
CDC cleanup by change identity. Package digests, installed-library hashes,
image IDs, container IDs and qualification JSON are retained as workflow
artifacts and summarized in the [B1 foundations evidence
record](../../tests/release/evidence/v0.112.0-stageb1-foundations-803bb1f/README.md).

The B1.0–B1.2 paragraph above records the earlier B1.2a checkpoint: its six
feature-hook runs repeated one cutoff/lock fixture, and its B1.2 transactional
cases were incomplete. That status is superseded for the fixed B1.2 inventory
by the B1.2b evidence below. Broader attachment/reattachment, split/merge,
compression, autonomous-policy and capture-function interleavings remain
B1.1a work, alongside B1.0, B1.3–B1.6. The narrow B1.2 review below does not
claim a complete foundational review. Keep PR #1889 draft and all public
hypertable retention capabilities disabled.

Independent review found a false-qualification case where partial source
removal left a complete but still-expired logical range. The current proof
fails closed for that topology. The unit counterexample and installed-path
oracle witness are bound to candidate `29b3f0167868396d65e2f19a05aa921634245720`;
the three ARM64 PostgreSQL 18.7 / TimescaleDB runs and package identity are in
the [cutoff-rejection evidence record](../../tests/release/evidence/v0.112.0-stageb1-cutofffix-29b3f01-arm64/README.md).

The candidate also passed the selected native PostgreSQL retention regression
set (33/33) on ARM64 after rerunning nine tests whose first attempts failed
before assertions because the dedicated-container platform was unspecified.
The original and corrected reports are retained in the same evidence record;
native retention cases outside that selected set are still unqualified.

Attachment/reattachment, split/merge, compression transitions, policy
execution, capture-function replacement, a competing consumer, scheduler
execution, lock timeout and cancellation, CDC-buffer cleanup across independent
consumer frontiers, downstream propagation, late historical writes, savepoint
rollback, injected failures, retention-specific restart/restore/upgrade,
restricted-role coverage, B1-specific AMD64 witnesses and the full
Stage B1 scenario matrix remain unqualified. Independent read-only review identified
the surviving-expired-range counterexample, and candidate
`29b3f0167868396d65e2f19a05aa921634245720` now rejects it; the follow-up review
found no remaining false acceptance in the reviewed cutoff guard. This was a
narrow code/test review, not full Stage B1 qualification or GitHub review
approval. The earlier review of the strengthened test source `baee8e8...` also
found no material issue in its lock and cutoff assertions. Lint exits
successfully and Rust clippy passes, but the C build
emits five unused-parameter warnings in installed PostgreSQL 18 headers, so
the required zero-warning gate is unresolved. Public hypertable TRIM,
hypertable RETAIN, automatic delete-with-source and managed source removal
remain disabled.

The general light-E2E fallback `PGT_DISABLE_NEXTEST=1 PGT_EXTENSION_DIR=target/light-e2e/pg_trickle-pg18 just test-light-e2e-fast` passed 1,776 tests across 94 targets, with 0 failures and 15 ignored, using the source-bound ARM64 package on the stock PostgreSQL 18.6 harness. The default nextest launcher failed before test execution because macOS Bash with `set -u` rejected expansion of an empty `capture_args` array. The successful fallback is general native E2E evidence; it does not replace the PostgreSQL 18.7 / TimescaleDB matrix or the outstanding lock and lifecycle witnesses above.

Hosted general compatibility evidence for candidate head
96e7a4dbd0fc54513f8aebb902b8235abd0295d6 passed on both architectures.
Tier A run [52409644715](https://github.com/trickle-labs/pg-trickle/actions/runs/52409644715)
passed 74/74; Tier B run
[52411727161](https://github.com/trickle-labs/pg-trickle/actions/runs/52411727161)
passed 198/198 with zero failures, skips, retries or exclusions. Tier B
included 31 cases for each TimescaleDB 2.31.2, 2.32.1 and 2.32.3 configuration
on AMD64 and ARM64, plus six native PostgreSQL controls per architecture; both
2.31.2-to-2.32.3 upgrade orders passed on each architecture. Installed
pg_trickle.so hashes were 73e65d916098000670f6f4078a1affed43cfe86cad6fdeaac49cda4be4d65d06
(AMD64) and b2d03a45a8308a202f032965180165194fefca30a040e3f66d3c9c4932dcb9ab
(ARM64). Companion pgvector run
[52413250698](https://github.com/trickle-labs/pg-trickle/actions/runs/52413250698)
passed 83 cases for 0.8.7 and 84 for 1.0.0. Manual full CI run
[52411838577](https://github.com/trickle-labs/pg-trickle/actions/runs/52411838577)
was still running its broad E2E job at the last check. These runs establish
general compatibility only; they do not replace the outstanding Stage B1
retention-specific lock, consumer, failure, persistence, privilege or
performance witnesses.

### B1.2b transactional safety qualification (2026-12-30)

The fixed 35-case B1.2 inventory is executed and fully passed on the final
reconciled test source: PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1 and
2.32.3 on AMD64 and ARM64. Each cell runs one installed-extension test and
asserts all 35 logical witnesses, for 210/210 case/configuration outcomes.
The inner counts are T1 5/5, T2 7/7, T3 10/10, T4 8/8 and T5 5/5. The raw
outputs, per-fault retry ledger and package/image identities are in the
[B1.2b evidence record](../../tests/release/evidence/v0.112.0-b1.2b/RESULTS.md).

Reconciliation started from the previous Stage B1 base at
`2e377eebfa3f510d3ffde0b08761b8f6b8f101f1` and examined current main
`a4825352c394928c1aaf1d0569b1655a1988ebd0`. It preserves PR #1891's merged
aggregate, refresh, CDC, recovery, upgrade-order and CI-suite changes at
`f437d76dc7d88d138dc7aa374224337092db7961`, and the status/documentation
corrections from #1926 at `6c35629b5b12483951c35813137dd472082f9b5c`. The
merged ANN upgrade witness #1893 is present as main commit `2a69b644`; PR #1890
remains open and its topology work is separate. No B1.2 production behavior
correction was needed. The test-only trace records actual protected recovery
dispositions, frontiers, baselines, logical CDC ownership, rollback snapshots,
committed retries and later maintenance.

The canonical O2 mapping is A=`trim_fast` (advanced), B=`trim_slow` (lagging);
the test asserts IDs and frontier ordering before protected reconciliation.
T2 covers reverse creation order, lagging-first recovery, the two-consumer
March 2/March 3 `ExpiredRangeRemains` counterexample, and independent slow
maintenance around A's aborted transaction. All ten failpoints now have a
separate rollback observation, a new-transaction retry that commits, an
independently observed durable snapshot, and a committed subsequent maintenance
sequence. Ordinary FULL recovery in the cutoff counterexample still retains
the expired contribution, fails the independent cutoff oracle, and leaves the
retention baseline unpromoted.

The relevant PR 3C regressions passed on both architectures: lifecycle rollups
survive restart and the merged MIN/MAX/HAVING visible-group rescan correction
passes. B1.2 continues to use the canonical strategy helper, accepting valid
APPEND_ONLY differential execution and checking effective mode, actual
strategy and protected recovery separately. General PR 3C's 254/254 matrix and
47/47 upgrade cases remain revision-bound prerequisite evidence; they are not
counted toward the 210 retention-specific B1.2 outcomes.

Selected native PostgreSQL 18.7 controls cover shared CDC/frontier ownership,
the 54-case retention/downstream regression selection and the 14-case refresh
atomicity selection on both architectures. The normal package built without
`e2e-unsafe-test-hooks` contains none of the test-only SQL functions. This is
development-package qualification (`0.111.0`), not frozen v0.112.0 release
package qualification.

The 35-case B1.2 witness inventory is fully passed, but the milestone remains
**Partial** until the repository's required zero-warning lint gate has a
passing run or a repository-prescribed disposition: local `just lint` exits 0
with five unused-parameter warnings from installed PostgreSQL 18 headers. The
read-only independent test review found no blocking findings; it is not a
formal GitHub approval. PR #1889 remains draft. Public hypertable TRIM,
RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-
source and managed source removal remain disabled. B1.1a is the next Stage B1
handoff; B1.0a and B1.3–B1.6 remain open.

### Stage B2 activation gate

Stage B2 must obtain current-candidate evidence for each applicable item below
before admitting even a narrow hypertable TRIM configuration:

| Gate | Required evidence |
|---|---|
| Exact TRIM contract | Document the existing source-driven behavior and qualify ordinary refresh, explicit TRIM maintenance and recovery separately. |
| Source identity | Verify authentic extension-owned hypertable identity, source OID and trusted metadata under protection. |
| Supported layout | Admit only the explicit one-dimensional DATE/TIMESTAMP/TIMESTAMPTZ subset with qualified raw-key or fixed-width bucket grouping. |
| Previous baseline | Establish sufficient committed per-consumer topology and typed ranges; absent metadata cannot be promoted from current observations. |
| Current membership | Read authoritative logical membership under the execution fence; distinguish additions, removals, changes, replacement and physical-only changes. |
| Group alignment | Prove typed half-open removed ranges, cutoff semantics, complete groups and no overlap with surviving ranges. |
| Execution protection | Record real TimescaleDB lock modes, ordering, lifetime, isolation and allowed/blocked operations for each admitted case. |
| Revalidation | Show stale observations cannot authorize execution after membership, range, query or identity changes. |
| Capture safety | Preserve capture-function identity, continuity, pending CDC and source-level invalidation guarantees. |
| Consumer safety | Verify distinct consumer baselines/frontiers, slow-consumer buffers, downstream propagation and committed frontier movement. |
| Exact result | Compare complete multisets for every selected incremental or protected-recovery path, including late data and empty results. |
| Lifecycle operations | Use applicable PR 3A witnesses; explicitly reject any unqualified remove, detach, attach, replacement, conversion or policy operation. |
| Operational recovery | Add retention-state restart, scheduler resumption, restore and upgrade witnesses to the general PR 3B evidence. |
| SQL composition | Use PR 3C function and lifecycle witnesses for every admitted aggregate and grouping expression. |
| Privileges | Exercise supported owner and restricted-role contexts, authorization and spoofed/missing metadata behavior. |
| Negative controls | Keep unsupported layouts, RETAIN, automatic delete-with-source and failed creation/configuration rejected without partial state. |
| Persistence | Qualify baseline/query identity through restart, restore and each supported upgrade order before storing public configuration. |
| Native compatibility | Preserve native PostgreSQL RANGE TRIM/RETAIN, typed-bound, alignment, detach/attach and recovery behavior. |
| Compatibility matrix | Run the exact candidate on PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1 and 2.32.3, native controls, AMD64 and ARM64. |
| Documentation | Publish the exact supported subset, role requirements, recovery limits and explicitly excluded operations. |
| Performance | Report range acquisition, comparison, lock wait/hold, consumer and recovery costs; preserve PR #1885 findings without inventing budgets. |
| Review | Satisfy required independent review and record owner decisions for any remaining scope boundary. |
| RETAIN boundary | Keep RETAIN disabled until PR 6 proves pre-removal catch-up, durable sealing, late-write handling and historical restoration. |

PR #1886 (3A), #1884 (3B), and #1891 (3C) are merged. Their general lifecycle,
recovery, and SQL composition evidence remains distinct from this retention
qualification. PR #1926 records the completed 3C status and preserves the
Stage B1 and B2 boundaries. PR #1893's ANN upgrade witness is also integrated
in current main; it changes no ANN runtime behavior and adds no retention
qualification. PR #1890's native inheritance correction is now merged in main
(`3e66fc9f`) and reconciled into PR #1889 with zero conflicts; native-inheritance
qualification remains distinct from TimescaleDB TRIM qualification.
Stage B1.0a semantic equivalence, typed boundary (`DATE`, `TIMESTAMP`,
`TIMESTAMPTZ`, DST), exact aggregate, `ExpiredRangeRemains`, and baseline
identity witnesses are recorded in
`tests/release/evidence/v0.112.0-b1.0a/RESULTS.md` (6/6 configurations, 48/48
logical witness groups passed; public hypertable retention remains disabled).
Stage B1.3 retention-specific lifecycle and SQL composition development
qualification is recorded in `tests/release/evidence/v0.112.0-b1.3/RESULTS.md`
(6/6 configurations, 14/14 witness groups = 84/84 outcomes passed on `58e9365a`
hook images, zero failures/retries/skips; marked **Partial** pending merged
PR #2071 reconciliation and final integrated Stage B1 requalification).
PR #1885's bounded performance investigation remains the baseline; this Stage
B1 candidate did not measure typed-range acquisition, comparison, lock
wait/hold, consumer coordination, or recovery costs, and no Stage B1 cost
budget is claimed. Compression, populated reattachment, restore and upgrade do
not gain TRIM support from this infrastructure alone.

The release matrix runs `test_timescaledb_retention_dimensions` and
`test_timescaledb_retention_alignment`. They execute the same catalog SQL
and pure Rust from the client, compare routing and native groups, and check
public rejection. `retention-cost.json` records one metadata round trip
including trust checks and one normalization and proof at 2, 16 and 64
chunks. These are samples without a budget. Separately run
`test_timescaledb_retention_backend` with `e2e-unsafe-test-hooks` on both
test binary and image for the SPI and analyzed-tree adapter. Never use that
feature for exact-package evidence.

The separate RETAIN track needs atomic pre-removal catch-up and durable
sealing, live/sealed overlap and late-write enforcement (including gaps),
protection against bypass by policy jobs or direct DDL, crash and restore tests
and an independent historical oracle. A live rebuild cannot recreate lost
rows. Stage B1's current-source recovery is not evidence for those guarantees.

### PR 6 handoff from Stage B1

PR 6 can reuse the trusted hypertable identity and typed logical-range reader,
the parent-first topology lock order, capture-function integrity checks,
per-consumer baseline representation, grouping-expression identity and
complete-group alignment proof. It must independently establish a protected
pre-removal catch-up for every consumer, prevent irreversible deletion before
historical sealing, persist sealed historical coverage, reject late writes and
reattachment that overlap sealed groups, verify retained results against an
independent historical oracle, and preserve sealed state through restore and
upgrade. None of those historical guarantees is established by Stage B1.

## Scope boundary

This SQL qualification and Stage B1 do not add public hypertable TRIM or
RETAIN support, new public SQL APIs, a scheduler, a CDC engine, or a mandatory
TimescaleDB dependency. Continuous aggregates, Toolkit state, and hypertable
output storage remain outside this qualification.
Historical v0.109.0 qualification records remain unchanged and are not evidence
for v0.112.0.
