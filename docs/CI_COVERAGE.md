# CI correctness allocation

The PR suite protects committed results through real PostgreSQL execution.
The inventory is checked by `python3 scripts/ci_pr_suite.py --list`: every
`tests/e2e_*.rs` target must be in the light allowlist, the explicit full
list, the database-free `pr_pure` list, or a documented scheduled tier. New targets fail the static contract
until allocated. The source of truth is
[ci-suites.json](../.github/ci-suites.json) plus
[the light allowlist](../scripts/run_light_e2e_tests.sh).

## What each layer proves

| Behavior | Pure Rust protection | PostgreSQL component protection | Installed-extension protection retained before merge |
|---|---|---|---|
| Operator planning, SQL construction, frontiers | `src/dvm/**`, `src/version.rs`, checked LSN proof | Executes generated delta SQL, not just SQL string assertions | Light parser/create/CTE/subquery/expression tests use the real PostgreSQL parser |
| INNER, LEFT, FULL and natural joins; simultaneous changes | Join operator unit tests | `dvm_join_tests`, `dvm_outer_join_tests`, `dvm_full_join_tests`, natural/nested join suites; EC-01 deletion retractions | Light join/full-join/EC-01/differential-gap tests; full corpus and sensitivity regressions |
| Semi/anti joins, NULL absence | Semi/anti operator unit tests | `dvm_semijoin_antijoin_tests` | Light subquery, IN, HAVING and lateral suites |
| Aggregate updates, extrema deletion, rescans | Aggregate decision and SQL tests | `dvm_aggregate_execution_tests`: COUNT/SUM/AVG, filters, extrema, ordered/JSON aggregates | Light aggregate/null-group/HAVING suites; full SUM(CASE), full-join aggregate and external correctness gate |
| Window frames and scalar subqueries | Window strategy/type checks | `dvm_window_scalar_subquery_tests`: partitions, moves, global/frame recompute, shared-source scalar changes | Light window/multi-window/scalar suites; full window recovery |
| Duplicate multiplicity and exact identities | Z-set and row-identity tests | Join fan-out and signed I/D result rows | Full keyless/duplicate/graph/row-ID regressions, Z-set property traces and exact-oracle negative controls |
| CDC source-transaction atomicity | Frontier and capture decision tests | Synthetic buffers only; cannot prove triggers or transactions | Light statement/row CDC and edge cases; full WAL CDC, receipts, publication crash recovery and WAL transition |
| Transaction visibility and committed-change durability | LSN proof and pure decision logic | Cannot prove snapshot acquisition or commit boundaries | Full long-transaction visibility, snapshot consistency, refresh atomicity, strategy transaction barrier and failure recovery |
| Scheduler, worker lifecycle, DAG visibility | Scheduler/DAG decision tests | No workers | Full bootstrap/watermark gating, background workers, circular/immediate/mixed-mode scheduling, DAG auto-refresh and property snapshots |
| Recovery, interrupted finalization, cancellation | Recovery classification tests | No crash/restart lifecycle | Full failpoint, cleanup chaos, error state, window recovery, publication crash and refresh-atomicity suites; relevant changes also repeat every witnessed schedule twice without retries; ten passes run nightly |
| Ownership, RLS, grants, permissions | Privilege-boundary/static SECURITY DEFINER contracts | Catalog DDL checks only | Light ownership/RLS; full ownership, safety, RLS/WAL, versioned security regressions, MAINTAIN grants, guard and replica boundaries; relevant unsafe paths keep ASan |
| Public SQL API, catalogs, DDL, dump, upgrade | Static API/catalog/release contracts | Existing `catalog_tests` etc. install generated DDL | Light create/alter/drop/schema/dump tests; full versioned conformance and upgrades; shipping-image upgrade stays |
| Release/candidate identity | Release evidence and LSN rejection controls | Cannot attest installed code | Existing release proof controls, light/full LSN runtime and candidate binding stay separate and unchanged |

The component layer constructs `OpTree` values and synthetic change buffers;
its identity helpers are SQL stand-ins. It does **not** load the extension,
parse user SQL, run capture triggers, acquire refresh snapshots, or start
workers. Catalog integration similarly installs generated DDL rather than
the packaged extension. Neither substitutes for the installed tests above.

## Ready PR budget and retained harness differences

For runtime or harness changes, Linux unit/catalog/component checks run even
on drafts. Ready PRs add the existing 91-target, three-shard light suite and
an explicit 100-target full suite across two duration-balanced runners and one database-free harness target. The old sensitive DVM gate selected all 161
E2E targets in addition to light E2E. The new full suite retains permanent
corpus, identity, versioned security and conformance regressions in both
harnesses. All targets with `cfg(not(feature = "light-e2e"))` stay in the full
suite, including watermark gating, IMMEDIATE mode, mixed DAGs, multi-cycle
refresh, failure recovery and checked LSN cases. The inventory validator
rejects an allocation that drops these full-only cases.

Full coverage also retains worker interactions without compile-time guards:
CDC/TRUNCATE and statement capture, concurrent and reconfigured DAGs,
scheduler suppression, shared-memory monitoring, GUC reload and lifecycle
operations. A full-harness replay observed an exact-row mismatch in the DAG
schedule-change case that passed on retry. That target stays pre-merge;
light execution alone does not establish equivalent worker protection.
The bounded full suite disables test retries so a correctness failure cannot
be hidden by a later successful attempt. Investigate a failed run before
rerunning it; ordinary infrastructure retries remain an explicit operator
decision rather than an automatic correctness verdict. The RLS/WAL owner-mode
case, seven WAL receipt-recovery cases that use advisory-lock witnesses, the
D+I insert oracle, the automatic WAL-transition case, two LSN scheduler cases,
the fixed-snapshot LSN case, the monotone circular fixpoint case, the
three-layer no-spurious-refresh witness, the STDDEV_SAMP update oracle, and
the revoked-source permission witness run one thread at a time after the
parallel full suite. This preserves their exact
assertions while isolating shared worker state and barrier timing from parallel
E2E load. The long-writer recovery wait is 120 seconds and WAL transition
witnesses wait up to 180 seconds under hosted-runner load; assertions and
zero-retry behavior are unchanged.
The paired full allocations also run one at a time so restart and cutover
assertions do not overlap.

The remaining 50 light targets use the installed extension for parser,
manual-refresh, DDL and operator checks. Their second full-harness invocation
is removed; their assertions remain in light E2E and nightly full E2E.
No installed-extension assertion is replaced solely by a component test.
Components add earlier, more focused operator feedback in the existing
integration job, without another setup/cache job.

All package consumers clear the cached package directory and download into
`target/release/pg_trickle-pg18`. Inspection of the existing Actions artifact
confirmed that its root is `usr/...`; downloading one directory higher could
trigger repackaging or leave consumers selecting a cached package instead.
The producer also clears that directory before packaging. Release controls
and candidate binding therefore consume the downloaded artifact at the same
path as the light shards.

The full suite keeps the metamorphic batching/multi-source history regression
and the strategy transaction-barrier/resource-boundary test. Only the named
exhaustive live rewrite and corpus-mode cross-product cases move to scheduled
tiers. The fixed seeded diamond topology combinations also move; deterministic
diamond regressions and DAG/snapshot/Z-set property traces remain on PRs.
Refresh-atomicity witnesses run serially without retries after shard 1's parallel
suite, preserving their isolation from its runner's container load. Shard 2 runs
on a separate runner. Selected failure-recovery paths additionally run two
isolated passes of all 16 witnessed schedules on shard 1, including the inline
scheduler recovery slice. Ten passes run daily and manually in
`production-recovery-qualification`; all attempt logs are retained
and any failed attempt fails the job. This defers additional timing exploration,
not a unique failure scenario or assertion.

Drain-mode and long-transaction visibility binaries also run after the parallel
shard because both alter shared server settings and require scheduler progress.

Three WAL receipt progress witnesses also run serially after shard 1's parallel
suite, so decoder and scheduler waits keep their PR coverage without competing
with the broad container workload.

Runtime selection uses [.github/ci-paths.yml](../.github/ci-paths.yml), with
unclassified inputs retaining runtime coverage. Ordinary docs changes avoid
extension builds. Mixed changes select the union. The bounded full suite now
runs for **every** ready runtime PR, including scheduler and API changes that
previously received only smoke coverage. Failure-recovery repetition selects
refresh, CDC, IMMEDIATE, SQL, scheduler, relevant tests and harness/allocation
changes. All scheduler source and scheduler regression changes now select ASan,
including the instrumented inline scheduler recovery slice. Ready runtime PRs
changing scheduler or CDC recovery paths also require the installed crash/WAL
qualification (serial, no retries); only scheduled/manual runs include ignored
tests and ten repetition passes. The push-only smoke job is a post-merge gate.

## Scheduled allocation and failure ownership

| Deferred work | Explicit owner workflow / cadence |
|---|---|
| Every E2E target, including removed full-harness duplicates, all ordinary property tests and both exhaustive cases | `ci.yml`, daily 03:00 UTC and manual full matrix |
| DVM live metamorphic combinations | `dvm-tiers.yml`, daily 02:30 UTC and manual nightly/weekly |
| DVM corpus × refresh/CDC strategy combinations | `dvm-tiers.yml`, Monday 04:00 UTC and manual weekly; also daily full CI |
| Seeded diamond topology combinations | Daily/manual full `ci.yml` |
| Ten isolated passes of every witnessed failure-recovery schedule (two remain on sensitive PRs) | `ci.yml` production recovery job, daily 03:00 UTC/manual; 14-day witness artifacts |
| Ignored Nexmark and TPC-H DAG workload combinations | `dvm-tiers.yml`, Monday 04:00 UTC and manual weekly (DAG SF-0.01) |
| TPC-H scale matrix | `tpch-nightly.yml`, daily/manual; `ci.yml` retains its ignored TPC-H step |
| Ignored refresh/CDC performance matrices | `e2e-benchmarks.yml`, Sunday 02:00 UTC/manual |
| DAG performance matrices | Daily/manual `ci.yml` DAG benchmark jobs |
| Soak, multi-database and Citus chaos | Daily/manual `stability-tests.yml` |
| Extended fuzz exploration | `fuzz-nightly.yml` daily and `dvm-tiers.yml` extended weekly; ready-PR corpus replay stays |
| Real TimescaleDB compatibility matrix, plus native PostgreSQL controls | `timescaledb-compatibility.yml`: targeted Tier A on relevant PR paths; complete Tier B weekly and manual; exact-package Tier C is integrated with `release.yml` |

The TimescaleDB workflow uses the declarative matrix in
[`tests/release/timescaledb-compatibility-matrix.json`](../tests/release/timescaledb-compatibility-matrix.json).
Its PR path filter selects only compatibility infrastructure and related
runtime/E2E changes; ordinary PostgreSQL CI remains independent of the optional
TimescaleDB images. Each selected configuration retains its exact-case report,
image/package provenance, and zero-retry execution log. See
[`docs/integrations/timescaledb-compatibility.md`](integrations/timescaledb-compatibility.md)
for the configuration IDs, run commands, and qualification boundaries.

Repository maintainers own scheduled-failure triage. The author of the
introducing change owns the fix once identified. A correctness failure must
be reduced to a permanent regression in the relevant PR tier before merging
the repair. Preserve the failing SHA, seed and artifacts; rerun suspected
infrastructure failures against the same SHA. Do not make a correctness
failure green by deleting its check or adding retries. Existing release and
candidate-binding contracts remain mandatory for their respective workflows.

## Gate and workflow verification

`PR correctness` uses `always()` and inspects all pre-merge CI dependencies.
Every selected check must report `success`; failure, cancellation and
unexpected skip fail the aggregate. Draft/doc-only omissions are explicit.
Matrix failure/cancellation is propagated through `needs.light-e2e-tests` and
`needs.e2e-sensitive-gate`. The static contract job also runs the pinned proof;
its success is required before packaging and candidate binding.
`ready_for_review` and `converted_to_draft` remain trigger events; concurrency
cancels superseded runs, with event names separating pushes from schedules.

Tests in `scripts/test_ci_pr_suite.py` cover draft → ready → draft selection,
docs/shipping/monitoring inputs, every dependency's failure/cancellation/skip,
missing inventory entries, full-only cases and runner exit propagation.
Actionlint validates expressions and dependency wiring. These are local
contract checks; a real ready-PR run additionally verifies GitHub scheduling.

On 2026-10-18, REST inspection found no classic branch protection and the
active `Protect main` ruleset had no required status checks. This PR changes
no repository settings. Maintainers should make **`PR correctness`** a required
status check after its first successful run, retaining separately required
lint/security/release checks if configured later. A reported CI failure does
not itself configure GitHub to prevent merging.

## Investigation and focused improvement (2026-10-22)

### Baseline and limits

Read-only REST inspection of `branches/main/protection`, `rulesets/13289237`
and `rules/branches/main` still found **no required status checks**. The active
ruleset requires a PR and linear history and blocks deletion/force-push.
No settings were changed. Consequently, a literal required-check time to green
is undefined; the useful measure below is the terminal CI verdict, cross-checked
against the other workflows for the same PR update.

Inspected 100 completed PR CI run records, then job/step timestamps for 12
selected runs on October 19–22: 11 ready runs (four CI successes, seven failures)
and one draft. Readiness was checked against PR timeline events, not today's
draft flag. This is a small, purposive sample, with repeated updates to one PR,
not an unbiased repository-wide distribution. Timings start at workflow event
creation, the available proxy for the PR update; webhook delivery latency is
not available in these responses. Endpoints are job completion timestamps,
not the later workflow `updated_at` timestamp.

| Ready sample | CI verdict minutes | CI runner minutes | All triggered workflows green? / total runner minutes |
|---|---:|---:|---|
| [#1190 harness/allocation](https://github.com/trickle-labs/pg-trickle/actions/runs/39253819455) | 88.02 | 152.82 | Yes / 156.45 |
| [#1191 sensitive runtime, Oct 20 morning](https://github.com/trickle-labs/pg-trickle/actions/runs/39386589710) | 79.27 | 149.40 | **No: separate S1 qualification failed** |
| [#1191 sensitive runtime, Oct 20 evening](https://github.com/trickle-labs/pg-trickle/actions/runs/39472934464) | 68.17 | 150.30 | Yes / 164.22 |
| [#1191 sensitive runtime, Oct 22](https://github.com/trickle-labs/pg-trickle/actions/runs/39778269500) | 69.32 | 160.15 | Yes / 174.60 |

The two all-green sensitive-runtime updates have a median of 68.75 minutes
and a nearest-rank p90 of 69.32 minutes, but both are from **one PR**. Including
the harness sample gives median 69.32 and p90 88.02 (n=3). Neither estimates an
ordinary-runtime population reliably. The three latest inspected ordinary DVM
updates all failed: [FILTER](https://github.com/trickle-labs/pg-trickle/actions/runs/39776762344),
[COUNT](https://github.com/trickle-labs/pg-trickle/actions/runs/39773610952), and
[USING](https://github.com/trickle-labs/pg-trickle/actions/runs/39772678805).
Their first failed steps ended at 50.75, 53.65 and 65.77 minutes; terminal
verdicts arrived at 69.05, 84.27 and 88.53 minutes. These are failure latency,
not time to green. In the FILTER log the actionable assertion appeared about
five seconds before the failed step ended.

The other retained failures are runs
[39567538745](https://github.com/trickle-labs/pg-trickle/actions/runs/39567538745),
[39680531412](https://github.com/trickle-labs/pg-trickle/actions/runs/39680531412),
[39743634653](https://github.com/trickle-labs/pg-trickle/actions/runs/39743634653), and
[39744582143](https://github.com/trickle-labs/pg-trickle/actions/runs/39744582143).
Across all seven failures, the median first-failed-step latency was 55.28 minutes.
Two ASan jobs timed out after roughly 120 minutes. No failures were discarded
to obtain a faster passing comparison.

The apparently successful [#1197 run](https://github.com/trickle-labs/pg-trickle/actions/runs/39387305034)
was a **draft** (23.43 minutes, 11.82 CI runner minutes); its later ready event
failed. The inspected OpenWiki PRs also changed runtime source/tests, so they
are mixed changes, not docs-only samples. There is no docs-only hosted timing
sample in this set. Local selection checks cover docs-only and mixed paths.

### Where the time goes

In run 39778269500, the critical path was contract → sensitive-path detection →
full E2E → verdict. The full job started 15.18 minutes after the event and ran
53.97 minutes. Before it started, dependency execution/release consumed 4.10
elapsed minutes and its own runner wait consumed 11.08 minutes. Its steps were:

| Full job phase | Minutes |
|---|---:|
| Disk cleanup | 3.60 |
| pgrx setup, warm cache | 0.47 |
| Docker image build (including extension compilation) | 4.95 |
| Rust test compilation | 6.58 |
| Parallel full tests: 1,224 cases | 24.32 |
| Isolated atomicity: 12 cases | 0.60 |
| Ten witnessed recovery repetitions | 11.98 |

The mixed-scheduling target alone consumed 1,231.90 summed test-seconds;
individual diamond/chain cases took 186–187 seconds. Several waited 60 or 90
seconds for another `data_timestamp` advance after the relevant refresh had
already completed, then manually refreshed on timeout. Those waits both cost
time and could hide a broken scheduler. This is observed duration plus a
source-grounded explanation, tested by the local comparison below.

The other lane was contract → LSN proof → package → three light shards and
release controls; candidate binding additionally required the proof directly.
Proof execution was only 0.48 minutes, but its queue delayed package eligibility
until 12.20 minutes after the event. Packaging used 4.13 minutes. Light shard
jobs took 9.35/14.23/10.22 minutes, including cleanup of 2.23/5.92/1.30 minutes.
Shard 2 compiled for 3.23 minutes and executed 458 tests in 3.15 minutes. Count
alone does not explain the imbalance. The package artifact was 6.16 MiB and
individual upload/download steps were below six seconds. Full-image and host
package builds repeated extension compilation, but use different build/runtime
environments; substituting packages requires proving ABI and full-image parity.

The four inspected full/light/component logs restored exact cargo registry,
target, cargo-pgrx and pgrx-home cache keys. The successful full and light logs
showed no test retries; all sampled run attempts were attempt 1. Full execution
still compiled for 6.58 minutes despite the cache hit. Integration spent 4.02
minutes in catalog tests and 1.72 in DVM components, including ten separate
Cargo invocations. Setup was generally 0.4–0.8 minutes. Summed job runner wait
was 129.18 minutes in this run; it is **not** elapsed wall time or runner cost.

Lint, docs drift, unsafe inventory, secret scanning, Semgrep and fuzz replay
run independently of CI. Dependency/security workflows are selected for their
own inputs; Build and CodeQL do not currently run on PRs. The sampled S1 branch
also had a separate qualification workflow absent from main. In the three
all-green samples CI finished last. `PR correctness` aggregates its CI jobs,
not these independent workflows. Workflow creation-to-job-creation is reported
as release delay; creation-to-start is reported separately as a runner-wait
proxy. Neither proves the cause of runner queueing.

### Changes and coverage

| Rank / change | Expected benefit | Confidence, effort and coverage risk |
|---|---|---|
| 1. Observe exact scheduled results instead of waiting for a second timestamp and manually repairing | Remove long no-op waits from the dominant test target | High confidence in the race; small fixture change; stronger scheduler assertion |
| 2. Fold sensitive-path detection into the existing static selector | Remove one queued job before full E2E/ASan; observed contract-to-detection delays were 2.47, 12.65 and 17.45 minutes in the all-green samples | High confidence; move the same filters; hosted queue effects remain unmeasured |
| 3. Move structural scenario/shrink assertions to the existing Rust job | Earlier actionable harness failures, without waiting for Docker/image build | High confidence; small allocation change; negligible claimed total-run saving |

Earlier packaging was investigated and rejected: `check_lsn_verification.py`
explicitly requires proof before candidate package construction. That dependency
and the independent candidate-binding dependency remain intact, now pointing to
the consolidated contract/proof job described below. Starting packaging before
proof completion remains prohibited.

The mixed-scheduling helper now polls the existing exact schema/multiset oracle
against the original fixture SQL, in topological order. It never triggers manual
refresh in scheduled modes.
The original DML, transaction, view, serial/parallel-worker and final-result
assertions remain installed-extension tests. A regression check proves the
helper cannot repair stale rows with scheduling disabled and accepts rows that
were already refreshed. No timeout was shortened, concurrency raised, retry
added, or recovery/atomicity isolation changed.

`e2e_dvm_fuzz_tests` is explicitly allocated to `pr_pure`, executed by
`ci_pr_suite.py --pure` in the existing unit job, including on runtime drafts.
It protects scenario validation, generator/coverage/mutation logic and structural
shrinking that must preserve the injected defect while removing padding cycles
and mutations. These assertions use Rust values and fixture JSON only, so they
can detect the same regressions without PostgreSQL. The pure target's 17 tests
pass with `DOCKER_HOST` pointing at a nonexistent socket. The live original
negative-control replay and its exact `GeneratorInvalid` assertion remain in
`e2e_dvm_shrink_tests`; corpus and negative-control installed tests also remain.
Nothing here substitutes synthetic buffers or stand-ins for parser, trigger,
transaction, snapshot, worker or recovery coverage. No assertion moves later.

The allocation validator rejects overlap and obvious database tests in the pure
tier. Sensitive filters now live in `ci-paths.yml`, with outputs from the existing
contract job. Their old patterns are preserved; editing the selector additionally
selects both recovery and ASan qualification. Explicit draft/runtime conditions
replace the removed selector job's implicit skip propagation. Gate tests cover
these conditions while retaining proof before package construction and in candidate
binding and the terminal verdict. Missing dependency records now produce an
explicit failing verdict, alongside failed, cancelled and unexpectedly skipped
results. The metrics script adds wall time, successful-run time to green,
first-failed-step latency, release delay and step durations without confusing
these with summed runner minutes.

More shards, cross-job test archives, broad fixture/container sharing and further
suite exclusions were rejected for this change: observed runner waiting is large,
warm setup is small, light features differ from full features, and worker/cluster
isolation is part of the coverage. Component-runner batching and disk cleanup
are plausible follow-ups, but neither has a matched measurement here.

### First-pass validation and matched experiment

The local comparison used production source `00d21749bc20af8b19940b857fae461e0ccfe471`
and one freshly built PostgreSQL 18.6 image, `pg-ci-pyramid:baseline`
(`sha256:39690461fe55a958f8d195a63860500e683d5da711c1442e4bc0ef35ca6abded`).
The Rust clients ran on macOS ARM64; PostgreSQL ran as linux/amd64 under Docker
emulation. Both variants used the same 30 scenarios, one process per test, four
concurrent processes, warm compiled binaries and no retries. Compilation is
excluded. This is one sequential pair, not a hosted median/p90 experiment.

| Local mixed-scheduling comparison | Original | Corrected candidate |
|---|---:|---:|
| Passed scenarios | 30/30 | 30/30 |
| Wall seconds / single-host elapsed minutes | 286.81 / 4.78 | 56.33 / 0.94 |
| Summed test seconds (not elapsed time) | 1,012.26 | 211.32 |
| Individual-case nearest-rank p90 seconds | 97.46 | 8.26 |

The measured suite reduction is **80.4%**, or 230.47 seconds. This does not
establish PR median or p90 improvement. As an explicitly unmeasured illustration,
transferring that local delta and removing the observed 2.47-minute selector
delay from run 39778269500, while holding all other queues/costs fixed, would
put its roughly 69-minute verdict near 63 minutes and total runner cost near
171 rather than 175 minutes. That is nowhere near a proven 50% PR reduction.
Earlier eligibility can change contention; hosted p90 still needs measurement.

Failed attempts remain evidence: the first candidate finished in 55.84 seconds
with **28/30 passing**, and its normal E2E invocation stopped with two failures
and 20 unrun cases. Using the catalog's deparsed query lost the NUMERIC(10,2)
type modifier. Passing each fixture's original SQL fixed the comparison while
retaining the oracle's strict schema checks. Neither failed attempt is counted
as a passing speedup. The first image build reported an architecture mismatch
and was replaced by a consistently amd64 build before measurements. Three
socket-based unit tests initially failed under sandbox networking restrictions;
the unchanged suite passed with local socket access.

| Validation | Result |
|---|---|
| `just fmt`, then `just lint` | Passed, zero warnings |
| Pure Rust unit suite | 2,615 passed |
| Database-free harness with unavailable Docker socket | 17 passed |
| Python script tests, including allocation and verdict contracts | 35 passed |
| Normal full E2E runner, affected scheduling + live shrink targets, retries 0 | 48 passed, 0 skipped, 60.225 seconds test execution |
| All workflow YAML through actionlint 1.7.7 | Passed (embedded shellcheck disabled; no shell changes) |
| Actual picomatch selection checks | Docs, mixed, runtime, harness, allocation, recovery, unsafe and unknown inputs passed; original sensitive patterns preserved |
| Draft-to-ready, failed/cancelled/missing/unexpected-skip verdicts | Passed contract tests, including missing selection flags |

The package, light test runner, DVM operator code and full-image contents are
unchanged. In this first pass, full unmodified suites and ASan/recovery repetitions
were not rerun locally; follow-up validation is recorded below. Logs, saved REST responses, failed attempts
and per-case timing JSON are retained locally under `target/ci-pyramid-20261022/`.

The 50% median improvement remains a target, **not a measured result**. To assess
hosted median/p90, compare at least ten ready runtime updates per variant, split
ordinary and subsystem-sensitive inputs. Use the same production source, exact
package candidate, runner labels, feature sets, recovery flags and retry settings;
record cold/warm cache keys and keep failed/cancelled attempts. Collect jobs from
every workflow on the update, not only CI. Do not dispatch the broad manual
matrix as a substitute for the ready-PR graph. The proposed controlled experiment
is two temporary ready PRs from `00d21749`: a control with only a workflow comment
change (to select the harness gates) and this candidate, with no production-source
differences. Alternate ten comment-only workflow updates per branch, completing
each run before the next; record the exact SHA and every failed/cancelled attempt
without replacing failures with successful retries. Use the REST capture commands
below for CI and every companion workflow on each update. This costs roughly
3,400 runner minutes at the observed rate, before failures, and requires separate
authorization. Creating this PR exercises the candidate graph once; it does not
establish the requested hosted median/p90 result.

### Follow-up toward a 30-minute PR budget

The first candidate run [39825485460](https://github.com/trickle-labs/pg-trickle/actions/runs/39825485460)
was still queued when this follow-up began. It supplies no after measurement.
The earlier 80.4% local improvement applies only to mixed scheduling tests.

The next changes address execution and the package dependency chain together:

| Rank / change | Observed cost and expected effect | Coverage and tradeoff |
|---|---|---|
| 1. Run the unchanged pinned Verus baseline and semantic mutation control at the end of the existing static contract job | In run 39778269500 the 29-second proof job waited 10.10 minutes after the static job completed. Consolidation removes that queue boundary, while adding the proof execution to the selector job | Proof still runs on drafts and docs-only changes. Packaging and candidate binding depend on its successful job; artifact identity and rejection checks are unchanged. Mutation tests reject skipped/ignored proof steps and packaging that bypasses proof |
| 2. Keep two isolated recovery passes on sensitive PRs; run ten nightly | The ten-pass step took 11.98 minutes; eight fewer passes estimates 9.58 minutes less PR execution | Every one of the 13 schedules, SQLSTATE, cleanup assertion, lock witness and negative control remains. Every atomicity case also stays serial in the ordinary full suite. Additional opportunities to expose timing-dependent faults move to daily 03:00 UTC/manual production recovery qualification. This reduces pre-merge repetition confidence, not scenario coverage; maintainers own nightly failures |
| 3. Two full-suite runners, balanced by observed duration | After the scheduler fix, the old parallel tests represent about 20 minutes of four-slot execution. Two groups estimate 11.6 minutes each including shard 1's isolated work | Every target runs exactly once across the pair. The second runner repeats image/setup and common compilation work; no assertion, timeout or local concurrency limit changes. Matrix `fail-fast: false` preserves evidence from both runners |
| 4. Clean installed SDKs only when less than 60 GiB is available | Light shard 2 started with 87 GiB free, then spent 5.92 minutes deleting 22 GiB. The three light shards spent 9.45 minutes total in cleanup; full E2E spent 3.60 and release controls 3.67 | `ci_prepare_disk.sh` keeps the previous SDK cleanup on tighter Linux Actions runners and logs disk space. The 60 GiB trigger conservatively covers the documented 30+ GiB build cache plus Docker/test growth. Low-space and high-space branches are tested without deleting real files |

`pr_full_shard_2` in `ci-suites.json` is a static subset of `pr_full`; everything
else goes to shard 1. The validator rejects unknown/duplicate targets, empty
partitions and moving atomicity into the second shard. New explicitly allocated
targets conservatively enter shard 1. The allocation tests prove the union is
the entire full list, with no overlap, and preserve serial atomicity and both
shards' failure/cancellation propagation. `PR correctness` requires the matrix
aggregate to succeed, including its existing unexpected-skip rejection.

The partition uses per-target successful test durations from run 39778269500,
with the mixed-scheduling weight scaled by the measured local 56.33/286.81 ratio.
Shard 1 is reserved for atomicity, failure recovery and failpoints; the remaining
targets were assigned longest-first to the lighter lane. Atomicity (36 seconds)
and two recovery passes (719/5 seconds) were charged to lane 1 serially. The
result is 48/51 targets, approximately 2,784/2,782 four-slot-equivalent seconds.
The all-ignored WAL and feature-gated unsafe targets had no ordinary-run timing;
their allocation and separate qualification remain unchanged. These are initial
weights, not hosted after measurements; rebalance only after observing both lanes.

This does **not** establish a 30-minute gate. In the same baseline, independent
release-proof controls finished at minute 58.77 and light shard 1 at minute
54.22. They would become the longest path if only full E2E were accelerated.
Holding the observed queues fixed, proof consolidation advances the package
chain by roughly 10.10 minutes. Avoiding release-control cleanup would remove
another 3.67 minutes, giving an illustrative overall result near
**45 minutes**, not 30. The full branch estimates roughly 35–39 minutes,
depending on how much host compilation is shared versus target-specific. These
estimates assume both full runners are available with similar waits; an extra
runner can instead delay package consumers.

For runner cost, the extra full runner repeats roughly 6.9 minutes of setup,
image build and other overhead after avoiding cleanup, plus an uncertain amount of common compilation.
Removing eight recovery passes saves about 9.6 minutes per sensitive PR, and the
scheduler fix saves about four. If the new runners also have ample space, the
combined projection is roughly 151–158 runner minutes versus the 174.60-minute
baseline. Low-disk runners still pay the original cleanup cost. Nightly gains
about 12 minutes of repetition plus any additional test compilation in an existing
job, without an additional setup job. Measure
all-workflow cost as well as wall time; do not add a third shard without evidence.
Cold proof-image pulls now delay release of the other runtime jobs, so they
must be separated from the warm baseline when evaluating p90 and first-failure latency.

Binary archive reuse was considered but would add a producer dependency, artifact
transfer and compatibility checks; it is not needed for this small change.
Broadly deferring property/worker suites was rejected: their individual observed
costs are small beside setup/queueing, and they exercise real extension boundaries.
Production code and candidate package construction are unchanged. The failpoint
fixture correction below retains the failed-attempt witness and strengthens
the committed-mode check with a deterministic precondition.

The controlled hosted experiment above still applies, now including both full
lanes and nightly repetition evidence. Compare ready-runtime and sensitive
updates separately, retain failed attempts, and check median, p90 and total
runner minutes. The 30-minute goal and original 50% reduction remain unverified.

Follow-up validation uses the same unchanged production image and macOS ARM64 /
emulated linux/amd64 setup as the first pass. The two groups run sequentially on
one local host to preserve witness isolation; their maximum is not a measured
two-runner wall time. `cargo nextest list --message-format json` applied to the
previous selector and both new selectors proved exactly 1,213 selected cases
before and after, with zero overlap and the identical 31 existing skips. The
full/pure/scheduled target and case allocations were also compared with the
previous commit and are unchanged.

The pinned Verus baseline passed locally and its semantic mutation was rejected.
All 44 Python script checks passed, including proof bypass mutations, selection,
verdicts, both shard exits, witness log retention and guarded disk preparation.
All workflows passed actionlint; both changed shell scripts passed `bash -n`.
The ruleset was re-read before changing job names and still contained no required
status checks. No repository settings were changed and no workflows were manually dispatched.

| Follow-up local execution | Result |
|---|---|
| Full shard 1, before the failpoint fixture correction | 561/561 passed, 807.566 seconds test execution; then 12/12 atomicity checks passed serially in 57.066 seconds. Whole invocation: 912.79 seconds including compilation |
| Full shard 2 | 640/640 passed, 814.264 seconds test execution; whole invocation 856.54 seconds including compilation |
| Initial two-pass recovery probe | First pass 13/13 passed; second failed the failpoint case (`NO_DATA` versus `DIFFERENTIAL`) and left 12 cases unrun. This probe is not green |
| Controlled reproduction, old assertion | Failed deterministically after explicitly establishing a completed scheduler `NO_DATA` refresh |
| Corrected failpoint target | 14/14 passed without retries, 13.585 seconds |
| Corrected two-pass recovery probe | 13/13 passed in each isolated pass, 26 total; 201.24 seconds whole invocation, no retries |

The recovery probe found an incorrect fixture assumption: `effective_refresh_mode`
describes the last **completed** refresh, updated by `refresh::finalize_success`.
The scheduler's injected failure occurs before apply and records
`action=DIFFERENTIAL actual_path=NOT_REACHED`; it must not overwrite that committed
mode. A preceding successful no-data tick therefore legitimately leaves `NO_DATA`.
The fixture now waits for that explicit completed scheduler baseline, then asserts
the failed attempt is still DIFFERENTIAL and the committed mode remains exactly
NO_DATA. Requested/admitted mode, SQLSTATE, error marker, suspension, checkpoint
multiset preservation and recovery convergence assertions all remain. The old
assertion failed under this controlled precondition before being corrected; it was
not replaced by accepting either mode or by retrying until green.

Logs, both failing attempts, selection JSON and expected negative-control artifacts
are retained under `target/ci-pyramid-round2-20261022/`. The full replay predates
this final fixture correction; the affected target and isolated recovery passes
are revalidated separately. Light E2E, ASan and the ten-pass nightly job were not
rerun locally; their existing/new destinations remain selected as documented.
Both corrected passes succeeded; this does not erase the failed initial probe.
Including serial atomicity and the corrected two-pass probe, local shard 1 used
18.57 minutes versus shard 2's 14.28. This differs from the hosted duration weights;
do not retune the hosted allocation solely from an emulated local host.

## Historical measurements before this improvement

The issue's [observed baseline run](https://github.com/trickle-labs/pg-trickle/actions/runs/39047052638)
at `ceca8f6aa47a8738416e36072aae8e215134f194` is historical, before the
initial scheduling change in #1189. REST job timestamps show 19 non-skipped
jobs, 238.717 execution minutes and 1091.383 summed creation-to-start minutes.
Sensitive E2E used 63.8 execution minutes; the light shards used 42.3 combined.
Creation-to-start is a queue/wait proxy, not execution or a diagnosis of API
rate limiting; aggregate wait is not workflow wall time.

Do not attribute #1189's removal of PR benchmarks to this change. A controlled
comparison must use ready runtime PRs with the same production/test source,
runner class, selected subsystems, retry settings and similar cache state.
Record the SHA, active job count, execution and wait separately. This change
adds no component setup job; `PR correctness` adds one small aggregation job.
The 161 → 100 full-target reduction is an allocation count, not a measured
runtime speedup.

The completed [ready-PR run at `b3855f1a`](https://github.com/trickle-labs/pg-trickle/actions/runs/39214902371)
passed on 2026-10-19 with 18 active jobs, 146.333 execution minutes and
294.500 summed creation-to-start minutes. These are observations, not a
controlled speedup against the historical 19-job run above: that baseline
predates #1189 and uses different test fixtures. Issue #1188 remains open for
a matched before/after comparison using the same fixed sources and runner
class, with cache state and wait measured separately.

Capture a **completed** run, including all paginated matrix jobs:

```bash
gh api repos/trickle-labs/pg-trickle/actions/runs/RUN_ID > /tmp/ci-run.json
gh api --paginate --slurp repos/trickle-labs/pg-trickle/actions/runs/RUN_ID/jobs > /tmp/ci-jobs.json
python3 scripts/ci_run_metrics.py /tmp/ci-run.json /tmp/ci-jobs.json
```

The summarizer rejects incomplete runs and reports each job's result, wait
and execution minutes. Record cancelled/failed runs as such, never as passing
performance comparisons.

### Matched allocation replay

Dispatch `ci.yml` with `compare_pr_allocations=true` on the comparison branch
to run only the paired experiment. Normal PR, push, nightly and manual jobs
retain their existing behavior when this input is false.

Both allocations use the production/test trees at
`6de32e0` (the repaired frozen test tree), the `ubuntu-24.04` runner class,
cold workspace build directories and zero test retries. A single producer
freezes a Rust 1.99.1/nextest 0.9.148 toolchain container, all three PostgreSQL
images and one extension package for both sides. Both sides execute inside
that exact toolchain image, including its identical registry cache. The
producer smoke-tests Docker/socket/mount access in both full and light harnesses.
Its cost is reported separately. Each allocation runs five workload jobs:
the existing integration suites, the same three light shards, and full E2E.
The before allocation replays the broad full inventory from `b2ebaa8d`
(after #1189); the after allocation uses the checked bounded list and adds
the existing DVM components to integration. Fixed recovery witnesses and
isolated atomicity execution are held constant on both sides.
Production sources match merged PR #1190 (`0cbd84dc`); both sides also include
the fixture repairs described below.

This measures the affected tier workloads, including cold test compilation.
Unchanged unit, release, shipping, LSN and security jobs are excluded from
both sides. Replay job counts and minutes must not be labeled whole-PR totals;
the new `PR correctness` aggregation job is also outside this experiment.
Queue time is observed separately and is not a causal performance claim.
Source/tool/runner versions, image/package checksums and every step result
are retained as artifacts. A failed job or mismatched environment makes the
paired result inconclusive, rather than a passing speedup measurement.

The first [native replay attempt](https://github.com/trickle-labs/pg-trickle/actions/runs/39287515498)
was stopped as inconclusive after completed jobs exposed hosted image revisions
`20261018.339.1` and `20261012.334.1`. Its results are not a speedup claim.
The cancelled pilot used 11 jobs and 147.083 summed execution minutes, recorded
as experiment overhead rather than either allocation's measured cost.
The replacement fixes compilation and test userspace in one immutable container.
Hosted image revision, host kernel and Docker-server version remain disclosed
per job as residual host variability; GitHub's hosted image revision cannot be
selected by the `ubuntu-24.04` label. This is a single paired containerized replay,
not a population estimate or a reconstruction of historical queue conditions.

The first [containerized replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39292981857)
exposed another one-shot fixture assumption in the mixed view/stream-table
diamond. Its category update left `Cable` in the joined result (three rows
instead of two). A controlled source-writer lock reproduces that exact stale
row in both full and light harnesses after a completed manual attempt. The
fixture now uses the existing exact-convergence helper at each diamond branch
and the join, releasing its writer only after witnessing the held-back attempt.
All original final row assertions remain. Both 35-check targets passed after
repair; reverting only the convergence calls makes the controlled case fail
in both harnesses. The failed hosted replay is not a speedup measurement.
Its broad allocation also exposed a CTE insert fixture with the same one-shot
assumption (two rows instead of four), now using the convergence helper, and
a circular-dependency fixture whose session-only `SET` was lost across pooled
connections. The circular allow/reject cases now use the existing configuration
reload helper so every backend sees the intended setting. Dispatching its
replacement triggered the existing concurrency rule and cancelled the still
running broad job; this failed/cancelled run used 11 jobs and 184.467 summed
execution minutes, recorded only as experiment overhead. The premature
replacement was also stopped before building inputs so these failures could
be repaired before another paired replay.
Comparison dispatches now use distinct concurrency groups to retain earlier
attempts. The stopped replacement used one execution minute in its producer;
its unexpanded matrix placeholder consumed zero execution time.
The local circular follow-up exposed an additional terminal-state sampling
race: one peer was still `ACTIVE` after the first reached `ERROR`. The test
now requires both members to reach `ERROR` together before the deadline;
it also fails if that deadline expires, where the old conditional could pass.
The repaired nine-check circular target passed without retries. A separate
earlier local attempt failed during PostgreSQL template-lock connection setup;
that infrastructure failure remains part of the verification history.
Both 86-check CTE targets passed without retries after repair.

The [next paired replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39301975393)
passed both integration allocations and all six light shards, with matching
controls in their eight records. Its bounded full job exposed a stale
bit-aggregate fixture after an insert: the `eng` group retained count 3 and
permissions 7 instead of count 4 and permissions 23. That fixture now also
uses the existing convergence helper before its unchanged exact oracle.
The failed run is inconclusive. Comparison invocations now collect all selected
parallel failures rather than stopping at the first one; test failures and
cancellations still fail the run. Normal PR invocations keep their existing
early-failure behavior.
Both 36-check refresh targets passed without retries after the bit-aggregate
fixture repair; the exact wrong-row oracle remains unchanged.

The [following replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39312835865)
passed the bounded allocation but failed three broad-only fixture checks:
the cleanup chaos test suspended on a `NO_DATA` attempt with its error counter
pre-seeded to two; the guide report had not consumed its renamed upstream
window; and the extension drop/recreate fixture had not consumed its insert.
The chaos fixture now requires three real failed history rows before suspension
and retains its final DIFFERENTIAL/40001/failpoint and recovery assertions.
Guide data assertions and the upgrade roundtrip use exact convergence; guide
pipelines pause automatic scheduling so combined/sequential mutation windows
stay under manual control. The busy-refresh lock regression remains separate.
All 37 locally eligible checks in these three targets passed without retries
(17 upgrade checks remain ignored). This failed hosted attempt consumed 228.267
summed execution minutes, with 71.700 summed creation-to-start minutes; neither
is a passing speedup result. Earlier failed/cancelled attempts consumed another
546.917 execution minutes. All failed attempts remain experiment overhead.

The [next replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39373735709)
completed all 1,214 bounded checks with one failure: the RLS/WAL data oracle
passed but its final effective-mode assertion observed FULL. The fixture left
`refresh_strategy` at adaptive `auto` while requiring DIFFERENTIAL on a tiny,
high-churn source. It now explicitly selects the differential strategy for its
workers, retaining the RLS, WAL, exact-row and effective-mode assertions. The
local target passed all four checks without retries; two unchanged oracle
helper cases were marked leaky by nextest. The actual RLS/WAL check passed.
The failed hosted pair remains inconclusive.
Its broad allocation passed 2,181/2,182 checks but timed out before witnessing
the `before_receipt` WAL failpoint; no crash was performed in that failed case.
The phase helper now starts a fresh, armed scheduler before the target commit
for that boundary. Later durable-receipt phases retain their existing path.
All 14 local recovery checks then passed without retries (one cleanup case
was marked leaky). An earlier variant that restarted every phase failed two
later-phase witnesses and was narrowed before publication. The failed hosted
pair consumed 215.217 execution minutes and 0.550 creation-to-start minutes;
all failed/cancelled experiment attempts so far consumed 990.401 execution
minutes, recorded as experiment overhead rather than allocation savings.

The [following replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39382059821)
passed both integration allocations and all six light shards, whose eight
identity records matched. The bounded full allocation passed 1,211/1,214:
RLS/WAL still observed FULL, the auto-partition fixture retained count 3
instead of 4, and the FULL/view fixture retained two rows instead of three.
The latter two now use the existing exact-convergence helper before their
unchanged row assertions. The broad allocation passed 2,178/2,182: monitoring
teardown deadlocked, a fallback fixture counted one buffered row before replay,
the earliest WAL witness timed out again, and a watermark test missed its
initial auto-refresh. That watermark fixture now captures its timestamp before
the write, using the existing timestamp-aware wait helper.

The RLS mode, teardown and WAL failures did not reproduce in a 45-check local
run against this hosted attempt's exact archived extension image; they are not
claimed to have a confirmed causal diagnosis. Twenty independent RLS probes
against the earlier local image also passed without retries. Fixture setup
now loads the RLS strategy and the pre-receipt witness at retained-server
startup, rather than relying on a frontend reload acknowledgement or only
restarting a scheduler. WAL setup retains its database/volume identity check
and acquires the phase blocker before the target commit. The no-buffered-copy
witness now checks the target row ID 2 specifically: an older baseline row is
not a copy of that pending commit. Receipt, crash, exact-journal, recovery-mode
and final DIFFERENTIAL assertions remain. Failure diagnostics retain refresh
history, buffered rows, capture/slot and worker state, and full teardown errors.
The teardown assertion still runs in both full allocations without a retry.

A subsequent local post-restart baseline-guard run passed 13/14 but reproduced
the earliest fallback timeout. Its diagnostics showed both consumers back in
`TRANSITIONING` after baseline setup, despite the earlier WAL-mode check.
The fallback fixture now rechecks WAL readiness after all setup refreshes and restarts,
before committing the target row; the RLS fixture does the same after its
cutover drain. A six-target startup-adjusted run passed all 112 eligible checks
without retries before this additional guard; the failed 13/14 follow-up remains
part of the record. The two stale-row repairs also passed all 33 checks in the
light harness without retries.
The final RLS/WAL recovery follow-up passed all 18 checks without retries,
including the post-restart baseline guard and recovery negative controls.
Formatting and lint passed with zero warnings.

Both ten-repetition recovery steps and the broad serial atomicity phase passed.
This failed pair remains inconclusive: 11 jobs used 203.783 execution minutes
and 278.933 summed creation-to-start minutes. Failed/cancelled experiment
overhead was 1,194.184 execution minutes before the next attempt; none is
allocation savings.

The [2026-10-20 matched replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39394922140)
used the same frozen inputs in all ten replay records, and all six light shards
plus both integration jobs passed. The bounded full job also passed. The broad
full job failed 3 of 2,182 checks (2,179 passed, 135 skipped): two one-shot
fixture assertions now use `refresh_st_with_retry` or exact convergence, with
their assertions unchanged. The third was the RLS/WAL effective-mode check;
its history showed a FULL `SCHEMA_CHANGED` reinitialization after a transient
connection reset. The isolated RLS/WAL target passed without retries, so the
cause remains unconfirmed and its strict DIFFERENTIAL assertion remains.
Because the broad job failed, the validator rejects this pair and no before /
after cost difference is reported. The run used 11 jobs, 219.417 execution
minutes and 235.717 summed creation-to-start minutes. Failed/cancelled
experiment overhead is now 1,413.601 execution minutes. These costs are not
allocation savings; issue #1188 remains open pending a valid matched replay.

The next dispatch, [run `39408759659`](https://github.com/trickle-labs/pg-trickle/actions/runs/39408759659),
stopped at the producer's frozen-source guard before building or replaying
anything. It correctly rejected the two test-file changes against the old
`88c8` pin. The pin now advances to `91f3a039`, which contains those fixture
repairs while production sources still match merged #1190. One producer job
used 0.183 execution minutes and 9.633 queue-proxy minutes; no replay ran.
Including the producer check, failed/cancelled experiment overhead is now
1,413.784 execution minutes.

The next dispatch, [run `39410203313`](https://github.com/trickle-labs/pg-trickle/actions/runs/39410203313),
was also invalid: both full allocations failed. The bounded suite failed the
RLS/WAL effective-mode and before-receipt fallback cases; the broad suite
passed 2,179/2,182, with failures in disabled-worker resume, an auto-refresh
wait, and chained-stream row count.

The following [run `39420981755`](https://github.com/trickle-labs/pg-trickle/actions/runs/39420981755)
confirmed the RLS/WAL effective-mode case passes when isolated. Its
before-receipt fallback case still timed out on both sides, with two consumers
stuck in `TRANSITIONING`, the decoder at the cutover LSN, and autovacuum and
the scheduler both waiting on buffer content. The broad `before` suite passed
2,179/2,180; its only failure was the window delete fixture reading three rows
instead of two. That fixture now uses the existing convergence helper without
changing its oracle. The comparison jobs now run after/light work first and
serialize the two full allocations, preventing the sensitive tests from
overlapping the opposite full suite. The validator rejected the run; it used
11 jobs, 229.633 execution minutes and 131.650 summed creation-to-start
minutes. Failed/cancelled experiment overhead is now 1,862.300 execution
minutes. No cost difference is reported.

The [serialized replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39433887308)
still failed both full allocations. The broad side passed 2,178/2,180 checks;
the JSON aggregate and placeholder-cache fixtures now wait for a completed
manual refresh. The bounded side passed 1,211/1,212; its auto-refresh property
test timed out waiting for a scheduler cycle during a 30-second inner wait
within the existing 90-second overall deadline. That inner wait now uses the
full remaining deadline, preserving the exact invariant checks. The serial
before-receipt case failed again on the broad side: consumers stayed in
`TRANSITIONING` at the cutover LSN while autovacuum and the scheduler waited on
buffer content. The receipt-table autovacuum setting is now disabled in this
controlled fixture; this diagnosis still needs hosted verification. The two
full jobs ran sequentially, so cross-allocation overlap was not the cause. The
invalid run used 11 jobs, 228.967 execution minutes and 60.733 summed
creation-to-start minutes. Failed/cancelled experiment overhead is now
2,091.267 execution minutes. No before/after cost difference is reported.

The next [replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39456096246)
passed the broad inventory 2,180/2,180. Its serial before-receipt case still
timed out after restart: the scheduler remained in `BufferContent` wait after
receipt-table autovacuum was disabled, so that fixture setting did not resolve
the cutover stall and has been removed. The bounded side passed 1,211/1,212;
`test_scheduler_resumes_after_watermark_unstuck` sampled its auto-refresh
baseline after the triggering insert, so it now captures `data_timestamp`
before the write and waits with the existing timestamp-aware helper. Because
the bounded suite stopped after that failure, it did not run its serial WAL
cases. The pair is invalid; it used 11 jobs, 209.950 execution minutes and
107.550 summed creation-to-start minutes. Failed/cancelled experiment overhead
is now 2,301.217 execution minutes. No cost difference is reported.

The [next replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39548295282)
passed both integration allocations and all six light shards. The baseline
broad suite passed 2,178/2,180; its GUC aggregate fixture missed the completed
manual refresh, and the unchanged-upstream baseline asserted transaction
identity even though no upstream changes existed. The bounded allocation
passed 1,211/1,212; both allocations reproduced the before-receipt WAL stall
after an extra pre-witness restart, with both consumers stuck in
`TRANSITIONING` at the cutover LSN. The fixture now keeps WAL steady until the
actual crash witness, waits for every dependency to reach the requested CDC
mode, and the two broad-only assertions now match their intended invariants.
The recovery repetition passed 10/10 on both sides. This invalid pair used
11 jobs, 220.550 execution minutes and 107.250 summed creation-to-start
minutes. Failed/cancelled experiment overhead is now 2,521.767 execution
minutes. No cost difference is reported.

The [next paired replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39564224459)
passed integration and all six light allocations. The broad baseline full suite
passed 2,177/2,180: the backward-compatibility and CTE cascade count checks
failed, and the WAL semantic-control fixture timed out before its replay
barrier. The bounded full allocation passed 1,211/1,212; only
`test_scheduler_unchanged_upstream_baseline_preserves_counts` failed while
waiting for its scheduled sibling refresh. Its 60-second wait was too short
under parallel full-suite load and is now 120 seconds; the scheduler and exact
result assertions remain. Recovery repetition passed 10/10 on both sides.
The invalid pair used 11 jobs, 223.533 execution minutes and 257.817 summed
creation-to-start minutes. Its full allocation jobs took 80.417 minutes before
and 41.800 minutes after, but the unequal suites and failed correctness checks
make this unsuitable as a cost comparison. Failed/cancelled experiment
overhead is now 2,745.300 execution minutes.

The [next paired replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39592595933)
passed integration, all six light allocations and the 2,180-test broad baseline
suite, including isolated refresh atomicity and ten recovery repetitions. The
bounded full suite passed 1,211/1,212; its sole failure,
`test_wal_trigger_fallback_received_receipt_requires_rebaseline`, timed out
waiting for the `before_replay` barrier while the scheduler was in
`TRANSITIONING` at the cutover LSN and waiting on `BufferContent`. The
unchanged-upstream scheduler case now passed with its 120-second wait. All
seven WAL receipt-recovery tests that use advisory-lock witnesses are now
removed from the parallel invocation and retained in the serial one-thread
step on both allocations. This pair remains invalid. It used 11 jobs, 215.650
execution minutes and 224.867 summed creation-to-start minutes. The full jobs
took 62.450 minutes before and 43.817 minutes after; the failed, unequal runs
are not a cost comparison. Failed/cancelled experiment overhead is now
2,960.950 execution minutes.

The [next matched replay](https://github.com/trickle-labs/pg-trickle/actions/runs/39616553797)
passed both integration checks and all six light shards. Its broad baseline
full suite ran 2,174 tests: 2,172 passed and two failed. The D+I insert oracle
found one missing row, and `test_v107_auto_wal_transition_captures_changes`
timed out with capture still in `TRIGGER` instead of `WAL`. The bounded full
suite ran 1,206 tests: 1,205 passed and
`test_lsn_manual_refresh_fixed_snapshots_preserve_frontier` failed with a
serialization error during a concurrent refresh. The separately isolated
atomicity suite passed 12/12, the eight serial WAL/RLS cases passed 8/8, and
recovery repetition passed 10/10 on both allocations. All three newly exposed
parallel-load cases are retained in the one-thread step for the next replay.
This pair used 11 jobs, 219.600 execution minutes and 319.717 summed
creation-to-start minutes; its full jobs took 65.683 minutes before and
46.400 after. Failed suites make it an invalid cost comparison. Failed and
cancelled experiment overhead is now 3,180.550 execution minutes. Do not
report a speedup from it.

The repaired replay [run `39729948300`](https://github.com/trickle-labs/pg-trickle/actions/runs/39729948300)
passed the producer/source guard, both integration allocations and all six
light shards. The broad full suite passed 2,168/2,168 (151 skipped); the
bounded full suite passed 1,200/1,200 (47 skipped); isolated atomicity passed
12/12; recovery repetition passed 10/10 on both sides. The serial WAL/RLS
phase passed 15/16 on each side: after restart, the before-receipt witness
timed out with the dependency back in `TRANSITIONING`, the slot at cutover,
and scheduler/autovacuum waiting on buffer content. The catalog-only
post-restart `WAL` check did not prove the scheduler had resumed decoding. The
fixture now waits for a separate, acknowledged readiness receipt before
arming the target barrier. Both full allocations failed the serial witness,
so the pair is invalid and no cost difference is reported. Artifacts are
retained under `target/ci1188-comparison/run-39729948300/`.

The next repaired replay [run `39747899962`](https://github.com/trickle-labs/pg-trickle/actions/runs/39747899962)
passed the producer/source guard, both integration allocations and all six
light shards. Its before broad inventory passed 2,166/2,168; the two failures
were `test_lateral_multiple_refreshes_converge` (an exact row-count lag after
manual refresh) and `test_scheduler_clock_auto_cron_expires_without_writes`
(the 30-second due-time witness expired). Its after bounded inventory passed
1,200/1,200 (47 skipped), and isolated atomicity passed 12/12. The serial WAL
phase still failed 1/16 on both sides: the before-receipt witness timed out
with the dependency in `TRANSITIONING`, the slot at cutover, and the scheduler
and autovacuum waiting on buffer content. Recovery repetition failed on five
of ten before attempts and one of ten after attempts: the same failpoint test
observed `effective_refresh_mode = NO_DATA` where it expected `DIFFERENTIAL`.
The pair is invalid; do not report a cost difference. Source,
package and workload-image identities matched. Hosted runner image revisions
and kernels differed and are retained as host variability. Artifacts and
identity records are under `target/ci1188-comparison/run-39747899962/`.

The follow-up fixture repair makes the initial DVM refresh require a completed
manual history row, keeps autovacuum off the ephemeral receipt table while
testing its lock witness, makes the three lateral refreshes wait for exact
convergence, and allows 90 seconds for scheduler due-time witnesses. These
changes preserve the result assertions. The WAL change still needs hosted
verification; disabling autovacuum is a fixture-isolation hypothesis based
on both failure snapshots showing the scheduler and autovacuum blocked on
buffer content. The next paired run freezes these repairs at
`863eb42f0343c3f0610e7ca92036c840ccd8b586`; later documentation and workflow
guard commits must leave that source/test tree unchanged.

After saving the completed run/jobs JSON above, download only the replay
evidence (the shared image archive is not needed for the report):

```bash
gh run download RUN_ID --pattern 'allocation-before-*' --pattern 'allocation-after-*' --dir /tmp/ci-allocation-RUN_ID
python3 scripts/compare_ci_allocations.py /tmp/ci-run.json /tmp/ci-jobs.json /tmp/ci-allocation-RUN_ID
```

## Verification record (2026-10-18)

The local probes used a freshly rebuilt x86-64 PostgreSQL 18.6 image and the
same extension library in the light harness. Production Rust and SQL were
unchanged. The probes informed the final allocation; they are not hosted
runner performance measurements.

| Check | Observed result |
|---|---|
| Format, lint, actionlint, release/candidate static contract | Passed; lint had zero warnings |
| DVM components | 67 passed across ten targets |
| Script tests | 31 passed |
| Light inventory | 1493 passed; no failed attempts |
| Original 84-target full probe | 944 passed, one WAL recovery case failed |
| 67 candidate full-harness duplicates | 1205 passed with two retries; the replay led to retaining 16 worker-sensitive targets in the final 100-target full allocation |
| Isolated refresh-atomicity phase | All 12 passed serially with retries disabled |
| Path and artifact placement | 26 matching-library path cases and all three real-artifact consumer layouts passed; downloaded library digests matched and cached leftovers were removed |
| Hosted ready-PR execution | Passed at `b3855f1a` on 2026-10-19: full suite 1214/1214, isolated atomicity 12/12, ten recovery repetitions, all three light shards and `PR correctness` |
| Controlled before/after timings | Open; the historical baseline predates #1189 and is not a matched comparison |

The full-harness DAG schedule-change probe reported an extra stale `d` group
in `ops_l1`. A controlled source-writer lock now reproduces exactly that
extra `d = 99` row: the one-shot manual refresh completed a held-back window
before its pending delete was consumed. DAG operations and cascade fixtures
now share the bounded exact-convergence helper. The schedule-change regression
pauses scheduling and releases its writer only after witnessing the completed
held-back attempt and stale group; manual refresh must then remove the group
at all three layers. The final source-row assertions remain unchanged.
The other retry was Docker port discovery and passed an isolated no-retry run.

`test_wal_trigger_fallback_undecoded_commit_requires_rebaseline` failed in the
full probe and again in a separate no-retry run: the observed pending receipt
state after restart was `true`, while the witnessed phase required `false`.
That check remains pre-merge. The recovery fixture now uses an immediate
SIGKILL followed by a start of the same container: `docker restart --time 0`
first signals shutdown, which can release the barrier backend before the
decoder stops. Recovery checks also wait for the separately committed receipt
acknowledgement after data convergence. All 14 WAL recovery checks passed with
retries disabled after these fixture fixes.

The later 1,210-check full sweep passed 1,207 checks and exposed three failures:
the WAL crash boundary above, an RLS/WAL mode assertion, and Docker port
discovery before a refresh test could start. The RLS fixture now drains cutover
work and establishes its baseline before testing differential mutations; it
passed three independent runs without retries. The Docker setup case passed
separately. The hosted getting-started failure was traced to a refresh helper
that treated a NOTICE-only skip as completion; its lock regression and all 15
getting-started checks passed in both full and light harnesses after repair.
Production recovery behavior and data assertions are unchanged. The local
sweep with failed attempts remains **not green**. Subsequent hosted verification
at `b3855f1a` passed all selected checks without automatic full-suite retries;
it is separate evidence and does not erase the earlier failures.

Later hosted runs exposed cascade delete and multi-level DML assertions that
assumed every completed manual refresh had consumed the latest changes.
Controlled writer locks reproduced both stale results despite completed manual
attempts: the documented writer holdback can defer their source windows.
Cascade fixtures now manually refresh each layer until the existing exact
schema/multiset oracle matches its defining query, with a 90-second deadline;
schema and comparator errors fail immediately. The multi-level DML regression
pauses scheduling, witnesses a completed held-back attempt, then releases its
writer and requires L1 to converge while L2 remains stale before the next DML.
All original final assertions remain. All 19 cascade checks passed without
test retries after this correction.

The broader follow-up sweep also exposed a recovery negative control whose
one-second statement timeout could expire while it prepared the wrong-PID
cancellation. The control now uses witnessed lock barriers, verifies that the
wrong backend really was cancelled, and requires the untouched target to finish
successfully after releasing its blocker. Timed failure tests retain their
SQLSTATE and cleanup assertions, with ten-second faults occurring after the
five-second witness deadline. All 14 locally eligible recovery checks passed
without retries after these changes.

The LSN transition check also compared a live pending-receipt count before and
after rejected input while decoding continued. It now pins the initial receipt
ID boundary, waits for that cohort to be acknowledged, and compares the same
cohort after rejection. New bookkeeping receipts remain outside the protected
cohort. All 11 LSN contract checks passed without retries after this repair.

The next matched allocation replay, hosted run `39772191763` at comparison SHA
`58363734`, passed the producer, both integration jobs, and all six light
shards, but both full jobs failed, so the pair is invalid and has no usable
cost comparison. The before broad inventory passed 2,167/2,168; the nested
view test observed two rows instead of three. Its lateral convergence and
scheduler due-time tests passed. The before isolated WAL phase passed 15/16:
the pre-receipt crash-boundary test timed out after 196.6 seconds. The
dependency was `TRANSITIONING` with no slot or cutover recorded after the
readiness receipt had been acknowledged; disabling autovacuum on the ephemeral
receipt table did not remove the stall. Before recovery repetitions passed
9/10, with the same `NO_DATA` versus `DIFFERENTIAL` assertion as prior runs.
The after bounded inventory passed 1,199/1,200; the third refresh unexpectedly
succeeded in `test_consecutive_errors_tracked_and_reset`. After recovery
repetitions passed 10/10. Source, package, workload image, Rust, nextest, and
PostgreSQL identities matched; the hosted runner image revision and kernel
differed. The validator rejected the run because both full jobs failed. Full
logs, identity records, and validator inputs are retained under
`target/ci1188-comparison/run-39772191763/`.

---

## PR Critical-Path Latency, Runner Queueing & Test Reporting Audit (`#1524`)

This section records the baseline measurements, root causes, structural
mitigations, immutable JUnit reporting design, isolated runner architecture,
and shared SLO gap analysis implemented for issue `#1524`.

### Measurement Methodology & Extended Telemetry

`scripts/ci_run_metrics.py` was extended to evaluate pull requests across both
[ci.yml](.github/workflows/ci.yml) and all companion PR workflows triggered on
the same head SHA, separating time along three orthogonal dimensions:

1. **Dependency eligibility & DAG critical path**: Parses `needs:` graphs from
   `.github/workflows/*.yml` via `parse_workflow_dag()` (with start-before-finish
   fallback inference when a run omits workflow definitions), computing each
   job's `eligible_at` (max `completed_at` of upstream dependencies, or
   `created_at` for root jobs), **orchestration release delay** (`max(0, job.created_at - eligible_at)`),
   **runner queue wait** (`max(0, job.started_at - job.created_at)`), and
   **execution duration** (`job.completed_at - job.started_at`).
2. **Cohort accounting (`summarize_pr`, `summarize_cohort`)**: Includes both
   green PRs and failed/cancelled PR attempts so failures and concurrency
   cancellations cannot bias latency downward. Reports median, nearest-rank p90,
   earliest actionable failure (`first_actionable_failure`), summed runner wait,
   runner-minutes by label (`ubuntu-latest`, `ubuntu-24.04`, `ubuntu-24.04-arm`,
   `windows-2022`), and failed/cancelled `wasted_runner_minutes`.
3. **Sample limitation**: Baseline measurements below cover `n=14` recent PR
   head commits sampled before these edits (7 sensitive, 4 ordinary runtime,
   3 docs/non-runtime) under shared GitHub-hosted runner contention. Post-edit
   hosted PR cohorts cannot be measured until this branch runs on GitHub
   Actions; projected reductions and residual bottlenecks are called out
   explicitly.

### Baseline Measurements (Before `#1524` Changes)

| Cohort | Samples (Green / Fail+Cancel) | CI Wall Median | CI Wall p90 | Full PR Wall Median | Full PR Wall p90 | Total Runner-Min Median / p90 | First Actionable Failure Median |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Ordinary runtime PRs | 4 (2 / 2) | 82.75m | 142.58m | 82.75m | 142.58m | 231.89m / 239.49m | 35.13m |
| Sensitive runtime PRs | 7 (3 / 4) | 90.40m | 267.05m | 90.40m | 267.05m | 261.98m / 322.47m | 53.08m |
| Docs / non-runtime PRs | 3 (3 / 0) | 21.83m | 32.70m | 25.80m | 33.10m | 25.45m / 28.58m | — |

Per-head baseline observations (every run retains its full companion workflow set):

- **Ordinary runtime (`6ed73af7`, `27a36d38`, `09246eaa`, `c0a81b5c`)**:
  - `6ed73af7` (green): PR wall `78.83m`, total runner `236.00m` (`151.85m` CI + `84.15m` companion, 27 jobs, `sum_wait=307.27m`), CI critical path `orch=4.42m`, `wait=39.50m`, `exec=34.92m` ([CI 46577445185](https://github.com/trickle-labs/pg-trickle/actions/runs/46577445185)).
  - `27a36d38` (green): PR wall `142.58m`, total runner `239.49m` (`158.05m` CI + `81.43m` companion, 27 jobs, `sum_wait=637.87m`), CI critical path `orch=16.93m`, `wait=107.78m`, `exec=17.87m` ([CI 46499314913](https://github.com/trickle-labs/pg-trickle/actions/runs/46499314913)).
  - `09246eaa` (failed): PR wall `86.67m`, total runner `227.79m` (`148.50m` wasted), first failure at `69.17m` in `Sensitive E2E gate (2/2)` ([CI 46514106751](https://github.com/trickle-labs/pg-trickle/actions/runs/46514106751)).
  - `c0a81b5c` (failed fast): PR wall `25.65m` (`CI 46569106649` failed in `19.85m` after `19.27m` queue wait and `0.57m` execution; companion `Fuzz smoke (A42-16)` gave the earliest failure at `1.08m`, while S1 ARM64 still ran `25.35m`).
- **Sensitive runtime (`a892f47b`, `c4cd19d6`, `d1c50836`, `e4387d14`, `d41a1365`, `22adcbdf`, `2b3cb693`)**:
  - `a892f47b` (green extreme queue burst): PR wall `267.05m` (`4h 27m`), `257.52m` total runner across 28 active jobs, `sum_wait=1,469.50m`, CI critical path `orch=61.63m`, `wait=175.82m`, `exec=29.60m` ([CI 46307973210](https://github.com/trickle-labs/pg-trickle/actions/runs/46307973210)). Notice that **execution accounted for only `29.60m` (11.1%) of the `267.05m` wall clock**.
  - `c4cd19d6` (green): PR wall `90.40m`, `261.98m` runner across 29 jobs, CI critical path `orch=0.03m`, `wait=67.87m`, `exec=22.50m` ([CI 46333865054](https://github.com/trickle-labs/pg-trickle/actions/runs/46333865054)).
  - `d1c50836`, `e4387d14`, `d41a1365`, `22adcbdf`, `2b3cb693`: CI wall `40.65m` to `162.03m`; across all 4 failed runs (`d1c50836`, `d41a1365`, `22adcbdf`, `2b3cb693`), `S1 exact-image qualification` failed at `48.38m`–`56.70m` (median `53.08m`), contributing `410.30m` total failed/wasted runner-minutes across the 7-run cohort.
- **Docs / non-runtime (`cc98312a`, `e8349822`, `e4fe205d`)**:
  - Even when runtime CI suites were skipped (`CI` ran only 3 jobs for `2.95m`–`3.83m` runner-minutes), PRs took `10.77m` ([CI 45825816587](https://github.com/trickle-labs/pg-trickle/actions/runs/45825816587)), `25.80m` ([CI 46513678254](https://github.com/trickle-labs/pg-trickle/actions/runs/46513678254)), and `33.10m` ([CI 45829199435](https://github.com/trickle-labs/pg-trickle/actions/runs/45829199435)) because (a) shared `ubuntu-latest` queues delayed the 3 tiny CI jobs by `5.95m`–`30.55m` and (b) companion `pgvector compatibility` (`pgvector-conformance.yml`, ~19m–25m runner-minutes across 2 jobs) runs on every `pull_request` regardless of paths changed.

### Root Causes of Queue Contention & Waste

1. **Runner queue saturation is 64%–89% of PR wall time**: Even without changing test count, a single sensitive PR spans `28`–`31` active runner jobs across `CI` and up to 9 companion workflows simultaneously (`ubuntu-latest`, `ubuntu-24.04-arm`, `windows-2022`, `ubuntu-24.04`). When multiple PRs, `push`, or scheduled workflows overlap, GitHub-hosted concurrency limits serialize job dispatch (for example, `a892f47b` accumulated `1,469.50m` summed queue wait across 28 jobs, including `61.63m` orchestration release delay before `release-qualification-contract` even queued).
2. **Small standalone jobs amplify queue boundaries**: Three tiny CI jobs consumed minimal execution time while paying full queue wait, checkout, and setup overhead:
   - `Upgrade completeness`: `1.13m`–`1.48m` execution vs `7.50m`–`67.62m` queue wait.
   - `OpenTelemetry Collector contract`: `0.20m`–`0.32m` execution vs `2.65m`–`34.30m` queue wait.
   - `Published v0.108.3 SUM/AVG upgrade`: `0.63m`–`0.68m` execution vs `5.33m`–`51.22m` queue wait.
3. **Missing PR cancellation on companion workflows**: Across the most recent 400 workflow runs sampled before this change, `CI` cancelled `18/37` superseded PR runs and `S1 exact-image qualification` cancelled `13/36`, whereas `pgvector compatibility` (`0/36` cancelled), `Live RAG fixture` (`0/13` cancelled), and `Security audit` lacked `concurrency:` groups with `cancel-in-progress: true`, running every superseded push to completion.
4. **Cold / re-compiled builds outside cached paths**: `Package light E2E extension` took `4m04s`–`4m52s` per PR just in packaging after setup, and `S1` ARM64 qualification consistently took `46.6m`–`51.4m`.

### Structural Consolidations & Queue Reductions Implemented

- **Added missing PR `concurrency:` auto-cancellation** (`cancel-in-progress: ${{ github.event_name == 'pull_request' }}` or PR ref group) to [pgvector-conformance.yml](.github/workflows/pgvector-conformance.yml), [live-rag-fixture.yml](.github/workflows/live-rag-fixture.yml), and [security.yml](.github/workflows/security.yml) so force-pushes and rapid stacked commits cancel stale companion runs alongside `CI` and `S1`.
- **Consolidated 3 small standalone CI jobs without altering test or proof invariants**:
  - `upgrade-check` and `otel-collector-contract` now run as dedicated pre-Verus steps inside `release-qualification-contract` in [ci.yml](.github/workflows/ci.yml) (placed strictly before `Pull pinned Verus image`, preserving every `scripts/check_lsn_verification.py` invariant).
  - `legacy-aggregate-upgrade` now runs inside `release-evidence-runtime` right after downloading `light-e2e-package`, reusing the exact checked-out runner, Docker daemon, and downloaded extension package instead of queuing a separate runner and Docker pull.
  - Updated `pr-correctness` `needs:` (`12` required upstream jobs across the 30-job CI workflow) and [scripts/check_ci_results.py](scripts/check_ci_results.py), preserving the single aggregate merge verdict `PR correctness` and zero-weakening gate semantics.

### JUnit Overwrite Root Cause & Immutable Per-Invocation Test Reporting

**Audit findings**:

1. **Silent overwrite inside `cargo nextest`**: [`.config/nextest.toml`](.config/nextest.toml) configures `[profile.ci] junit = { path = "junit.xml" }`, so every `cargo nextest run` invocation overwrites `target/nextest/ci/junit.xml`. Multi-invocation jobs therefore lost all earlier phases when `dorny/test-reporter` uploaded `target/nextest/ci/junit.xml`:
   - In [CI 46333865054](https://github.com/trickle-labs/pg-trickle/actions/runs/46333865054), `Integration tests` executed 12 nextest/cargo invocations (`132+36+8+8+5+2+3+2+7+9+9+2 = 223` test executions), yet the uploaded JUnit file contained only `2` tests from the final `e2e_cdc_wait_tests` invocation.
   - In the same run, `Sensitive E2E gate (2/2)` ran 10 invocations (`674+9+12+10+34+4+28+5+34+8 = 818` test executions), yet JUnit reported only the final `8` tests (`100%` of earlier tests silently dropped).
   - `Sensitive E2E gate (1/2)` ended with a 2-attempt repetition script (`e2e_failure_recovery_tests`), overwriting attempt 1 and ending with `13` tests.
2. **Silent zero-report on `cargo test` jobs**: `Unit tests (PR gate)` ran `cargo test --lib` (`2,741` tests) plus `ci_pr_suite.py --pure` (`19` tests), producing no JUnit XML at all (`action-junit-report` reported `No test results found!`).

**Immutable reporting solution (`scripts/ci_test_reports.py`)**:

- `init --dir ... --job ... --nextest-junit target/nextest/ci/junit.xml --clean` clears any stale cached `junit.xml` and binds `manifest.json` to `(commit_sha, run_id, run_attempt, job_name)`.
- `exec-nextest` deletes any prior shared `junit.xml`, executes the command, computes SHA-256 of the produced XML, parses `<flakyFailure>` / `<flakyError>` / `<rerunFailure>` / `<rerunError>` retry elements, and atomically archives both `<seq>-<label>-<uid>.junit.xml` and `.meta.json` using exclusive creation (`open(..., "xb")` / `O_CREAT | O_EXCL`), then unlinks the shared `junit.xml` path.
- `exec-cargo-test` captures `cargo test` output (handling multi-line `--nocapture` results and ` - should panic` test suffixes), converts cases into JUnit XML, and cross-checks parsed `(passed, failed, skipped)` counts against `cargo test`'s `test result:` summary lines (failing closed on mismatch). Note: intentionally negative mutant checks (`scripts/check_join_sql_control.py`) set `PGT_TEST_REPORT_EXCLUDE=1` so injected mutant failures stay in `join-sql-control.json` without poisoning job JUnit totals.
- `aggregate` validates every invocation record and archive against the manifest (failing closed on missing files, SHA-256 mismatch, stale commit/`run_id`/`run_attempt`, orphan XMLs, zero-test invocations unless opted in, non-zero exit without failure evidence, duplicate invocation IDs/sequences/cases, or missing required labels/targets/cases) and emits both an aggregated JUnit XML (`[seq:label] <testsuite>` prefixes preserving all invocations and retry attempts separately) and a machine-readable `aggregated-summary.json`.
- Wired across [run_unit_tests.sh](scripts/run_unit_tests.sh), [run_dvm_integration_tests.sh](scripts/run_dvm_integration_tests.sh), [run_e2e_tests.sh](scripts/run_e2e_tests.sh), [run_light_e2e_tests.sh](scripts/run_light_e2e_tests.sh), [run_failure_recovery_repetition.sh](scripts/run_failure_recovery_repetition.sh), [run_sqlancer.sh](scripts/run_sqlancer.sh), [ci_pr_suite.py](scripts/ci_pr_suite.py), [ci.yml](.github/workflows/ci.yml), and [sqlancer.yml](.github/workflows/sqlancer.yml). Verified by unit/negative-control tests in [test_ci_test_reports.py](scripts/test_ci_test_reports.py) and live local aggregation of `run_unit_tests.sh pg18` (`2,741` tests) + `ci_pr_suite.py --pure` (`19` tests).

### Isolated Self-Hosted / Higher-Capacity Runner Proposal

Because `64%`–`89%` of baseline PR wall time sits in GitHub-hosted shared runner queues and ARM64 S1 qualification (`46m`–`51m` single-job runtime), hitting the shared PR SLO targets requires dedicated capacity without widening trust boundaries for untrusted `pull_request` code:

1. **Ephemeral per-job isolation (required for fork/untrusted PRs)**: Run actions-runner-controller (ARC) or Firecracker/microVM runners on dedicated cloud nodes where each job receives a freshly booted VM/container that is destroyed unconditionally at job completion.
2. **Credential & network segmentation**: Separate runner pools and OS networks for `pull_request` jobs vs. release/deploy/signing workflows (`push` / tags / environments); mount zero persistent cloud credentials, signing keys, SSH keys, or internal control-plane endpoints on PR runners.
3. **Cache & container-layer hygiene**: Never share writable Cargo `target/` directories or host Docker sockets across unreviewed PRs and trusted `main` builds; hydrate PR runners from **read-only**, digest-pinned base toolchains and release-candidate/Docker layer mirrors (`ghcr.io` immutable digests) built only from `main`. Keep per-PR intermediate packages (like `light-e2e-package`) bound by exact git SHA via GitHub Artifacts or short-lived content-addressed storage.
4. **Tiered runner sizing**: Route heavy parallel Rust + Testcontainers/Docker shards (`e2e-tests`, `e2e-sensitive-gate`, `s1-qualification`) onto 8–16 vCPU ephemeral nodes (cut compile + container startup overhead without adding shard count) while keeping fast contract/lint jobs (`ubuntu-latest` / small 2–4 vCPU runners) in a non-contended pool so first actionable feedback stays under 5 minutes.

### Shared SLO Evaluation & Residual Bottlenecks

| Shared PR SLO Target | Baseline Observed | After `#1524` Status & Residual Bottleneck |
| --- | --- | --- |
| First actionable feedback `<= 5 min` | `53.08m` sensitive med; `35.13m` ordinary med (`1.08m` fast fuzz failure on `c0a81b5c`) | **Partially mitigated locally, hosted residual remains**: Fast contract/lint jobs no longer share queue entries with the 3 removed small jobs, and superseded companion runs cancel automatically, but `pull_request` queue contention on shared hosted runners (baseline `5.95m`–`72.35m` root wait) still threatens `<= 5m` without dedicated/ephemeral runners. |
| Ordinary PRs `<= 20 min` med / `<= 30 min` p90 | `82.75m` med / `142.58m` p90 (`CI` + PR wall) | **Residual bottleneck remains on hosted runners**: Even with zero queue wait, baseline critical-path execution is `17.87m`–`39.40m` (`Package light E2E` ~5m + `E2E` shards `12m`–`37m`), and companion `S1` qualification executes `46.6m`–`51.4m` (`#1525` policy trigger scope). Hosted runner queue spikes add `40m`–`175m`. |
| Sensitive PRs `<= 45 min` p90 | `90.40m` med / `267.05m` p90 | **Residual bottleneck remains**: Eliminating 3 standalone queue boundaries saves their extra runner slots and ~20–67m queued side-branch wait, and auto-cancelling stale companion runs frees capacity during bursts, but hosted queue spikes (`147m`–`175m` wait), `Checked LSN runtime` (`17.5m`–`24.1m`), `Sensitive E2E` shards (`23.7m`–`37.2m`), and ARM64 `S1` (`~48m`) still exceed `45m` until paired with fixture reuse (`#1527`), policy scoping (`#1525`), and isolated high-capacity runners. |
| Docs-only / non-runtime `<= 3 min` | `21.83m` CI med (`25.80m` PR med / `33.10m` PR p90) | **Explicit `#1525` residual blocker**: `pgvector compatibility` (`pgvector-conformance.yml`, `19.3m`–`24.9m` runner time, `12.8m`–`13.1m` execution + wait) triggers unconditionally on every `pull_request` (intentionally untouched here per `#1525` trigger-policy boundary), and hosted `ubuntu-latest` queues delayed 2-minute docs CI runs by `5.95m`–`30.55m`. |

## Safe Artifact & Fixture Reuse (`#1527`)

### Profiling Baseline (Head `f0ce0393`, CI Run `46680790530`)

Per-phase and per-invocation timing analysis of [CI 46680790530](https://github.com/trickle-labs/pg-trickle/actions/runs/46680790530) identified four dominant non-test bottlenecks:

1. **Per-file installation attestation (`scripts/release_install_attestation.py`)**: Executed two sequential `docker exec` invocations (`sha256sum` + `stat -c %s`) for each of the ~135 packaged files (~270 `docker exec` calls = **~31s per container start** in `lsn-candidate-runtime` and `release-evidence-runtime`).
2. **Duplicate release extension compilation**: `light-e2e-package` (`5.83m`), `e2e-sensitive-gate (1/2)` (`~4.7m` Docker build), and `e2e-sensitive-gate (2/2)` (`~4.6m` Docker build) compiled the identical `pg18` release extension three separate times.
3. **Per-test container restarts under `cargo nextest`**: Because `nextest` spawns one OS process per test, process-local `OnceCell` containers booted ~1,394 full E2E containers across `shard-1-parallel` (`826.7s` / `719` tests) + `shard-2-parallel` (`693.9s` / `675` tests) and ~223 Alpine containers in `Integration tests` (`7.82m` across 12 separate invocations, including 10 sequential `dvm_*` `cargo nextest run` commands). Furthermore, 62 tests in `e2e_partition_tests.rs` and several property/buffer/shared-buffer suites called `new_dedicated()` or `ALTER SYSTEM SET pg_trickle.enabled = false` despite needing only database-local `e2e::disable_scheduler(&db)`.
4. **Sequential per-row query round-trips in `test_cdc_compaction_matches_all_short_valid_row_histories`**: Issued 3,060 SQL queries in a `for` loop over all 1,530 generated row histories (`39.5s`–`69.6s`).

### Implemented Changes & Isolation Contracts

1. **Batched installation attestation (`scripts/release_install_attestation.py`)**:
   - Batches `stat -c "%s\t%F\t%n"` and `sha256sum` across up to 500 paths per `docker exec`, reducing ~270 container execs to **1** while still rejecting missing files, size/digest mismatches, and non-regular files (symlinks).
2. **Verified build-once/test-many (`scripts/candidate_provenance.py`, `tests/Dockerfile.e2e-from-package`, `tests/build_e2e_image.sh --from-package`)**:
   - `light-e2e-package` compiles once inside the Bookworm `pg_trickle_builder:pg18` image (`glibc <= 2.36`, PostgreSQL 18), preserving `needs: [release-qualification-contract]` (proof-before-package), emits `candidate-provenance.json`, and verifies exact git commit, ELF64 architecture, max `GLIBC_*` version (`<= 2.36`), PostgreSQL 18 major version, `pg_trickle.control`/SQL version match, feature flags (`pg18`, forbidding `e2e-unsafe-test-hooks`), `instrumentation == none` (backed by ELF `.dynsym` check), and per-file SHA-256 `payload_digest`.
   - `e2e-sensitive-gate` consumes that verified artifact via `./tests/build_e2e_image.sh --from-package` onto `runtime-base`, skipping duplicate Rust compilation without weakening ASan (`unsafe-boundary-asan`), shipping-image (`Dockerfile.ghcr`), or upgrade verification.
3. **Three explicit E2E isolation levels (`e2e::IsolationLevel`, `tests/e2e/mod.rs`, `tests/common/mod.rs`)**:
   - `SharedDatabase` (`E2eDb::new()`, `TestDb::new()`, `TestDb::with_catalog()`): clones a fresh per-test database from a single advisory-locked template database in a shared container (`--shared-container` / `PGT_FULL_E2E_PORT` / `PGT_INTEGRATION_PORT`), synchronously drops the database on `Drop` (including unwind after panic/failure), and fails closed if any SQL issues `ALTER SYSTEM` or `container_id()` / `reconnect_after_restart()`. `E2eDb::new_on_postgres_db()` automatically allocates an isolated dedicated container when `PGT_FULL_E2E_PORT` is active.
   - `DedicatedInstance` (`E2eDb::new_dedicated_instance()`, `E2eDb::new_bench()`, `E2eDb::new_with_output_delta_qualification_disabled()`, `TestDb::new_dedicated()`): dedicated PostgreSQL container for cluster-global GUCs (`ALTER SYSTEM`) or `docker logs`/`docker exec` tests.
   - `DedicatedRestartable` (`E2eDb::new_dedicated()`): dedicated container supporting container restarts, WAL crash/recovery, and custom postmaster startup options.
4. **DVM component batching & bulk query verification**:
   - `scripts/run_dvm_integration_tests.sh` batches all 10 `dvm_*` suites into a single `cargo nextest run` invocation over one shared `postgres:18.6-alpine` instance while keeping per-target JUnit reporting (`--require-target`).
   - `test_cdc_compaction_matches_all_short_valid_row_histories` replaces 3,060 sequential row queries with 2 bulk queries + identical in-memory per-history assertions.

### Negative Controls & Regression Guards

- `scripts/test_release_evidence.py`: verifies batched `installed_files()` runs in 1 `docker exec` and rejects symlinks, reordered hashes, and missing SHA separators.
- `scripts/test_candidate_provenance.py`: verifies ELF64 + provenance validation and rejects stale commits, tampered SQL/binaries, symlinks, GLIBC ceiling violations (`2.38 > 2.36`), architecture/PG mismatches, forbidden `e2e-unsafe-test-hooks`, and forged `instrumentation=none` manifests containing `__asan_init`.
- `tests/e2e_safety_tests.rs`, `tests/e2e_smoke_tests.rs`, and `tests/smoke_tests.rs`: verify `ALTER SYSTEM` SQL guard rejection, `container_id()` panic on `SharedDatabase`, cross-DB non-contamination, and database cleanup after panic unwind.
- `scripts/test_ci_pr_suite.py`: enforces proof-before-package, shared-container usage on parallel shard sweeps, isolated zero-retry runs on `SCHEDULER_ISOLATED` / atomicity / failure-recovery repetitions, and verdict completeness.

### Observed Hosted CI Impact (`46680790530` Baseline vs `46741044962` PR Head)

Comparing identical PR CI jobs on `main` ([46680790530](https://github.com/trickle-labs/pg-trickle/actions/runs/46680790530)) vs PR branch `ci/1527-safe-artifact-fixture-reuse` ([46741044962](https://github.com/trickle-labs/pg-trickle/actions/runs/46741044962)):

| Job / Phase | Baseline (`46680790530`) | After `#1527` (`46741044962`) | Delta | Notes |
|---|---:|---:|---:|---|
| **Total shared succeeded job time** | **12,508s (208.5m)** | **9,938s (165.6m)** | **-2,570s (-20.5%)** | Across all 15 matching PR CI jobs |
| `Checked LSN runtime against verified candidate package` | 1,542s (25.7m) | 603s (10.1m) | **-939s (-60.9%)** | Batched attestation + shared DB/package reuse (`receipt` 662s→169s, `cdc_image` 261s→43s, `full_lsn` 242s→78s) |
| `Release evidence runtime controls` | 825s (13.8m) | 469s (7.8m) | **-356s (-43.2%)** | `Prove package identity...` step 727s→374s |
| `Integration tests` | 469s (7.8m) | 303s (5.1m) | **-166s (-35.4%)** | Batched DVM suites 101s→30s (-70.3%); integration tests 216s→129s (-40.3%) |
| `Package light E2E extension` | 350s (5.8m) | 224s (3.7m) | **-126s (-36.0%)** | Bookworm `pg_trickle_builder:pg18` build-once + provenance verification (181s pack step) |
| `Light E2E tests (1/3)` | 539s (9.0m) | 402s (6.7m) | **-137s (-25.4%)** | Test step 476s→330s with shared template pre-seeding |
| `Light E2E tests (2/3)` | 520s (8.7m) | 397s (6.6m) | **-123s (-23.7%)** | Test step 442s→339s |
| `Light E2E tests (3/3)` | 618s (10.3m) | 396s (6.6m) | **-222s (-35.9%)** | Test step 549s→262s |
| `Unsafe boundary ASan qualification` | 1,259s (21.0m) | 1,006s (16.8m) | **-253s (-20.1%)** | Shared container reuse in non-restart E2E checks |
| `Shipping image upgrade` | 499s (8.3m) | 379s (6.3m) | **-120s (-24.0%)** | Full shipping image upgrade path preserved |
| `INTERSECT packaged semantic mutants` | 1,005s (16.8m) | 870s (14.5m) | **-135s (-13.4%)** | Packaged candidate verification preserved |
| `Sensitive E2E gate (1/2)` — E2E image build/assembly | 367s (33s+334s) | 25s | **-342s (-93.2%)** | Consumes verified `light-e2e-package` via `--from-package` |
| `Sensitive E2E gate (1/2)` — Total job wall | 2,238s (37.3m) | 2,212s (36.9m) | **-26s (-1.2%)** | `-342s` image savings offset by `+325s` single-container I/O contention (`Run bounded...` 1,640s→1,965s) |
| `Sensitive E2E gate (2/2)` — E2E image build/assembly | 356s (29s+327s) | 21s | **-335s (-94.1%)** | Consumes verified `light-e2e-package` via `--from-package` |
| `Sensitive E2E gate (2/2)` — Total job wall | 1,993s (33.2m) | 1,999s (33.3m) | **+6s (+0.3%)** | `-335s` image savings offset by `+351s` single-container I/O contention (`Run bounded...` 1,551s→1,902s) |

---

## Risk-Based PR Correctness vs. Production & Release Qualification (`#1525`)

This section documents the repository-wide workflow inventory, defect-to-gate
mapping, conservative trigger policies, scheduled/release fallbacks, historical
defect replays, and branch-protection findings implemented for issue `#1525`.

### 1. Complete Workflow Inventory & Guarantee Mapping (All 31 Workflows)

| Workflow | Triggers | Guarantee / Defect Protected | Production / Build / Test Paths | PR Trigger Policy (`#1525`) & Owner |
|---|---|---|---|---|
| [ci.yml](.github/workflows/ci.yml) (`release-qualification-contract`) | `pull_request` (w/ `paths-ignore` for `openwiki/**`, `**/AGENTS.md`), `push`, `schedule` (`0 3 * * *`), `workflow_dispatch` | Static security/privilege/SQL-builder/API/version/upgrade-script/monitoring contracts + pinned Verus LSN, receipt, aggregate-lifecycle, CDC-elision, join-plan, and identity-frame proofs | All PRs except `paths-ignore`; proof steps unconditional per `check_lsn_verification.py` | Unconditional on triggered PRs; proof-before-package unchanged |
| [ci.yml](.github/workflows/ci.yml) (`unit-tests`, `integration-tests`) | Same as above | Pure Rust unit suite + `pr_pure` DVM harness + Testcontainers catalog/extension/monitoring/resilience/DVM component suites + `check_join_sql_control.py` + `row_id_v2_vectors` | `.github/ci-paths.yml` `runtime \|\| harness` (fail-closed `**` minus explicit exclusions) | Runs on **all** runtime/harness PRs (including drafts) |
| [ci.yml](.github/workflows/ci.yml) (`light-e2e-package`, `light-e2e-tests` 1–3, `release-evidence-runtime`, `lsn-candidate-runtime`, `e2e-sensitive-gate` 1–2) | Same as above | Installed-extension light (91 targets), bounded full (100 targets), proof-bound LSN/receipt/lifecycle/CDC-elision/join/identity controls, and 2-pass failure-recovery repetition (`failure_recovery_changed`) | `runtime \|\| harness` + `!draft`; recovery repetition via `failure_recovery_changed` | Retained on **all** ready runtime PRs; 10-pass recovery runs daily at `03:00 UTC` |
| [ci.yml](.github/workflows/ci.yml) (`unsafe-boundary-asan`, `intersect-semantic-mutants`) | Same as above | AddressSanitizer probe of `unsafe` FFI/memory/SPI boundaries; packaged `INTERSECT` semantic mutant rejection | `unsafe_boundary_changed` / `intersect_mutants` in `.github/ci-paths.yml` + `!draft` | Unchanged conservative selection on ready PRs |
| [ci.yml](.github/workflows/ci.yml) (`windows-compile-gate`, `unit-tests-windows`, `unit-tests-macos`) | Ready PR (`windows-compile-gate`); `schedule`/`workflow_dispatch` (`unit-tests-*`) | Windows MSVC `pg_sys` bindgen width/type compatibility (e.g. `#1444` `src/hooks.rs`) & cross-OS lib check | `windows_compile_shared \|\| windows_compile_direct`: `src/**` (`!src/bin/**`), `verification/**`, `Cargo.*`, `build.rs`, `.cargo/**`, `sql/archive/**`, `scripts/gen_test_schema.py`, CI/policy | Skips test-only, non-archive SQL, docs, and benchmark PRs; `unit-tests-windows` (blocking) runs daily `03:00 UTC` |
| [ci.yml](.github/workflows/ci.yml) (`shipping-image-upgrade`) | Ready PR, `push` (`shipping`), `schedule` (`0 3 * * *`), `workflow_dispatch` | `Dockerfile.ghcr` multi-stage build, `docker/pg_trickle-defaults.conf` GUCs, initdb bootstrap, `0.107.0 -> 0.108.2` upgrade | `shipping \|\| shipping_upgrade_shared \|\| shipping_upgrade_direct`: `Dockerfile.ghcr`, `.dockerignore`, `docker/`, `Cargo.*`, `pg_trickle.control`, `verification/**`, `sql/**`, `src/{lib.rs,config,api,catalog.rs,hooks.rs,shmem.rs,version.rs,cdc,scheduler,refresh,dvm/{mod,diff,parser,planner,row_id*,schema,snapshot}}`, CI/policy | Skips pure test, CI-script, docs, and isolated DVM-operator PRs; runs unconditionally daily `03:00 UTC` + `push` (`shipping`) |
| [ci.yml](.github/workflows/ci.yml) (`release-evidence-runtime` step `Qualify published-source aggregate upgrade`) | Ready PR, `schedule` (`0 3 * * *`), `workflow_dispatch` | Live upgrade from published `v0.108.3` package (`SUM/AVG` state repair `#1420`, pgvector `0.8.7` index/sub, retention, WAL slot retirement `#1513`, v106 output delta cursors) | `published_upgrade_shared \|\| published_upgrade_direct`: `src/**` (`!src/bin/**`), `sql/**`, `Cargo.*`, `pg_trickle.control`, `build.rs`, `verification/**`, `scripts/{qualify_live_package_upgrade.sh,release_install_attestation.py,candidate_provenance.py,gen_test_schema.py,pg_stub.c}`, CI/policy | Skips pure test/CI-script PRs; fixed so nightly `03:00 UTC` and `workflow_dispatch` always run it |
| [ci.yml](.github/workflows/ci.yml) (`e2e-smoke`, `e2e-tests`, `upgrade-e2e-*`, `production-recovery-qualification`, `pgbench-v087`, `bench-regression`, `benchmarks`, `dag-bench-*`, `dbt-*`, `cnpg-smoke-test`) | `push` (`e2e-smoke`, `benchmarks` on `benchmarks/runtime`, `dbt-getting-started`), `schedule` (`0 3 * * *`), `workflow_dispatch` | Full 161+ E2E sequential/parallel matrix, TPC-H correctness, `0.106.1+` upgrade pairs, 10-pass recovery, pgbench, Criterion regression, dbt 1.9/1.10, CNPG kind cluster | Full repo checkout on `push`/`schedule`/`workflow_dispatch` | Nightly/push/manual tiers; `ci-allocation-comparison.yml` is `workflow_call`-only for controlled replays |
| [pgvector-conformance.yml](.github/workflows/pgvector-conformance.yml) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`, `converted_to_draft`), `schedule` (`0 4 * * *`), `workflow_dispatch` | Compatibility across pinned upstream `pgvector` `0.8.7` & `1.0.0` (centroid numerics, ANN worker/supervisor, HNSW/halfvec/sparsevec, subscriptions, hybrid/RAG, ignored 384-D drift) | `pgvector_shared \|\| pgvector_direct` in `.github/ci-paths.yml`: **all** `src/**` (`!src/bin/**`), `sql/**`, `pg_trickle.control`, `Cargo.*`, `build.rs`, `.cargo/**`, `verification/**`, `.dockerignore`, `benchmarks/pgvector/**` (`!results/**`), `tests/e2e_pgvector*.rs`, `tests/{e2e,common,fixtures/pgvector*,Dockerfile.e2e*,build_e2e*.sh}`, `scripts/{run_e2e_tests.sh,gen_test_schema.py,pg_stub.c,ann_*,check_ann_*,generate_pgvector_evidence_matrix.py,check_vector_aggregate_benchmark.py,ci_test_reports.py,check_ci_results.py}`, CI/policy | Skips drafts, docs-only, S1-only, dbt, monitoring, and non-pgvector test/script PRs; fast `select` + fail-closed `pgvector compatibility verdict`; nightly `04:00 UTC` covers both versions unconditionally |
| [s1-qualification.yml](.github/workflows/s1-qualification.yml) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`, `converted_to_draft`), `workflow_dispatch`, `workflow_call` | R53 joint-stack admission rate (temporary `#1486` `>=35/min` PR floor, `>=40/min` release floor, `60/min` target), 300/300 admissions, 1,200/300 vectors, zero future receipts, due latency, storage/memory, MDM grants/JIT | `benchmarks/s1/**`, `src/**`, `sql/**`, `verification/**`, `benches/**`, `scripts/gen_test_schema.py`, `Cargo.*`, `build.rs`, `pg_trickle.control`, `.cargo/**`, `s1-qualification.yml`, `!**/*.md` | **Current code/SQL trigger, workload, thresholds, and cadence retained without alteration** (`!**/*.md` added to avoid ARM64 runs on markdown-only edits); ready PRs only (`!draft`) |
| [live-rag-fixture.yml](.github/workflows/live-rag-fixture.yml) | `pull_request` (`opened`, `synchronize`, `reopened`, `ready_for_review`, `converted_to_draft`), `workflow_dispatch` | Live 384-D & 1536-D RAG revision convergence and stale-result exclusion (`pgvector 0.8.7`) | `benchmarks/pgvector/**`, `tests/e2e_pgvector_revision_tests.rs`, `tests/fixtures/pgvector_revision_pipeline.sql`, workflow | Added `!draft` guard and `ready_for_review`/`converted_to_draft` events |
| [lint.yml](.github/workflows/lint.yml) | `push`, `pull_request` | `cargo fmt`, `cargo clippy -D warnings`, `check_sql_builder.sh`, `check_fuzz_targets.py` | Rust/test/archive-SQL/build inputs (`!tests/release/**`, `!**/*.md`) | Fast PR & draft check |
| [fuzz-smoke.yml](.github/workflows/fuzz-smoke.yml) | Ready PR, `schedule` (`0 8 * * *`), `workflow_dispatch` | Corpus replay (`fuzz/`) on `src/**/*.rs` changes | `fuzz/**`, `src/**/*.rs`, workflow (`!**/AGENTS.md`) | Ready PRs + daily `08:00 UTC` |
| [docs-drift.yml](.github/workflows/docs-drift.yml), [dependency-policy.yml](.github/workflows/dependency-policy.yml), [security.yml](.github/workflows/security.yml), [semgrep.yml](.github/workflows/semgrep.yml), [unsafe-inventory.yml](.github/workflows/unsafe-inventory.yml), [secret-scan.yml](.github/workflows/secret-scan.yml) | `push`, `pull_request`, weekly `schedule`, `workflow_dispatch` | Doc/catalog sync, `cargo-deny`, `cargo-audit`, Semgrep SAST, `.unsafe-baseline`, Gitleaks | Subsystem-scoped `paths:` (except `secret-scan.yml` uses `paths-ignore`) | Retained unchanged |
| [pg-react-1198-joint-audit.yml](.github/workflows/pg-react-1198-joint-audit.yml) | `pull_request` (PR `#1199` only) | Pinned `pg-react`/`pg-mdm` joint audit for `#1198` | Runtime/SQL/conformance paths, gated by `pull_request.number == 1199` | Retained unchanged |
| [stability-tests.yml](.github/workflows/stability-tests.yml) | `pull_request` (`tests/e2e_soak_tests.rs`), `schedule` (`0 16 * * *`), `workflow_dispatch` | 10-min soak, MDB isolation, Citus chaos, soak correctness regressions | `tests/e2e_soak_tests.rs` on PR; all stability suites daily `16:00 UTC` | Retained unchanged |
| [dvm-tiers.yml](.github/workflows/dvm-tiers.yml), [fuzz-nightly.yml](.github/workflows/fuzz-nightly.yml), [tpch-nightly.yml](.github/workflows/tpch-nightly.yml), [sqlancer.yml](.github/workflows/sqlancer.yml), [tpch-explain-artifacts.yml](.github/workflows/tpch-explain-artifacts.yml), [e2e-benchmarks.yml](.github/workflows/e2e-benchmarks.yml), [coverage.yml](.github/workflows/coverage.yml), [benchmarks.yml](.github/workflows/benchmarks.yml) | `schedule` / `workflow_dispatch` (`benchmarks.yml` + `push`) | Deep DVM metamorphic/strategy/Nexmark/TPC-H-DAG, extended fuzzing, TPC-H SF-1/SF-10, SQLancer, benchmarks, Codecov | Full repo | Scheduled/manual deep tiers |
| [release.yml](.github/workflows/release.yml), [ghcr.yml](.github/workflows/ghcr.yml), [pgxn.yml](.github/workflows/pgxn.yml), [docker-hub.yml](.github/workflows/docker-hub.yml), [builder-image.yml](.github/workflows/builder-image.yml), [build.yml](.github/workflows/build.yml), [codeql.yml](.github/workflows/codeql.yml), [docs.yml](.github/workflows/docs.yml) | Tag `v*`, `workflow_run` (`Release`), `schedule`, `push` (`docs.yml`), `workflow_dispatch` | Release qualification (`s1-release` 40/min, parallel `qualification-heavy` 7 shards, `qualification-regular` 7 groups incl. `pgvector-0.8.7`, `pgvector-1.0.0`, `pgvector-catalog-upgrade`, sharded `criterion-regression`, `database-workloads`, and contract suites, `qualification-unsafe-asan`, `qualification-field-regressions`, and fail-closed fan-in `qualification` gate), GHCR/Docker Hub/PGXN publishing, CodeQL, docs | Tag/release/push/weekly triggers | Release & publication contracts enforced fail-closed |

### 2. Policy Decisions, S1 Retention Rationale & Owner Governance

1. **`pgvector compatibility` (`pgvector-conformance.yml`)**:
   - **Why shared runtime paths stay included**: Git history shows pgvector/centroid defects arise from shared `src/refresh/` (`#1512`, `#1514`), `src/cdc/`, `src/scheduler/`, `src/dvm/`, and `sql/` changes as well as `src/api/ann_maintenance.rs` and `src/dvm/centroid_numerics.rs`. `pgvector_shared` therefore uses `**` minus provably disjoint exclusions (retaining all `src/**` except `src/bin/**`, plus `sql/**`, `Cargo.*`, `build.rs`, `verification/**`, `.dockerignore`, and any unknown path), ORed with `pgvector_direct` (`benchmarks/pgvector/**` minus `results/**`, `tests/e2e_pgvector*.rs`, shared E2E harness, `scripts/ann_*`, CI/policy).
   - **Why both supported versions (`0.8.7` & `1.0.0`) run on selected ready PRs**: `e2e-sensitive-gate` runs against the default E2E image's digest-pinned upstream pgvector `0.8.7` and excludes the ignored 384-D drift check. The default image copies the same SQL and shared-library artifacts as the dedicated compatibility overlay, avoiding PGDG package version drift; the compatibility matrix explicitly targets both supported versions. The 0.8.1 target is retired by #1620; 0.8.7 is the minimum supported release. Historical qualification logs and timing cohorts below remain unchanged. The 1.0.0 job also requires all 49 functional release cases, including the real 0.8.7-to-1.0.0 upgrade witness. The 0.8.7 job requires all 48 functional release cases on pgvector-direct changes and scheduled/manual runs; other selected shared-runtime PRs retain the bounded 0.8.7 conformance and long centroid drift checks. `pgvector-conformance.yml` now skips drafts and non-pgvector PRs via `select`, reports immutable SHA-bound JUnit summaries via `ci_test_reports.py`, enforces fail-closed `pgvector compatibility verdict` (`check_ci_results.py --workflow pgvector`), and adds a daily `04:00 UTC` scheduled run.
2. **`S1 exact-image qualification` (`s1-qualification.yml`)**:
   - **Why `src/**` / `sql/**` triggers are retained**: `benchmarks/s1/Dockerfile` compiles `Cargo.toml`, `Cargo.lock`, `build.rs`, `pg_trickle.control`, `src/**`, `verification/**`, `benches/**`, `sql/**`, `.cargo/config.toml`, and `scripts/gen_test_schema.py` into `pg_trickle.so` and exercises the joint stack end to end. Active `#1486` throughput regressions (`#1504` at `38.16/min`, `#1509` at `31.08/min`) span DVM, refresh, CDC, scheduler, and catalog code. Per issue `#1525`, S1's acceptance policy (`35/min` temporary merge floor, `40/min` release floor, `60/min` target), workload, candidate/control identity, and cadence cannot be altered without explicit owner approval. Only `!**/*.md` was added to `paths:` so markdown-only edits (such as `benchmarks/s1/README.md`) do not trigger a ~47-minute ARM64 run.
3. **`Shipping image upgrade`, `Published-source upgrade`, and `Windows compile gate`**:
   - Narrowed via `.github/ci-paths.yml` (`shipping_upgrade_*`, `published_upgrade_*`, `windows_compile_*`) using `**` minus provably disjoint exclusions so unknown paths fail closed.
   - `Qualify published-source aggregate upgrade` in `release-evidence-runtime` also fixed an existing gap where `if: github.event_name == 'pull_request' && !github.event.pull_request.draft` omitted `schedule` and `workflow_dispatch`; nightly `03:00 UTC` runs now exercise `qualify_live_package_upgrade.sh 0.108.3 "$candidate"` unconditionally alongside `upgrade-e2e-tests` (`0.106.1+`).
4. **Scheduled / Release Owners & Failure / Stale-Evidence Handling**:
   - **Owners**: Core maintainers (`@grove`, `@BaardBouvet` per `.github/CODEOWNERS`) own daily/weekly scheduled triage (`ci.yml` `03:00 UTC`, `pgvector-conformance.yml` `04:00 UTC`, `dvm-tiers.yml`, `stability-tests.yml`, `tpch-nightly.yml`, `fuzz-nightly.yml`, `sqlancer.yml`); the author of the introducing commit owns the fix and must add a permanent pre-merge regression before merging the repair.
   - **SHA/Artifact Binding**: `release_evidence.py` and `run_release_suite.py` reject missing/stale commits, mismatched payload SHA-256 digests, and historical runs; `ci_test_reports.py` binds nightly and PR JUnit/JSON summaries to exact `(GITHUB_SHA, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT)`; `candidate_provenance.py` and `check_lsn_candidate_binding.py` bind candidate ELF/SQL payloads to `candidate_commit` and Verus proofs.

### 3. Adversarial Selection Tests & Historical Defect Replays

`scripts/test_ci_pr_suite.py` (`PathSelectionTests`, `VerdictTests`, `PgvectorVerdictTests`)
evaluates `.github/ci-paths.yml` and `s1-qualification.yml` using `some-with-excludes`
semantics across:
- Docs-only (`README.md`, `docs/`, `plans/`, `benchmarks/s1/README.md`, `benchmarks/pgvector/results/`, `openwiki/`, `AGENTS.md`), mixed docs + runtime, renames (`src/hooks.rs` → `docs/hooks.md`), deletions, unknown top-level paths (`unknown_new_component/handler.rs`), test-only (`tests/e2e_topk_tests.rs`), `src/bin/pg_trickle_dump.rs`, shipping-only (`Dockerfile.ghcr`), and harness/policy edits (`.github/ci-paths.yml`, `ci.yml`, `pgvector-conformance.yml`, `check_ci_results.py`, `ci_test_reports.py`).
- Historical defect replays: `#1512` (centroid delta fraction), `#1513` (fuse backlog + `0.108.3` upgrade), `#1514` (source endpoints), `#1444` (Windows `src/hooks.rs` flag types), `#1541` (TopK ranking), and `#1528` (S1 policy).
- Verdict negative controls: missing/invalid selection flags, failed/cancelled/missing jobs, and unexpected skips fail closed for both `PR correctness` and `pgvector compatibility verdict`.

### 4. Repository Merge Requirements & Branch-Protection Findings

Direct read-only GitHub REST API inspection on 2026-12-02 confirmed:
- `GET /repos/trickle-labs/pg-trickle/rulesets/13289237` (`Protect main`, `enforcement: active`) enforces `deletion`, `non_fast_forward`, `pull_request` (`required_approving_review_count: 0`, `require_extra_approval_for_unattributed_changes: true`), and `required_linear_history`, with **zero `required_status_checks` rules**.
- `GET /repos/trickle-labs/pg-trickle/branches/main/protection` returned `404 Branch not protected` (no classic branch protection).

**Proposed required-check configuration (requires explicit owner authorization; no settings modified here)**:
1. Require **`PR correctness`** (`ci.yml`) and **`pgvector compatibility verdict`** (`pgvector-conformance.yml`) as status checks in ruleset `13289237`. Both emit stable terminal verdicts on drafts, docs-only PRs, and ready runtime PRs.
2. **Remaining blocker for `PR correctness` on wiki-only PRs**: `ci.yml` defines `pull_request.paths-ignore` for `openwiki/**`, `**/AGENTS.md`, `.openwikiignore`, `.agents/skills/openwiki/**`, `.codex/config.toml`, and `docs/agents/openwiki.md`. If `PR correctness` is required unconditionally, OpenWiki-only PRs will not trigger `ci.yml` and will remain pending until maintainers either remove `paths-ignore` (relying on `runtime=false` fast skip in `ci.yml`) or configure an explicit bypass/ruleset scope. Workflows using `pull_request.paths:` (`Lint`, `S1 exact-image qualification`, `Live RAG fixture`) likewise only run on matching paths and cannot be made unconditional required checks without a `select` + verdict pattern.

### 5. Baseline Measurements & Impact (Post-`#1524`/`#1527` `main` Sample)

Collected with `gh api` + `scripts/ci_run_metrics.py` across 6 recent completed PR heads (`n=6`, 2026-11-26 to 2026-12-02, under shared GitHub-hosted queue contention; post-merge hosted runs on this PR will supply the matched after-measurement):

| PR Head | Category | PR Wall | Total Runner-Min | `pgvector compatibility` (Exec / Wall) | `S1` Exec | `Shipping` (Wait / Exec) | `Windows` (Wait / Exec) | `#1525` Expected Impact |
|---|---|---:|---:|---:|---:|---:|---:|---|
| [#1518](https://github.com/trickle-labs/pg-trickle/pull/1518) (`e8349822`) | Docs-only | 33.10m | 25.45m | 22.33m / 33.10m | — | — | — | Skips `pgvector` `installed-extension` (`-22.3m` runner-min; eliminates `33.1m` PR-wall blocker) |
| [#1528](https://github.com/trickle-labs/pg-trickle/pull/1528) (`5490bbf6`) | S1 policy-only | 54.43m | 70.43m | 20.20m / 17.67m | 46.83m | — | — | Skips `pgvector` `installed-extension` (`-20.2m` runner-min); retains `S1` |
| [#1530](https://github.com/trickle-labs/pg-trickle/pull/1530) (`5d9d0845`) | CI / test harness | 169.55m | 185.45m | 20.83m / 40.93m | — | 39.52m / 8.58m | 35.90m / 2.63m | Policy files still select fail-closed gates; pure test-only PRs skip `pgvector`, `shipping`, `windows`, `0.108.3` upgrade (`~32m` exec + queue saved) |
| [#1529](https://github.com/trickle-labs/pg-trickle/pull/1529) (`eaeb4f43`) | CI / reporting | 56.32m | 257.08m | 21.80m / 22.58m | — | — | — | Same as above; `pgvector` skipped on pure test/script PRs |
| [#1541](https://github.com/trickle-labs/pg-trickle/pull/1541) (`99c65b01`) | DVM + refresh + TopK | 97.40m | 277.50m | 28.77m / 22.08m | 47.83m | 8.83m / 6.83m | 5.83m / 5.18m | Retains `S1`, `pgvector_shared`, `windows`, `published_upgrade`; pure `src/dvm/operators/**` edits skip `shipping-image-upgrade` |
| [#1540](https://github.com/trickle-labs/pg-trickle/pull/1540) (`4e2601cd`) | Refresh + CDC + scheduler | 81.90m | 282.53m | 24.52m / 16.55m | 47.37m | 2.87m / 6.78m | 0.77m / 3.65m | Retains all sensitive runtime, `S1`, `pgvector_shared`, `shipping_upgrade`, `published_upgrade`, `windows_compile` gates |

**Shared SLO residual bottlenecks**:
- **Docs-only `<= 3 min`**: Removing unconditional `pgvector compatibility` eliminates the `22.3m` / `33.1m` companion blocker on docs-only PRs; residual wall time depends on `release-qualification-contract` Verus proof (~`3.5m` exec) plus GitHub-hosted `ubuntu-latest` queue wait (`5.95m–30.55m` observed previously).
- **Sensitive PRs `<= 45 min` p90**: S1 ARM64 qualification (`~47m` exec alone) remains on all `src/**`/`sql/**` PRs under the active `#1486` policy and cannot meet `<= 45m` without owner-approved S1 cadence changes or faster ARM64 capacity; core correctness coverage is retained intact.

---

## Issue #1526: Case-Level Test Pyramid Rebalance & Coverage Map

### Evidence Baseline (`CI run 46832270169`, `60a8cb53`)

Audit of all 191 Rust integration test files under `tests/*.rs` (2,563 test functions total, excluding external `#[path]` kernel modules and shared pure submodules) combined with per-case nextest timings from CI run `46832270169` established:

- **`light-e2e` (`light-e2e-tests`)**: 1,700 executed items totaling `1,580.2s` summed case time across 3 shards.
- **`full-e2e` (`e2e-sensitive-gate`)**: 1,690 executed items totaling `10,812.1s` summed case time across 2 shards.
- **Redundant binary-level overlap**: 44 E2E binaries ran under both `light-e2e` and `full-e2e` (`752` shared `(binary, test)` identities: `596` top-level `#[tokio::test]` cases + `156` duplicated submodule checks).
- **Redundant submodule execution**: `e2e::oracle::tests::*` (3 tests) and `dvm_fuzz::*` (9 tests) were re-executed across E2E targets (`702` redundant submodule runs per PR) even though `pr_pure` (`e2e_dvm_fuzz_tests`, 19 tests) runs all of them in-process on every PR.

### Single Source of Truth (`.github/ci-suites.json`)

`.github/ci-suites.json` is the machine-checked single source of truth mapping all `2,563` cases across `191` `tests/*.rs` files in `case_allocations`, plus:

| Allocation Tier | Cases | Description | Local / CI Entrypoint |
|---|---:|---|---|
| `pure` | 2 (+17 submodule) | Pure Rust DVM/oracle/shrink harness (`pr_pure`) | `python3 scripts/ci_pr_suite.py --pure` |
| `dvm_component` | 83 (+12 kernel unit) | Execution-backed DVM delta component suite (`dvm_components`) | `just test-dvm` (`./scripts/run_dvm_integration_tests.sh pg18`) |
| `integration` | 170 | PG catalog, trigger, CDC, vector, trace integration (`integration_targets`) | `just test-integration` / `./scripts/run_integration_tests.sh` |
| `light_only` | 1,151 | Packaged extension (`--features light-e2e`) on stock PG 18.6 | `just test-light-e2e` (`./scripts/run_light_e2e_tests.sh`) |
| `dual` | 231 | Verified on BOTH stock packaged PG and preloaded/logical-WAL/worker container | `light-e2e-tests` + `python3 scripts/ci_pr_suite.py --shard 1\|2` |
| `full_only` | 730 | Requires preloaded `shared_preload_libraries`, bgworker scheduler, shmem, restart, or logical WAL | `python3 scripts/ci_pr_suite.py --shard 1\|2` |
| `scheduled_only` | 172 | `#[ignore]`, benchmarks, soak, TPC-H, Nexmark, Citus, or `scheduled_cases` | `e2e-nightly` / scheduled workflows (`--run-ignored all`) |
| `asan_only` | 24 | Gated by `#[cfg(feature = "e2e-unsafe-test-hooks")]` | `unsafe-boundary-asan` |

Each `case_allocations` entry records `allocation`, `features`, `harness`, `risk_surface`, `assertion`, `isolation`, `dual_reason` (required whenever `allocation == "dual"`), `cfg_note`, `observed_light_s`, and `observed_full_s`.

### Rebalance Decisions & Observed Duration Impact

1. **Moved 8 purely manual/static E2E binaries (`150` cases, `1,321.8s` baseline full time -> `light_only`)**:
   - `e2e_refresh_tests` (`38` cases, `323.0s`), `e2e_mixed_pg_objects_tests` (`33`, `279.1s`), `e2e_view_tests` (`19`, `182.8s`), `e2e_diamond_tests` (`16`, `132.3s`), `e2e_coverage_error_tests` (`12`, `114.9s`), `e2e_guc_variation_tests` (`13`, `108.5s`), `e2e_dag_error_tests` (`7`, `103.0s`), `e2e_getting_started_tests` (`12`, `78.2s`).
   - Any inline `#[cfg(not(feature = "light-e2e"))]` blocks in these files are strictly `pause_scheduler(...)` guards preventing background-worker interference when run in nightly `e2e-tests` (`PGT_PARALLEL_MODE=off` sequential sweep still executes `e2e_refresh_tests` nightly).
2. **Case-level allowlist (`pr_full_case_allowlist`) for 9 mixed binaries (`215` cases moved to `light_only`, saving `1,676.4s` baseline full time; `51` full-sensitive cases kept)**:
   - `e2e_partition_tests`: `25` kept (`174.4s`; all concurrency/dedicated/WAL/`IMMEDIATE`/restart/`v0_109_0_release_gate` retention cases; `78` static partition DDL/DML cases `light_only` / `695.9s` saved).
   - `e2e_ivm_tests`: `9` kept (`66.7s`; `concurrent_inserts_immediate`, `scheduled_full_refresh_preserves_immediate_descendants`, cascading/rollback/mode transitions; `30` `light_only` / `262.4s` saved).
   - `e2e_multi_cycle_tests`: `1` kept (`test_cache_invalidation_refreshes_without_prepared_statements`, `5.0s`; `19` `light_only` / `184.6s` saved).
   - `e2e_phase4_ergonomics_tests`: `1` kept (`test_erg_t4_no_wal_warning_when_wal_level_logical`, `5.5s`; `27` `light_only` / `238.5s` saved).
   - `e2e_set_operation_tests`: `1` kept (`test_intersect_differential_presence_transitions_and_private_counts`, `3.7s`; `18` `light_only` / `148.2s` saved).
   - `e2e_watermark_gating_tests`: `7` kept (`38.9s`; `advance_watermark` + WAL LSN + all 5 scheduler gating tests; `24` `light_only` / `78.0s` saved).
   - `e2e_ownership_tests`: `2` kept (`11.8s`; scheduled non-superuser & grant tests; `13` `light_only` / `39.6s` saved).
   - `e2e_mixed_mode_dag_tests`: `4` kept (`31.5s`; scheduler/`IMMEDIATE`/mode-alter; `3` `light_only` / `8.6s` saved).
   - `e2e_wake_tests`: `1` kept (`test_wake_poll_only_scheduler_propagates_committed_change`, `4.2s`; `3` `light_only` / `20.5s` saved).
3. **Retained permanent `dual` binaries (`36` binaries, `231` dual cases)**:
   - Security (`e2e_v0878`, `v08710`, `v08711`, `v08712`), correctness corpus/oracles (`e2e_dvm_corpus`, `e2e_dvm_negative_control`, `e2e_ec01_property`, `e2e_sensitivity_baseline`, `e2e_v104_conformance`), core CDC/locks/keyless/row-id/LSN/monitoring (`e2e_cdc`, `e2e_stmt_cdc`, `e2e_concurrent`, `e2e_keyless_duplicate`, `e2e_row_id_v2`, `e2e_lsn_contract`, `e2e_monitoring`, `e2e_failure_recovery`, `e2e_snapshot_consistency`, `e2e_dag_concurrent`, `e2e_dag_operations`, `e2e_dag_topology`, `e2e_multi_cycle_dag`, `e2e_v078`, `e2e_v096`, `e2e_v098_stability`, `e2e_v100_graph`, `e2e_v107_operator_route`), plus the `51` mixed-binary cases above.
4. **All-ignored stress target cleanup**:
   - `e2e_buffer_growth_tests` (`4` `#[ignore]` stress cases) moved from `LIGHT_E2E_TESTS` to `scheduled_only` (already invoked via `scripts/run_v107_resource_tests.sh --ignored`).
5. **Submodule deduplication**:
   - Both `scripts/ci_pr_suite.py` (`build_parallel_filter`, `build_isolated_filter`) and `scripts/run_light_e2e_tests.sh` (when no custom filter is active and `--ignored` / `PGT_LIGHT_INCLUDE_SUBMODULE_TESTS=1` is not set) filter `not test(/^e2e::oracle::/) & not test(/^dvm_fuzz::/)`, eliminating `702` redundant submodule executions while `pr_pure` (`e2e_dvm_fuzz_tests`) and `just dvm-composition-unit` / `dvm_release_gate.py` remain intact.
6. **Rebalanced full shards**:
   - **Total PR full reduction**: `365` top-level cases removed from `pr_full` (`2,998.2s` summed duration saved, ~50.0 test-CPU-minutes) plus `702` submodule executions.
   - **Shard 1**: `52` binaries, `453` active cases, `3,918.0s` baseline (includes `e2e_refresh_atomicity_tests`, `e2e_failure_recovery_tests`, `e2e_dvm_failpoint_tests`).
   - **Shard 2**: `47` binaries, `508` active cases, `3,890.0s` baseline.

### Execution-Backed DVM Component Expansion

- Added independent signed-delta/multiset oracle & negative-control helpers (`sets_equal`, `check_signed_delta_against_after_query`, `assert_signed_delta_matches_after_query`, `assert_mutant_rejected_by_signed_delta_oracle`) in `tests/common/mod.rs`.
- Clearly documented `SHARED_IDENTITY_HELPER_SQL` as SQL stand-ins substituting only for PG storage internals, while full extension identity/parser/trigger/recovery checks stay in `tests/dvm_*` and `tests/e2e_*`.
- Added `tests/dvm_set_multiset_tests.rs` (4 multi-round SQL-executed multiset tests with mutant negative controls for `DISTINCT`, `UNION ALL`, `INTERSECT`, `EXCEPT`, and `EXCEPT ALL`), wired into `scripts/run_dvm_integration_tests.sh` and `.github/workflows/ci.yml` (`--require-target dvm_set_multiset_tests`), plus multiset negative-control tests in `tests/dvm_join_tests.rs` and `tests/dvm_window_scalar_subquery_tests.rs`.

### Fail-Closed Validation & Failure Ownership

`scripts/ci_pr_suite.py` (`targets()`), verified by `scripts/test_ci_pr_suite.py`, fails closed whenever:
- Any new `tests/*.rs` file or new test function is added without an entry in `.github/ci-suites.json` (`case_allocations`), or any stale case remains in `case_allocations`.
- A `#[cfg(not(feature = "light-e2e"))]` function or inline non-`pause_scheduler` `not(feature = "light-e2e")` block is allocated as `light_only` or omitted from `pr_full` / `pr_full_case_allowlist`.
- A `#[cfg(feature = "e2e-unsafe-test-hooks")]` case deviates from `asan_only`, or an `#[ignore]` case deviates from `scheduled_only`.
- Any `"dual"` allocation lacks a non-empty `dual_reason`, or `LIGHT_E2E_TESTS` / `DVM_TESTS` / `pr_full_case_allowlist` / `SERIAL_CASES` drifts from `case_allocations`.
- Any E2E or DVM test fails, hangs, or is skipped in `light-e2e-tests` (`run_light_e2e_tests.sh`), `e2e-sensitive-gate` (`ci_pr_suite.py`), `integration-tests` (`run_dvm_integration_tests.sh`), or `e2e-nightly`: shard owners / PR authors investigate directly against the failing `(binary, test)` owner listed in `.github/ci-suites.json`.

---

## Field Regression Tier (`.github/workflows/field-regressions.yml`)

Alongside unit/integration tests (fast PR feedback) and deterministic Rust E2E tests (exact concurrency, invariant, and chaos testing), `pg_trickle` maintains a permanent **field regression tier** under [tests/repro/field-regressions/](../tests/repro/field-regressions/README.md).

- **Purpose**: Replays realistic, scale-sensitive, end-to-end production workloads contributed from real deployments (`#1488`, `#1552`, `#1565`, `#1486`) inside standalone containers against arbitrary compatible images (`IMAGE=...`), including historical releases and release candidates.
- **PR behavior**: Pull requests touching `tests/repro/field-regressions/**` or the workflow run only lightweight static checks (`bash -n`, `shellcheck -x`, `scripts/test_field_regressions.py`) via an unprivileged `pull_request` job; the 25–45 minute container workloads are **not** added to ordinary PRs, and fork PR code is never executed via `pull_request_target`.
- **Scheduled & manual execution**: [field-regressions.yml](../.github/workflows/field-regressions.yml) builds the candidate extension package once, runs all 6 matrix variants (`1488-on`, `1552-sum`, `1552-max`, `1565-adaptive-off`, `1565-adaptive-on`, `1486-holdback`) nightly at `06:00 UTC` or on `workflow_dispatch` (with optional `cases`, `variants`, and `image_ref` overrides), posts a summary table, and retains per-case diagnostic artifacts (`meta.json`, `postgres.log`, `refresh_history.csv`, `scheduler_jobs.csv`, `pg_stat_statements.csv`, `correctness.txt`) for 30 days.
- **Release qualification**: [release.yml](../.github/workflows/release.yml) executes the full field regression suite (`field-regressions` in [v0.109.0-qualification.json](../tests/release/v0.109.0-qualification.json)) against the exact `pg_trickle_release_candidate:local` image assembled from the Linux release archive (`qualification-field-regressions`). Any `FAIL` (exit `1`), `INCONCLUSIVE` (exit `2`), or `ERROR` (exit `3`) blocks release publication.

## Issue #1588: Sensitive E2E critical path and S1 image review

### Dec 5 CI baseline

The five successful, first-attempt PR runs below are the frozen pre-change sample. `scripts/ci_run_metrics.py` reports a median CI wall time of **50.7 min**, nearest-rank p90 **67.9 min**, and median **136.3 runner-minutes** for this purposive five-run sample. These runs are from five different PR heads, so this is descriptive baseline data rather than a source-matched experiment. The broader Dec 5 cohort in the issue was seven successful first attempts (49.3 min median, 64.2 min interpolated p90).

| CI run | Sensitive shard 1 | Sensitive shard 2 | Phase 0 within shard 2 | CI elapsed | Sensitive shard 2 runner wait |
|---|---:|---:|---:|---:|---:|
| [47516544757](https://github.com/trickle-labs/pg-trickle/actions/runs/47516544757) | 30:56 | 37:05 | 7:49 | 45:20 | 0:03 |
| [47548137723](https://github.com/trickle-labs/pg-trickle/actions/runs/47548137723) | 31:11 | 43:15 | 11:25 | 67:56 | 5:05 |
| [47555120132](https://github.com/trickle-labs/pg-trickle/actions/runs/47555120132) | 30:39 | 42:51 | 11:11 | 50:42 | 0:03 |
| [47559910452](https://github.com/trickle-labs/pg-trickle/actions/runs/47559910452) | 27:57 | 40:34 | 8:49 | 49:18 | 0:02 |
| [47561202675](https://github.com/trickle-labs/pg-trickle/actions/runs/47561202675) | 31:02 | 42:04 | 9:37 | 61:43 | 9:07 |
| **Median** | **30:56** | **42:04** | **9:37** | **50:42** | **0:03** |

The measured Phase 0 command ran the same six cases serially with `--test-threads 1` and `--retries 0`. Per-test timings from the five run logs show the time is in required fixture startup and those assertions, not long fixed sleeps:

| Required Phase 0 case | Median case time |
|---|---:|
| `test_q1_bgw_builder_registration_failure_releases_helper` | 21.501 s |
| `test_q1_bgw_builder_termination_rolls_back_helper_pin` | 1.997 s |
| `test_q1_bgw_helper_termination_rolls_back_uncommitted_pin` | 1.912 s |
| `test_q1_dynamic_worker_spawn_fails_cleanly_when_postgres_slots_are_exhausted` | 4.861 s |
| `test_q1_phase0_bgw_pair_bypasses_saturated_extension_worker_quota` | 5.090 s |
| `test_q1_two_bgw_handoff_imports_post_discovery_read_committed_snapshot` | 1.826 s |

All six use separate restartable PostgreSQL 18.7 instances. The builder-registration case changes `max_worker_processes`, restarts the server and waits for its scheduler (bounded at 30 seconds); the physical-slot case also restarts after setting cluster-wide limits. Their startup/restart work is part of each case time and remains required. The quota case uses a 30-second `pg_sleep` worker as a live saturation witness, then checks that the reserved Phase 0 pair completes without waiting for that worker. The handoff and termination cases poll the exact shared-memory phase with a 10 ms interval under existing bounded waits. No timeout, retry, worker limit, expected phase, or negative control was changed.

Across these runs, the full Phase 0 command took a median 37.359 seconds inside an 8–11 minute job step. Every job reported `Builder image not found: pg_trickle_builder:pg18`; the local builder toolchain compilation ranged from 1:44 to 2:43 (median 2:00), followed by a feature-enabled extension build of 3:09–5:00 (median 3:56). This makes the serial step a poor fit for an otherwise long shard. Rebalancing it onto shard 1 would raise that lane from a 30:56 median to roughly 40:33 while leaving shard 2 near 31:45; it projects only about 1:31 off the slower of the two lanes. A separate Phase 0 lane has more opportunity to hide the ~9:37 serial cost, but adds a runner and feature-package work. Its hosted queue and total runner-minute trade-off are recorded below.

The six case timings above are for `e2e_shadow_primitives_tests`; they include the dedicated-instance startup/restart work. The sample contains successful first attempts only. A separate failure remains visible in [run 47561348796](https://github.com/trickle-labs/pg-trickle/actions/runs/47561348796) and is not counted as passing timing evidence.

The separate lane builds `pg18,phase0-test-hooks` from the exact release candidate commit and verifies its own package provenance before assembling the Phase 0 image. The ordinary light/full candidate package remains unchanged, so test-only hooks do not enter those packages. The six witnesses remain dedicated, serial and zero-retry. Full immutable invocation metadata and JUnit are retained for Phase 0 and both sensitive shards; this exposes each case duration and preserves failures for later rebalancing.

### S1 decision

The inspected [S1 workflow](../.github/workflows/s1-qualification.yml) pins its ARM64 SDK to PostgreSQL 18.4 and Rust 1.98.0, and its exact control/candidate image builds preserve MDM and React source pins, library hashes, per-run evidence, and separate supervised 300-admission workloads. [Run 47561202438](https://github.com/trickle-labs/pg-trickle/actions/runs/47561202438) measured the SDK build at 1:52 and the exact image builds at 8:46; [run 47555120049](https://github.com/trickle-labs/pg-trickle/actions/runs/47555120049) measured exact image builds at 14:33. The default E2E builder used by the Phase 0 workflow has a different PostgreSQL base (18.6) and an unpinned Rust `stable` channel, so it is not interchangeable with the S1 SDK.

No S1 cache or image reuse change is included. Although the workflow records `docker image inspect` output, an SDK manifest, exact dependency hashes and source archives, it does not validate a reusable cached image against the complete S1 build-input set. Skipping a fresh control build without that binding would weaken the exact-image contract; adding a cache would require its own content-addressing, wrong/stale artifact, cold/warm and untrusted-PR tests before claiming net savings. Fresh S1 builds, all 300 admissions, thresholds, paired scheduling and supervisor checks remain unchanged. This CI-only PR does not select the S1 workflow, so there is no S1 after-run; no separate S1 PR is justified by the available evidence.

### Hosted after-results

The first corrected ready-PR run was [47578395286](https://github.com/trickle-labs/pg-trickle/actions/runs/47578395286), for PR head `a4ed578e46c0b38dc4ec5f28dde76c70e55a6446`. It exercised the new gate and both unchanged sensitive shards. This is one after run, not a matched sample; the five baseline runs are from different PR heads.

| Measure | Five-run baseline median | Corrected pilot run |
|---|---:|---:|
| CI wall time | 50:42 | 52:14 |
| Total selected CI runner time | 136.3 min | 168.1 min |
| Sensitive shard 1 elapsed | 30:56 | 30:14 |
| Sensitive shard 2 elapsed | 42:04 | 30:26 |
| Phase 0 elapsed on its runner | 9:37 inside shard 2 | 7:26 on its own runner |
| Phase 0 runner queue after eligibility | included in shard 2 | 3:48 |

The Phase 0 lane completed 28:28 after the CI run began, while shard 2 completed at 52:05, so it did not extend this run's critical path. The critical path was 52:14 and included 5:14 of runner wait for the ordinary package and 4:23 for sensitive shard 2. Although shard 2 was 11:38 shorter than the baseline median, this single unmatched run did not reduce end-to-end CI wall time: it was 1:32 longer than the baseline median. Total selected runner time was 31.8 minutes higher, but the PR heads and selected test inventories differ, so that aggregate is not a causal cost comparison. These measurements justify keeping this as a pilot; they do not establish a stable wall-time or p90 improvement.

The new job built and provenance-verified the `pg18,phase0-test-hooks` package for the release candidate, assembled its image, and passed one serial, zero-retry invocation containing exactly the six required witnesses. The immutable [Phase 0 report](https://github.com/trickle-labs/pg-trickle/actions/runs/47578395286/artifacts/15957319557) records 6/6 passed, zero skips, zero failures, zero errors and zero reruns (39.666 seconds total case time). Per-case times were 23.938 s registration failure/release, 2.002 s builder termination, 1.823 s helper termination, 4.824 s physical-slot exhaustion, 5.170 s quota bypass, and 1.909 s snapshot handoff. Both shard report artifacts retain full invocation metadata and JUnit: [shard 1](https://github.com/trickle-labs/pg-trickle/actions/runs/47578395286/artifacts/15958624130) and [shard 2](https://github.com/trickle-labs/pg-trickle/actions/runs/47578395286/artifacts/15958852769). Shard 1 passed 504/504 tests across 11 invocations. Shard 2 passed 491/492 across 10 invocations; its only failure was `test_shadow_full_truncate_barrier_budgets_and_cancel`, which timed out after 45 seconds waiting for the cancellation record. It ran with zero retries and remains visible in the report. The identical test and timeout also failed in [run 47561348796](https://github.com/trickle-labs/pg-trickle/actions/runs/47561348796) on another PR. This PR changes only CI scripts and workflow selection; the shadow-refresh implementation and that test oracle are unchanged.

The earlier first attempt, [run 47576803425](https://github.com/trickle-labs/pg-trickle/actions/runs/47576803425), exposed a builder ownership issue before tests ran: feature-enabled packaging created the ignored `tests/generated/schema.rs` as root, preventing host Cargo from rewriting it. Its immutable [Phase 0 report](https://github.com/trickle-labs/pg-trickle/actions/runs/47576803425/artifacts/15956972541) records zero of six tests and rejects the missing JUnit evidence. The packaging script now returns that generated file to the runner UID/GID; the corrected run above passed package compilation, provenance verification and all six Phase 0 tests. The first run was cancelled by the newer commit after 21:15, with 131.6 runner-minutes used, six jobs cancelled and two failed jobs. The failed attempt and cancellation remain documented rather than counted as passing timing evidence.

The after sample is one run, below the preferred ten pairs. No p90 or stable percentage-improvement claim is made. S1 was not selected by this PR run and remains unchanged, as described above.

The active `main` ruleset was inspected on 2026-12-06: it requires linear history, but defines no required status checks and requires zero approving reviews. Classic branch protection is unset. The 24 passing checks in the final run therefore document observed CI results; they are not enforced merge requirements under the current repository ruleset.

---

## Issue #1593: Agent metadata classification and draft-first workflow

### 1. Agent-file inventory and dependency verification

Repository-wide inspection (`git ls-files` and references across `Cargo.toml`, `build.rs`, `src/`, `tests/`, `benchmarks/`, `Dockerfile.ghcr`, and `.dockerignore`) established the checked-in agent surfaces and confirmed zero build/runtime coupling:

| Surface | Path pattern | Build / runtime / Docker consumer | Classification |
|---|---|---|---|
| Root / package instructions | `AGENTS.md`, `dbt-pgtrickle/AGENTS.md`, `docs/agents/*.md` | None (`!**/*.md`, `.dockerignore` excludes `docs/`) | Non-runtime Markdown |
| OpenWiki knowledge base & MCP | `openwiki/**`, `.openwikiignore`, `.agents/skills/openwiki/**`, `.codex/config.toml` | Local Codex stdio MCP only | Non-runtime (existing exclusions) |
| Repository & agent skills | `.agents/skills/*/SKILL.md`, `.agents/skills/*/REVIEW_CHECKLIST.md` (formerly `.github/skills/`) | None (shipping Dockerfile copies only build inputs; `build.rs` watches only `sql/archive` and `scripts/gen_test_schema.py`) | Non-runtime skill instructions (`SKILL.md` schema-checked) |
| Skill license files | `.agents/skills/*/LICENSE` | None | Non-runtime plain text (`LICENSE`, non-executable, no `#!`) |
| Declarative Codex agents | `.codex/agents/*.toml` | None | Non-runtime declarative TOML (strict key allowlist, `name == stem`) |
| Unclassified / executable agent files | e.g. `.agents/skills/*/scripts/*`, `.agents/**/tool.py`, `.codex/hooks/**`, `.codex/shared.toml`, `.codex/agents/nested/*.toml` | Potentially executable or shared config | **Fail-closed runtime** (not excluded) |

### 2. Old vs. new selector reproduction on PR #1586 and negative controls

Reproducing the exact 13-file [PR #1586](https://github.com/trickle-labs/pg-trickle/pull/1586) cohort at head `2951e1c2abaa9b5596bc053191248c0a747bb1d8` (5 `.agents/skills/aase-*/LICENSE`, 5 `.agents/skills/aase-*/SKILL.md`, `.codex/agents/pg_trickle_architect.toml`, `.codex/agents/pg_trickle_verifier.toml`, and `AGENTS.md`) against `.github/ci-paths.yml` and `.github/workflows/*.yml`:

- **Why the old selector ran runtime/pgvector**: `!**/*.md` already excluded `SKILL.md` and `AGENTS.md`, and `ci.yml` `paths-ignore` excluded `**/AGENTS.md`. However, the five `.agents/skills/aase-*/LICENSE` files and two `.codex/agents/*.toml` files matched the `**` catch-all in `runtime`, `pgvector_shared`, `shipping_upgrade_shared`, `published_upgrade_shared`, and `windows_compile_shared`.
- **New narrow exclusions**: `!.agents/skills/*/SKILL.md`, `!.agents/skills/*/LICENSE`, and `!.codex/agents/*.toml` are added symmetrically to all five catch-all filters (`runtime`, `pgvector_shared`, `shipping_upgrade_shared`, `published_upgrade_shared`, `windows_compile_shared`), with no blanket `.agents/**` or `.codex/**` exclusions.
- **Incomplete/truncated diff guard**: `ci.yml` and `pgvector-conformance.yml` force `runtime`, `shipping_upgrade`, `published_upgrade`, `windows_compile`, and `pgvector_shared` to `true` if a PR diff has `changed_files` missing, `< 1`, or `> 2500` (approaching GitHub's 3,000-file `pulls.listFiles` pagination cap).

| Workflow / Gate | Cohort A: PR `#1586` (Old Selector) | Cohort A: PR `#1586` (New Selector) | Cohort B: `#1586` + `src/dvm/operators/join.rs` (Negative Control) | Cohort C: `#1586` + `src/scheduler/mod.rs` or `.codex/hooks/pre.sh` | Rationale |
|---|---|---|---|---|---|
| `ci.yml` `release-qualification-contract` | **Run** | **Run** (`+ check_agent_metadata.py`) | **Run** | **Run** | Retains static contracts, TOML/skill validation, and pinned Verus/formal proofs; skips `cargo fmt` and OTel collector when `runtime == false` |
| `ci.yml` `unit-tests`, `integration-tests` | **Run** | **Skip** | **Run** | **Run** | Pure Rust / component PG tests unnecessary when no Rust/SQL/harness/unclassified path changes |
| `ci.yml` `light-e2e-*`, `e2e-sensitive-gate`, `phase0-*`, `release-evidence-runtime`, `lsn-candidate-runtime` | **Run** | **Skip** | **Run** | **Run** | Ready runtime gates skipped only for metadata-only; mixed/unknown/incomplete diffs select full gates |
| `ci.yml` `windows-compile-gate`, `published_upgrade` | **Run** | **Skip** | **Run** | **Run** | Narrow exclusions mirror `runtime`; mixed `src/**` changes retain both gates |
| `ci.yml` `shipping-image-upgrade` | **Run** | **Skip** | **Skip** (`!src/dvm/operators/**`) | **Run** | Retains shipping/scheduler/unclassified fail-closed coverage |
| `ci.yml` `unsafe-boundary-asan`, `production-recovery-qualification` | **Skip** | **Skip** | **Skip** | **Run** (for `src/scheduler/mod.rs`) | Subsystem predicates preserved unchanged |
| `ci.yml` `PR correctness` | **Pass** | **Pass** | **Pass** (requires all selected) | **Pass** (requires all selected) | Emits stable aggregate verdict; fails closed on contract failure or missing output |
| `pgvector-conformance.yml` `select` + `pgvector compatibility verdict` | **Run** (`shared=true`) | **Run** (`shared=false`) | **Run** (`shared=true`) | **Run** (`shared=true`) | Stable verdict on metadata-only without building `0.8.1`/`0.8.7`; mixed runtime retains both |
| `pgvector-conformance.yml` `installed-extension` (`0.8.1` & `0.8.7`) | **Run** | **Skip** | **Run** | **Run** | Avoids ~20.2 runner-minutes on metadata-only changes |
| `secret-scan.yml` (`gitleaks`) | **Run** | **Run** | **Run** | **Run** | `.agents/skills/**` and `.codex/agents/*.toml` remain scanned for leaked credentials |
| `s1-qualification.yml` (`S1 ARM64`) | **Skip** | **Skip** | **Run** | **Run** (`src/scheduler/mod.rs`) | S1 positive `paths:` filter unchanged |

### 3. Static agent metadata & TOML contract (`scripts/check_agent_metadata.py`)

`scripts/check_agent_metadata.py` runs in `just lint` (`agent-metadata-check`) and unconditionally in `ci.yml` (`release-qualification-contract`):

- Validates `.codex/agents/*.toml` via `tomllib`: requires non-empty `name == <stem>`, `description`, and `developer_instructions`, enforces an allowlist of declarative keys (`name`, `description`, `developer_instructions`, `model`, `model_reasoning_effort`), and rejects executable/hook/MCP keys (`command`, `args`, `hooks`, `mcp_servers`, `env`, `shell`, `exec`, `tools`).
- Validates `.codex/config.toml` via `tomllib` and `.agents/skills/**` JSON/YAML metadata files.
- Validates `.agents/skills/*/SKILL.md` and legacy `.github/skills/*/SKILL.md` YAML frontmatter (`name == <skill_dir>`, non-empty `description`, non-empty instructions body) and `.agents/skills/*/LICENSE` (non-empty UTF-8 plain text).
- Rejects symlinks, NUL bytes, executable permission bits (`0o111`), and `#!` shebangs on all reviewed agent metadata files.

### 4. Baseline measurements, superseded cancellations, and hosted status

Collected via `gh api` and `scripts/ci_run_metrics.py` on Dec 6, 2026:

- **PR #1586 (`2951e1c2abaa9b5596bc053191248c0a747bb1d8`, before `#1593`)**:
  - `CI` ([47660776991](https://github.com/trickle-labs/pg-trickle/actions/runs/47660776991)): `41.167` min wall (`41m11s`), `15` active jobs, `134.235` runner-minutes (`ubuntu-latest` + `2.017`m `windows-2022`), `0.699`m summed runner wait; critical path `release-qualification-contract` (`4.167`m exec) → `light-e2e-package` (`4.533`m) → `e2e-sensitive-gate (2/2)` (`32.150`m) → `pr-correctness` (`0.117`m).
  - `pgvector compatibility` ([47660776797](https://github.com/trickle-labs/pg-trickle/actions/runs/47660776797)): `10.417` min wall (`10m26s`), `4` active jobs, `20.200` runner-minutes, `0.166`m summed wait.
  - `Secret scanning` ([47660776775](https://github.com/trickle-labs/pg-trickle/actions/runs/47660776775)): `0.817` min wall (`50s`), `1` active job, `0.767` runner-minutes, `0.033`m wait.
  - Combined PR total: `41.167` min wall, `20` active jobs, `155.202` total runner-minutes (`153.185` `ubuntu-latest` + `2.017` `windows-2022`).
- **Four superseded cancelled `CI` runs after `#1591`** (`202.881` summed execution runner-minutes):
  - `47630795314`: `cancelled`, `5.033`m wall, `7.249`m execution, `12` active / `10` cancelled jobs.
  - `47631508524`: `cancelled`, `39.200`m wall, `152.516`m execution, `17` active / `1` cancelled job.
  - `47634714632`: `cancelled`, `14.267`m wall, `40.716`m execution, `17` active / `11` cancelled jobs.
  - `47635905587`: `cancelled`, `3.283`m wall, `2.400`m execution, `30` active / `29` cancelled jobs.

### 5. Draft-first/local-preflight workflow, merge requirements, and remaining limitations

- **Draft-first / local-preflight workflow**: Documented in `AGENTS.md` and `.agents/skills/create-pull-request/SKILL.md`. Iterative work uses draft PRs plus local preflight (`just fmt`, `just lint`, `python3 -m unittest discover -s scripts -p 'test_*.py'`, `just test-unit`, and applicable integration/light-E2E tiers) before marking ready (`gh pr ready`), preserving full current-SHA merge validation, first-attempt failure visibility, independent PR scoping, urgent-fix readiness, superseded-run cancellation, and evidence retention.
- **Repository merge requirements**: Read-only REST inspection of `rulesets/13289237` (`Protect main`, `enforcement: active`) and `branches/main/protection` (`404`) confirmed linear history and PR requirement remain active with zero required status checks and zero required approvals; no repository settings were modified.
- **Remaining limitations**:
  1. Because the `#1593` implementation PR itself modifies `.github/ci-paths.yml` and `.github/workflows/*.yml`, its hosted run exercises the fail-closed policy/harness gate rather than a metadata-only PR; live hosted metadata-only after-measurements (~4–5 min target driven by ~4.2m `release-qualification-contract` + ~20s `pgvector` select/verdict + ~50s `secret-scan`) must be observed after `#1593` lands on `main` (e.g. re-running PR `#1586`).
  2. `ci.yml` retains `paths-ignore` for OpenWiki-only and `**/AGENTS.md`-only edits (`docs/agents/openwiki.md`), which remains a blocker if `PR correctness` is made an unconditional required check.
  3. Pinned Verus formal proofs (~3.5m inside `release-qualification-contract`) continue to run on triggered metadata-only PRs as part of the unconditional static/proof contract.

---

## Issue #1594: Sensitive E2E profiling, non-production optimizations, and shard rebalancing

### 1. Reproducible baseline profile (`n=6` post-#1591 green runs)

Collected from GitHub Actions artifacts (`sensitive-e2e-report-1`, `sensitive-e2e-report-2`, workflow run/job JSON) across six consecutive passing `CI` runs prior to `#1594` (`47584130950`, `47588758637`, `47631222222`, `47636146177`, `47660776991`, `47713155626`), summarized with `scripts/ci_run_metrics.py --cohort post-1591-baseline`:

| Metric | Value (`n=6`) |
|---|---|
| `all_green_samples` / `failed_or_cancelled_samples` | `6` / `0` |
| `ci_wall_median_minutes` / `p90` | `43.325m` / `49.517m` |
| `total_runner_median_minutes` / `p90` | `170.843m` / `193.385m` |
| `summed_wait_median_minutes` | `0.781m` |
| `Sensitive E2E gate (1/2)` job exec median | `29.73m` (`[29.70, 29.65, 30.38, 31.42, 29.65, 29.75]`) |
| `Sensitive E2E gate (2/2)` job exec median | `33.61m` (`[32.68, 33.02, 34.20, 35.27, 32.15, 36.08]`) |

Critical path (exemplar `47660776991`, `41.167m` wall): `release-qualification-contract` (`4.167m`) → `light-e2e-package` (`4.533m`) → `Sensitive E2E gate (2/2)` (`32.150m` exec; overall `n=6` median `33.61m`) → `PR correctness` (`0.117m`). Test-phase test counts on `47713155626`: Shard 1 `504 passed, 0 failed, 0 skipped`, Shard 2 `530 passed, 0 failed, 0 skipped` (`1,034` total).

Invocation breakdown (`n=6` median wall durations per JUnit `.meta.json`):

- **Shard 1 (`1728.8s` = `28.81m` summed invocations; `628.2s` non-parallel)**:
  - `shard-1-parallel`: `1100.6s` (4 threads; `3617.4s` summed testcase time; top binaries: `e2e_shared_buffer_tests` `298.7s`, `e2e_v108_conformance_tests` `242.8s`, `e2e_differential_bound_tests` `231.3s`, `e2e_property_dag_tests` `230.7s`, `e2e_self_monitoring_tests` `225.3s`, `e2e_property_snapshot_tests` `199.4s`, `e2e_fuse_tests` `153.3s`)
  - Non-parallel (`628.2s`): `shard-1-atomicity` (`150.8s`), `e2e_dag_autorefresh_tests` (`104.6s`), `shard-1-serial` (`94.8s`), `failure-recovery-attempt-1` (`84.4s`), `failure-recovery-attempt-2` (`80.3s`), `e2e_v107_wal_transition_tests` (`47.4s`), `e2e_drain_mode_tests` (`23.8s`), `e2e_ownership_tests` (`15.2s`), `e2e_dvm_failpoint_tests` (`14.7s`), `e2e_rls_wal_tests` (`12.2s`).
- **Shard 2 (`1932.2s` = `32.20m` summed invocations; `910.3s` non-parallel)**:
  - `shard-2-parallel`: `1022.0s` (4 threads; `3216.5s` summed testcase time; top binaries: `e2e_pgvector_tests` `1072.7s`, `e2e_property_zset_tests` `235.9s`, `e2e_outbox_tests` `168.6s`, `e2e_concurrent_tests` `141.0s`, `e2e_dag_topology_tests` `123.5s`)
  - Non-parallel (`910.3s` — `282.1s` heavier than Shard 1): `e2e_scheduler_tests` (`229.4s`), `e2e_mixed_scheduling_tests` (`147.2s`), `e2e_long_txn_visibility_tests` (`116.5s`), `e2e_shadow_full_tests` (`95.7s`), `e2e_shadow_lifecycle_tests` (`54.4s`), `e2e_bootstrap_gating_tests` (`54.2s`), `e2e_bgworker_tests` (`54.0s`), `e2e_shadow_primitives_tests` (`46.7s`), `e2e_watermark_gating_tests` (`38.4s`), `e2e_mixed_mode_dag_tests` (`22.7s`), `e2e_dvm_strategy_tests` (`22.6s`), `e2e_v078_tests` (`17.6s`), `e2e_polling_baseline_tests` (`7.7s`), `shard-2-serial` (`3.2s`).

### 2. Root causes, non-production optimizations, and local matched comparisons

Zero production source files (`src/**`) were modified. All seeds, cycle counts, inputs, multiset/schema oracles (`assert_st_query_invariants`), `SCHEDULER_ISOLATED` boundaries, `SERIAL_CASES`, and `failure-recovery` repetitions remain identical:

1. **PostgreSQL 18 LLVM JIT on tiny multi-join differential deltas**:
   - Profiling `zset_fanin_apex` inside `e2e_property_zset_tests::test_prop_zset_fanin_three_source_join` showed PostgreSQL 18 spending `12,576.50ms` in `materialize` (`12,659.35ms` total) for a 7-branch, 3-way join delta SQL whose planner estimate exceeded `jit_above_cost = 100000`. Running `ANALYZE` alone did not resolve it (`13,004.34ms`), whereas setting `ALTER DATABASE ... SET jit = off` + reconnect reduced `materialize` to `40.04ms` (`123.65ms` total, `314x` speedup on `materialize`). While graph refreshes already scope `jit = off` for small deltas in production (`src/refresh/merge/mod.rs`), standalone multi-join property/DAG stream tables were compiling LLVM IR on every tiny cycle.
   - Added `db.alter_db_set_and_reconnect("jit", "off").await`, batched pre-ST initial `INSERT` statements while keeping exact `SeededRng` draws and order, and replaced redundant `refresh_st_until_converged` polling loops (under `disable_scheduler`) with `refresh_st_with_retry` where invariants already assert convergence immediately afterward (`tests/e2e_property_zset_tests.rs`, `tests/e2e_property_dag_tests.rs`, `tests/e2e_property_snapshot_tests.rs`, `tests/e2e_dag_topology_tests.rs`, `tests/e2e_ec01_property_tests.rs`, `tests/e2e_multi_cycle_dag_tests.rs`). Over `900+` other E2E tests and `e2e_v104_conformance_tests::test_graph_small_delta_jit_scope_preserves_caller_setting_and_hint_opt_out` continue exercising `jit = on`.
2. **Idle scheduler timer polling waits in `tests/e2e_fuse_tests.rs`**:
   - `test_fuse_exact_streak_survives_postgres_restart` spent ~100s waiting through 5 real 20s schedule intervals (`4` pre-restart observations + `1` post-restart).
   - Added `make_fuse_due(&db)` (backdating `last_refresh_at = now() - interval '2 hours'` while paused/disabled) and tightened `observe_batch` to require a matching `'SCHEDULER'` + `'COMPLETED'` row in `pgtrickle.pgt_refresh_history`, preserving `schedule => '20s'`, `pause_scheduler`/`resume_scheduler` guards, below-ceiling streak reset, `docker restart`, persisted streak `= 2`, and post-restart blow at `= 3`.
3. **Shard 1 vs. Shard 2 rebalancing (`.github/ci-suites.json` & `scripts/ci_pr_suite.py`)**:
   - Moved `e2e_long_txn_visibility_tests` (`116.5s` isolated CI median) and `e2e_v078_tests` (`17.6s` isolated CI median) out of `pr_full_shard_2` into Shard 1 (`134.1s` isolated shift; Shard 1 `54` targets / Shard 2 `48` targets; `102` total targets unchanged), and removed the duplicate `"e2e_shadow_primitives_tests"` entry in `scripts/ci_pr_suite.py` `SCHEDULER_ISOLATED`.

Selected matched local case timings (macOS Docker `--retries 0`, identical seeds/cycles/assertions):

| Test case | CI baseline med (`n=6`) | Local before | Local after | Change (local / vs. CI) |
|---|---|---|---|---|
| `e2e_property_zset_tests::test_prop_zset_fanin_three_source_join` | `136.29s` | `176.766s` | `26.349s` | `-85.1%` local (`-80.7%` vs. CI) |
| `e2e_fuse_tests::test_fuse_exact_streak_survives_postgres_restart` | `111.64s` | `114.709s` | `11.404s` (isolated) | `-90.1%` local (`-89.8%` vs. CI) |
| `e2e_property_dag_tests::test_prop_refresh_order_variation_converges` | `111.07s` | `177.085s` | `23.346s` | `-86.8%` local (`-79.0%` vs. CI) |
| `e2e_property_snapshot_tests::test_prop_diamond_same_cycle_multi_source_changes` | `73.46s` | — | `21.749s` | `-70.4%` vs. CI |
| `e2e_property_snapshot_tests::test_prop_cross_source_skewed_churn_no_drift` | `67.24s` | — | `17.021s` | `-74.7%` vs. CI |
| `e2e_property_snapshot_tests::test_prop_two_source_atomic_consistency` | `60.34s` | — | `21.035s` | `-65.1%` vs. CI |
| `e2e_property_dag_tests::test_prop_diamond_mixed_trace` | `59.87s` | — | `17.686s` | `-70.5%` vs. CI |
| `e2e_dag_topology_tests::test_fanout_then_converge` | `25.86s` | `28.631s` | `3.323s` | `-88.4%` local (`-87.2%` vs. CI) |
| `e2e_dag_topology_tests::test_multi_source_diamond` | `15.11s` | `15.057s` | `3.117s` | `-79.3%` local (`-79.4%` vs. CI) |
| `e2e_multi_cycle_dag_tests::test_mc_dag_diamond_multi_cycle` | `18.86s` | `31.651s` | `16.059s` | `-49.3%` local |
| `e2e_multi_cycle_dag_tests::test_mc_dag_bulk_mutation_stress` | `—` | `18.280s` | `10.673s` | `-41.6%` local |
| `e2e_ec01_property_tests::test_ec01_join_diff_vs_full_converges_under_random_co_deletes` | `22.63s` | `33.268s` | `26.120s` | `-21.5%` local |

All 11 full-trace property tests (`e2e_property_zset_tests`, `e2e_property_dag_tests`, `e2e_property_snapshot_tests`) passed together in `68.979s` local wall time; all 14 tests across `e2e_dag_topology_tests`, `e2e_ec01_property_tests`, and `e2e_multi_cycle_dag_tests` passed together in `45.117s` local wall time.

### 3. Negative controls and preflight verification

- **Restart streak-loss negative control (`e2e_fuse_tests::test_fuse_exact_streak_survives_postgres_restart`)**: Temporarily injected `UPDATE pgtrickle.pgt_stream_tables SET fuse_over_ceiling_cycles = 0` immediately after `docker restart`; run failed as expected (exit `100`) before reverting.
- **CDC delete-miss negative control (`e2e_property_zset_tests::test_prop_zset_id_cancellation`)**: Temporarily disabled user triggers around a phantom row `DELETE` in cycle 1 under `jit = off` + batched initial inserts; oracle caught the divergence and failed (exit `100`) before reverting.
- **Clean post-edit checks**: `just fmt`, `just lint` (`cargo clippy --all-targets --features pg18 -- -D warnings`, SQL builder, privilege boundaries, monitoring contract, `check_agent_metadata.py`), `just test-unit` (`2752 passed; 0 failed`), `python3 -m unittest discover -s scripts -p 'test_ci_pr_suite.py'` (`51 passed`), and all modified E2E binaries plus `e2e_v104_conformance_tests::test_graph_small_delta_jit_scope_preserves_caller_setting_and_hint_opt_out` exited `0` with `--retries 0` (when run with `--shared-container` matching CI `shard-1-parallel`; an earlier non-shared local `e2e_fuse_tests` run exited `0` once and hit one transient Docker Desktop port-mapping error on `5432/tcp` when launching 12 concurrent full containers simultaneously before confirming `12/12` DB tests passed in `35s` under `--shared-container`).

### 4. Residual irreducible floor and hosted after-cohort status

- **Irreducible shard floor**: Beyond the `~200s` first-invocation build step and `19` sequential `--test-threads 1` isolated/serial/atomicity/recovery container runs per shard (`~760–775s` balanced per shard), the parallel phases (`~300–400` DB tests per shard across `max-threads = 4`) average `~5–10s` per test on `ubuntu-latest` creating fresh WAL-logged databases via `CREATE DATABASE ... TEMPLATE` with `fsync = 'on'` (explicitly asserted by `e2e_pgvector_tests` line `3176`), `pg_reload_conf()`, and synchronous `DROP DATABASE`. Achieving a `>= 15%` single-shard reduction without changing production code or relaxing isolation/coverage would require eliminating those per-test DB/container isolation guarantees, so expected hosted critical-path gain is `~2.5–3.5m` (`~8–11%` per shard, bringing Shard 1 and Shard 2 to near-equal `~29m` execution while cutting total `e2e-sensitive-gate (2/2)` wait).
- **Hosted after-cohort ([PR #1598](https://github.com/trickle-labs/pg-trickle/pull/1598), commit `405b7c6c`)**:
  - `CI` ([47767527746](https://github.com/trickle-labs/pg-trickle/actions/runs/47767527746)): `success`, **`40.217m` wall** (vs. `43.325m` median / `49.517m` p90 baseline), **`125.316m` total runner-minutes** across `13` active jobs (`ubuntu-latest`; PR diff touched `tests/`, `.github/ci-suites.json`, `scripts/`, and `docs/` without modifying `src/`, so `windows-compile-gate` / `shipping-image-upgrade` were not selected), **`0.565m` summed runner wait** (`0.183m` orchestration delay, `0.166m` critical-path wait). Critical path: `v0.109.0 release evidence contract and checked LSN proof` (`3.23m`) → `Package light E2E extension` (`4.63m`) → `Sensitive E2E gate (2/2)` (`31.90m`) → `PR correctness` (`0.10m`).
  - Companion workflows on `405b7c6c`: `pgvector compatibility` ([47767527652](https://github.com/trickle-labs/pg-trickle/actions/runs/47767527652), `success`, `06:54:36Z`–`06:55:10Z`), `Docs drift check` (`47767522001`, `success`), `Secret scanning` (`47767522266`, `success`), `Lint` (`47767522197`, `success`). Two superseded initial draft runs (`47767522126` `CI`, `47767521966` `pgvector compatibility`) were cleanly `cancelled` upon `gh pr ready`.
  - **Shard balance & test accounting** ([sensitive-e2e-report-1](https://github.com/trickle-labs/pg-trickle/actions/runs/47767527746/artifacts/16038819109), [sensitive-e2e-report-2](https://github.com/trickle-labs/pg-trickle/actions/runs/47767527746/artifacts/16039006659)):
    - `Sensitive E2E gate (1/2)`: **`31.82m`** job exec, **`523/523` passed** (`0` failed, `0` skipped, `0` flaky reruns; `shard-1-parallel`: `1036.5s`, `shard-1-atomicity`: `157.6s`, `e2e_long_txn_visibility_tests`: `115.2s`, `e2e_dag_autorefresh_tests`: `110.9s`, `shard-1-serial`: `99.9s`, `failure-recovery-attempt-1`/`2`: `94.0s`/`84.5s`, `e2e_v107_wal_transition_tests`: `48.4s`, `e2e_drain_mode_tests`: `26.2s`, `e2e_v078_tests`: `17.6s`, `e2e_ownership_tests`: `16.1s`, `e2e_dvm_failpoint_tests`: `15.0s`, `e2e_rls_wal_tests`: `12.6s`).
    - `Sensitive E2E gate (2/2)`: **`31.90m`** job exec (`0.08m` = `5s` spread between shards; vs. `33.61m` median / `36.08m` max baseline), **`511/511` passed** (`0` failed, `0` skipped, `0` flaky reruns; `shard-2-parallel`: `995.9s`, `e2e_scheduler_tests`: `232.7s`, `e2e_mixed_scheduling_tests`: `146.9s`, `e2e_shadow_full_tests`: `112.5s`, `e2e_bootstrap_gating_tests`: `61.4s`, `e2e_bgworker_tests`: `60.2s`, `e2e_shadow_lifecycle_tests`: `59.7s`, `e2e_shadow_primitives_tests`: `49.6s`, `e2e_watermark_gating_tests`: `40.5s`, `e2e_mixed_mode_dag_tests`: `24.8s`, `e2e_dvm_strategy_tests`: `23.7s`, `e2e_polling_baseline_tests`: `8.3s`, `shard-2-serial`: `3.2s`). Total verified suite count: **`1,034/1,034` passed (`0` failures, `0` skips, `0` retries)**.
  - **Hosted `ubuntu-latest` per-case after-timings** (`47767527746` vs. `n=6` CI median):
    - `e2e_fuse_tests::test_fuse_exact_streak_survives_postgres_restart`: `111.64s` → **`6.66s`** (`-94.0%`)
    - `e2e_property_zset_tests::test_prop_zset_fanin_three_source_join`: `136.29s` → **`33.00s`** (`-75.8%`)
    - `e2e_property_dag_tests::test_prop_refresh_order_variation_converges`: `111.07s` → **`32.03s`** (`-71.2%`)
    - `e2e_property_snapshot_tests::test_prop_diamond_same_cycle_multi_source_changes`: `73.46s` → **`21.18s`** (`-71.2%`)
    - `e2e_property_snapshot_tests::test_prop_cross_source_skewed_churn_no_drift`: `67.24s` → **`21.13s`** (`-68.6%`)
    - `e2e_property_snapshot_tests::test_prop_two_source_atomic_consistency`: `60.34s` → **`22.40s`** (`-62.9%`)
    - `e2e_property_dag_tests::test_prop_diamond_mixed_trace`: `59.87s` → **`23.89s`** (`-60.1%`)
    - `e2e_dag_topology_tests::test_fanout_then_converge`: `25.86s` → **`10.72s`** (`-58.5%`)
    - `e2e_multi_cycle_dag_tests::test_mc_dag_diamond_multi_cycle`: `18.86s` → **`6.57s`** (`-65.2%`)
    - `e2e_dag_topology_tests::test_multi_source_diamond`: `15.11s` → **`5.94s`** (`-60.7%`)
    - `e2e_ec01_property_tests::test_ec01_join_diff_vs_full_converges_under_random_co_deletes`: `22.63s` → **`17.55s`** (`-22.4%`)
  - Sample size caveat: `47767527746` is a single ready-PR after run (`n=1`, below `p90` threshold); matched `n>=6` after-cohort p90 can only be aggregated once this PR merges to `main`. Note also the empirical floor: even with a `5s` shard balance (`31.82m` vs. `31.90m`) and `-60%` to `-94%` on the targeted slow cases, total shard elapsed dropped from `33.61m` to `31.90m` (`-1.71m`), confirming the irreducible per-DB `fsync=on`/container/isolation floor documented above.

---

## Issue #1595 (Workstream B): Provenance-safe S1 build acceleration

### 1. Pre-change hosted baseline cohort & BuildKit serialization root cause

Collected from the GitHub Actions API (`s1-qualification.yml`) across 20 consecutive completed runs (`13` successes, `7` concurrency cancellations [`47635905529`](https://github.com/trickle-labs/pg-trickle/actions/runs/47635905529), [`47634714573`](https://github.com/trickle-labs/pg-trickle/actions/runs/47634714573), [`47631508537`](https://github.com/trickle-labs/pg-trickle/actions/runs/47631508537), [`47630795047`](https://github.com/trickle-labs/pg-trickle/actions/runs/47630795047), [`47573996749`](https://github.com/trickle-labs/pg-trickle/actions/runs/47573996749), [`47568402351`](https://github.com/trickle-labs/pg-trickle/actions/runs/47568402351), [`47564615288`](https://github.com/trickle-labs/pg-trickle/actions/runs/47564615288) wasting `138.74m` runner-minutes):

- **Successful cohort (`n=13`)**:
  - **Wall time**: median `48.35m`, nearest-rank p90 `50.72m` (summed runner-minutes median `48.22m`, p90 `50.22m`).
  - **Per-step medians / nearest-rank p90s (`n=13`, build steps strictly separated from workloads)**:

| Step | Median (s) | p90 (s) | Category |
|---|---:|---:|---|
| `Build native ARM64 SDK` | 161.0 | 170.0 | Build (toolchain + `cargo-pgrx 0.18.0`) |
| `Build exact control and candidate images` | 826.0 | 870.0 | Build (control + candidate + MDM + React) |
| `Check temporary-server isolation...` | 6.0 | 7.0 | Pre-workload check |
| `Check actual MDM grants and candidate JIT behavior` | 28.0 | 29.0 | Pre-workload check |
| `Qualify corrected control, unchanged 300 admissions` | 1,075.0 | 1,099.0 | Workload execution (frozen, sequential) |
| `Qualify candidate, unchanged 300 admissions` | 755.0 | 787.0 | Workload execution (frozen, sequential) |

- **Sample limitations**: Of the 13 successful runs, 10 ran in `47.1m–51.3m` (for example [`47631222494`](https://github.com/trickle-labs/pg-trickle/actions/runs/47631222494) on 4-vCPU `ARM Neoverse-N2`, 15.57 GiB RAM) while 3 (`47561202438`, `47561348754`, `47582240494`) ran in `33.2m–35.1m`; build comparisons must therefore normalize host CPU/platform metadata and never compare workload rates across unequal resource profiles.
- **Root-cause BuildKit log inspection ([`47631222494`](https://github.com/trickle-labs/pg-trickle/actions/runs/47631222494))**:
  1. `build-sdk.log` (`162s`): rebuilt `postgres:18.4-bookworm` + `apt-get` (`27.2s`) + `rustup 1.98.0` (`7.6s`) + `cargo install cargo-pgrx 0.18.0` (`122.4s`) from cold state on every ephemeral VM.
  2. `build-control.log` (`528s`): all three independent stages (`react`, `trickle`, `mdm`) shared `--mount=type=cache,id=s1-arm64-registry,sharing=locked` for their entire `cargo build` / `cargo pgrx package` invocations. BuildKit serialized all three (`react` `86.5s` -> `trickle` `306.0s` while `mdm` waited -> `mdm` `135.5s`; `86.5 + 306.0 + 135.5 = 528.0s`), with each capped at `CARGO_BUILD_JOBS=2` on a 4-vCPU host while `pg_trickle`'s `codegen-units=1` / `lto="fat"` compile used 1 CPU for `213s`.
  3. `build-candidate.log` (`301s`): reused `react` and `mdm` BuildKit layers (`0s`), spending `31.7s` on dependency delta compilation and `266.9s` compiling/linking `pg_trickle`.

### 2. Builder equivalence audit, implemented acceleration, and instrumentation

Audit of [tests/Dockerfile.builder](../../tests/Dockerfile.builder) vs. [benchmarks/s1/Dockerfile.arm64-sdk](../../benchmarks/s1/Dockerfile.arm64-sdk) confirmed the general E2E builder is **not equivalent** and must never be substituted for `S1`:

| Dimension | `tests/Dockerfile.builder` (general E2E) | `benchmarks/s1/Dockerfile.arm64-sdk` (`S1` pinned) | Equivalence |
|---|---|---|---|
| Base image | `postgres:18.6` (unpinned moving tag) | `postgres:18.4-bookworm@sha256:efef99...` (digest-pinned) | Non-equivalent |
| Rust toolchain | `rustup` `--default-toolchain stable` (moving) | `1.98.0 --profile minimal` (pinned) | Non-equivalent |
| `cargo-pgrx` | `0.18.0` (`--locked`) | `0.18.0` (`--locked`) | Same crate version |
| Build provenance | None | `/sdk-manifest.txt` SHA-256 + `sdk-provenance.json` | S1-only |

Without altering `Cargo.toml` release flags (`opt-level = 3`, `lto = "fat"`, `codegen-units = 1`), `rustc 1.98.0`, `cargo-pgrx 0.18.0`, `postgres:18.4-bookworm@sha256:efef99...`, `tests/Dockerfile.builder` isolation, frozen 300-admission workloads, acceptance thresholds, or sequential runtime execution:

1. **Per-stage BuildKit cache IDs & safe 4-CPU parallelism (`benchmarks/s1/Dockerfile`)**:
   - Separated registry/git cache IDs across `trickle`, `mdm`, and `react` (`s1-${TARGETARCH}-registry-{trickle,mdm,react}`) so `react` and `mdm` run concurrently during `trickle`'s single-core LTO/codegen phase instead of serializing behind `sharing=locked`.
   - Parameterized `ARG S1_CARGO_BUILD_JOBS=4` (`trickle`) and `ARG S1_AUX_CARGO_BUILD_JOBS=2` (`mdm`, `react`), matching the 4-vCPU / 15.57 GiB ARM64 runner without altering compiler options or output binary identity.
2. **Content-addressed, provenance-verified SDK cache (`benchmarks/s1/s1_build_cache.py`)**:
   - `sdk-contract` hashes `benchmarks/s1/Dockerfile.arm64-sdk` (requiring `@sha256:` pinned `postgres:18.4-bookworm`, `rustc 1.98.0`, `cargo-pgrx 0.18.0`, `postgresql-server-dev-18`), `benchmarks/s1/Dockerfile.dockerignore`, and `linux/arm64` / `aarch64` into an exact content-addressed cache key (no fallback `restore-keys`).
   - `restore-sdk` verifies schema version, exact `sdk_input_digest`, trust context (`is_fork == false` and expected repository), tarball byte size and SHA-256, `docker load` image ID/arch, container `uname -m`, `rustc -V`, `cargo pgrx --version`, `pg_config --version`, and exact `/sdk-manifest.txt` SHA-256. Any missing, stale, tampered, or untrusted cache removes any bad image and fails closed to a fresh `Dockerfile.arm64-sdk` rebuild.
   - `save-sdk` refuses to write cache artifacts on fork or foreign repositories; `.github/workflows/s1-qualification.yml` additionally gates `actions/cache/save@v6` with `!github.event.pull_request.head.repo.fork`.
   - Fresh exact `s1-control:qualification` (`cargo clean -p pg_trickle --release`) and `s1-candidate:qualification` builds remain mandatory on every run alongside `control-libraries.sha256` / `candidate-libraries.sha256` identity checks.
3. **Independent build & resource telemetry (`run-measured-build`, `summarize-run`)**:
   - Samples `/proc/stat` and `/proc/meminfo` at 1 Hz during `sdk`, `control`, and `candidate` builds, parses BuildKit per-stage and `trickle` dependency vs. crate durations, and writes `_s1/evidence/build-timings.json` (included in `SHA256SUMS`), keeping `workload_execution` strictly separate from `build_phases`.

### 3. Negative controls and validation status

- `benchmarks/s1/test_s1_build_cache.py` verifies real `Dockerfile.arm64-sdk` contract parsing, unpinned `FROM` rejection, stale `sdk_input_digest`, incomplete/missing/symlinked cache files, tampered tarball SHA-256, wrong platform/arch/`rustc`/`cargo-pgrx`/`pg_config`/manifest SHA-256, fail-closed `cold_fallback` with image cleanup, fork/untrusted `save_sdk` refusal, BuildKit log parsing, and `summarize_run` phase separation.
- `scripts/test_ci_pr_suite.py` verifies `s1-qualification.yml` and `benchmarks/s1/Dockerfile` retain all frozen harness/library/fork-trust checks.
- **Hosted after-measurement status**:
  - **First attempt ([`47770249483`](https://github.com/trickle-labs/pg-trickle/actions/runs/47770249483), failed at `194s`)**: `s1_build_cache.py` built the SDK in `157.7s` (`cpu_avg=76.6%`, `mem_peak=2,298.7 MiB`) and rejected `PostgreSQL 18.7 (Debian 18.7-1.pgdg12+5)` against the overly strict `18.4` minor-version check (`Dockerfile.arm64-sdk` starts from `postgres:18.4-bookworm` and installs latest `postgresql-server-dev-18` from PGDG). Updated `s1_build_cache.py` to enforce PostgreSQL major `18.x` + exact `pg_config_version` match against `sdk-provenance.json`.
  - **Cold-SDK hosted run ([`47771037589`](https://github.com/trickle-labs/pg-trickle/actions/runs/47771037589), `eb4079d2`, passed in `31.98m` / `1,919s` on `ARM Neoverse-V3`, 4 vCPUs, 15.57 GiB RAM)**:
    - `Verify or build native ARM64 SDK` (`cold_miss`): `110.02s` build (`cpu_avg=70.7%`, `mem_peak=2,389.8 MiB`) + `9.57s` tarball save (`691,191,071` bytes / `659.2 MiB`) + `3.0s` `actions/cache/save@v6` upload.
    - `Build exact control and candidate images`: **`402.0s` (`6.70m`)** total (`control` `216.72s` [`react` `84.7s` + `mdm` `113.0s` ran concurrently inside `trickle`'s `214.8s`; `cpu_avg=57.3%`, `mem_peak=4,574.2 MiB`], `candidate` `184.54s` [`trickle` `182.9s`, `10` cached steps; `cpu_avg=30.3%`, `mem_peak=5,563.3 MiB`]). Compare against the three baseline `Neoverse-V3`-tier runs (`47582240494`: `514s`, `47561202438`: `526s`, `47561348754`: `539s`) — **`-112s` to `-137s` (`-21.8%` to `-25.4%`) on image builds alone**, and **`-424s` (`-51.3%`)** vs. the 13-run baseline median (`826.0s`).
    - **Workload execution (reported separately)**: `control-300` `33.97/min` (`787s`), `candidate-300` `58.69/min` (`552s`, `PASS_OWNER_APPROVED_FLOOR`).
  - **Warm-SDK hosted run ([`47775633869`](https://github.com/trickle-labs/pg-trickle/actions/runs/47775633869), `a33e9e9d`, passed in `31.67m` / `1,900s` workflow wall time, `qualify` job `31m34s`, on `ARM Neoverse-V3`, 4 vCPUs, `15,941.5 MiB` RAM)**:
    - `Restore provenance-verified ARM64 SDK cache` (`actions/cache/restore@v6`): `7.0s` (`691,191,071` bytes / `659.2 MiB` tarball, `tarball_sha256` `1b1e4b90...`).
    - `Verify or build native ARM64 SDK` (`warm_cache_verified`, `cache_hit: true`): **`22.95s`** tarball load and provenance/tool-identity verification (`image_id` `sha256:979c129b...`, `sdk_manifest_sha256` `93487d4d...`; `actions/cache/save@v6` skipped). Combined `30.0s` SDK step time cuts SDK setup by **`-81.4%`** vs. the 13-run baseline median (`161.0s`) and saves `92.6s` vs. the cold build + tarball save + cache upload (`122.6s`).
    - `Build exact control and candidate images`: **`438.0s` (`7.30m`)** total (`control` `238.29s` [`react` `96.3s` + `mdm` `125.3s` concurrent inside `trickle` `236.1s` (`84.30s` deps/fetch + `149.67s` crate compile/link); `cpu_avg=58.5%`, `mem_peak=4,548.7 MiB`], `candidate` `199.15s` [`trickle` `197.6s` (`9.11s` deps/fetch + `186.32s` crate compile/link), `10` cached steps; `cpu_avg=30.5%`, `mem_peak=5,553.9 MiB`]). Combined `total_build_seconds` (`460.39s` / `7.67m` vs. `161.0s + 826.0s = 987.0s` baseline median) drops **`-53.4%`** overall and **`-29.4%` to `-32.0%`** against baseline `Neoverse-V3` SDK+image builds (`~138s` + `514s–539s`).
    - **Workload execution (reported separately)**: `control-300` `31.73/min` (`794s`, `due_p95=74.22s`, `peak_memory_bytes=1928216576`), `candidate-300` `56.72/min` (`574s`, `due_p95=104.88s`, `peak_memory_bytes=2007724032`, `PASS_OWNER_APPROVED_FLOOR`).
  - **Warm-SDK hosted runs on `ARM Neoverse-N2` (4 vCPUs, `15,941.5 MiB` RAM)**:
    - [`47780688916`](https://github.com/trickle-labs/pg-trickle/actions/runs/47780688916) (`1b83f14a`): **`43.97m`** wall (`44.00m` runner-minutes, `queue=5.0s`); `Restore` `8.0s` + `Verify` `21.0s` (`20.45s` `warm_cache_verified`); `control` `354.01s` (`react` `136.8s` + `mdm` `184.2s` inside `trickle` `351.3s`, `cpu_avg=57.7%`, `mem_peak=4,594.2 MiB`) + `candidate` `300.71s` (`10` cached steps, `cpu_avg=31.2%`, `mem_peak=5,552.2 MiB`) = `655.0s` step (`total_build_seconds=675.17s`, `-31.6%` vs. `987.0s` baseline median). Workloads (reported separately): `control-300` `23.29/min` (`1,096.0s`, `due_p95=121.12s`, `peak_memory_bytes=1832214528`), `candidate-300` `38.38/min` (`778.0s`, `due_p95=123.77s`, `peak_memory_bytes=1881534464`, `PASS_OWNER_APPROVED_FLOOR`).
    - [`47827378489`](https://github.com/trickle-labs/pg-trickle/actions/runs/47827378489) (`bcdf5f0f`, PR `#1600` merge SHA): **`42.28m`** wall (`41.70m` runner-minutes, `queue=29.0s`); `Restore` `11.0s` + `Verify` `20.0s` (`19.68s` `warm_cache_verified`); `control` `355.91s` (`react` `139.3s` + `mdm` `185.7s` inside `trickle` `353.5s` [`122.45s` deps + `228.50s` compile/link], `cpu_avg=58.3%`, `mem_peak=4,575.5 MiB`) + `candidate` `281.42s` (`trickle` `279.6s` [`13.93s` deps + `262.97s` compile/link], `10` cached steps, `cpu_avg=31.4%`, `mem_peak=5,563.0 MiB`) = `638.0s` step (`total_build_seconds=657.01s`, **`-33.4%`** vs. `987.0s` baseline median). Workloads (reported separately): `control-300` `24.54/min` (`1,023.0s`, `due_p95=89.35s`, `peak_memory_bytes=1804480512`), `candidate-300` `39.64/min` (`725.0s`, `due_p95=89.84s`, `peak_memory_bytes=1869234176`, `PASS_OWNER_APPROVED_FLOOR`).
  - **Cancellations & sample limitations (`n=4` passing Workstream B runs)**: Superseding pushes cancelled [`47770243063`](https://github.com/trickle-labs/pg-trickle/actions/runs/47770243063) and [`47824537922`](https://github.com/trickle-labs/pg-trickle/actions/runs/47824537922); `47770249483` failed in `194s` on the fixed PGDG minor check above. Across the `n=4` passing runs (`n=2` `Neoverse-V3` + `n=2` `Neoverse-N2`, below a 10-pair post-merge cohort), single-runner execution keeps runner-minutes ≈ job wall time; warm-SDK + BuildKit stage parallelism cut `Neoverse-N2` `SDK + image` builds from `987.0s` median (`991s` in `47631222494`) to `657.0s–675.2s` (`-31.6%` to `-33.4%`) and total `N2` S1 wall time from `47.1m–51.3m` (`48.35m` median) to `42.28m–43.97m`.

---

## Issue #1595 (Workstream A): Verified pgvector build-once/test-many

Historical evidence: this audit describes the former 0.8.1/0.8.7 matrix, not the current support policy.

### 1. Pre-change hosted baseline cohort (20 recent `pgvector compatibility` runs)

Collected from the GitHub Actions API (`pgvector-conformance.yml`) across 20 consecutive completed runs (`15` full-matrix successes, `1` fast non-pgvector skip [`47767527652`](https://github.com/trickle-labs/pg-trickle/actions/runs/47767527652) at `0.55m` wall / `0.25m` runner, `3` full-matrix cancellations [`47635905515`](https://github.com/trickle-labs/pg-trickle/actions/runs/47635905515), [`47634714618`](https://github.com/trickle-labs/pg-trickle/actions/runs/47634714618), [`47630795072`](https://github.com/trickle-labs/pg-trickle/actions/runs/47630795072) wasting `35.73m` runner-minutes, and `1` fast-skip cancellation [`47767521966`](https://github.com/trickle-labs/pg-trickle/actions/runs/47767521966)):

- **Full-matrix successful cohort (`n=15`, `0.8.1` + `0.8.7`)**:
  - **Wall time**: median `13.63m`, nearest-rank p90 `16.88m` (sample spans `47578395217` through `47713155625`).
  - **Summed runner-minutes**: median `23.20m`, nearest-rank p90 `26.28m`.
  - **Per-step medians / nearest-rank p90s (`n=15`)**:

| Job / Step | Median (s) | p90 (s) | Notes |
|---|---:|---:|---|
| `0.8.1` `setup-pgrx` | 36.0 | 52.0 | Host Rust + cargo-pgrx + PostgreSQL 18 headers |
| `0.8.1` `Pull builder image` | 26.0 | 31.0 | Pulls `ghcr.io/trickle-labs/pg-trickle/builder:pg18` |
| `0.8.1` `Build packaged extension and pgvector image` | 307.0 | 327.0 | Compiles `pg_trickle` from scratch inside `Dockerfile.e2e` + `build_e2e_pgvector_image.sh` (~4s) |
| `0.8.1` `Run bounded installed-extension conformance` | 255.0 | 271.0 | Compiles `e2e_pgvector*` test binaries (~119s) + 44 bounded tests |
| `0.8.1` `Run long centroid CDC window qualification` | 118.0 | 123.0 | Ignored 384-D diverse centroid drift witness |
| `0.8.7` `setup-pgrx` | 35.0 | 50.0 | Host Rust + cargo-pgrx + PostgreSQL 18 headers |
| `0.8.7` `Pull builder image` | 26.0 | 32.0 | Pulls `ghcr.io/trickle-labs/pg-trickle/builder:pg18` |
| `0.8.7` `Build packaged extension and pgvector image` | 277.0 | 320.0 | Duplicate compilation of identical `pg_trickle` extension |
| `0.8.7` `Run bounded installed-extension conformance` | 225.0 | 259.0 | Compiles `e2e_pgvector*` test binaries + 44 bounded tests |
| `0.8.7` `Run long centroid CDC window qualification` | 96.0 | 124.0 | Ignored 384-D diverse centroid drift witness |

- **Sample limitations**: The 15 full-matrix runs come from multiple PR heads and one scheduled `main` run (`47651941512`) under shared `ubuntu-latest` runner queues (`wait` ranged from `0.15m` to `8.72m`). Look-up of [`47631222219`](https://github.com/trickle-labs/pg-trickle/actions/runs/47631222219) confirmed `build_e2e_image.sh` compiled `pg_trickle` in ~243s (`0.8.1`) and ~257s (`0.8.7`), while `build_e2e_pgvector_image.sh` took ~4s per matrix job.

### 2. Compatibility audit and verified build-once/test-many architecture

Source inspection of `Cargo.toml`, `build.rs`, and `src/` confirmed zero compile-time dependency on `pgvector` C headers: `pg_trickle` resolves `pgvector` types, casts, and operators dynamically via PostgreSQL SPI/catalog lookups at runtime. Both matrix jobs previously compiled identical `pg18` release packages inside `pg_trickle_builder:pg18` (`postgres:18.6`, Debian Bookworm, `glibc <= 2.36`) before installing onto `postgres:18.7-bookworm` (`tests/Dockerfile.e2e` `runtime-base`) and overlaying `pgvector/pgvector:0.8.1-pg18` or `0.8.7-pg18` (`tests/Dockerfile.e2e-pgvector`).

The updated [pgvector-conformance.yml](.github/workflows/pgvector-conformance.yml) introduces a dedicated `package-extension` job:

1. **Single verified compilation (`package-extension`)**: Runs `scripts/run_light_e2e_tests.sh --package-in-builder --package-only` inside `pg_trickle_builder:pg18` (without host `setup-pgrx`), clears any stale `CARGO_TARGET_DIR/release/pg_trickle-pg18`, verifies `git rev-parse HEAD == $GITHUB_SHA`, binds `candidate-provenance.json` to `(candidate_commit, run_id, run_attempt, linux/amd64, pg18, release, instrumentation=none, max_glibc <= 2.36, payload_digest)`, and uploads `pgvector-extension-package`.
2. **Verified consumer assembly (`installed-extension` for `0.8.1` & `0.8.7`)**: Downloads `pgvector-extension-package` into a cleared `target/release/pg_trickle-pg18`, assembles `pg_trickle_e2e:latest` via `tests/build_e2e_image.sh --from-package --expected-commit "$GITHUB_SHA" --expected-run-id "$GITHUB_RUN_ID" --expected-run-attempt "$GITHUB_RUN_ATTEMPT"` (reusing `BUILDX_CACHE_SCOPE=pgtrickle-e2e` for `runtime-base`), layers the exact pinned `pgvector` image via `tests/build_e2e_pgvector_image.sh`, and runs `scripts/candidate_provenance.py verify-pgvector-image` to attest every installed `pg_trickle` file digest/size, `pg_config` major `18`, `vector.control` `default_version`, and `vector.so` inside the final container image before executing all 44 bounded cases and the ignored 384-D centroid drift test.
3. **Fail-closed selector and verdict**: `.github/ci-paths.yml` (`pgvector_direct`) now includes `scripts/candidate_provenance.py`, `scripts/run_light_e2e_tests.sh`, `scripts/ci_prepare_disk.sh`, and `tests/Dockerfile.e2e-from-package`; `scripts/check_ci_results.py` (`check_pgvector`) requires both `package-extension` and `installed-extension` to succeed whenever selected.

### 3. Negative controls and validation status

- `scripts/test_candidate_provenance.py` verifies `run_id`/`run_attempt` binding, `verify_pgvector_image_output()` rejection of mismatched `pgvector` version, wrong PG major, invalid/symlinked `vector.so`, tampered `pg_trickle.so` SHA-256, and `tests/build_e2e_image.sh --from-package` rejection of missing provenance and stale `run_id` artifacts.
- `scripts/test_ci_pr_suite.py` (`PgvectorVerdictTests`, `PathSelectionTests`) verifies fail-closed rejection when `package-extension` or `installed-extension` is failed, cancelled, skipped, or missing, while preserving draft/non-pgvector skips.
- `scripts/test_ci_test_reports.py` (`test_pgvector_report_rejects_incomplete_labels_and_run_mismatch`) additionally verifies fail-closed rejection when `pgvector-centroid-drift` is missing from required labels or when `expected_run_id` mismatches.
- **Hosted after-cohort (`n=6` Workstream A runs: [`47769675515`](https://github.com/trickle-labs/pg-trickle/actions/runs/47769675515), [`47775767845`](https://github.com/trickle-labs/pg-trickle/actions/runs/47775767845), [`47827104122`](https://github.com/trickle-labs/pg-trickle/actions/runs/47827104122), [`47836100864`](https://github.com/trickle-labs/pg-trickle/actions/runs/47836100864), [`47847183445`](https://github.com/trickle-labs/pg-trickle/actions/runs/47847183445), [`47854928147`](https://github.com/trickle-labs/pg-trickle/actions/runs/47854928147))**:
  - **Wall time (`n=6`)**: median **`12.15m`**, nearest-rank p90 **`14.02m`** (`[12.80, 12.77, 14.02, 11.52, 11.53, 10.35]`, vs. `13.63m` baseline median / `16.88m` p90: **`-1.48m` / `-10.9%`** median, **`-2.86m` / `-16.9%`** p90).
  - **Summed runner-minutes (`n=6`)**: median **`18.36m`**, nearest-rank p90 **`19.97m`** (`[18.87, 19.97, 19.35, 17.77, 17.85, 15.93]`, vs. `23.20m` baseline median / `26.28m` p90: **`-4.84m` / `-20.9%`** median, **`-6.31m` / `-24.0%`** p90).
  - **Queue & orchestration**: summed per-job queue wait median **`0.20m`**, p90 **`2.48m`** (`pkg->matrix_start` `2s–4s` in 5/6 runs, `35s` in `47827104122`).
  - **Artifact & transfer (`n=6`)**: `pgvector-extension-package` = `8,110,961–8,111,198` bytes (`7.74 MiB`, `159` files); upload median `2.0s` (p90 `3.0s`), download medians `1.5s` (`0.8.1`) and `2.0s` (`0.8.7`).
  - **Per-step medians / nearest-rank p90s (`n=6` vs. `n=15` baseline medians)**:

| Job / Step | Baseline med (s) | After med (s) | After p90 (s) | Delta (med) |
|---|---:|---:|---:|---:|
| `Package pgvector candidate extension` (total) | — | 257.5 | 277.0 | Compiles once (`Pull` `29.5s`, `Package` `205.0s`, `Upload` `2.0s`) |
| `0.8.1` `setup-pgrx` | 36.0 | 33.0 | 49.0 | -8.3% |
| `0.8.1` `Assemble pgvector image` (vs. pull+build) | 333.0 | 31.5 | 33.0 | **-90.5%** (`Download` `1.5s`) |
| `0.8.1` `Run bounded conformance` | 255.0 | 216.5 | 266.0 | -15.1% |
| `0.8.1` `Run long centroid drift` | 118.0 | 93.5 | 125.0 | -20.8% |
| `0.8.7` `setup-pgrx` | 35.0 | 36.5 | 60.0 | +4.3% |
| `0.8.7` `Assemble pgvector image` (vs. pull+build) | 303.0 | 27.0 | 34.0 | **-91.1%** (`Download` `2.0s`) |
| `0.8.7` `Run bounded conformance` | 225.0 | 232.0 | 263.0 | +3.1% |
| `0.8.7` `Run long centroid drift` | 96.0 | 95.5 | 122.0 | -0.5% |

  - Combined `build/assembly` step median across `Package` + `0.8.1` + `0.8.7` dropped from `636.0s` (`10.60m`) to **`316.0s` (`5.27m`, `-50.3%`)**.
  - **PR #1599 failure/cancellation accounting & end-to-end PR gate**: Initial draft runs (`47769669924` / `47769669902`) and merge-commit run [`47824342495`](https://github.com/trickle-labs/pg-trickle/actions/runs/47824342495) (superseded by rebase) were cancelled cleanly. Companion `CI` run `47769675634` (`41.10m` wall, `143.27m` runner) hit one unrelated atomicity timeout; after rebasing onto `main`, PR `CI` surfaced pre-existing scheduler races in `e2e_v078_tests::test_dvm2_correlated_aggregate_cte_rewrite` ([`47836101141`](https://github.com/trickle-labs/pg-trickle/actions/runs/47836101141), fixed in `78ccaf1c` -> `e8fd8fc0`) and `e2e_v108_conformance_tests::test_v108_snapshot_restore_reinitializes_downstream_and_invalidates_consumer` ([`47847183788`](https://github.com/trickle-labs/pg-trickle/actions/runs/47847183788), fixed in `d06cb19d` -> `b0e86fd8`), after which PR #1599 passed 26/26 non-skipped checks in [`47854928576`](https://github.com/trickle-labs/pg-trickle/actions/runs/47854928576) (`Sensitive E2E gate (1/2)` `31m24s`, `(2/2)` `29m34s`) + [`47854928147`](https://github.com/trickle-labs/pg-trickle/actions/runs/47854928147) (`10.35m` wall, `15.93m` runner). Sample limitation: `n=6` pre-merge PR runs (`< 10` target until nightly/post-merge runs on `main` accumulate).

---

## Issue #1707: Enforced Autonomous Merge Qualification & Base Freshness

> Historical record of the December 20 activation. The workflow freshness
> checks described here are superseded by the candidate-scoped policy below;
> the live strict-required-checks ruleset remains active until an explicitly
> authorized, separately verified merge-queue rollout.


### 1. Live Repository Governance Inventory (2026-12-19)

Direct GitHub REST and GraphQL inspection on `2026-12-19` recorded:
- **Repository (`trickle-labs/pg-trickle`, public Organization repository)**:
  - `default_branch`: `main`
  - `allow_merge_commit`: `true`, `allow_squash_merge`: `true`, `allow_rebase_merge`: `true`
  - `allow_auto_merge`: `false`, `delete_branch_on_merge`: `true`
- **Classic branch protection (`/branches/main/protection`)**: `404 Branch not protected` (unset).
- **Active repository ruleset `13289237` (`Protect main`)**:
  - `target`: `branch`, `enforcement`: `active`, `conditions.ref_name.include`: `["~DEFAULT_BRANCH"]`
  - Active rules: `deletion`, `non_fast_forward`, `pull_request` (`required_approving_review_count: 0`, `dismiss_stale_reviews_on_push: false`, `require_code_owner_review: false`, `require_last_push_approval: false`, `required_review_thread_resolution: false`, `require_extra_approval_for_unattributed_changes: true`, `allowed_merge_methods: ["merge", "squash", "rebase"]`), `required_linear_history`
  - `bypass_actors`: `[]` (`current_user_can_bypass: "never"`)
  - Missing enforcement prior to activation: **no `required_status_checks` rule** and **no `merge_queue` rule** (`mergeQueue: null` in GraphQL).
- **Merge queue availability**: Supported on public organization repositories on GitHub, though not enabled.

### 2. Base-Freshness Mechanism Selection

| Mechanism | Evaluation |
|---|---|
| **Strict up-to-date branch protection** (`required_status_checks` with `strict_required_status_checks_policy: true`) | **Selected.** Mechanically requires `PR correctness` and `pgvector compatibility verdict` to pass on the PR head SHA *and* requires the PR head to be up to date with `main` at merge time. Preserves existing linear `squash`/`rebase` merges (`gh pr merge --squash --match-head-commit`), avoids `merge_group` payload incompatibility (`github.event.pull_request.*` is absent on `merge_group`), and avoids serializing fast docs-only PRs behind runtime PRs. |
| **GitHub Merge Queue** (`merge_queue` + `merge_group`) | Not selected. Would require disabling direct PR merges, enabling auto-merge/enqueue flows, rewriting `.github/workflows/ci.yml` and `.github/workflows/pgvector-conformance.yml` for `merge_group` events (where `github.event.pull_request` is null), and paying an extra `merge_group` qualification cycle per PR. |

### 3. Reliable Terminal Verdicts & Fail-Closed Freshness Controls

1. **Unconditional `pull_request` triggers for required verdicts**:
   - Removed `pull_request.paths-ignore` from [ci.yml](.github/workflows/ci.yml) so `AGENTS.md`-only, `openwiki/**`-only, `.openwikiignore`-only, `.agents/skills/openwiki/**`-only, `.codex/config.toml`-only, and `docs/agents/openwiki.md`-only PRs trigger `CI` and emit `PR correctness` alongside `pgvector compatibility verdict` ([pgvector-conformance.yml](.github/workflows/pgvector-conformance.yml)).
   - Risk-based path classification remains in [.github/ci-paths.yml](.github/ci-paths.yml), keeping `runtime=false` and `pgvector_shared=false` so docs/agent-metadata PRs skip Rust compilation, Docker builds, and E2E suites while still running static contracts and pinned proofs.
2. **Fail-closed head, base, and draft/ready verification (`scripts/check_ci_results.py`)**:
   - `release-qualification-contract` (`ci.yml`) and `select` (`pgvector-conformance.yml`) export `candidate_commit`, `base_commit`, and `pr_draft`.
   - `pr-correctness` and `pgvector-verdict` resolve the live target base SHA (`git ls-remote origin "refs/heads/${GITHUB_BASE_REF}"`) and, when ready (`!draft`), check GitHub's `compare/${current_base}...${head}` status.
   - `scripts/check_ci_results.py` fails closed when:
     - Any selected job is `failure`, `cancelled`, `skipped`, or `missing` (or any non-selected dependency is `failure` or `cancelled`).
     - `candidate_commit` is missing, malformed, or mismatches `CI_HEAD_SHA`.
     - `base_commit` is missing, malformed, or mismatches `CI_BASE_SHA`.
     - `pr_draft == "true"` is evaluated under a ready/merge context (`CI_DRAFT=false`), even for non-runtime PRs with no skipped jobs.
     - On ready PRs (`!draft`), `base_commit` mismatches live `CI_CURRENT_BASE_SHA` (target base moved mid-run) or `CI_BASE_COMPARE_STATUS` is not `"ahead"` or `"identical"` (head is behind/diverged from `main`).
3. **Run-scoped candidate package binding**:
   - [ci.yml](.github/workflows/ci.yml) (`light-e2e-package`, `phase0-sensitive-qualification`, `release-evidence-runtime`, `light-e2e-tests`, `lsn-candidate-runtime`, `e2e-sensitive-gate`) and [scripts/run_light_e2e_tests.sh](scripts/run_light_e2e_tests.sh) bind packaged artifacts to exact `(candidate_commit, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT)` with `PGT_REQUIRE_PROVENANCE=1`, rejecting missing or substituted packages from other runs.
4. **Executable regression controls (`scripts/test_ci_pr_suite.py`, `scripts/test_candidate_provenance.py`)**:
   - Cover passing/failed/missing/skipped/cancelled jobs, stale head SHA, stale event/live base SHA, behind/diverged heads, draft-only qualification presented as complete, substituted package `run_id`s, docs-only/AGENTS-only/OpenWiki-only PRs, policy-only PRs, and concurrent-base-change two-PR race simulations.

### 4. Owner-Authorized Ruleset Activation & Emergency Recovery Procedure

> **Activation gate**: Updating live Ruleset `13289237` requires explicit repository-owner authorization and must be executed only after the workflow/script PR is merged and verified on `main`.

**Activation record (2026-12-20)**: With explicit owner authorization, ruleset `13289237` was updated through the REST API (no bypass actors, `bypass_actors: []`). Rules are now `deletion`, `non_fast_forward`, `pull_request`, `required_linear_history` and `required_status_checks` (`strict_required_status_checks_policy: true`; `PR correctness` and `pgvector compatibility verdict`, `integration_id: 15368`). Allowed merge methods are unchanged. The pre-change ruleset is the rollback reference: removing the `required_status_checks` rule restores it.

**Approved ruleset update (`PUT /repos/trickle-labs/pg-trickle/rulesets/13289237`)**:
Retain all existing rules (`deletion`, `non_fast_forward`, `pull_request`, `required_linear_history`) and append:
```json
{
  "type": "required_status_checks",
  "parameters": {
    "strict_required_status_checks_policy": true,
    "do_not_enforce_on_create": false,
    "required_status_checks": [
      { "context": "PR correctness", "integration_id": 15368 },
      { "context": "pgvector compatibility verdict", "integration_id": 15368 }
    ]
  }
}
```
(`integration_id: 15368` is GitHub Actions.)

**Post-activation verification**:
1. Inspect `gh api repos/trickle-labs/pg-trickle/rulesets/13289237` and verify `required_status_checks` lists `PR correctness` and `pgvector compatibility verdict` with `strict_required_status_checks_policy: true` and `bypass_actors: []`.
2. Positive check: confirm a ready, up-to-date PR with both required checks `success` is mergeable (`mergeable_state == "clean"`).
3. Negative checks (without admin bypass):
   - Confirm a PR with missing, pending, or failed `PR correctness` or `pgvector compatibility verdict` is blocked (`mergeable_state == "blocked"`).
   - Concurrent-base check: given two PRs passing against initial base `M0`, merge PR 1 (`M0 -> M1`) and confirm PR 2 becomes `mergeable_state == "behind"` and cannot merge until updated onto `M1` and re-qualified.

**Emergency recovery procedure**:
If a GitHub Actions outage or runner incident prevents `PR correctness` or `pgvector compatibility verdict` from running during an urgent production fix:
1. Do **not** add silent permanent bypass actors or disable `required_linear_history`/`pull_request` rules.
2. Repository owner records an incident note on the emergency issue/PR, explicitly documents why local equivalent qualification passed for the exact `(head_sha, base_sha)` pair, and temporarily switches Ruleset `13289237` `enforcement` to `"evaluate"` (or removes the affected check via `PUT /repos/trickle-labs/pg-trickle/rulesets/13289237`) only for the duration of the emergency merge.
3. Immediately restore `enforcement: "active"` with `strict_required_status_checks_policy: true` and both required checks (`PR correctness`, `pgvector compatibility verdict`), verify via `gh api`, and trigger full CI on `main` once runners recover.


---

## Candidate-scoped CI freshness and integration qualification (2026-12-22)

### Policy

| Qualification | Immutable identity | What success means |
|---|---|---|
| Draft/ready PR validation | Event PR head SHA, event base SHA, workflow SHA (synthetic PR merge), draft state and event kind | Selected static/runtime checks passed for the recorded snapshot. A subsequent movement of `main` is not a test failure. |
| Integration (`merge_group.checks_requested`) | Queue event `head_sha` (= workflow SHA) and `base_sha`; non-draft event kind | All selected required checks passed against the actual combined candidate, including queued predecessors. A replacement group needs its own verdicts. |
| Push/nightly/manual | Exact workflow SHA | Existing post-merge or scheduled coverage, not permission to merge a different commit. |
| Release qualification/publication | Exact release source, build and accepted publication evidence identities | Existing release contract, artifact digests, installation attestations and run/attempt checks remain mandatory. PR/queue green checks are not release proof. |

Both required check names remain unchanged: **PR correctness** and
**pgvector compatibility verdict**. Their terminal steps no longer call
`git ls-remote` or GitHub's live compare API. These mutable reads raced with
other merges, could fail on network errors, and were not atomic with a merge.
They now reject missing/malformed or mismatched event head/base/workflow SHA,
event kind, draft state and selected job results. A PR head and its synthetic
workflow SHA are deliberately recorded separately: contract/light E2E jobs
use the PR head, while normal checkout and pgvector package jobs use the
workflow SHA. No artifact is relabelled. Package and test report verification
continues to bind the actual checkout's commit, run ID, attempt and payload
digests; queue jobs use the group SHA throughout. Release workflows and their
evidence consumers are unchanged.

Both workflows now subscribe to `merge_group: checks_requested`, select paths
against the immutable queue base/head pair with paths-filter v4, and run the
same ready-only gates when selected (including package E2E, sensitive, upgrade,
Windows, recovery, ASan, intersect and pgvector checks). Missing queue filter
outputs fail closed. Queue concurrency is separate from PR/push/nightly events;
GitHub determines which group SHA is current. Metadata-only groups retain
cheap checks. A group with runtime changes can incur another full selected
qualification cycle; no cross-run artifact reuse is introduced.

### Availability and safe rollout

Read-only REST inspection on 2026-12-22 at main
`d5736a205bfd92d430396f1f2f5ce3475e9df57e` found a public organization repository,
`allow_auto_merge=false`, and active
[ruleset 13289237](https://github.com/trickle-labs/pg-trickle/rules/13289237)
with `strict_required_status_checks_policy=true`, both Actions-sourced required
checks, linear history and no bypass actors. No merge-queue rule is configured.
Classic protection detail was unavailable to the connector (403).
[GitHub's availability documentation](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue)
confirms eligibility for public repositories owned by organizations; actual
queue settings and activation must be verified by a repository administrator.

1. Merge and verify this workflow change under the existing strict protection
   using the trusted base policy. Do not relax required checks to get it merged.
2. **Until queue activation:** keep strict up-to-date checks and current
   head/base qualification at merge time. PR results are still meaningful
   after base movement, but GitHub can require an update/requalification
   before merging. Do not treat green PR validation as merge authorization.
3. After explicit owner approval, configure the repository-level merge queue
   on the default branch (no wildcard), retain both required checks with
   GitHub Actions as source, no bypass actors and linear history (squash or
   rebase as supported by queue settings). Replace strict up-to-date gating
   only as part of the same enforced queue transition. Choose timeout and
   build concurrency from observed ready-CI durations; do not silently
   bypass failures. Confirm any applicable companion qualification (S1,
   lint, security, shipping and other project-mandated gates) is satisfied
   for the integrated candidate or mechanically enforced before admitting
   unattended queue merges. Those workflows' triggers are unchanged here.
4. In a controlled rollout, enqueue two passing PRs; verify both required
   checks run on and approve each exact merge-group SHA, including the
   selected runtime and pgvector artifact checks. Advance the base or remove
   a predecessor and verify GitHub invalidates/replaces the affected group.
   A missing, cancelled or failing required check must prevent merging.
   Verify a metadata-only group remains cheap and a release cannot consume
   unrelated PR/group artifacts. Record observed group SHAs and run IDs.
5. If queue configuration or live qualification is unavailable or fails,
   restore/retain strict up-to-date gating and both required checks with no
   bypass. Never leave a permissive direct-merge gap. Keep the branch-tip
   policy in server-side rules, not a verdict's last-second network query.

This code change does not activate or modify repository settings. Queue
availability is established from repository type and GitHub documentation;
actual hosted merge-group behavior remains to be proven during rollout.

---

## Capacity-constrained merge queue qualification (2026-12-22)

### Observed capacity and baseline

Read-only inspection after PR #1786 merged at
`aa3fea04dfc7ba35347e492ed381216d8fce7c34` confirmed the mandatory
`Protect main` merge queue (ALLGREEN, squash, both Actions-sourced verdicts,
no bypass actors). The owner reduced build concurrency from 3 to 1; the
observed configuration retains min/max merge group sizes 1/3 and the
180-minute check timeout. Strict up-to-date checks are still enabled in the
observed API response. The first observed merge-group CI and pgvector runs
([CI 51039585634](https://github.com/trickle-labs/pg-trickle/actions/runs/51039585634),
[pgvector 51039585449](https://github.com/trickle-labs/pg-trickle/actions/runs/51039585449))
were running, not yet a verified successful merge.

The 30-day PR workflow listing (2026-11-22 through 2026-12-22) was API-capped at
2,500 results. Sampled completed CI/pgvector job executions at three points
in that period, measuring sum of non-skipped job start-to-completion minutes
(including failures, excluding queue wait; not billed minutes):

| PR CI / pgvector run IDs | Outcome (CI / pgvector) | Observed runner-min | Jobs now deferred (runner-min) |
|---|---|---:|---:|
| 45280137027 / 45280137006 (Nov 23) | success / success | 195.8 | 188.2 |
| 48120876534 / 48120876499 (Dec 8) | success / success | 154.1 | 145.2 |
| 48110818688 / 48110818450 (Dec 8) | success / success | 170.6 | 162.1 |
| 51018118512 / 51018118246 (Dec 22) | failure / success | 184.6 | 177.6 |
| 51019118013 / 51019117846 (Dec 22) | failure / success | 197.1 | 189.7 |

These deliberately selected runtime-heavy examples are not a random sample
or a prediction of repository-wide savings. They demonstrate the size of
the duplicated proof layer; a green PR followed by a comparable queue group
could avoid roughly 145–190 runner-minutes of PR-side duplicate work in these
examples. Failed candidates may now fail later in the queue instead of on PR
CI; no savings are assumed for those failures. The API listing also showed
superseded cancelled runs and simultaneous scheduled, PR, push and merge
group jobs. Actual cache hit savings, full 30-day runner totals and
post-rollout comparisons remain unmeasured.

### Workload allocation

| Check | Ordinary draft/ready PR with verified queue | Merge group | Queue unavailable / policy-changing PR |
|---|---|---|---|
| Static contract, formatting, path selection, candidate provenance | Retain | Retain | Retain |
| Runtime unit tests | Retain | Retain | Retain |
| Integration tests | Defer | Retain | Retain |
| Package/light E2E and LSN runtime | Defer | Retain when selected | Existing ready-PR selection |
| Release evidence runtime, sensitive Phase 0 and broad sensitive E2E | Defer | Full tier only | Existing ready-PR selection |
| Windows, shipping, recovery, ASan, INTERSECT | Defer | Retain when selected | Existing ready-PR selection |
| Published upgrade runtime | Defer | Full tier when selected | Existing ready-PR selection |
| pgvector package/install matrix | Defer | 1.0.0 for routine shared changes; both 0.8.7 and 1.0.0 for full/direct changes | Existing ready-PR selection |
| Companion workflows (S1, lint, security, dependency policy, etc.) | Unchanged | Unchanged | Unchanged |
| Push, nightly/manual, release/publication | Phase 0 also runs on scheduled/manual CI; otherwise unchanged | N/A | Same |

Both required verdicts remain stable and validate explicit
`defer_to_queue` selector output. A merge-group, scheduled or manual run
cannot report deferred qualification. The exact queue SHA and base,
workflow/run/attempt and package/report digests still bind all evidence;
no cross-run artifact reuse or release-proof substitution is introduced.

The small read-only governance check in `scripts/ci_queue_policy.py`
allows deferral only for ordinary PRs to main in this repository, after
confirming ruleset 13289237 is active, targets the default branch, requires
both Actions verdicts and an ALLGREEN squash queue, and retains existing
linear history, PR and non-fast-forward/deletion protection. GitHub may omit
bypass actors for read-only callers; maintainers must preserve the verified
no-bypass invariant. If the API fails, the ruleset changes unexpectedly,
the diff is incomplete, the PR head predates the helper, or the PR modifies
CI/qualification policy, fall back to the previous full PR selection.
The governance read is not a test of a moving base SHA and cannot make a
valid PR fail due to a base change.

Companion gates remain project requirements even though the queue mechanically
enforces only the two aggregate checks. Verify these before enqueueing or
automated admission. Do not enqueue a policy-changing PR solely on its own
modified, cheaper validation. This PR triggers the original selected ready
qualification plus the queue gates.

### Representative integration tier

A healthy main branch does not require every release-grade test on every
small merge. For the exact integrated merge group, use a limited routine
tier only when the **entire** diff consists of Cargo.lock, src/bin/**,
src/diagnostics.rs, src/metrics_server.rs, src/monitor/** or src/otel.rs.
The positive allowlist and its complementary filter must both prove this;
mixed groups, missing selection, core, unknown, test, SQL and CI-policy
changes do not get reduced qualification. A selected sensitive-runtime
flag is incompatible with the routine verdict.

Routine runtime groups still need unit and integration tests, the exact
candidate package, all three installed light E2E shards and the checked LSN
runtime. They retain selected Windows, shipping and risk-specific checks.
The broad sensitive E2E gate, two-BGW Phase 0 and release-evidence runtime
(including the published-upgrade runtime) move off this routine critical
path. The latter runtime and broader E2E remain on scheduled/manual CI;
Phase 0 is also run there. Shared pgvector changes retain installed 1.0.0
coverage (including the upgrade witness using 0.8.7); direct pgvector changes,
other groups and scheduled/manual conformance retain both versions.

This is an explicit risk trade-off: a regression outside representative
coverage can reach main and be discovered by scheduled or release testing.
The release workflow and its exact-candidate package qualification are not
changed, and scheduled/full checks are not represented as equivalent
evidence for a routine group. No reuse of an earlier successful release
or another queue candidate is allowed. Light E2E consumers explicitly
select the verified downloaded package directory instead of the cached
local light-E2E directory, while still requiring commit/run/attempt
provenance.

### Rollout, rollback, and measurement

- Keep build concurrency at 1 initially. This bounds speculative queue work;
  it does not itself reduce total CI minutes. Do not cancel live jobs merely
  to improve statistics.
- Keep both required checks and the mandatory queue. If the queue is to be
  disabled, first restore full PR selection and retrigger/revalidate all
  open PRs that had deferred results, then change governance with explicit
  owner approval. A green old deferred PR must not authorize a direct merge.
- Dependabot already ran weekly; group Cargo patch version updates and
  GitHub Actions minor/patch version updates. Major and security updates
  are not grouped by this configuration. Docker updates remain unchanged.
- Observe the first cheap ordinary PR verdict and representative and full queue verdicts on
  matching events, inspect selected jobs and exact artifact bindings, and
  compare runner-minutes per merged PR, queued job time, queue invalidations
  and first-attempt outcomes over a comparable 30-day window. Audit nightly,
  cache misses and matrix parallelism before making further reductions;
  no release or companion proof cuts are proposed here. Measure the added scheduled Phase 0 cost as well as avoided routine queue work.

## Merge queue profiling and staged subsystem selection

The merge queue still requires both aggregate verdicts. PR deferral, draft
behavior, companion checks, the proof dependency before packaging and the
separate release qualification contract are unchanged. No candidate package
or test result crosses a workflow run, run attempt or candidate boundary.
This policy change itself must pass full ready-PR and queue qualification.

### Changes effective on merge

- The container builder already supplies pgrx. Skip host setup in the CI
  packaging job only. Keep separate CI and pgvector packages because their
  run IDs and immutable evidence are independent.
- Move the isolated mixed-scheduling binary from shard 2 to shard 1. In
  [#1790's CI run](https://github.com/trickle-labs/pg-trickle/actions/runs/51062242460)
  it took 150 seconds of the 33-minute shard. The other shard took 28
  minutes including recovery repetitions. Keep the two runners, serial
  phases and isolated barriers. This is a measured static rebalance.
- Queue the two longest vector drift cases first. When the same installed
  image job also runs the functional manifest, subtract exact binary/case
  pairs from the two-thread bounded invocation. The functional verifier
  requires each declared case exactly once with no retries. Both 0.109.0
  and 0.110.0 pgvector inventories currently agree. The release runner
  retains its existing manifest. The independent, single-thread 384-dimension
  drift check remains required even though the test name also occurs in
  the two-thread suite.
- Keep the source-owner RLS test in the full harness even for routine
  groups by using the existing LSN job's installed image. Require its
  passing case ID there or on sensitive shard 1. The
  [#1778 queue diff](https://github.com/trickle-labs/pg-trickle/actions/runs/51039585634)
  was lockfile-only and encountered this failure. Light coverage alone
  did not reproduce the full-harness conditions.
- Isolate the exact fuse restart observation in nextest. Disable the
  background scheduler only in three manually driven fixtures implicated
  in nightly failures. Require completed refreshes before checking the
  DDL and rank results. Keep the exact assertions and zero test retries.
- The daily **Merge queue performance and nightly health** workflow
  also supports manual dispatch. It reads the latest completed attempts
  for up to ten groups and three nightly runs per workflow, paginates jobs
  and writes a step summary and 30-day JSON artifact. Compare by SHA.
  Use the slower completion for elapsed time and sum runner execution
  across workflows. Wait is job creation to start on the traced dependency
  path. Historical paths use the checked-out workflow definitions.
  This diagnostic does not qualify candidates.

### Observe and activate

Leave the Actions repository variable `PGT_QUEUE_MODE` unset during
observation. The default preserves #1790's existing routine and full
selection, with the improvements above. Each merge-group selector reports
the proposed and active plan. For proposed subsystem plans, inspect
`selection-audit.json` in each sensitive shard artifact alongside the full
test reports. The audit identifies failed or retried cases outside the
proposal. A failed or incomplete shard cannot demonstrate equivalence.
Check pgvector's bounded, drift and functional results independently.
Review representative groups, historical failures and any omissions before
setting the repository variable to `targeted`.

With targeted mode requested, each workflow independently checks its own
three most recent completed scheduled main runs. They must all be successful
on attempt one, with maximum ages of 48, 72 and 96 hours respectively.
A stale, failed, missing or unreadable history restores that workflow's
previous selection. These runs are a health signal only. They cannot
satisfy a queue or release verdict. Clear the variable to roll back for
new groups. Requalify in-flight groups if the selection is suspect.

The selector compares the event's exact base and head with renames disabled.
It never consults the latest main tip. Outside merge groups it cannot reduce
coverage. Unknown modules, additions outside the cycle pattern, deletions,
mode changes, policy edits, unrelated test changes or incomplete comparisons
retain the prior selection. A union of recognized modules selects the union
of their tests. Broader regressions may first appear in nightly CI when
targeted mode is active. Keep release testing independent.

| Integrated change | Sensitive coverage when targeted |
|---|---|
| Known scheduler, CDC/WAL, DVM operator, shadow refresh, security-context or vector modules | Mandatory core plus every selected subsystem in scripts/ci_merge_plan.py |
| Mechanical version cycle | Core, upgrade, dump, preflight and conformance binaries |
| Existing routine allowlist | Existing representative package, light and LSN checks plus full-harness RLS |
| Broad or uncertain changes | Existing full selection |

A cycle must include a version-only Cargo package and lockfile transition,
a byte-identical installation archive and a new comment-only migration.
Other paths are limited to the documented metadata, examples, version pins
and mechanically checked upgrade fixtures in the selector. Catalog, shipping,
published upgrade, ASan, failure recovery, mutation, Windows, Phase 0,
integration and provenance gates retain their existing path conditions.
The cycle classifier does not waive upgrade checks.

For eligible routine, scheduler-only, shadow-only and verified cycle groups,
pgvector retains the selected version matrix, bounded conformance, long
single-thread centroid check and real 0.8.7 to 1.0.0 upgrade on the 1.0.0
leg. Only the remaining functional suite moves off that queue path. A
direct vector change retains full functional coverage. The cycle exception
covers only a mechanically checked SQL policy archive pointer update.
Scheduled/manual pgvector runs still qualify both versions. Track first
attempt failures, median and p90 elapsed time, runner minutes and nightly
failures separately before broadening the eligible paths.
