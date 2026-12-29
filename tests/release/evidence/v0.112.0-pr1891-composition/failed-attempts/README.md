# PR #1891 failed qualification attempts

These reports preserve first-attempt failures from the direct and ordered
TimescaleDB upgrade witnesses. Each run's full workflow artifact remains
available from the linked GitHub Actions run; this directory keeps the raw
upgrade qualification JSON and first failing transcript for both architectures.

| Run | Candidate | Observed failure | Disposition |
|---|---|---|---|
| [52406844924](https://github.com/trickle-labs/pg-trickle/actions/runs/52406844924) | `9ab532aa51717947dd2d3f0d22526d1415cb8816` | Matrix cases passed, but the upgrade oracle required a valid AUTO gapfill consumer to be marked `needs_reinit`. The observed active FULL-only consumer retained a valid frontier and did not need reinitialization. | Corrected the protected-recovery expectation to accept the valid FULL-only state and separately qualify its next FULL refresh. |
| [52412392076](https://github.com/trickle-labs/pg-trickle/actions/runs/52412392076) | `c5b08e635394ca8461407e9842910e9fbdc80ba0` | Matrix cases passed, but the lagging differential consumer was required to continue differentially across an extension boundary. Actual evidence was `REINITIALIZE/COMPLETED/FULL`, requested/effective mode `DIFFERENTIAL`, reason `SCHEMA_CHANGED`. | Corrected the witness to require protected per-consumer reconstruction, preserve the other consumer's pending CDC, then check subsequent maintenance. |
| [52418817238](https://github.com/trickle-labs/pg-trickle/actions/runs/52418817238) | `d422d7da7f7c9184fd39a2790948726bffc5f3b7` | All 236 matrix cases passed. Both 2.31.2 upgrade-order jobs rejected the valid AUTO gapfill recovery record `REINITIALIZE/COMPLETED/FULL`, effective FULL, persisted compatibility mode FULL. | Corrected the report oracle in `6f96304c587dbd20993da9282a9b76004e01213f` to accept persisted AUTO or FULL only when the actual strategy is FULL and the requested mode is AUTO. |
| [52422914292](https://github.com/trickle-labs/pg-trickle/actions/runs/52422914292) | `ea8f169` | All 236 SQL/lifecycle matrix cases passed. Both 2.31.2 upgrade-order jobs rejected the valid AUTO gapfill recovery record `REINITIALIZE/COMPLETED/FULL`: the actual requested mode was AUTO and effective mode FULL, while protected recovery persisted the compatibility `refresh_mode` as FULL. | Corrected in `6f96304c587dbd20993da9282a9b76004e01213f` to accept the protected recovery disposition with explicit FULL strategy; the complete matrix and upgrade set remains required on the final candidate. |

The complete per-architecture JSON and first direct-upgrade transcript for
each attempt are in the corresponding `linux-amd64/upgrade-orders/` and
`linux-arm64/upgrade-orders/` directories. None of these failure records is
discarded or reclassified as a passing attempt.

## Superseded runs

These runs have no qualification credit: [52417937579](https://github.com/trickle-labs/pg-trickle/actions/runs/52417937579) and [52422513015](https://github.com/trickle-labs/pg-trickle/actions/runs/52422513015) were cancelled before their required-case step; [52420531219](https://github.com/trickle-labs/pg-trickle/actions/runs/52420531219) was cancelled while pending with no jobs; [52418804312](https://github.com/trickle-labs/pg-trickle/actions/runs/52418804312) was cancelled during exact-case execution and remains an incomplete attempt. Their cancellations were retained as workflow history and were not treated as test passes or test failures.

The first local `just test-light-e2e` invocation used run id
`light-e2e-17273-1798510094`. The wrapper hit Bash's `set -u` handling of the
empty `capture_args` array at `scripts/run_light_e2e_tests.sh:607` before
starting Nextest, then cleaned up and returned success without a case report.
It has no test credit. A host run through the Cargo fallback is recorded
separately after it completes.

The first complete broad local run, `full-e2e-19957-1798511552` (Nextest
`ba93e95f-a619-4258-a1f2-60c7904db089`), used Python 3.9 and no retries. It
executed 2,934 tests: 2,932 passed and these two failed before their benchmark
logic ran because Python 3.9 cannot evaluate `Path | None`:

- `test_live_rag_batched_benchmark_compares_equivalent_corpora`
- `test_live_rag_mixed_benchmark_guards_churn_before_refresh`

The raw output is retained in
`../local-runs/full-e2e-amd64-pg18.7-python39-first-attempt.log`. The retry
uses the task-local Python 3.12 executable and has zero retries. A separate
attempt to start that retry omitted the required report manifest; the report
tool rejected it before Nextest started, so it has no test-case credit.

The first Python 3.12 broad run, `full-e2e-36116-1798515340`, completed 2,934
selected tests with
2,933 passing, one failing, and 219 configured skips. The failure was
`test_partitioned_st_hash_custom_modulus`. That invocation omitted Nextest's
`ci` profile, so the report wrapper retained `missing_report` rather than
JUnit or the test's error detail. The same case passed 1/1 in a targeted
zero-retry run with `--profile ci` (`full-e2e-partition-repro-20261229`, with
109 sibling cases filtered). This does not turn the broad first attempt into
a pass. A complete zero-retry run with `--profile ci` and immutable JUnit
capture was then started as attempt 3 (`full-e2e-py312-ci-20261229`, Nextest
`672bdd69-14c6-42a0-b5aa-08f20f53cff6`). It was stopped after 1,087/2,934
tests: 1,080 passed and seven JUnit failures were recorded; 219 cases were
reported skipped and 1,847 were not run after interruption. Two tests rejected
the concrete runtime strategy `agg_fast_path`, which is the executor's
algebraic aggregate DML path. The strict oracle now accepts that strategy only
with effective mode `DIFFERENTIAL`, and the Python oracle has a positive
regression. A separate diagnostics test could not retrieve the container's
PostgreSQL port before harness timeout; four later tests received SIGINT when
the run was stopped. None is counted as a pass. The raw JUnit and invocation
metadata, including the test names and dispositions, are retained under
`../local-runs/full-e2e-report-py312-ci/invocations/`.

The first post-edit `just check-docs-drift` attempt also used default Python
3.9 and failed while importing the generator's `Path | None` annotation. The
unchanged command passed when rerun with the task-local Python 3.12 first on
`PATH`; generated catalogs were current and the CI suite allocator listed all
targets successfully.

The upgrade-order strategy unit test also exposed two temporary oracle edits.
The first `scripts.test_timescaledb_upgrade_orders` run failed one synthetic
fixture because it still labeled a concrete strategy as the generic
`DIFFERENTIAL` mode. A following 26/26 run accepted that fallback, but review
showed it could not prove which executor ran. The fixture now uses `merge`,
and the final oracle allowlist rejects `DIFFERENTIAL`, NULL, unknown labels,
and mismatched APPEND_ONLY/effective-mode evidence. The final focused run
passed 25/25.

After that focused run, the full E2E run exposed one more real strategy label,
`agg_fast_path`. The allowlist and focused synthetic coverage now include it;
the focused upgrade-order suite passed 26/26 after this correction.

The first complete script-suite run used
`PATH=/private/tmp/pg-trickle3-pr1891-tools:$PATH python3 -m unittest discover -s scripts -p 'test_*.py'`
inside the sandbox. It ran 682 tests with five failures, one error, and one
skip. All six errors were host-permission failures: macOS denied `ps` in
`test_real_interruption_stops_descendant_ignoring_term` and denied `/dev/fd`
in four field-regression subprocess tests; the remaining field-regression
failure received the same denied process-substitution output. The exact same
command reran with permitted host execution and passed 681 tests with one
skip, zero failures, and zero errors. This infrastructure failure remains
recorded and was not treated as a source failure or silently discarded.

After adding the `agg_fast_path` regression, the complete script suite ran
again with permitted host execution: 683 tests, 682 passed, one skipped, zero
failures, zero errors. The focused upgrade-order suite passed 26/26. The
installed-extension aggregate target containing both broad-run strategy
failures then passed 9/9 with zero skips and zero retries against the
task-owned local PG18 image; its raw report is in
`../local-runs/agg-fast-path-regression/`.

After the independent review added `intersect_private_state` and
`reconciliation_delta`, the full script suite passed 684/685 tests with one
skip and zero failures/errors, and the focused upgrade-order suite passed
28/28. The installed INTERSECT target passed 34/34, and the graph/keyless
snapshot target passed 14/14; both used the task-owned PostgreSQL 18.7 image,
zero retries, and no skips. Their immutable reports are in
`../local-runs/intersect-strategy-regression/` and
`../local-runs/reconciliation-delta-regression/`.

After the final native recovery witnesses were added, the script suite was
replayed once inside the sandbox under Python 3.12: 685 tests, five failures,
one error, and one skip. `test_real_interruption_stops_descendant_ignoring_term`
could not run `ps`; five field-regression subprocess checks received
`Operation not permitted` from `/dev/fd` process substitution or its missing
output. The unchanged command then passed with host execution: 685 tests,
684 passed, one skipped, zero failures or errors. The earlier
`script-suite-pr1891-final-host.log` preserves the successful output.

Two earlier focused E2E launches had no qualification credit. The first
aggregate-strategy launch lacked the required report manifest and the
sandbox denied Docker socket access before Nextest; the corrected launch
initialized an immutable report and used permitted host execution. The first
2.32.3 composition launch omitted `--profile ci`, so tests printed 9/9 passes
but the report wrapper recorded `missing_report` and no JUnit. The follow-up
used `--profile ci` and retained its 9/9 JUnit report. Both first attempts
remain in their own invocation metadata and are not counted as passing proof.

The first `just test-unit` attempt ran 2,873 tests: 2,868 passed and five
metrics-server tests failed because sandbox policy denied local socket binds.
The same command with permitted host execution passed 2,873/2,873 with zero
failures or skips. This socket-denial attempt is retained as an infrastructure
failure, not as a code regression.

The pgrx-managed `just test-pgrx` attempt compiled the `pg18 pg_test` target,
then the macOS loader aborted before running its tests with
`symbol not found in flat namespace '_CacheMemoryContext'` (SIGABRT). This
local PostgreSQL/pgrx dynamic-link environment failure is distinct from the
passing 2,873-case `just test-unit` run; exact-candidate hosted unit evidence
is still required after publication.

After the PR 3C compatibility documentation edit, `python3 scripts/gen_catalogs.py --check`
was also attempted with the default Python 3.9 and failed while evaluating the
generator's `Path | None` annotation. The same catalog and CI-allocation checks
passed with the task-local Python 3.12 first on `PATH`. This repeats the known
interpreter limitation; it is not a generated-catalog or allocation failure.

After the final manual-CI evidence update, `just check-docs-drift` again ran
through system Python 3.9 and stopped at the same `Path | None` annotation.
Rerunning the unchanged recipe with
`PATH=/private/tmp/pgtrickle-pr1891-tools:$PATH` selected Python 3.12 and passed.
The failed interpreter attempt is retained here; it is not a documentation
drift failure.

Exact-candidate Tier B run [52457591710](https://github.com/trickle-labs/pg-trickle/actions/runs/52457591710),
source `c694561667cde2c47c5acf7282d53f10baec2a9e`, first failed the ARM64
TimescaleDB 2.31.2 configuration at `test_timescaledb_logical_restore_adopts_and_reinitializes_time_bucket_consumers`.
That configuration executed 37 required cases: 36 passed, one failed, zero
skipped, zero retries, and zero exclusions. The failure compared caller
`search_path` before and after exported-definition replay using separate
`Pool` acquisitions (`"postgres", public` versus `$user, public`), so the
session-local values were not a valid paired oracle. The fix holds one
connection for the before query, four DDL replays, and after query; the exact
persisted defining-path and extension-function identity assertions remain.
The independent reviewer found no blocker in this test-only correction. The
raw report, execution log, package provenance, and image identity are retained
under `../hosted-runs/52457591710/first-attempt/`. All six TimescaleDB
configuration/architecture cells (2.31.2, 2.32.1, 2.32.3 on AMD64 and ARM64)
reproduced this same failure, each with 36/37 passing, one failing, zero
skips, zero retries, and zero exclusions. The native controls were still
running at the time of this update; the direct and ordered upgrade witness
steps were skipped because the required TimescaleDB case step failed. This
run is not counted as a pass.

While reproducing that failure locally, an initial `scripts/run_e2e_tests.sh
--help` invocation ran the wrapper instead of displaying help and was blocked
by the sandbox's Docker-socket denial before tests started. A first focused
nextest invocation also omitted `--run-ignored all`; it selected zero tests
and failed closed with `no tests to run`. Neither invocation has test credit.
The attempt to assemble an image from `target/light-e2e/pg_trickle-pg18`
failed before container creation because that package's `pg_trickle.so` was
not an ELF executable in the requested Linux image. The corrected local run
used a task-owned Docker-built image from the source and the required ignored
test selection; it passed 1/1 with zero retries. All hosted first-attempt
failures remain recorded separately.

### Corrected hosted rerun

The exact-candidate rerun [52463220526](https://github.com/trickle-labs/pg-trickle/actions/runs/52463220526)
on `7260228fd091eb27c3ad210650b5fe5dc44cdd60` passed 248/248 across AMD64
and ARM64. This includes both native controls at 7/7, all six TimescaleDB
cells at 37/37, and 12/12 direct/chained upgrade-order witnesses. The fix
paired caller `search_path` reads on one connection; persisted SQL defining
path and extension-function identity checks remain enabled. First-attempt
results above are retained and are not replaced by the passing rerun.

### Older manual CI upgrade failure

Manual CI run [52457589290](https://github.com/trickle-labs/pg-trickle/actions/runs/52457589290)
finished `failure` on candidate `c694561667cde2c47c5acf7282d53f10baec2a9e`.
The upgrade E2E job ran 47 tests with zero retries: 46 passed and
`test_upgrade_v1083_rowwise_keyless_join_reconciles_legacy_baseline` failed
when `refresh_graph_strict(..., 'ERROR')` rejected a whole-query FULL
transition with `PGT_EXT_FULL_POLICY`. The connection-reset messages followed
the SQL failure during container teardown. This is a native PostgreSQL
0.108.3→0.111.0 witness, not one of the new TimescaleDB composition cases.
The complete failed-job log is retained as
[`ci-52457589290-failed.log`](ci-52457589290-failed.log); it is not counted as
passing evidence. The test body and relevant policy code are unchanged from
base `2e377eeb`; exact-candidate reproduction and baseline-state disposition
remain pending.

### Light E2E launcher attempts

The first exact-package light E2E launch verified the candidate package and
installed it into a PostgreSQL 18.6 container, then macOS Bash 3.2 exited at
`scripts/run_light_e2e_tests.sh:607` with `capture_args[@]: unbound variable`.
No test binary started. A second launch tried to execute the non-executable
script path directly and stopped with permission denied before the script ran.
Neither attempt has test credit. The corrected launch uses the installed Bash
5.3 interpreter and is recorded separately under
`local-runs/light-e2e-arm64-7260228-bash5/`.

On the expanded current source, local light-E2E attempt
`light-e2e-30824-1798537692` built the Linux ARM64 development package and
started the shared PostgreSQL 18.6 container, then stopped before Nextest at
the same Bash 3.2 empty-array error (`capture_args[@]: unbound variable` at
line 607). It has no case credit. A Bash 5.3 retry is recorded separately in
`local-runs/test-light-e2e-pr1891-bash53.log`.

The first Bash 5.3 full light-E2E run (`light-e2e-38999-1798537928`) used the
expanded source with the prior `IN ('A', 'B')` view-replacement fixture. It
stopped at 831/1,463: 830 passed and `test_mixed_replace_upstream_view`
failed because the differential parser rejected the array-expression form
while the new reinitialization preflight checked captured columns; 632 tests
were not run and 333 were configured skips. The fixture now uses the
equivalent supported Boolean predicate, preserving the view-replacement
assertion. The focused mixed-view target passed 33/33 with zero retries; its
three configured skips remain visible in
`local-runs/mixed-view-reinit-strategy-oracle.log`. The later complete
zero-retry light-E2E result is recorded below.

Full light-E2E attempt `light-e2e-42996-1798538540` progressed to 1,236/1,463:
1,235 passed, one failed, 333 were configured skips, and 227 were not run.
The failing `test_snapshot_restore_behind_frontier_with_retained_cdc_reinitializes`
expected the first post-recovery differential to use
`explicit_dml_reconciled`; the completed protected REINITIALIZE had matching
plan identity and contract generation, so the runtime correctly used
`explicit_dml_exact_join` on the first and subsequent refreshes. The assertion
now checks that concrete strategy on both refreshes, with exact result checks.
An independent reviewer confirmed the promotion is bounded by the persisted
query identity, contract generation, and exact-join eligibility checks. The
focused snapshot target passed 9/9 with three configured skips. The full run
did not actually use zero retries: `PGT_RELEASE_NEXTEST_RETRIES=0` only feeds
the machine-format path, while this default runner honored its Nextest default
and showed attempts 1–3. The retained log is
`local-runs/test-light-e2e-pr1891-retry-config-attempt.log`. The subsequent
run below uses the machine-format setting that passes the retry count to
Nextest.

The corrected full light run was followed by narrowing `has_reconciled_baseline`
to admit an identity/generation-matched `REINITIALIZE` plus the existing
verified differential strategies, but not an ordinary initial `FULL`. The
initial-FULL admission had reduced the normalization-count witness to 7 calls
instead of its 4,000–4,500 bound, even though the prior candidate passed this
case. This preserves protected-recovery baseline promotion without changing
ordinary initial-FULL reconciliation behavior. An independent reviewer
confirmed that boundary.

The first post-narrowing full light attempt was `light-e2e-92632-1798541352`.
It ran the default Nextest retry count of two because
`PGT_RELEASE_NEXTEST_RETRIES=0` is honored only when
`PGT_RELEASE_MACHINE_FORMAT=1`. It executed 1,399/1,463 selected cases: 1,397
passed, two scheduler witnesses failed on every attempt, 333 were configured
skips, and 64 were not run. Both failures occurred before test setup because
the shared light harness rejects `ALTER SYSTEM` for full-only tests. The
witnesses remain full-only in CI and are now compiled out under the
`light-e2e` feature. The raw first attempt is retained at
`local-runs/test-light-e2e-pr1891-final-zero-retries.log`.

The corrected machine-format full light run used
`PGT_RELEASE_MACHINE_FORMAT=1 PGT_RELEASE_NEXTEST_RETRIES=0`, so Nextest
reported zero retries. Run `light-e2e-98945-1798541831` completed 1,779/1,779
passing tests, 15 ignored, and zero failures. It included the renamed
nested-view uncaptured-column witness and the DVM negative-control target.
The installed package was the development 0.111.0 ARM64 package built for
PostgreSQL 18.7; its shared test container reported PostgreSQL 18.6. The raw
machine-format log is retained at
`local-runs/test-light-e2e-pr1891-final-machine-zero-retries.log`. This local
light run is not the required exact-candidate AMD64/ARM64 Tier B matrix or the
full-harness `PR correctness` evidence.


### Legacy 0.108.3 nullable source_xid first attempt

The full 0.108.3→0.111.0 run [52509924949](https://github.com/trickle-labs/pg-trickle/actions/runs/52509924949) ended before the rowwise protected-recovery barrier witness: the ANN index test required a stable physical filenode even though protected recovery can replace index storage. This first failure is retained; it was not retried unchanged. PR #1891 preserves the established ANN eligibility oracle and integrates the two recovery-barrier runtime commits. The stronger legacy witness passed locally 1/1 on exact runtime/test source `e5a5df3`; exact-candidate Tier B and broad manual CI are tracked under runs `52539653876` and `52540080704`.

## Current PR correctness workflow timeout

On documentation/evidence head `a3e84cf428e6da9a94e00ded79f7cdf5b4a9696e`,
PR correctness run
[52549681483](https://github.com/trickle-labs/pg-trickle/actions/runs/52549681483)
attempt 1 timed out at the 20-minute job limit. Checkout consumed about 17
minutes; the pinned Verus image pull was then cancelled before the contract
could finish. The preceding release-qualification contract steps had passed.
This was a hosted infrastructure timeout, not a test assertion failure. After
checking the job timeline, the failed job was rerun; attempt 2 passed. A later
current-head PR correctness run `52556115455` also passed. The first attempt
remains visible in the original workflow history and receives no pass credit.

## Docs-only local preflight interpreter and sandbox attempt

After the final evidence-only edits, the default-path local preflight used
Python 3.9.6. `just check-docs-drift` failed while evaluating the generator's
`Path | None` annotation; `just lint` reached `check-fuzz-targets.py` and failed
because Python 3.9 lacks `tomllib`. The explicit Python 3.12 catalog check had
already passed. The script suite run in the sandbox completed 685 cases with
six failures and one error: process inspection was denied for `ps`, shell
`/dev/fd` access was denied, and a subprocess resolved Python 3.9. No source
failure was indicated. After adding a task-local `python3`→Python 3.12 shim,
`just lint` and `just check-docs-drift` passed. The unchanged script suite was
then rerun with Python 3.12 outside the sandbox and passed 685 tests with one
skip and zero failures/errors. The original sandbox attempt is not counted as
passing evidence.
