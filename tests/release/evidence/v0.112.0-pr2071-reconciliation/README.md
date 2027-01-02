# PR #2071 transient-chunk reconciliation evidence

This record binds local package and performance evidence to the reconciled
#2071 tree and the actual #2072 merge base. It does not replace hosted
qualification or merge-group evidence.

## Revisions and package identity

| Item | Identity |
| --- | --- |
| #2071 head examined | `2afdcf7f8eb6c115548a46537ddfe8556a4be959` |
| #2071 Git tree | `8e3742800d2b5042089c53d404b24d3de4977880` |
| #2072 merge / baseline runtime | `dfa1bb4bbae6a65ee6112a904b65b4e2757bf279` |
| #2072 Git tree | `3d745f77d70933b0073baefe3c883adb64deaa0c` |
| Tested #2071 source tree | `8859fb5c8c0bc8e6fa9c96d9782a2eec1304b4d61a19639487874f1e1d09601c` |
| Candidate package payload digest (ARM64) | `b86d1f38d1e35f5defe9dc9e410ea28c2fff91deb220a669360c6db928683e60` |
| Candidate installed `pg_trickle.so` SHA-256 | `950beb15ff5abfdab267824bb7fed3039bdc36ff44f7711c2117c43cb0a4d287` |
| #2072 baseline package payload digest (ARM64) | `240f8f726b029700a4f9155be6d5d124f3a5858cdd59e88f5c23a8c0645c7dca` |
| #2072 baseline installed `pg_trickle.so` SHA-256 | `8494f768e9ba5d7842e5095f3fb631c3b6ad1bafd70956f3dc37642a0e2757b3` |

Both packages were release-profile PostgreSQL 18 packages built for ARM64.
The candidate qualification reports attest the package payload and installed
library; they also record image IDs, server versions, commands, observed tests,
retry counts, and witness results.

## Failing-base reproduction on merged #2072

The original failing-base rows are preserved in the PR description. A new raw
reproduction also ran the three original witnesses against the exact ARM64
#2072 baseline image (`sha256:534fc8def32d1329854712a25ad1edd83af01b1e736d8690b748ca09e9417719`),
PG 18.7 / TimescaleDB 2.32.3. Its installed package matches the baseline
provenance above. This confirms the transient ghost defect remains independent
of the legacy schema correction.

The complete run used the current #2071 test source, zero retries, one test
thread, and `--no-fail-fast`. It ran 3 tests: 0 passed, 3 failed, 9 unrelated
tests skipped. All failures were the expected base behavior: protected
`REINITIALIZE` was expected, but the baseline returned `DIFFERENTIAL`.

The exact command was:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:main2072-arm64-2.32.3 \
PGS_E2E_PLATFORM=linux/arm64 \
scripts/run_e2e_tests.sh --run-ignored all --no-tests fail --retries 0 \
  --no-fail-fast --test-threads 1 --test e2e_timescaledb_recovery_tests \
  test_timescaledb_transient_historical_chunk_no_ghost_row \
  test_timescaledb_transient_chunk_autonomous_retention_policy \
  test_timescaledb_transient_chunk_multi_consumer_frontiers
```

For the exact historical-chunk witness, source OID `18484` began with logical
chunks `18494` and `18505`. INSERT created transient chunk `18561`; the buffer
retained sentinel `(1, S, NULL, XID 802, 0/0)` and INSERT `(2, I, 18561, XID
805, 0/230DF60)` both before and after the chunk was dropped. Refresh id `2`
then completed as `DIFFERENTIAL`, with visibility XID `807` and frontier
`0/230DF60`. The current source had only March 1 and March 2, 2026 rows; the
stream table additionally contained `(2020-01-01, n=1)`. Autonomous retention
and fast-consumer multi-consumer tests also returned `DIFFERENTIAL` where they
asserted protected recovery.

`all-three-witnesses.log.gz` preserves that complete run. The separate
`first-failure-stop.log.gz` is the initial zero-retry attempt; the runner
stopped after the first expected failure, so the other two witnesses were not
run in that attempt.

## Focused installed-extension qualification

The fixed focused inventory completed on ARM64 with zero retries:

| PostgreSQL / TimescaleDB | Result |
| --- | ---: |
| 18.7 / 2.31.2 | 43 passed, 0 failed, 0 skipped |
| 18.7 / 2.32.1 | 43 passed, 0 failed, 0 skipped |
| 18.7 / 2.32.3 | 43 passed, 0 failed, 0 skipped |
| Native PostgreSQL 18.7 | 10 passed, 0 failed, 0 skipped |

Each `qualification.json` contains the exact runner command and observed test
inventory. The compressed execution logs preserve full runner output. The
qualification ran from source commit `f9b6356a06820c1b0b374ffbc59b8cdcc0e09a41`;
that source tree is identical to the reviewed #2071 head tree. The installed
candidate package provenance in each report has the same payload and library
digests listed above.

The inventory includes the three original transient witnesses, the provenance
negative controls, genuine v0.110.0 upgrade tests in both extension orderings,
legacy-buffer recovery, ordinary rollover controls, and native PostgreSQL
controls. The three transient tests produced correct current-source results;
autonomous retention ran through its TimescaleDB job; the multi-consumer test
checked independent frontiers. Detailed transient and upgrade timing output is
in `arm64/paired-performance/`.

### Logical scenario to executed assertion map

The table maps each required logical scenario to an assertion-bearing test
included in the recorded 43-case inventory. Existing source G tags are retained
where present; scenario names are used for the untagged controls.

| Required scenario | Executed assertion |
| --- | --- |
| Transient historical creation and removal | `test_timescaledb_transient_historical_chunk_no_ghost_row`: proves the transient OID was captured, drops that exact chunk before refresh, then asserts completed `REINITIALIZE` and exact equality with the current source query. |
| Multiple transient chunks | Same test, G02/G05 block: creates two removed historical members with pending INSERT, UPDATE, and DELETE history; asserts protected recovery and exact current-source equality. |
| Existing logical chunk removal | `test_timescaledb_chunk_rollover_differential_vs_uncertain_recovery`: combines chunk creation and removal, asserts conservative `REINITIALIZE`, and compares the result with the source query. |
| Ordinary rollover | Same rollover test and G15 follow-up in the transient test: assert completed `DIFFERENTIAL` for healthy rollover without increasing reinitialization count. |
| Surviving historical chunk | Transient test G08 block: inserts into a late historical chunk that remains live, asserts `DIFFERENTIAL`, then compares exact source results. |
| Pending INSERT, UPDATE, and DELETE from removed members | Transient test G02/G05 block: executes all three event types across multiple historical chunks before dropping them, then asserts protected recovery and source equality. |
| Rolled-back chunk creation | Transient test G06 block: inserts into a new historical range in a rolled-back transaction, then asserts `NO_DATA`, no committed CDC/topology effect, and source equality. |
| Rolled-back chunk removal | Transient test G07 block: rolls back `drop_chunks`, asserts the stream snapshot remains unchanged with `NO_DATA`, and compares source results. |
| Autonomous retention policy | `test_timescaledb_transient_chunk_autonomous_retention_policy`: waits for a successful TimescaleDB job, verifies the row is gone, asserts protected recovery, then verifies later differential refresh. |
| Two consumers with independent frontiers | `test_timescaledb_transient_chunk_multi_consumer_frontiers` G09: records CDC event identities, recovers the fast consumer, checks the slow frontier and each outstanding event unchanged, then recovers the slow consumer and checks eligible cleanup. |
| Reverse consumer recovery order | Same multi-consumer test G10: advances the slow consumer first, recovers it while fast lags, checks fast frontier and exact events, then independently recovers fast and checks cleanup. |
| Physical-only storage transitions | `test_timescaledb_columnstore_policy_and_conversion_distinguishes_continuity` and `test_timescaledb_autonomous_retention_and_columnstore_policies_recover_consumers`: assert conversion/policy changes preserve the expected logical continuity or protected recovery result. |
| Capture replacement or shadowing | `test_timescaledb_cdc_rebuild_fences_dml_before_function_replacement`: verifies DML is fenced and recovery markers are preserved across capture-function replacement. |
| Malformed capture metadata | `test_timescaledb_legacy_buffer_without_capture_relid_recovers_on_refresh`: checks missing legacy-column recovery and that a contradictory non-`oid` column type fails closed. |
| Ordinary maintenance after recovery | G15 assertions in the transient and multi-consumer tests, plus the retention-policy witness: assert the following healthy refresh is completed `DIFFERENTIAL`. |
| Native PostgreSQL control | `test_inheritance_immediate_suspends_and_native_partition_control_passes` in the native 10-case report. |

Negative controls map directly to assertions: stable `NO_DATA`, sentinel-only
buffer, surviving-member CDC, and source-root provenance are covered by
`test_timescaledb_pending_capture_provenance_negative_controls`; already-
covered removed-member CDC is G03 in the multi-consumer test; `T` marker and
NULL provenance handling plus resumed differential maintenance are asserted in
the provenance-control test; genuine legacy schema recovery and wrong-type
failure are asserted by `test_timescaledb_legacy_buffer_without_capture_relid_recovers_on_refresh`;
WAL-controlled source behavior and IMMEDIATE admission/fallback are asserted by
`test_timescaledb_hypertable_wal_admission_blocked_and_conversion_recovers`,
`test_timescaledb_hypertable_immediate_rejected_and_conversion_contained`,
and the native ordinary-relation controls. All TimescaleDB-mapped tests passed
on each of the three ARM64 TimescaleDB versions recorded above; the mapped
native control passed in the native PostgreSQL 18.7 report.

## Paired performance

Runtime A is #2072 baseline `dfa1bb4b`; runtime B is reconciled #2071. Both were
installed in ARM64 PostgreSQL 18.7 / TimescaleDB 2.32.3 images, and both were
measured with the same #2071 benchmark harness (test-source SHA-256 shown
above). The order alternated A/B/A/B. Each workload cell has 10 observations
across two reports, except the two- and four-consumer cells, which have 20 and
40 observations respectively. Raw reports are the four lossless gzip JSON
files in `arm64/paired-performance/`.

Values are median / p95 refresh milliseconds. `A` is #2072; `B` is #2071.

| Chunks / consumers | Stable NO_DATA A | Stable NO_DATA B | Differential A | Differential B |
| --- | ---: | ---: | ---: | ---: |
| 2 / 1 | 29.16 / 31.19 | 28.43 / 30.15 | 40.95 / 51.27 | 40.22 / 49.78 |
| 10 / 1 | 30.72 / 33.15 | 29.95 / 33.60 | 41.24 / 49.70 | 41.01 / 49.76 |
| 30 / 1 | 33.27 / 37.97 | 33.21 / 37.77 | 45.24 / 53.26 | 44.93 / 51.79 |
| 10 / 2 | 31.48 / 36.04 | 30.09 / 31.25 | 42.01 / 48.65 | 41.42 / 47.27 |
| 10 / 4 | 30.71 / 34.23 | 30.43 / 34.18 | 42.36 / 52.51 | 41.51 / 47.35 |

The candidate added one `pending_removed_capture_probe` per measured refresh;
the baseline had none. Across each candidate raw run the instrument recorded
90 probe calls. Probe execution averaged approximately 0.0018–0.0038 ms across
these small-buffer workloads. The workloads retained differential strategy
for ordinary changes and recorded zero unnecessary ordinary-rollover
recoveries. These are bounded observations, not a new performance budget or
the S1 acceptance verdict.

The captured plans include a sequential scan for a tiny buffer. A separate
selective 5,502-row backlog probe used
`idx_changes_b84f4db1b09b6ce7_lsn_pk_cid` with an LSN index condition and
completed in 0.067 ms including planning and explain output.

## Transient recovery and legacy upgrade timings

The exact candidate package produced these representative results:

| Witness | Result |
| --- | --- |
| Transient historical chunk removal | Correct March-only rows; protected recovery about 44.21 ms |
| Autonomous TimescaleDB retention | Policy job executed; protected recovery about 71.63 ms |
| Two consumers after transient removal | Fast / slow protected recovery about 42.06 / 40.48 ms |
| Genuine v0.110.0, pg_trickle-first upgrade order | Both consumers recovered; subsequent differential refreshes about 38.05 / 36.42 ms |
| Genuine v0.110.0, TimescaleDB-first upgrade order | Both consumers recovered; subsequent differential refreshes about 39.22 / 34.28 ms |

The two successful upgrade witnesses used the published v0.110.0 ARM64 archive
with SHA-256
`4f2aac90e52d4f786ef265b3c4da500c9d05b1ded0038d795738664d89da6141`.
Their final logs verify that protected schema recovery did not fabricate
historical NULL provenance and that later ordinary maintenance returned to
DIFFERENTIAL. Two earlier setup attempts are retained separately and are
marked as harness setup failures; they are not candidate test failures and
are not counted as passing evidence.

## Remaining qualification boundary

At the time this record was assembled, hosted Tier B compatibility and the
current PR CI run were still active. AMD64 full focused qualification, exact
head review, mandatory queue integration, post-merge checks, issue updates,
and the #1889 handoff remain separate gates. Public hypertable retention was
not activated and no Stage B1 dependency was added.
