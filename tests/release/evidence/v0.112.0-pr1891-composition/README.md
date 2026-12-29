# PR #1891 local composition evidence

This directory preserves focused local witnesses discovered while reconciling
PR #1891 with merged PR #1884. It is diagnostic evidence, not the final
cross-architecture Tier B verdict. The PR candidate was the dirty worktree at
merge commit `4ede80479001b58b49e6e128c723908773cb7b83`; the structured
MIN/MAX test reports name that commit and retain their exact commands and
JUnit hashes. The final hosted Tier B package and test-source identity must be
recorded separately for the final committed candidate.

## MIN/MAX and HAVING regression

The test starts with groups `a` and `c` excluded by `HAVING`, while `b` is
visible. Inserting into `a` makes it visible. The PR 3B base runtime incorrectly
reported `lo = 80` instead of preserving the preexisting `55`; the candidate
runtime passed the same native PostgreSQL test. The TimescaleDB composition
witness additionally exercises this transition after protected source-removal
recovery and verifies downstream results.

| Runtime | Image digest | Installed `pg_trickle.so` SHA-256 | Result |
|---|---|---|---|
| PR 3B base `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1` | `sha256:0949811c33e15a6fd1b75f947f3c412bd0078b96541658795a01783ff61312ca` | `03314ea476560abb01d853caba395c20176ee794f7fd381752e63770e77c951b` | 1/1 failed as expected: extra `(a, 2, 135, 80, 80)`; missing `(a, 2, 135, 55, 80)` |
| PR #1891 runtime built from worktree `4ede804` | `sha256:839f114ec5108f7992aeb2cb3160e9d49befc3206ea62355140c8cea5e93ab8c` | `9881ff93d3fde14ca375262fe919d9a9ec9652f6d66c51a4fe75a75a735f6ae3` | 1/1 passed |

Both images are Linux ARM64 on the pinned PostgreSQL 18.7 base
`postgres:18.7-bookworm@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f`.
The base-failure and candidate-pass `manifest.json`, immutable invocation
metadata, and JUnit reports are in `base-minmax-witness/` and
`candidate-minmax-witness/`. An initial base-report attempt omitted the `ci`
nextest profile and recorded `missing_report`; the second attempt used the
required profile and retained the actual failing JUnit.

## Other focused installed-extension runs

These runs used the corrected worktree image above and the task-owned
TimescaleDB 2.32.3 overlay `sha256:9d5eb02fa5e9ecfc2ce93464d79e99d982f8ea1bb266cf877ba141cd53cf4782`:

- All six `e2e_timescaledb_composition_tests` plus the three shared oracle
  tests passed: 9/9, zero retries and skips.
- The expanded logical-restore witness passed 1/1; 18 sibling tests were
  filtered by the focused command.
- The scheduler-resume witness passed 1/1; six sibling tests were filtered.

The restore run first exposed an incorrect `NO_DATA` expectation after a
supported restore with no pending delta, then exposed `export_definition()`
serializing resolved FULL instead of requested AUTO. The SQL helper now exports
the persisted requested mode, and the corrected restore witness passes.

The first native regression attempt changed group `c` from 75 to 60, correctly
causing it to fall below HAVING; the test then incorrectly expected a row. The
fixture update is now 75 to 80, keeping `c` visible with exact extrema `(25,
80)`, and the corrected test passes. This was a test expectation error, not a
runtime failure.

The initial sandbox-only unit run failed five metrics socket-bind tests with
`PermissionDenied`; the host-permitted exact worktree rerun passed 2,873/2,873.
The failed sandbox run is an environment limitation and does not replace the
host result.

## Final strict strategy-oracle witnesses on the dirty worktree

The shared TimescaleDB assertion accepts only concrete incremental executor
labels with matching effective mode. It pairs `APPEND_ONLY` with effective
`APPEND_ONLY`; all other accepted labels require effective `DIFFERENTIAL`.
The generic `DIFFERENTIAL` fallback, NULL, unknown labels, and mode mismatches
remain rejected. Independent review traced every accepted label to its
executor and found no omitted concrete differential strategy.

| Installed target | PostgreSQL / TimescaleDB | Platform | Result |
|---|---|---|---|
| `e2e_full_join_aggregate_tests` | 18.7 / native | Linux AMD64 | 9/9 passed; includes the prior `agg_fast_path` assertion failures |
| `e2e_set_operation_tests` | 18.7 / native | Linux AMD64 | 34/34 passed; includes `intersect_private_state` |
| `e2e_graph_keyless_snapshot_tests` | 18.7 / native | Linux AMD64 | 14/14 passed; includes `reconciliation_delta` |
| `e2e_timescaledb_composition_tests` | 18.7 / TimescaleDB 2.32.3 | Linux ARM64 | 9/9 passed; six composition cases plus three shared oracle cases |

All four reports used zero retries and had zero skipped cases. Their immutable
JUnit and invocation metadata are in `local-runs/agg-fast-path-regression/`,
`local-runs/intersect-strategy-regression/`,
`local-runs/reconciliation-delta-regression/`, and
`local-runs/timescaledb-composition-2323-arm64-finaloracle/`. The local
PostgreSQL 18.7 image ID is
`sha256:6b0a6d1ed14514a775f1119bbaa5d9c7b61e4f8e418bba80e3fe9d85888a8a33`;
the TimescaleDB image ID is
`sha256:b4a301d330ba7589a2cc1e8e1eb38dcd3c611c09843dc0f88b20987bb4ef92e5`.
The local PostgreSQL 18.7 development package is extension 0.111.0 with
payload digest `f9c446fde3b85aa1c3d9c7e0d92121d90708aaf75c9d9cac871c54d34441b5e9`
and installed `pg_trickle.so` SHA-256
`1a2a642cae182083dde32c706900c9d0429e67cd243c3025ce88fac7234a439c`. Its
local provenance file has no hosted run ID; these reports demonstrate focused
behavior, not final clean-candidate qualification.

## Corrected restore-path witness

The first hosted exact-head Tier B run
[52457591710](https://github.com/trickle-labs/pg-trickle/actions/runs/52457591710)
targets `c694561667cde2c47c5acf7282d53f10baec2a9e`. Its six completed
TimescaleDB version/architecture cells each executed 37 cases: 36 passed and
the logical-restore witness failed its caller `search_path` assertion. Across
those cells, 216 cases passed and six failed, with zero skips, retries, and
exclusions. The before/after queries used separate pool acquisitions even
though the GUC is session-local. The native controls were still running; the
upgrade-order steps were skipped by the failed required-case step. The
independent reviewer confirmed the one-connection test correction preserves
the exact persisted path and TimescaleDB function-identity assertions.

The corrected witness passed 1/1 in a local Linux AMD64 PostgreSQL 18.7 /
TimescaleDB 2.31.2 installed-extension run, zero retries. Its task-owned image
ID is `sha256:affc88d664f764f653ff984026470a1a2fc98257ba2a895a18ef78690d45ef2e`
and installed library SHA-256 is
`2face6a21363ed60db62b36c3e190c632c6986181af50bc2806a1c135065d8e5`. The
report invocation is `local-runs/restore-searchpath-replay-2312-amd64/`.
It uses a development image built from the dirty worktree and is not exact
hosted qualification. The old 222/222 result is unrelated and remains
revision-bound.

## Qualification boundary

The local images were built from a dirty worktree and are not provenance
attestations. They establish focused behavior and a failing-base reproduction.
The final 37-case TimescaleDB selections, seven native PostgreSQL controls,
direct and chained TimescaleDB upgrade paths, both extension upgrade orders,
AMD64 and ARM64 package identities, and immutable hosted reports remain bound
to the final committed candidate's exact workflow run.

## Broad E2E outcomes

The first broad local run used the repository's default Nextest retry count of
two. It reached 588/2,934 tests before being interrupted after one first-attempt
database EOF in `test_seminaive_insert_new_root_nodes`; Nextest reported the
test flaky because attempt two passed. The observed error was:

```text
database: expected to read 1414811696 bytes, got 103 bytes at EOF
```

This partial run is not qualification: 588 passed (including one flaky test),
219 were filtered or ignored, and 2,346 were not run. The focused test was then
run alone with `--retries 0` and passed 1/1.

Both runs used the task-owned local ARM64 image `pg_trickle_e2e:pr1891-4ede804-arm64`
with image ID `sha256:f31471924636e6c58fb9d884c3038d24afafcffbd4f449b6e177490b5b382899`.
The initial run ID was `full-e2e-67503-1798497871` (Nextest
`3d8f69da-531b-484a-8fee-b388862a0636`). The isolated no-retry reproduction
was `full-e2e-78979-1798498516` (Nextest
`e378fd79-6523-418a-8b2f-769c27fa7a88`). The complete no-retry run ID is
`full-e2e-79202-1798498532` (Nextest
`4341fbd1-7c04-4343-8732-263ba4318fb1`).

At 1,045/2,934 in that zero-retry run, `test_full_join_diff_vs_full_property_10_cycles`
failed before its test body while acquiring the shared template lock:

```text
Failed to connect for template lock: error communicating with database: Connection reset by peer (os error 54)
```

The run was interrupted at 1,323/2,934 with 1,317 passed, six failed, 219
skipped, and 1,611 not run. Two failure names were visible in streamed output;
four more were in a truncated output chunk and cannot be reconstructed. This
partial run is not a broad-E2E verdict.

Both named connection-reset cases passed in isolated CI-profile runs with
`--retries 0`: `test_full_join_diff_vs_full_property_10_cycles` passed 1/1
(run `full-e2e-7339-1798499434`, Nextest
`c976a8bb-b267-44c7-a290-006b446e4e65`) and
`test_lateral_subquery_left_join_full` passed 1/1 (run
`full-e2e-7366-1798499444`, Nextest
`874b86e9-34b4-422a-b568-6889d666fb24`). Those results support a local
test-container connection failure, but do not replace a complete broad suite.
The exact-candidate hosted `PR correctness` run remains required for equivalent
broad E2E evidence.
