# PR #1891 local composition evidence

This directory preserves focused local witnesses discovered while reconciling
PR #1891 with merged PR #1884. It is diagnostic evidence, not the final
cross-architecture Tier B verdict. The PR candidate was the dirty worktree at
merge commit `4ede80479001b58b49e6e128c723908773cb7b83`; the structured
MIN/MAX test reports name that commit and retain their exact commands and
JUnit hashes. The final hosted Tier B package and test-source identity are
recorded in the exact-candidate section below.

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

## Exact-candidate Tier B qualification

Hosted Tier B run
[52508443244](https://github.com/trickle-labs/pg-trickle/actions/runs/52508443244)
qualified candidate `d6f9d83cba5e83f02271071b56af4c4f6698f5c1` against
integration base `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`, the merged PR 3B
revision. All reports identify PostgreSQL 18.7, development package 0.111.0,
and test-source tree SHA-256
`26744f0da306de844584d2b8cfdb4acc1881e8eac5548f85db175aa009879465`.

| Configuration | AMD64 | ARM64 | Total |
|---|---:|---:|---:|
| TimescaleDB 2.31.2 | 37/37 | 37/37 | 74/74 |
| TimescaleDB 2.32.1 | 37/37 | 37/37 | 74/74 |
| TimescaleDB 2.32.3 | 37/37 | 37/37 | 74/74 |
| Native PostgreSQL | 10/10 | 10/10 | 20/20 |
| Direct/chained extension upgrade orders | 6/6 | 6/6 | 12/12 |
| **Total** | **127/127** | **127/127** | **254/254** |

The eight core qualification reports have exact required/observed case-set
matches. All 242 core cases and all 12 direct/chained upgrade-order witnesses
passed with zero failures, skips, retries, or exclusions. Raw SQL definitions,
JSONL refresh action/effective-mode/strategy/frontier records, exact-result
assertion logs, image and installed-library attestations, and upgrade command
transcripts are under `hosted-runs/52508443244/final/`. One historical
0.110.0 upgrade input package per architecture is retained with its report;
duplicate package copies were omitted.

| Architecture | Package archive SHA-256 | Payload SHA-256 | Installed `pg_trickle.so` SHA-256 |
|---|---|---|---|
| AMD64 | `323be5593235bd17348bbf58f4e4b8390f98f29f70334a55bb3ce818eb40b295` | `9e072bb8d721d202b3d45e927fabe7ae9e3b03efc4ee809eaa31e9cc155d3326` | `d6d22d9c0c4f4ab741874b4095d00ef3ba29aefd11b6693a4170c260200bf667` |
| ARM64 | `8c47b4f367d82bea2aee67dabd7c9317bf5d5f10f028a171f8bb56d49d883edc` | `e5ccdbd3ea2e26f1d6163a03ef1a97ed486ed420c4a170b88fa45285e3ed2aea` | `5822e043ce49f8e68e7d18c8e6ca70669b9c3f53f72f75237a763eacda2d54dd` |

The per-cell reports contain the exact image IDs and base-image digests. The
upgrade qualification reports preserve all six routes per architecture:
direct 2.31.2→2.32.1, direct 2.31.2→2.32.3, and chained
2.31.2→2.32.1→2.32.3, each TimescaleDB-first and pg_trickle-first. This is
development-package evidence; exact frozen v0.112.0 release-package
qualification remains a release gate.

## Hosted manual CI and upgrade run

Manual workflow [52509507891](https://github.com/trickle-labs/pg-trickle/actions/runs/52509507891)
ran on runtime/test candidate `d6f9d83cba5e83f02271071b56af4c4f6698f5c1`.
The broad E2E stages completed with zero test failures or retries:

| Job | Result |
|---|---|
| Main E2E suite | 2,936 passed, 219 skipped |
| TPC-H-derived correctness | 21/21 passed |
| Sequential-refresh E2E | 145/145 passed |
| Historical pg_trickle upgrade routes | 13/13 passed, including 0.106.1→0.107.0 and 0.108.3→0.111.0 |

Other completed jobs passed: the release-evidence contract, Linux unit and
integration tests, upgrade E2E slice, shipping image upgrade, CDC crash/WAL,
benchmarks, dbt, ASan, Phase 0, checked-LSN controls and all three light-E2E
shards. The manual workflow conclusion is `failure` only because the
supplemental macOS ARM64 unit job was cancelled before runner assignment and
executed no steps. Exact-source Darwin ARM64 `just test-unit` passed 2,874
tests locally. The cancellation was not retried. `PR correctness` was skipped
by the manual-dispatch event and passed separately on current PR head
`81514ae` in run `52523607277`. The draft pgvector verdict is green, but its
package and installed tests remain skipped until the PR is ready.

The broad E2E report records 219 skipped tests; that count is not part of the
named 254-case Tier B inventory, whose required and observed case sets match
with zero skips. The manual run uses zero Nextest retries. Its job logs and
reports remain available in the linked workflow run.

## Adjacent protected-recovery barrier boundary

Separate draft PR #1894 demonstrates that a legacy 0.108.3 upgrade can write a
same-transaction capture-discontinuity marker above the graph's earlier safe
frontier when the migrated `source_xid` column has no default. Its isolated
paired installed-extension regression passed on that PR's candidate, but the
full 0.108.3→0.111.0 upgrade workflow `52509924949` did not qualify: the first
attempt failed in the pre-existing ANN index test because its filenode
assertion expected physical storage identity even though the test comment
allows protected recovery to replace index storage. The upgrade run then
skipped 13 tests, including the new rowwise barrier witness. The full failure
log is retained by GitHub Actions. This boundary is not counted in PR #1891's
254-case inventory; resolve and requalify it before claiming that specific
legacy-buffer path.

## Independent review

A separate reviewer inspected the exact source/test diff that became candidate
`d6f9d83`. The review focused on MIN/MAX and HAVING, persisted function
identity, protected recovery/reinitialization, consumer frontiers and shared
CDC, exact result and execution-strategy assertions, bounded matrix coverage,
and native PostgreSQL controls. No blocking finding was reported. No GitHub
approval review was submitted; the repository ruleset requires zero approving
reviews.

## Qualification boundary

The local images and dirty-worktree focused runs remain diagnostic evidence;
they do not replace the exact-candidate hosted run above. The 248/248 run
predates the three native controls, and the pre-PR 3B 222/222 run has its own
base/runtime revision. Both results remain historical. Public hypertable
TRIM, RETAIN, automatic delete-with-source, and managed source removal remain
disabled.

## Current-source prepublish checks

These checks ran against the worktree after the fail-closed reinitialization
preflight, both scheduler witnesses, and the nested-view capture-coverage
negative witness were added. They are local development
evidence, not a substitute for exact-candidate hosted qualification.

| Check | Result |
|---|---|
| `just fmt` | Passed |
| `just lint` | Passed; five unused-parameter warnings came from PostgreSQL headers compiled by pgrx |
| `just test-unit` | 2,874 passed, zero failed or skipped |
| `just test-dvm` | 100 passed, zero failed or skipped |
| `just test-integration` | 155 passed, zero failed or skipped |
| Script suite | 685 tests, one skipped, zero failures or errors; host execution, Python 3.12 |
| TimescaleDB compatibility script tests | 20 passed |
| Generated catalog check and docs drift | Passed |
| `ci_pr_suite.py --list` | Passed; three native recovery witnesses allocated in the full suite and compatibility matrix; scheduler cases excluded from light builds |
| Installed scheduler witnesses | 2/2 passed on Linux AMD64; persisted-search-path and contract-generation assertion passed 1/1 |
| Nested-view capture-coverage witness | 1/1 passed on Linux ARM64; REINITIALIZE rejects the uncaptured `keep` column without changing stored query or rows |
| Full light E2E | 1,779 passed, 15 ignored, zero failed, zero retries; local PostgreSQL 18.6 shared container |

Raw outputs and report metadata are retained under `local-runs/`. The local
installed-extension image was built from a dirty worktree and used development
package 0.111.0; it is not frozen v0.112.0 package evidence. The prior broad
local E2E attempts with incomplete runs and strict strategy-oracle failures
remain recorded under `failed-attempts/`; hosted `PR correctness` must provide
the current-candidate full-harness E2E result.

The independent reviewer rechecked the view-replacement fixture after its
predicate changed from `IN` to equivalent `OR`: SQL NULL behavior and rows are
preserved, the new form remains in the supported differential parser subset,
and the preflight still rejects source/capture mismatches before FULL DML.
No blocking finding remains.
The same reviewer confirmed that only identity/generation-matched
REINITIALIZE joins the existing verified differential baseline for the
reconciliation path; ordinary initial FULL stays on its prior path, as
required by the normalization-count regression witness.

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
# Exact-candidate hosted Tier B qualification

Hosted TimescaleDB compatibility run
[52463220526](https://github.com/trickle-labs/pg-trickle/actions/runs/52463220526)
qualified runtime/test candidate `7260228fd091eb27c3ad210650b5fe5dc44cdd60`
against base `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`, with PR 3B merge
`4ede80479001b58b49e6e128c723908773cb7b83` integrated. PostgreSQL 18.7
development package 0.111.0 passed the exact required matrix on Linux AMD64
and ARM64.

| Configuration | AMD64 | ARM64 | Total |
|---|---:|---:|---:|
| TimescaleDB 2.31.2 | 37/37 | 37/37 | 74/74 |
| TimescaleDB 2.32.1 | 37/37 | 37/37 | 74/74 |
| TimescaleDB 2.32.3 | 37/37 | 37/37 | 74/74 |
| Native PostgreSQL | 7/7 | 7/7 | 14/14 |
| Upgrade-order witnesses | 6/6 | 6/6 | 12/12 |
| **Total** | **124/124** | **124/124** | **248/248** |

Every qualification JSON reports zero failures, zero skips, retry count zero,
and an empty exclusion list. Each TimescaleDB cell contains all 20 lifecycle
dispositions. The six upgrade orders per architecture cover direct
2.31.2→2.32.1, direct 2.31.2→2.32.3, and chained
2.31.2→2.32.1→2.32.3 upgrades, each TimescaleDB-first and pg_trickle-first.

All artifacts copied from the run are under
[`hosted-runs/52463220526/final`](hosted-runs/52463220526/final/). The per-cell
qualification reports bind the runtime commit, test-source tree, package
provenance, PostgreSQL and TimescaleDB versions, platform and image IDs. The
raw `sql-*.json` and `sql-*.jsonl` reports preserve exact reference results,
actual strategies, configured/effective mode, frontiers, and reinitialization
state. Upgrade-order command transcripts and aggregate qualification reports
are under `amd64-upgrade-orders/` and `arm64-upgrade-orders/`.

Candidate package identity:

| Architecture | Package archive SHA-256 | Payload SHA-256 | Installed `pg_trickle.so` SHA-256 |
|---|---|---|---|
| AMD64 | `2077e1e133b29d69b3f981e83da1ad661664f04e6412708238116404863a664c` | `f9e3d3e795e6dfa020ed4620e21298f169f03a8ab720538a4a1857aeb9bbd141` | `e8b927f9d5bf4c080caaa185874e2a8460cb9ebb70ed4aac061e9de7026a7d98` |
| ARM64 | `aa6293e040f04f2025368b4c7e14fd7a99c9dc557eea30da8d427374f8fdff2a` | `7127e4d83c034744f1ae1b0b3b2a3d377be4b8ea48d9bbd8df5a65ce42b7487b` | `d0230afbd447b5855faf92663931f4b5e34546e5db06eff8e80eb804e6aef07f` |

These are development package 0.111.0 results, not frozen v0.112.0 release
qualification.

## Failed attempts retained

The prior hosted Tier B run
[52457591710](https://github.com/trickle-labs/pg-trickle/actions/runs/52457591710)
on candidate `c694561667cde2c47c5acf7282d53f10baec2a9e` remains in
`hosted-runs/52457591710/first-attempt/`. Each of its six TimescaleDB cells
executed 37 cases: 36 passed and one failed, with no retries, skips, or
exclusions. The failed `search_path` assertion compared separate pooled
sessions. Candidate 7260228 holds one connection for the paired check while
keeping persisted defining-path and TimescaleDB function identity checks. The
corrected exact-candidate run above passes all six cells. The historical
APPEND_ONLY assertion failure remains preserved in the older PR 3C report.
