# PR 3C exploratory evidence

These logs are retained for diagnosis and do not qualify a release or an exact
candidate. The package was built from a dirty working tree derived from base
`ef518822b6313c31aec99a5aa39342c96e3cac5a`; its generated provenance manifest
names that base commit, so it cannot bind the uncommitted 3C changes.

The final exploratory run used PostgreSQL 18.7 and TimescaleDB 2.32.3 on
Linux ARM64, with the Linux development package copied into the test container.
The task-owned image tag
`pg_trickle_e2e_timescaledb:pr3c-dev-20261228-arm64-2.32.3` aliases the
existing Stage B1 exploratory image and has image ID
`sha256:b4a301d330ba7589a2cc1e8e1eb38dcd3c611c09843dc0f88b20987bb4ef92e5`.
The final package payload digest is
`1d7c0c1c925d43b971eafd08f08a1e4a67f08a3835041d9e6f52ba64e09569a7`; the
shared library digest is
`917e8838754b93c51452f089b58242a650a40b42bab70e109ae1d264b50fcfce`. The
complete manifest is `candidate-provenance-arm64-development.json` and records
the base commit because this was a dirty development build.

The final command used zero retries and one test thread:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:pr3c-dev-20261228-arm64-2.32.3 \
PGS_E2E_PLATFORM=linux/arm64 \
PGT_E2E_MUTATION_PACKAGE_DIR=target/light-e2e/pg_trickle-pg18 \
scripts/run_e2e_tests.sh --run-ignored all --retries 0 --no-fail-fast \
  --test e2e_timescaledb_composition_tests --test-threads 1
```

The final-package run is `pr3c-2.32.3-arm64-final-package.log`: 9/9 tests
passed (six installed composition cases and three shared oracle unit tests),
with zero retries and skips. Earlier 8/8 and cached-package outputs remain
below as diagnostics; they do not qualify the final guard.

The native aggregate target passed 35/35 selected installed-extension tests
against the same rebuilt package on local PostgreSQL 18.6. The light runner
filtered three `e2e::oracle` submodule tests. The final raw output is
`pr3c-native-aggregate-final-package.log`.

Final local preflight on the dirty source passed `just lint`, `just test-unit`
(2,872/2,872), `just test-dvm` (100/100), `just test-integration` (155/155),
and `python3 -m unittest discover -s scripts -p 'test_*.py'` (657 passed,
one skipped). The first sandboxed unit invocation failed five
`metrics_server` tests when local socket binds returned `PermissionDenied`;
the host rerun passed all 2,872 tests. The evidence is retained in the tool
run record and summarized in
[`unit-local-run-disposition.md`](unit-local-run-disposition.md); this is an
infrastructure failure followed by a permitted successful rerun, not a
suppressed test failure.

## Preserved first attempts

| Log | Result and disposition |
|---|---|
| `pr3c-stageb1-2.32.3-amd64.log` | 5/8 passed. Exposed an incorrect downstream GapFill oracle expectation, a downstream `NO_DATA` action expectation, and use of `SELECT` for a TimescaleDB policy procedure. The fixture assertions and call form were corrected. |
| `pr3c-stageb1-2.32.3-amd64-rerun1.log` | 6/8 passed. Exposed `REINITIALIZE` as the actual FULL action and a MIN/MAX mismatch after a HAVING-hidden group became visible. The FULL action assertion was corrected; the runtime defect was reproduced and fixed. |
| `pr3c-stageb1-2.32.3-amd64-rerun2.log` | 7/8 passed. The MIN/MAX mismatch reproduced. |
| `pr3c-base-2.32.3-amd64-rollup.log` | Reproduced the same MIN/MAX discrepancy against the other local 2.32.3 image. |
| `pr3c-2.32.3-arm64-postfix.log` | 7/8 passed. The job-status poll failed before TimescaleDB created a `job_stats` row. The predicate now returns false until that row exists. |
| `pr3c-2.32.3-arm64-postfix-rerun1.log` | 7/8 passed. The one-second autonomous policy converted a chunk again after the intended rowstore transition. The fixture removes the policy after observing its successful autonomous run. |
| `pr3c-2.32.3-arm64-storage-backtrace.log` | Targeted failing storage case with backtrace; retained for source-line diagnosis. |
| `pr3c-2.32.3-arm64-storage-rerun2.log` | Targeted storage case passed after the policy race fix; other seven tests were filtered out. |
| `pr3c-2.32.3-arm64-postfix-rerun2.log` | Full post-fix suite passed 8/8 before rollback coverage was added. |
| `pr3c-2.32.3-arm64-postfix-rerun3.log` | Full post-fix suite passed 8/8 after rollback and failed-write coverage was added. |
| `pr3c-2.32.3-arm64-pr3c-tag-final.log` | Final task-tag run passed 8/8; this is the current exploratory result. |
| `pr3c-2.32.3-arm64-six-case.log` | All six cases passed with the first development package, 9/9. This package predates the final count-based missing-group guard. |
| `pr3c-2.32.3-arm64-six-case-cached-package.log` | 9/9 passed, but the runner reused the preceding package; diagnostic only. |
| `pr3c-2.32.3-arm64-final-package.log` | Six installed cases plus three oracle tests passed, 9/9, zero retries and skips. Current TimescaleDB exploratory result. |
| `pr3c-native-aggregate-light-e2e.log` | Initial selected native aggregate target pass with the first package; retained for chronology. |
| `pr3c-native-aggregate-cached-package.log` | Selected native aggregate target passed with a cached package; diagnostic only. |
| `pr3c-native-aggregate-final-package.log` | Selected native aggregate target passed 35/35; three oracle tests were filtered by the light runner. Includes the HAVING-visible MIN/MAX regression. PostgreSQL 18.6 exploratory evidence only. |

All retained test invocations used zero retries. The initial AMD64 runs used
pre-existing local images and did not inject the current development package;
they are diagnostic evidence only. No AMD64, 2.31.2, 2.32.1, native-control,
or exact-release-package result is claimed here.
