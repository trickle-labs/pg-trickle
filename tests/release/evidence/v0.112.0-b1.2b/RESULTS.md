# B1.2b transactional safety qualification

## Candidate and reconciliation

- PR #1889: `feat/timescaledb-protected-trim-reconciliation` (remains draft).
- Previous Stage B1 base: `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`.
- Examined current main: `a4825352c394928c1aaf1d0569b1655a1988ebd0`.
- Runtime package source: `6f35de6` (development package version 0.111.0).
- Final B1.2 test source: `4ad1e07138f6cbd7e597eb85e34a8c272db4a98f`.
- The task branch reconciliation merge `fdba5817d00642e61928fe50bcbbe129ea49eac1` has parents `cddeda92029d1b504871fffedcb0bc04353d3601` and current main `a4825352c394928c1aaf1d0569b1655a1988ebd0`.

PR #1891 is merged at `f437d76dc7d88d138dc7aa374224337092db7961`, based on
`2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`. Its aggregate maintenance,
refresh integration, catalog, CDC, orchestrator, recovery, upgrade-order and
test-suite allocation changes are present. Relevant files include
`src/api/helpers.rs`, `src/api/integration.rs`, `src/api/refresh_ops.rs`,
`src/catalog.rs`, `src/cdc/mod.rs`, `src/dvm/operators/aggregate.rs`,
`src/refresh/orchestrator.rs`, `src/refresh/phd1.rs`, and the TimescaleDB,
aggregate, recovery, view and upgrade E2E targets. The #1926 documentation
follow-up is merged at `6c35629b5b12483951c35813137dd472082f9b5c`; its
compatibility, plan and composition-evidence corrections are preserved. ANN
upgrade follow-up #1893 is merged; current main contains its witness as
`2a69b6449ee176f74cc049faa58ea6c06394860c`. PR #1890 remains open and is
separate from this focused work.

No B1.2 production behavior correction was needed. The final test-only source
adds raw traces for actual protected recovery dispositions, independent
frontiers and baselines, exact logical CDC identities, rollback snapshots,
committed retries and later maintenance. The fixed inventory in
[`v0.112.0-b1.2a/EXPECTED.md`](../v0.112.0-b1.2a/EXPECTED.md) was not expanded
or edited. Its historical B1.2a results and failed attempts remain intact.
That record retains the eight failed attempts, the wrong-architecture package
attempt, and the original AMD64 APPEND_ONLY assertion failure that led to the
corrected canonical strategy expectation; none is overwritten by this result.

## Witness inventory

| Group | Required | Executed | Fully passed | Failed | Remaining |
|---|---:|---:|---:|---:|---:|
| T1 — Shared CDC ownership | 5 | 5 | 5 | 0 | 0 |
| T2 — Consumer ordering | 7 | 7 | 7 | 0 | 0 |
| T3 — Failure injection | 10 | 10 | 10 | 0 | 0 |
| T4 — Rollback and recovery | 8 | 8 | 8 | 0 | 0 |
| T5 — Downstream consistency | 5 | 5 | 5 | 0 | 0 |
| **Total** | **35** | **35** | **35** | **0** | **0** |

The six installed-extension runs each report one top-level test passed, zero
failed, zero skipped, zero runner retries and 13 sibling tests filtered. Each
test emits T1 5/5, T2 7/7, T3 10/10, T4 8/8, T5 5/5 and 35/35 total. The six
cells therefore account for 210 successful logical outcomes; these are not
counted as 210 separate Rust test functions.

The two earlier TimescaleDB 2.31.2 attempts in `attempts/` failed during
`gen_test_schema.py` because the selected Python lacked support for the
`str | None` type annotation; no B1.2 case ran in either attempt. The final
matrix used the explicit Python 3.12.14 shim in `PATH`, and all six corrected
cells completed successfully.

### T1 O2 polarity and ownership

The canonical mapping is A=`trim_fast` and B=`trim_slow`. Each fixture asserts
distinct stream IDs and committed frontiers, asserts `trim_fast` is ahead,
persists distinct retention baselines, captures identifiable shared changes,
and records the logical identities visible to each frontier. After external
chunk removal, A's protected reconciliation is checked against the independent
`time_key >= cutoff` result with bidirectional `EXCEPT ALL`. The trace records
A's actual protected disposition and baseline promotion. B's result, frontier
and baseline remain unchanged, and B's exact required CDC identities survive
cleanup. B then catches up; safe cleanup and further committed differential
maintenance are checked for both consumers and the downstream stream table.

### Four remaining T2 cases

- **C1 reverse order:** `trim_slow` is created first, while independently
  observed `trim_fast` is the advanced consumer and reconciles first. This is
  distinct from the earlier B-advanced/A-lagging witness.
- **C3 lagging first:** `trim_slow` reconciles first; the trace records both
  consumers' actual protected dispositions, independent durable state, CDC
  ownership, exact results and later cleanup.
- **C6 multi-consumer `ExpiredRangeRemains`:** ordinary protected FULL
  reconstruction retains the two surviving March 2 groups while the independent
  March 3 cutoff oracle contains one March 3 group. The oracle comparison fails
  as expected, the affected baseline is not promoted, the other consumer's
  frontier/baseline/result remain unchanged, and its exact pending CDC remains
  available. Both consumers then maintain subsequent writes.
- **C7 independent maintenance during abort:** A's protected refresh fails and
  its transaction remains aborted/open at an observable boundary. B's
  maintenance may wait for the transaction lock or commit before A's rollback;
  the trace records the actual branch and durable snapshot. B's committed state
  survives A's rollback, A has no partial state, shared CDC remains protected,
  and A subsequently recovers.

### T3 per-fault ledger

Each row is present in all six installed-extension logs with initial snapshot,
selected failure marker and error, independently observed rollback state,
lock/hook reset checks, a retry on a different backend, an actual COMMIT,
independent durable state, peer CDC ownership, peer recovery disposition,
subsequent committed maintenance, exact reference results and final cleanup.
The `B1.2-T3` terminal marker appears only after those assertions finish.

| Fault ID | Failure boundary | Fault reached | Rollback correct | Retry committed | Durable state correct | Subsequent maintenance correct | Status |
|---|---|---:|---:|---:|---:|---:|---|
| F1 `before_protection` | Before protection | Yes | Yes | Yes | Yes | Yes | Passed |
| F2 `after_protection` | After protection | Yes | Yes | Yes | Yes | Yes | Passed |
| F3 `after_revalidation` | After revalidation | Yes | Yes | Yes | Yes | Yes | Passed |
| F4 `during_reconstruction` | During reconstruction | Yes | Yes | Yes | Yes | Yes | Passed |
| F5 `after_apply` | After result apply | Yes | Yes | Yes | Yes | Yes | Passed |
| F6 `after_frontier_store` | After frontier storage | Yes | Yes | Yes | Yes | Yes | Passed |
| F7a `before_cdc_cleanup` | Before cleanup | Yes | Yes | Yes | Yes | Yes | Passed |
| F7b `after_cdc_cleanup` | After cleanup work | Yes | Yes | Yes | Yes | Yes | Passed |
| F8 `before_baseline_promotion` | Before baseline promotion | Yes | Yes | Yes | Yes | Yes | Passed |
| F9 `after_baseline_promotion` | After baseline promotion | Yes | Yes | Yes | Yes | Yes | Passed |

The ten hooks are the existing identifiers; no hook or production transaction
path was added or redesigned for qualification. Each case uses its own fresh
fixture. The earlier failed retry-to-reset methodology is not used.

## TimescaleDB installed-extension matrix

Command shape for every row:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:<task-owned-tag> \
PGS_E2E_PLATFORM=linux/<arch> \
PGT_E2E_RUN_ID=<unique-run-id> \
PATH=/private/tmp/pgtrickle-python3.12-bin:/Users/grove/.local/bin:$PATH \
cargo test --features pg18,e2e-unsafe-test-hooks \
  --test e2e_timescaledb_sql_tests \
  test_timescaledb_protected_trim_reconciliation -- \
  --ignored --exact --nocapture --test-threads=1
```

| PostgreSQL / TimescaleDB | Architecture | Top-level test | Logical witnesses | Image ID | Installed `pg_trickle.so` SHA-256 |
|---|---|---:|---:|---|---|
| 18.7 / 2.31.2 | AMD64 | 1 passed | 35/35 | `sha256:5da27532c308661e9bfc75acf474694fded6ac3934504e123d9ad9059ece5087` | `524e8e7b2f0b1b50b7d4b22fbf55ac18944f7219de17b76816b6995cec9a8002` |
| 18.7 / 2.32.1 | AMD64 | 1 passed | 35/35 | `sha256:82a38b5cd29f6ea913860794b77f632671126e8d9f24c4fdbea7d3c08245e6bd` | `524e8e7b2f0b1b50b7d4b22fbf55ac18944f7219de17b76816b6995cec9a8002` |
| 18.7 / 2.32.3 | AMD64 | 1 passed | 35/35 | `sha256:6f29f7787c250890ebe242d0ab710d93a93b7908dd436a1ccc027673fa3e2ff7` | `524e8e7b2f0b1b50b7d4b22fbf55ac18944f7219de17b76816b6995cec9a8002` |
| 18.7 / 2.31.2 | ARM64 | 1 passed | 35/35 | `sha256:eb5491578f56fa0ba2a43cf78f676e89dc910b3e5b32e7714f32735536eaabe9` | `20d430c4c711e713021fd49770fc5357ecbeb88f6a02d080c46f3c69a7c5a44a` |
| 18.7 / 2.32.1 | ARM64 | 1 passed | 35/35 | `sha256:fcfd3197dde907a5e5eaca27f284f9a0de568ec7dd5de996e3345066bec91fd0` | `20d430c4c711e713021fd49770fc5357ecbeb88f6a02d080c46f3c69a7c5a44a` |
| 18.7 / 2.32.3 | ARM64 | 1 passed | 35/35 | `sha256:a566e7e8ba057ebdad447c97ce66ab5cf0d4ecd6b5fb9b772aad977d7a38656a` | `20d430c4c711e713021fd49770fc5357ecbeb88f6a02d080c46f3c69a7c5a44a` |

Raw results are [`amd64-pg18.7-ts2.31.2.log`](amd64-pg18.7-ts2.31.2.log),
[`amd64-pg18.7-ts2.32.1.log`](amd64-pg18.7-ts2.32.1.log),
[`amd64-pg18.7-ts2.32.3.log`](amd64-pg18.7-ts2.32.3.log),
[`arm64-pg18.7-ts2.31.2.log`](arm64-pg18.7-ts2.31.2.log),
[`arm64-pg18.7-ts2.32.1.log`](arm64-pg18.7-ts2.32.1.log), and
[`arm64-pg18.7-ts2.32.3.log`](arm64-pg18.7-ts2.32.3.log). Images are the
task-owned TimescaleDB overlays from the pinned PostgreSQL 18.7 base images;
the installed library hashes bind the tested package to runtime source
`6f35de6`. The package output version is 0.111.0 and does not constitute exact
v0.112.0 release-package qualification.

## Native PostgreSQL controls

The native PostgreSQL 18.7 selection is run on both architectures without
TimescaleDB APIs. Its selections and raw logs are listed below.

| Selection | AMD64 | ARM64 |
|---|---:|---:|
| Shared source CDC ownership | 1 passed | 1 passed |
| Slowest consumer frontier cleanup | 1 passed | 1 passed |
| Retention and downstream regression selection | 54 passed | 54 passed |
| Refresh atomicity selection | 14 passed | 14 passed |

Native images were `pg_trickle_e2e:b12b-00577e0-amd64-hooks`
(`sha256:e25a0da9c30c83a0fba1fe6131708b7694052a001d84937b552c3313145c6c86`,
linux/amd64) and `pg_trickle_e2e:b12b-6f35de6-arm64-hooks`
(`sha256:32dd218dd2e9fb67fbbdc1d4d007fff34fe6e7d3a0603ea86f6f0c620a0daeb0`,
linux/arm64). The retention selection used `e2e_partition_tests
test_retention_`; atomicity used `e2e_refresh_atomicity_tests test_refresh_`.
All selected tests passed; each binary also reports unselected tests filtered
out by the name filter. Some E2E fixture setup logs include a transient
database connection reset followed by a successful connection; those are
visible in the raw logs and were not nextest/test-case retries. Raw logs are
`native-{amd64,arm64}-shared-buffer.log`,
`native-{amd64,arm64}-shared-frontier.log`,
`native-{amd64,arm64}-retention-downstream.log`, and
`native-{amd64,arm64}-refresh-atomicity.log`.

Native PostgreSQL regressions are separate controls. They do not substitute for
the six TimescaleDB installed-extension cells above.

## PR 3C regressions and package hook exclusion

The targeted PR 3C MIN/MAX/HAVING and lifecycle-rollup regressions each passed
1/1 on AMD64 and ARM64 at PostgreSQL 18.7 / TimescaleDB 2.32.3. Raw output is
in `pr3c-minmax-having-{amd64,arm64}.log` and `pr3c-rollup-{amd64,arm64}.log`.
One initial rollup attempt selected the native PostgreSQL image and failed at
`CREATE EXTENSION timescaledb`; it is retained as
`attempts/pr3c-rollup-amd64-native-image.log`. The corrected task-owned
TimescaleDB-image reruns passed. These checks exercise the merged visible-group
MIN/MAX rescan correction and lifecycle rollup behavior without repeating PR
3C's 254-case compatibility matrix or its upgrade suite. B1.2 uses the
existing canonical incremental strategy helper, including legitimate
APPEND_ONLY execution. PR #1891's prerequisite results remain bound to its
final PR head `1aa54206ddfdd539a5b8d8e869091c696ac9542a`: 254/254 development
package compatibility cases across AMD64/ARM64, 94/94 final-head selected
TimescaleDB 2.32.3/native cases, and 47/47 supported upgrade cases per
architecture, plus passing unit, integration, light E2E, sensitive E2E,
pgvector, S1, mandatory merge-group, post-merge CI and Criterion evidence with
independent review free of blocking findings. Those are general compatibility
prerequisites, not retention-specific B1.2 witnesses; the complete 3C program
was not rerun.

A normal package was built from final test source `4ad1e071` (runtime source
`6f35de6`) without `e2e-unsafe-test-hooks`; it is the host development package
version 0.111.0, not the frozen v0.112.0 release package. The installed
arm64 `pg_trickle.dylib` SHA-256 is
`37590325c1ed0c3f0243cb575908c402488c26a3dfaa6003b379c744b99ecc89`.
All four feature-gated B1.2 SQL functions
(`hypertable_proof_test`, `hypertable_retention_candidate_test`,
`hypertable_trim_baseline_test`, and `hypertable_trim_reconcile_test`) have
zero matches in the generated package SQL and library. The separately existing
general `pg_trickle.test_chaos_*` GUC strings remain in this package; this
check does not claim those existing GUCs are excluded. Full build output and
the scan note are `production-package-build.log` and
`production-package-hook-scan.txt`.

## Repository checks and review

| Check | Result |
|---|---|
| `just fmt` | Passed |
| `just lint` with Python 3.12 | Exit 0; five PostgreSQL 18 header unused-parameter warnings remain |
| `just test-unit` | 2,876 passed, zero failed/ignored; raw output is losslessly retained in `test-unit.log.gz` |
| `just test-dvm` | 100 passed, zero skipped |
| `just test-integration` | 155 passed, zero skipped |
| Python script suite | 686 ran; 685 passed, 1 Linux-only stat/SHA256 test skipped on macOS, 0 failed on host; raw output is in `python-script-tests.log.gz`. Sandbox-denied attempt retained in `attempts/python-script-tests-sandbox-denied.log` |
| `python3 scripts/ci_pr_suite.py --list` | Passed; 104 binaries listed |
| `just check-docs-drift` | Passed after the B1.2b documentation update |
| `python3 scripts/gen_plans_index.py --check` | Passed after the plan update |
| `git diff --check` | Final rerun recorded in `diff-check.log` |

Independent read-only review of test source `4ad1e071` found no concrete
blocking findings. It checked T1 polarity, distinct T2 cases, all failpoint
markers, committed retries, independent durable snapshots, shared CDC safety,
T4/T5 preservation, PR 3C strategy interaction and test-hook gating. A second
read-only evidence review found and corrected three bookkeeping issues: the
fixed T3 F7a/F7b/F8/F9 IDs, disposition of the early Python-wrapper failures,
and the four-function package-hook scan. The reviewer rechecked those fixes
and reported no remaining issue. These are static reviews, not runtime
evidence or GitHub approvals.

The six B1.2 logical inventories pass, but the milestone is **Partial** until
the required zero-warning lint gate passes or receives a repository-prescribed
disposition. Five warnings are emitted by installed PostgreSQL 18 headers
included through pgrx; no warning suppression was used. PR #1889 stays draft,
and public hypertable TRIM, RETAIN, incremental TRIM, historical
reconstruction, automatic delete-with-source and managed source removal remain
disabled. B1.1a is the next handoff; B1.0a and B1.3–B1.6 remain open. Exact
v0.112.0 release-package qualification remains separate.
