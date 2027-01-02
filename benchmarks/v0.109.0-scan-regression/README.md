# v0.109.0 scan Criterion regression investigation

This is development evidence for #1668, not native Linux/AMD64 release qualification. The original [qualification-only run 50246217359](https://github.com/trickle-labs/pg-trickle/actions/runs/50246217359), [failed job](https://github.com/trickle-labs/pg-trickle/actions/runs/50246217359/job/154995325865), and [failed-suite artifact 17209004590](https://github.com/trickle-labs/pg-trickle/actions/runs/50246217359/artifacts/17209004590) remain unchanged. The Linux/AMD64 result was 3,889.701 ns versus 4,343.014 ns (+11.654%, +453.313 ns), and the previous [#1741](https://github.com/trickle-labs/pg-trickle/pull/1741) evidence remains in the neighboring report.

## Investigation and change

The `diff_scan/3cols` workload uses a keyless change-buffer scan. In current main the generator builds `col_refs`, joins those references, builds a second set of aliased references, and clones it for DELETE before checking the keyless branch. Keyless SQL uses none of those lists. Each column incurs identifier mapping/quoting and formatting as well as list/string allocation and copying. Those unnecessary lists also existed in v0.108.3; they do not alone explain the historical regression.

Since v0.108.3, #1642/#1648 added signed-window and exact record-image ranking work to preserve correctness, and #1741 eliminated duplicated ranking SQL construction. The record-image work remains necessary; its individual contribution to the AMD64 regression was not isolated. The current-main CPU sample in [main-scan-profile.txt](main-scan-profile.txt) contains 481 sampled stacks in `diff_scan_change_buffer`, 362 of those in one `alloc::fmt::format_inner` subtree, and allocator reallocation below it. Samples are stack observations, not allocation counts or an attribution of elapsed time. Exact allocation counts and bytes were not collected. The implementation moves the keyed-only preparation and deferred-key branch after the keyless early return, leaving the SQL expressions, quoting, identity, ranking, and event semantics unchanged. The keyed and deferred-key paths retain their original construction and checks; their unnecessary common allocations were inspected but not separately optimized. No cache, strategy, dependency, or PostgreSQL execution change was added.

## Paired measurements

Machine: Apple M1 Pro, 10 cores, macOS 27.2.1 (26B131), native ARM64, rustc/cargo 1.100.1, Python 3.15.3. Source: candidate code `a65e4eaad141249647b1f7e6fa7963d39bfad997`, trusted main `0002c671afb751adddc545c9c6a19d273f1847e1`, v0.108.3 `ce709f06327b4801f79fc48934bc96107b450907`. The candidate was built from the same source tree before the code commit was created; the commit records that exact diff. Cargo `bench` used `--features pg18`, release `opt-level=3`, fat LTO, one codegen unit, and the repository macOS PostgreSQL stub. Gnuplot was unavailable and Criterion used Plotters.

The existing runner used `BENCH_QUICK=1` (100 samples, 5 s measurement, 1 s warmup); group-specific settings remain unchanged, including 200 samples and 10 s for `diff_scan`. Candidate, v0.108.3, and main were run sequentially in that order on the same machine without concurrent test workloads. These are paired machine/build conditions, not interleaved samples, and order, thermal state, and architecture may affect results. The independent focused main-then-candidate run reported slopes 3,325.368 and 2,689.946 ns, respectively, with Criterion change interval −19.806% to −19.146%; those focused logs are retained but its candidate raw sample was overwritten by the later suite. The full-suite samples below are retained in the archive.

| Comparison (Criterion mean, ns) | Baseline | Candidate | Change | Suite |
| --- | ---: | ---: | ---: | --- |
| v0.108.3 `diff_scan/3cols` | 3,317.475 | 2,561.329 | −756.146 (−22.793%) | 46/46 pass |
| main `diff_scan/3cols` | 3,384.400 | 2,561.329 | −823.071 (−24.320%) | 46/46 pass |
| v0.108.3 `diff_union_all/5_children` | 16,297.558 | 12,267.675 | −4,029.883 (−24.727%) | 46/46 pass |
| main `diff_union_all/5_children` | 15,932.348 | 12,267.675 | −3,664.673 (−23.001%) | 46/46 pass |

95% mean intervals for `diff_scan/3cols`: candidate 2,557.490–2,565.413 ns, v0.108.3 3,307.250–3,327.847 ns, main 3,372.760–3,396.490 ns. For UNION: candidate 12,234.518–12,306.198 ns, v0.108.3 16,245.800–16,352.072 ns, main 15,904.620–15,962.780 ns. No case regressed in these particular sequential runs; these differences do not isolate the source of the AMD64 failure or prove an AMD64 release pass.

The unchanged checker (`--threshold 0.10 --minimum-delta-ns 250 --require-pairs`) evaluated [v0.108.3](v01083-comparison.json) and [main](main-comparison.json) against the same candidate samples. [criterion-samples.tar.gz](criterion-samples.tar.gz) contains each pair’s Criterion `benchmark.json`, `estimates.json`, `sample.json`, and `tukey.json`; the candidate is duplicated between pairs. The three full logs preserve Criterion warnings and outliers. The sampled files and comparison JSON SHA-256 values are:

- `criterion-samples.tar.gz`: `cae986de188bfcb74c6df2312f8967602c0362e228e52936857881c3380ce58b`
- `v01083-comparison.json`: `cee945793445f4a5b7c90fd8aec0addff8ae3d7a88b865f790e90ee4b410f47e`
- `main-comparison.json`: `b72cf0e860b49648d82eae2697fe6a3a13885cb366aedc25c6ee570f2e7d3461`
- `main-scan-profile.txt`: `c34ba5476f7324f3e9250ef78c816c0c4450ab9c813eb1bb406d32c6caa6023a`

Commands: in each revision checkout run `BENCH_QUICK=1 CARGO_TARGET_DIR=<shared-target> BENCH_PROJECT_DIR=<checkout> bash <candidate>/scripts/run_benchmarks.sh diff_operators -- --save-baseline <unique-name>`; copy each saved Criterion directory into separate `new` and `baseline` comparison directories; run `python3 scripts/criterion_regression_check.py --threshold 0.10 --minimum-delta-ns 250 --baseline baseline --require-pairs --dir <comparison>/criterion --json-output <comparison>.json`. No benchmark workload or acceptance rule changed.

## Attempts and correctness evidence

The initial [build attempt](initial-build-failure.log) failed before sampling because sandbox PATH selected Python 3.9; the measured run used Python 3.15. The first [script-test attempt](script-tests-sandbox-failure.log) ran 418 tests with five failures, one error and one skip because sandbox restrictions denied `ps` and `/dev/fd`; a host-access rerun passed 418 tests with one skipped. No failed benchmark sample was discarded.

The preexisting exact-source [E2E job 155013865283](https://github.com/trickle-labs/pg-trickle/actions/runs/50258579769/job/155013865283) completed successfully at `0002c671`; it reports both `test_issue_1642_nested_ordinary` and `test_issue_1642_keyless_inverse_preserves_scale` passed. The main suite ran 2,878 tests, passed 2,878 and skipped 189; the separate TPC-H and sequential steps passed 21 and 143 tests. These tests witness nested-trigger DML, downstream binary images and DIFFERENTIAL refreshes, numeric scale and duplicate counts at the writer-fenced cut and the subsequent refresh. They are source-bound, not final-package evidence. The final candidate still needs normal exact-package witness verification and the native Linux/AMD64 release gate; no release qualification run was started here.

Local `just fmt` and `just lint` passed with zero warnings. The first `just test-unit` attempt ran 2,829 tests with 2,824 passed and five metrics-server failures because the sandbox denied local socket operations; its full log is retained as `unit-sandbox-failure.log.gz`. A host-access rerun passed all 2,829 tests. DVM, integration, installed-extension and hosted PR checks are recorded on the PR as they complete.
