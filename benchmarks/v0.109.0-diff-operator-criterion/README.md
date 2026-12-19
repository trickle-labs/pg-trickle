# v0.109.0 differential operator Criterion blocker

This report documents the focused fix for #1668's two remaining
`criterion-diff-operators` failures. It does not replace release qualification.

## Revisions and preserved qualification evidence

- Frozen candidate that failed qualification: `9c21f8d31d62b702786651b8c51870bddecabb59`.
- `v0.108.3` baseline commit: `ce709f06327b4801f79fc48934bc96107b450907`.
- Fix commit measured below: `ca1e9b02168a09a46df0a4009d818719cf3b4c4d`.
- #1731's improvements remain in the candidate (`0d6a4829`); this change
  touches only `src/dvm/operators/scan.rs` and its existing unit test.

The original AMD64 qualification failure remains available at
[run #50120899085](https://github.com/trickle-labs/pg-trickle/actions/runs/50120899085),
artifact [17155340136](https://github.com/trickle-labs/pg-trickle/actions/runs/50120899085/artifacts/17155340136),
SHA-256 `a986bf42438a5a4ccd20f880b8c8b1f5de0d52d5f293da62fd739d3785e79495`.
It measured `diff_scan/3cols` at +336 ns (+12.41%) and
`diff_union_all/5_children` at +1,480 ns (+10.69%); the other 44 comparisons
passed. The same pair was near the limit in the earlier
[run #50066364261](https://github.com/trickle-labs/pg-trickle/actions/runs/50066364261).
Neither run was replaced or retried to select a more favorable outcome.

## Root cause

The keyless change-buffer path represents INSERT and DELETE events as signed
rows, then ranks payload images using PostgreSQL record-image ordering before
netting duplicate multiplicities. `diff_scan_change_buffer` previously did
three pieces of avoidable Rust-side SQL construction for every scan leaf:

1. formatted every `vN` payload-column name into a temporary `String`;
2. formatted the `dense_rank()` relation as another temporary SQL string; and
3. interpolated that identical ranked relation into both the INSERT and DELETE
   aggregate branches.

`diff_union_all/5_children` exercises five scan leaves, multiplying that work.
The samples from `/usr/bin/sample` on the frozen candidate show the same path
in both benchmarks. In `diff_scan/3cols`, 392 samples were in
`diff_scan_change_buffer` and 307 in `alloc::fmt::format_inner`; stacks included
`String` growth and allocator `realloc`. In the five-child UNION, 221 samples
were in `diff_scan_change_buffer` and 173 in `format_inner`, again with buffer
growth/reallocation beneath formatting. These are sampled stack counts, not
allocation counts or a profiler-derived timing attribution. The raw profiles
are [`profile-diff-scan-before.txt`](profile-diff-scan-before.txt) and
[`profile-union-all-before.txt`](profile-union-all-before.txt).

The implementation now builds the payload-column list in one pre-sized
`String`, and computes `dense_rank()` once in the decomposition CTE. Both
signed aggregate branches consume that same ranked relation. The ordering
expression remains `ROW(v0, ...) USING OPERATOR(pg_catalog.*<)`; the partition
keys, sign aggregation, identity, and multiplicity expansion are unchanged.
The SQL-generation regression test checks that expression and exactly one
`dense_rank()` are emitted. No query-family admission, fallback, binding, or
authorization behavior changed.

## Paired benchmark method and results

Command for each full 46-case pair:

```text
python3 scripts/run_release_criterion.py --shard-id criterion-diff-operators --bench diff_operators
```

The runner used its existing `BENCH_QUICK=1` settings and optimized
`cargo bench --features pg18` builds, with Criterion sample size 100, 5 s
measurement and 1 s warmup; `diff_scan` uses sample size 200 and 10 s
measurement. It used the same macOS ARM64 runner for baseline and candidate:
macOS 27.2.1 (26B131), Apple M1 Pro 10-core, Rust/Cargo 1.100.1, and the
repository's `libpg_stub.dylib`. Plotters was selected because Gnuplot was not
installed. The acceptance policy was unchanged: 10% relative regression and
the 250 ns absolute floor; no cases, workloads, or statistics were changed.

| Local paired iteration | `diff_scan/3cols` baseline → candidate | `diff_union_all/5_children` baseline → candidate | Suite result |
| --- | --- | --- | --- |
| Frozen source before fix | 3,363.921 → 3,519.456 ns; +155.535 ns (+4.624%) | 16,112.788 → 16,348.931 ns; +236.144 ns (+1.466%) | 46/46 pass |
| Intermediate allocation-only diagnostic (not a candidate) | 3,432.831 → 3,400.549 ns; −32.283 ns (−0.940%) | 16,166.325 → 16,277.357 ns; +111.032 ns (+0.687%) | 46/46 pass; union had only 139 ns of absolute-floor headroom |
| Final fix `ca1e9b0` | 3,341.763 → 3,417.649 ns; **+75.886 ns (+2.271%)** | 16,005.543 → 15,664.050 ns; **−341.493 ns (−2.134%)** | **46/46 pass** |

The final scan mean is 174.114 ns below the 250 ns floor (and 7.73 percentage
points below the relative limit); the UNION candidate is faster than baseline.
Across the final Criterion samples, 95% mean confidence intervals were
3,331.448–3,352.631 ns (baseline scan), 3,404.860–3,431.713 ns (candidate
scan), 15,965.679–16,051.803 ns (baseline UNION), and
15,603.657–15,731.121 ns (candidate UNION). Criterion sample distributions,
estimates, and outliers for all 46 comparisons are retained in the
[verified benchmark evidence archive](../EVIDENCE_ARCHIVE.md) under
`benchmarks/v0.109.0-diff-operator-criterion/final-criterion-estimates.tar.gz`;
the full comparison is [`final-comparison.json`](final-comparison.json).

SHA-256 values for the retained comparisons and raw distributions:

| Evidence | SHA-256 |
| --- | --- |
| `before-fix-comparison.json` | `77ecb0ac83ed69f9554b10354338aa37c81fe1ff35e67d3b23f1d5207ad28df9` |
| `before-fix-criterion-estimates.tar.gz` | `f729d9a4deca382379a3da893665418b251cf90acc45bf45778b965e4b0eb571` |
| `iteration-1-comparison.json` | `2b5be4ab7a7b2ffc2f5085024c353e50544540c9298ef1423566a921e64f9445` |
| `iteration-1-criterion-estimates.tar.gz` | `963df85c2bb5475ee2b5445571b4b9f1e5d108bc042656814289eafb5605f8b8` |
| `final-comparison.json` | `0eeeab6433870192f29c20a63741df6e262f3c45a3669a340b4a42e6a9bdb469` |
| `final-criterion-estimates.tar.gz` | `be8376597900c3319f6e232c01b1aede9a25174551cb455c9c1e5a0fe5ba9d16` |

Run-to-run local baseline means varied: scan was 3,363.921, 3,432.831, then
3,341.763 ns; UNION was 16,112.788, 16,166.325, then 16,005.543 ns. The final
comparison still has a small positive scan mean, but it is below the existing
absolute floor; UNION moved below baseline. The machine is ARM64/macOS, not the
original Linux/AMD64 qualification runner, and the original +336 ns / +1,480
ns deltas did not reproduce at those magnitudes locally. The repeated
AMD64 qualification history and the matching sampled Rust formatting path
support the root cause, while this architecture difference means these local
measurements do not substitute for the normal release qualification run.

## Measurement and tooling attempts retained

- The first frozen-source pair produced valid Criterion results and all 46
  comparisons, but the wrapper failed afterward when it tried to relativize
  an absolute raw-archive path from a relative JSON destination. Its raw
  evidence and comparison are retained as the frozen-source iteration above;
  the final run used an absolute destination and completed normally.
- An intermediate run measured its candidate snapshot once; sandbox `.git`
  restrictions blocked the helper worktree creation, so the baseline was
  built/measured separately. It is retained as diagnostic evidence only and
  is not used for the final verdict.
- A baseline build under system Python 3.9 failed before sampling because the
  build script requires newer Python syntax. It was rerun with host Python
  3.15.3; no Criterion samples came from the failed setup.
- No unsuccessful benchmark samples were discarded, no repeated same-revision
  retry was used to select a pass, and no release qualification or publication
  was initiated.

## Validation status

On `ca1e9b02168a09a46df0a4009d818719cf3b4c4d`:

- `just fmt`: passed.
- `just lint`: passed with zero warnings.
- `just test-unit`: 2,829 passed, 0 failed.
- `just test-dvm`: 99 passed, 0 skipped.
- `bash scripts/run_light_e2e_tests.sh --package --test e2e_keyless_duplicate_tests`:
  7 passed, 3 skipped. The packaged extension was built from the exact commit;
  provenance records payload digest
  `1219ba72da8e9acd6773f571f0e8cc31f1aaee7dd91bf19fc27e77acd10e5e6f`,
  PostgreSQL 18.7 package on Linux/ARM64, tested with PostgreSQL 18.6.
- Python script suite: 410 passed, 1 skipped, rerun after the final SQL-only
  CTE adjustment.
- `just test-integration` and the full installed-extension E2E harness were not
  run; the focused DVM and packaged keyless duplicate tests cover this change.

Remaining release evidence: the unchanged full qualification gates, including
the packaged Linux/AMD64 `criterion-diff-operators` comparison, belong to the
normal v0.109.0 release process. The local paired command ran the complete
Criterion target directly on the candidate and baseline sources, but did not
run the release job's exact Linux/AMD64 archive-attested packaging wrapper.
That release archive is not available from this ARM64/macOS host; manually
dispatching `release.yml` would start the broader qualification workflow, so
it was not started under this task's no-release-qualification constraint.
