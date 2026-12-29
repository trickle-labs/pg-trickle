# B1.2a focused transactional evidence (partial)

## Candidate and scope

- PR: #1889, branch `feat/timescaledb-protected-trim-reconciliation`.
- Examined base: `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`.
- Pre-follow-up PR head: `871619a14ca6c7df13ef6bc84f12a1e11879bf97`.
- Runtime and test source: `c89f002af8c3304b38b7de7a70377a793f63d84d`.
  Feature-package binaries were built from these exact working-tree contents
  before the commit was created.
- Package version emitted by `cargo pgrx package`: `0.111.0`. These are
  development packages, not exact v0.112.0 release artifacts.
- Public hypertable TRIM, RETAIN, incremental hypertable TRIM, historical
  reconstruction, automatic delete-with-source, and managed source removal
  remain disabled. TimescaleDB remains optional.

The fixed expected inventory is in [`EXPECTED.md`](EXPECTED.md): 35 logical
cases, 210 TimescaleDB case/configuration executions, and 8 native controls.
This follow-up runs one integrated B1.2a test per TimescaleDB configuration;
inner witness counts below are not 35 separate Rust test cases.

## Cleanup contract and transaction map

Captured base-buffer event identity is the tuple of `source_xid`, LSN, action,
row identity, changed columns, capture relation, and captured image. `change_id`
is also recorded for exact same-buffer preservation, but is not used as the
cross-recovery logical identity. Consumer eligibility comes from each
dependent stream table's persisted source frontier. Cleanup computes the
minimum eligible consumer LSN and combines it with active shadow-build pins;
it deletes only `I`, `D`, and `T` rows at or below that bound. The `S`
sentinel/control record is preserved. A protected consumer's FULL recovery
does not advance another consumer's frontier and cannot make another
consumer's pending events eligible for deletion.

For the direct protected FULL path, the verified order is: source/topology and
capture-function protection; authoritative topology/membership revalidation;
result reconstruction; downstream output capture; consumer-specific baseline
promotion when evidence is qualified; frontier and refresh-history
finalization; post-FULL base-buffer cleanup; caller transaction completion.
Those protected result, downstream, baseline, frontier, history, and cleanup
writes use the caller transaction. The external TimescaleDB `drop_chunks()`
operation owns its source transaction. Downstream maintenance later runs as a
separate consumer transaction and advances its own frontier only after it
completes.

The retained March 2/March 3 counterexample remains authoritative. A March 2
contribution survives in the source, ordinary protected FULL retains it, and
the independent `time_key >= cutoff` oracle excludes it. The result is
`ExpiredRangeRemains`; ordinary recovery does not promote the retention
baseline.

## Bounded witness execution

| Group | Required | Executed | Fully passed | Failed | Remaining |
|---|---:|---:|---:|---:|---:|
| T1 — Shared CDC ownership | 5 | 4 | 4 | 0 | 1 |
| T2 — Consumer ordering | 7 | 5 | 3 | 0 | 4 |
| T3 — Failure injection | 10 | 10 | 0 | 0 | 10 |
| T4 — Rollback and recovery | 8 | 8 | 8 | 0 | 0 |
| T5 — Downstream consistency | 5 | 5 | 5 | 0 | 0 |

“Fully passed” means all required steps for that inventory case ran. All ten
failure boundaries surfaced the selected error, rolled back, and preserved
the complete committed snapshot, other-consumer CDC, sentinel, and downstream
state. A valid retry also produced the exact expected result, but each loop
rolled the retry back to reuse the same initial snapshot. The separate later
successful recovery and maintenance do not prove a committed retry followed
by ordinary maintenance after each individual fault; that per-failure proof
remains outstanding.

T1's O2 polarity witness remains open: the protected action targets the
already-advanced `trim_slow`, while the fixed A/B mapping assigns A to
`trim_fast`. The generic exact ownership, cleanup, frontier and baseline
observations still pass, but they do not substitute for protected A-first
reconciliation with B lagging.

T2 fully covers B advanced / A lagging with B reconciling first, qualified
reconciliation while the other consumer remains pending ordinary maintenance,
and a qualified consumer followed by the other consumer's ordinary protected
recovery. It does not run A advanced / B lagging with A reconciling first, or
have a lagging consumer initiate protected recovery before the other consumer
reconciles. The `ExpiredRangeRemains` fixture is separate and single-consumer;
it does not pair the counterexample with another consumer holding valid
committed retention state. The failure case also does not commit independent
maintenance for the other consumer in the same witness.

The four savepoint boundaries cover post-revalidation, after result
replacement has begun, after baseline promotion work, and after frontier
storage. Full transaction rollback snapshots source rows, results, frontiers,
baselines, recovery metadata, dependency snapshots, refresh history, base CDC,
sentinel, and downstream rows/frontier/output CDC. Timeout and synchronized
backend cancellation both roll back and leave later valid recovery available.
Downstream D1–D5 checks cover successful propagation, failure, savepoint
rollback, full rollback, and later differential maintenance.

## TimescaleDB installed-extension matrix

Each row ran exactly
`test_timescaledb_protected_trim_reconciliation` with
`cargo test --features pg18,e2e-unsafe-test-hooks ... -- --ignored --exact
--nocapture`. One test passed, zero failed, zero runner retries, and 13 sibling
tests were filtered in each run. Each test package used PostgreSQL 18.7 and
its pinned TimescaleDB version. The installed library hash and image identity
are recorded below.

| PostgreSQL / TimescaleDB | Architecture | Test | Image ID | `pg_trickle.so` SHA-256 |
|---|---|---|---|---|
| 18.7 / 2.31.2 | AMD64 | 1 passed | `sha256:0330c94813f03c937940215a21f61a8f7eccf317b8e75655457aa8d708cb60a7` | `fc9879b278cc6d9f951a1ee8562dd3bc6e3e1f05a56a55423ccc96078da7dd9b` |
| 18.7 / 2.32.1 | AMD64 | 1 passed | `sha256:6443e13e81790cc638d85817b7d138abda67c0fcdc689b345c9e86539b1c8fdb` | `fc9879b278cc6d9f951a1ee8562dd3bc6e3e1f05a56a55423ccc96078da7dd9b` |
| 18.7 / 2.32.3 | AMD64 | 1 passed | `sha256:ab278f820e5f27a9365a4f55bc7ddf41852eb82e8c3bf1a9218870d5d24007ad` | `fc9879b278cc6d9f951a1ee8562dd3bc6e3e1f05a56a55423ccc96078da7dd9b` |
| 18.7 / 2.31.2 | ARM64 | 1 passed | `sha256:78226f7e92836ba40ec878560b6b20c116d71b66c7ad529b6feabfdda90ca550` | `d4609a807f02f97d20736ba78a1376f816531cfb1077f351aed1e8d8243834bb` |
| 18.7 / 2.32.1 | ARM64 | 1 passed | `sha256:99df55dfa9f0b27718faa208d2c73f92a81bdaacfa354223046b32b44557e472` | `d4609a807f02f97d20736ba78a1376f816531cfb1077f351aed1e8d8243834bb` |
| 18.7 / 2.32.3 | ARM64 | 1 passed | `sha256:9ea92557682b73edadece0c77b70674a17b2d2f39a010dc53a31a0e787c5f105` | `d4609a807f02f97d20736ba78a1376f816531cfb1077f351aed1e8d8243834bb` |

Raw outputs are [`amd64-pg18.7-ts2.31.2.log`](amd64-pg18.7-ts2.31.2.log),
[`amd64-pg18.7-ts2.32.1.log`](amd64-pg18.7-ts2.32.1.log),
[`amd64-pg18.7-ts2.32.3.log`](amd64-pg18.7-ts2.32.3.log),
[`arm64-pg18.7-ts2.31.2.log`](arm64-pg18.7-ts2.31.2.log),
[`arm64-pg18.7-ts2.32.1.log`](arm64-pg18.7-ts2.32.1.log), and
[`arm64-pg18.7-ts2.32.3.log`](arm64-pg18.7-ts2.32.3.log). Eight earlier
failed attempts are retained under [`attempts/`](attempts/); their fixture,
identity, and assertion errors were corrected before the six final runs.

The TimescaleDB packages were built with `pg18,e2e-unsafe-test-hooks`. The
feature is absent from both default native packages below: their generated SQL
does not contain any of the three `hypertable_*_test` functions, and the
normal-package Rust library hashes differ from both feature-package hashes.

## Native PostgreSQL 18.7 controls

The expected native inventory is four applicable control categories on each
architecture: shared CDC ownership, generic rollback/atomicity, downstream
consistency, and native retention. All eight category/configuration executions
passed. The direct Rust test counts are 5 on AMD64 and 18 on ARM64; ARM64 also
ran the 14-test refresh atomicity selection. These are bounded controls, not
the complete Stage B1 native qualification.

| Architecture | Image tag | Image ID | `pg_trickle.so` SHA-256 | Generated SQL SHA-256 | Test executions |
|---|---|---|---|---|---|
| AMD64 | `pg_trickle_e2e:b1.2a-1889-871619a-amd64-normal-r0` | `sha256:d564a9c2e53a953289a7109395a5da8cea7a8a7f64237c3205d77fa790cd612a` | `6ee6b3226b943799df621e4e1ad6ed99ecc75a3c272b4e39edb26fbcec460cbf` | `8916efe7bde515ac1c8eba42a778e4ccd04dba9ce373410e87686f7a0ae4a4d8` | 5 passed, 0 failed |
| ARM64 | `pg_trickle_e2e:b1.2a-1889-871619a-arm64-normal-r1` | `sha256:c013921cbd3888fdfd685ec6bccd525cf2a967e0bb4781fce10164eb7f34cc35` | `1e4e537fcb1faeddb43c282aff988bf22eefc7a529a1c104bfc02bf2ed531211` | `d89266349a812107895f8a5de1448c45211f2def1bf827fb2595d2aa1292507a` | 18 passed, 0 failed |

The AMD64 log set records shared-buffer ownership, slowest-frontier cleanup,
full rollback, native retention, and downstream catch-up. The ARM64 set records
the same controls plus `test_refresh_` (14 passed, zero failed, 12 filtered).
The corrected ARM64 package was built with the ARM64 builder; the earlier
wrong-architecture package and its failed run are retained in
`normal-package-build-arm64.log` and `native-arm64-pg18.7-controls.log`.
Neither default package contains feature-gated test SQL. The package output
version is `0.111.0`, so this is development-package evidence rather than an
exact v0.112.0 release artifact.

## Repository validation

| Check | Outcome |
|---|---|
| `just fmt` | Passed |
| `just lint` with Python 3.12 | Exit 0; Rust checks pass; five unused-parameter warnings originate in PostgreSQL 18 headers included by pgrx's C shim |
| `just test-unit` | 2,873 passed, zero failed on host rerun; sandbox attempt's five socket tests received `PermissionDenied` |
| `just test-dvm` | 100 passed, zero skipped |
| `just test-integration` | 155 passed, zero skipped |
| `python3.12 -m unittest discover -s scripts -p 'test_*.py'` | 676 passed, one skipped on host rerun; sandbox attempt retained as a failed first attempt |
| `python3 scripts/ci_pr_suite.py --list` | Passed; 104 binaries listed |
| `just check-docs-drift` | Passed after docs updates; see `docs-drift-final.log` |
| `git diff --check` | Passed after code and docs updates |

The five PostgreSQL header warnings also appear in the repository's Linux
package builder; no project Rust warning was reported. The zero-warning
repository requirement therefore remains unresolved.

## Independent review and status

The independent read-only agent review found no production correctness defect
in the inspected ownership, cleanup, baseline-promotion, or transaction paths.
It confirmed that the oracle compares full logical event identity and that
cleanup retains CDC needed by the lagging consumer and preserves the sentinel.
It identified the canonical A/B polarity, reverse/lagging-first ordering,
mixed-counterexample, and per-failure committed-retry gaps listed above. This
is not a GitHub PR review and does not claim independent execution.

**B1.2 status: Partial.** T1 has one polarity witness outstanding. T2 and T3
have the explicit remaining cases above. The passed T1 ownership observations,
T4 rollback/recovery, and T5 downstream witnesses do not replace the missing
ordering or per-failure committed-retry cases. The bounded native control
subset passes on both architectures, but it does not turn the six TimescaleDB
runs into full B1.2 qualification. PR #1889 remains open and draft; no public
hypertable retention is enabled.
