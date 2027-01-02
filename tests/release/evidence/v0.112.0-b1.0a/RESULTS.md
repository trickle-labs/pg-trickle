# Stage B1.0a Qualification Results — Semantic Equivalence, Typed Boundaries, and Retention Certification

## Candidate and reconciliation provenance

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **remains draft**)
- **Previous PR head**: `b0de833bfbf7700a0bcd7b600fc03ba736a2e450`
- **Previous examined `main`**: `42615925dbfda4be900e9555f1f419c8f90af634`
- **Reconciled `main`**: `3e66fc9fbe8b3956a92b392aed00916bd895291b` (includes merged #1890 at `3e66fc9f`, #2069 at `0c385ce0`, and #2033 at `6320486e`)
- **Reconciliation result**: Clean `ort` merge with zero textual conflicts. Only `.github/ci-suites.json` overlapped; #1890's `src/hooks.rs`, `CHANGELOG.md`, `tests/e2e_fuse_tests.rs`, and `tests/e2e_hypertable_tests.rs` changes were preserved intact.
- **Installed-extension image provenance**: Prebuilt `b11a-58e9365a-{arch}-{ver}` images built from runtime source `58e9365a` (`pg18,e2e-unsafe-test-hooks`). Neither `src/dvm/retention/hypertable.rs` production logic nor `src/catalog.rs` (`has_pending_removed_hypertable_capture()`) changed since `58e9365a`; only `#[cfg(test)]` unit tests and E2E test code were added in this revision.
- **Development package version**: `0.111.0` (not the frozen `v0.112.0` release package)
- **Public hypertable retention**: **Disabled** (verified in every configuration via `set_stream_table_partition_retention('b10a_raw_guard', 'TRIM', 'ts', '2024-03-01')` returning `hypertable retention is disabled`).

### Installed-extension package digests (`58e9365a`, `pg18,e2e-unsafe-test-hooks`)

| Architecture | `pg_trickle.so` SHA-256 | `pg_trickle--0.111.0.sql` SHA-256 |
|---|---|---|
| `linux/arm64` | `f1d5db736720179fb1deb4194a6e9f5bd108d7e7a4411fb7cfd2bded4db46e26` | `d5f53db0ad66e0a5531c6d127ee80bbf866bf69ea9260be968bd0ee9e3155f63` |
| `linux/amd64` | `7c0eff0d3999be87d42514c95c5c4f3f3a4ea728b77b718e7bb595782de1248d` | `d702de59a16c51712e51407f16fdcdf576fd087232a2f87b6dbea11a12666208` |

## B1.0a installed-extension matrix (`test_timescaledb_b10a_semantic_equivalence`)

| PostgreSQL / TimescaleDB | Arch | Logical witness groups | Time | Status |
|---|---|---:|---:|---|
| 18.7 / 2.31.2 | ARM64 | 8/8 | 4.44s | PASS |
| 18.7 / 2.32.1 | ARM64 | 8/8 | 3.70s | PASS |
| 18.7 / 2.32.3 | ARM64 | 8/8 | 3.61s | PASS |
| 18.7 / 2.31.2 | AMD64 | 8/8 | 7.76s | PASS |
| 18.7 / 2.32.1 | AMD64 | 8/8 | 7.64s | PASS |
| 18.7 / 2.32.3 | AMD64 | 8/8 | 7.60s | PASS |
| **Total** | | **48/48** | | **0 failed, 0 retried, 0 skipped** |

All 8 witness groups passed on every configuration:
- `C01` (`ExpiredRangeRemains`): Original March 2 / March 3 counterexample matches Oracle A (live source), differs from Oracle B (cutoff `2024-03-03`), rejects certification with `incomplete` / `ExpiredRangeRemains`, leaves consumer baseline unchanged, leaves peer consumer baseline & frontier unchanged, persists across transaction rollback, and preserves subsequent ordinary maintenance.
- `A02-Q03-B02`: Multiple adjacent complete expired groups removed (`upper == cutoff`, surviving `lower == cutoff`) with exact `COUNT(*)`, `COUNT(v)`, `SUM(v)`, `AVG(v)`, `MIN(v)`, `MAX(v)` and NULL handling matching both Oracle A and Oracle B (`qualified`, `removed_members=2`). Missing-baseline peer (`B02`) recovers Oracle A with `trim_reconciliation = null`.
- `A11-stale-cutoff`: Entire source becomes empty; result is exact `[]`; baseline with older cutoff rejects certification with `incomplete` / `PartialChunk`.
- `t01_date`: `DATE` typed boundary across leap-day (`2024-02-29`) and `2024-03-01` cutoff; exact Oracle A & B match (`qualified`).
- `t02_ts`: `TIMESTAMP` microsecond boundary (`-1 us`, `0`, `+1 us`) across leap-day; exact Oracle A & B match (`qualified`).
- `t03_tstz`: `TIMESTAMPTZ` microsecond boundary (`-1 us`, `0`, `+1 us`) across leap-day; exact Oracle A & B match (`qualified`).
- `T04-DST`: `America/New_York` spring-forward (`23 hours`) and fall-back (`25 hours`) civil-day oracle verified distinct from elapsed `24 hours`.
- `B04-stale-query-hash`: Tampered `query_hash` combined with a transient historical chunk drop (`2024-02-28`) fails closed with `hypertable TRIM source or grouping query changed during protected recovery` and leaves baseline unchanged.

## Pure Rust unit tests

- `src/dvm/retention/hypertable.rs`: **6/6 passed** (`0.00s`), including the new `b10a_complete_group_and_baseline_identity_matrix` covering A02, A07, A09, A10, A12, A14, T06, and S7 B03–B06.

## Preserved B1.1a and B1.2R qualification (requalification assessment)

Because no production code in `src/dvm/retention/hypertable.rs`, `src/catalog.rs`, `src/refresh/`, or `src/cdc/` changed relative to `58e9365a` (only #1890's native-inheritance `src/hooks.rs` was merged cleanly from `main`, plus B1.0a tests and evidence):
- **B1.1a**: 6/6 configuration witnesses preserved from `58e9365a` / `de1d8de` ([v0.112.0-b1.1a-b1.2r/RESULTS.md](../v0.112.0-b1.1a-b1.2r/RESULTS.md)).
- **B1.2R**: 35/35 logical cases, 210/210 outcomes preserved from `58e9365a` / `de1d8de`.
- **Native controls & PR 3C regressions**: Preserved from `58e9365a` / `de1d8de`.
- **Transient-chunk ghost-row correction**: `has_pending_removed_hypertable_capture()` in `src/catalog.rs` preserved untouched pending coordination with independent Task 1.
- **Note on `amd64` 2.32.3 B1.1a `hold_ms`**: Prior single-sample `3246.05 ms` lock-hold observation remains recorded in `v0.112.0-b1.1a-b1.2r/RESULTS.md` without weakening protection.

## Milestone status summary

| Milestone | Status |
|---|---|
| B1.R (reconciliation with #2033 & #1890) | Reconciled |
| B1.0a (semantic equivalence, typed boundaries, certification) | Complete for existing Stage B1 subset (pending Task 1 reconciliation if shared helper changes) |
| B1.1a | Preserved (`58e9365a` / `de1d8de`: 6/6 passed) |
| B1.2 | Preserved (`58e9365a` / `de1d8de`: 35/35 logical, 210/210 outcomes) |
| B1.3–B1.6 | Outstanding |
| Stage B2 | Blocked |
| PR 6 | Outstanding |
| Frozen `v0.112.0` package qualification | Outstanding |
