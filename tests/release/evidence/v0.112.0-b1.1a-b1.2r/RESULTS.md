# Stage B1.R, B1.1a, and B1.2R qualification results

## Candidate and reconciliation provenance

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **remains draft**)
- **Previous PR head**: `990a5d553b4bf3f01d041780fa19fae5981c03bd`
- **Previous base**: `a4825352c394928c1aaf1d0569b1655a1988ebd0`
- **Reconciled `main`**: `42615925dbfda4be900e9555f1f419c8f90af634` (includes merged #2033 at `6320486ee89ffcce41d812652fe4c14e083590a0`, `2ec56d34`, and `97a5cfb2`)
- **Reconciliation merge commit**: `def2c6e` (clean merge, zero textual conflicts)
- **Runtime package source**: `58e9365a` (includes transient removed-chunk CDC fix)
- **Final B1.1a test commit**: `de1d8de`
- **Development package version**: `0.111.0` (not the frozen `v0.112.0` release package)
- **Public hypertable retention**: **Disabled** (TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, managed source removal all remain disabled)

### Installed-extension package digests (`58e9365a`, `pg18,e2e-unsafe-test-hooks`)

| Architecture | `pg_trickle.so` SHA-256 | `pg_trickle--0.111.0.sql` SHA-256 |
|---|---|---|
| `linux/arm64` | `f1d5db736720179fb1deb4194a6e9f5bd108d7e7a4411fb7cfd2bded4db46e26` | `d5f53db0ad66e0a5531c6d127ee80bbf866bf69ea9260be968bd0ee9e3155f63` |
| `linux/amd64` | `7c0eff0d3999be87d42514c95c5c4f3f3a4ea728b77b718e7bb595782de1248d` | `d702de59a16c51712e51407f16fdcdf576fd087232a2f87b6dbea11a12666208` |

### Normal package hook-exclusion scan (built without `e2e-unsafe-test-hooks`)

- Host arm64 `pg_trickle.dylib` SHA-256: `acd0a3fc8bb41014ff8b8f516d80eb9300594101a69d778f7d08977fc503d2e1`
- `hypertable_proof_test`: `sql_hits=0 dylib_hits=0`
- `hypertable_retention_candidate_test`: `sql_hits=0 dylib_hits=0`
- `hypertable_trim_baseline_test`: `sql_hits=0 dylib_hits=0`
- `hypertable_trim_reconcile_test`: `sql_hits=0 dylib_hits=0`
- Note: Separately existing `pg_trickle.test_chaos_*` GUC strings are unchanged and not claimed excluded.

## B1.R — Integrated #2033 reconciliation

- `src/cdc/mod.rs` / `src/cdc/frontier_sql.rs`: Verified `untracked_full_buffer` check in `get_slot_positions_at_bound` routes legacy OID-named buffers without `pgt_change_tracking` rows through `protected_full_baseline_position(*oid, safe_bound)`. Verified `frontier_sql::protected` retains same-transaction `T`-marker semantics and `frontier_sql::differential` caps `MAX(lsn)` against `$1`.
- `src/catalog.rs`: Verified `mark_error_if_generation_matches` and `lock_if_generation_matches` return `bool` via `EXISTS (...)`. Preserved Stage B1 baseline-promotion guards and `ExpiredRangeRemains`.
- `src/refresh/codegen.rs`, `src/refresh/merge/mod.rs`: Preserved coalesced queued and catalog cleanup (`97a5cfb2`).
- `src/refresh/phd1.rs`, `tests/e2e_cdc_tests.rs`, `.github/ci-suites.json`: Preserved test-module renames and settlement witness.
- Open PR #1890 (`fix/native-inheritance-immediate-reconciliation`) remains open and unmerged; no native inheritance changes were pulled into Stage B1.

## Defect discovered and fixed by B1.1a (`58e9365a`)

During the initial B1.1a autonomous retention policy witness (`W7`), all three ARM64 TimescaleDB versions (`2.31.2`, `2.32.1`, `2.32.3`) reproduced a real bug: when an `INSERT` created a transient historical chunk (`2020-01-01`) and TimescaleDB's autonomous retention policy dropped that chunk *before* the consumer's next refresh, `reconcile_source_descendants` never saw that chunk in `column_snapshot`, saw empty `removed_oids`/`added_oids`, and executed a `DIFFERENTIAL` refresh that materialized a ghost row (`bucket=2020-01-01T00:00:00+00:00, n=1`).

Fixed in `src/catalog.rs` (`58e9365a`) by adding `has_pending_removed_hypertable_capture()` and calling it in both `partition_snapshot_changed()` and `reconcile_source_descendants()`: any pending `I`/`U`/`D` CDC row above `base_lsn` with a non-NULL `capture_relid` absent from the current live hypertable chunk/source OID set forces protected reconciliation instead of differential refresh.

## B1.1a and B1.2R matrix (runtime `58e9365a`, test `de1d8de`)

| PostgreSQL / TimescaleDB | Arch | B1.1a | B1.1a hold_ms | B1.1a time | B1.2R logical | B1.2R time |
|---|---|---|---:|---:|---:|---:|
| 18.7 / 2.31.2 | ARM64 | PASS | 327.41 | 9.47s | **35/35** | 109.02s |
| 18.7 / 2.32.1 | ARM64 | PASS | 337.42 | 9.38s | **35/35** | 107.59s |
| 18.7 / 2.32.3 | ARM64 | PASS | 325.84 | 9.31s | **35/35** | 107.95s |
| 18.7 / 2.31.2 | AMD64 | PASS | 748.93 | 21.23s | **35/35** | 155.10s |
| 18.7 / 2.32.1 | AMD64 | PASS | 808.16 | 23.31s | **35/35** | 165.32s |
| 18.7 / 2.32.3 | AMD64 | PASS | 3246.05 | 18.81s | **35/35** | 157.27s |
| **Total** | | **6/6** | | | **210/210** | zero retries/skips/failures |

All B1.1a case markers passed on every configuration:
- `W11-isolation`: `REPEATABLE READ` and `SERIALIZABLE` rejected; `READ COMMITTED` accepted.
- `W1-dml-and-W2-rollover`: `AccessShareLock`, `ShareUpdateExclusiveLock`, and `ShareLock` verified held through commit; concurrent `INSERT`, `UPDATE`, `DELETE`, and rollover `INSERT` blocked on `RowExclusiveLock` with protected PID in `pg_blocking_pids()`; all resumed after commit and emitted CDC.
- `W2-late-chunk-window-A`: late historical chunk detected and reconciled.
- `W3-removal`: `drop_chunks()` waited on protected transaction and completed after commit; `detach_chunk_exists=true`.
- `W4-attach`: `CALL attach_chunk(...)` populated attach detected and triggered protected `Reinitialize`.
- `W5-split-merge-replace`: `CALL split_chunk(...)` detected and triggered protected `Reinitialize`; `replace_chunk` confirmed `unavailable-upstream` (`replace_exists=false`).
- `W6-storage-transition`: `compress_chunk` / `decompress_chunk` triggered conservative protected `Reinitialize`.
- `W7-autonomous-policy`: autonomous retention policy job (`schedule_interval => interval '1 second'`) executed via TimescaleDB's background worker (not manual `CALL run_job`), dropped the transient `2020-01-01` chunk, and protected reconciliation matched the exact live source with zero ghost rows.
- `W8-capture-fn-lock`: `FOR SHARE OF p` on `pg_proc` blocked concurrent `CREATE OR REPLACE FUNCTION` on active capture function (`pg_blocking_pids()`); shadowing test passed.
- `W9-competing-consumers`: simultaneous protected consumers avoided deadlock (one succeeded, competing consumer either succeeded or failed closed with `CDC trigger rebuild already in progress` and succeeded on retry); multi-source protected refresh succeeded.
- `W10-timeout-cancel-abort`: bounded `lock_timeout` fired against `ACCESS EXCLUSIVE` holder; synchronized `pg_cancel_backend()` cancelled waiting backend cleanly; rollback released all relation locks; subsequent recovery committed exact state.

## Native PostgreSQL controls and PR 3C regressions

| Selection | ARM64 | AMD64 |
|---|---:|---:|
| Shared source buffer compaction (`e2e_shared_buffer_tests`) | 1/1 (2.25s) | 1/1 (5.48s) |
| Slowest-consumer frontier protection (`e2e_shared_buffer_tests`) | 1/1 (2.31s) | 1/1 (6.39s) |
| Retention & downstream (`e2e_partition_tests test_retention_`) | 54/54 (366.10s) | 54/54 (458.83s) |
| Refresh atomicity (`e2e_refresh_atomicity_tests test_refresh_`) | 14/14 (181.61s) | 14/14 (170.24s) |
| PR 3C rollup (`test_timescaledb_sql_rollups`) | 1/1 (24.67s) | 1/1 (95.53s) |
| PR 3C MIN/MAX/HAVING (`test_agg_having_visible_group_seeds_min_max_from_rescan`) | 1/1 (2.51s) | 1/1 (5.99s) |

## Repository checks

- `just fmt`: passed.
- `just lint`: exit 0 (all security, privilege boundary, docs, SQL builder, fuzz inventory, monitoring contract, and agent metadata checks passed; 5 pre-existing Homebrew PostgreSQL 18 header `-Wunused-parameter` warnings in `pgrx-pg-sys` remain).
- `just test-dvm`: 101/101 passed, 0 skipped (10.980s).
- `just test-integration`: 156/156 passed, 0 skipped (16.138s).
- `python3 -m unittest discover -s scripts -p 'test_*.py'`: 698 ran, OK (4 skipped).
- `python3 scripts/ci_pr_suite.py --list`: passed.
- `just check-docs-drift`: passed.
- `python3 scripts/gen_plans_index.py --check`: passed.
