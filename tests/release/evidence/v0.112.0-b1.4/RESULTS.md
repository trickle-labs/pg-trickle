# Stage B1.4 Qualification Results — Retention-Specific Restart, Backup, Restore, and Upgrade

## Candidate and reconciliation provenance

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **remains draft**)
- **Starting PR head**: `ffda200d0909506b68a6576966941cd9984ae3ae`
- **Reconciled `origin/main`**: `ed45249a` (merged cleanly via `b255d961`, preserving `#2036` at `d89cc409`, `#1890` at `3e66fc9f`, `#2033` at `6320486e`, and `#2047` at `ed45249a`)
- **Independent PR #2071 status**: **OPEN / unmerged** (`fix/transient-hypertable-chunk-ghost-row`, head `fe296e8b377f7dfdc84ea8255cbe6f0969d75533`). `has_pending_removed_hypertable_capture()` in `src/catalog.rs` remains untouched pending #2071 merge and final Stage B1 reconciliation.
- **Installed-extension image provenance**: Prebuilt `b11a-58e9365a-{arch}-{ver}` images built from runtime source `58e9365a` (`pg18,e2e-unsafe-test-hooks`). No production Rust code changed relative to `58e9365a` in this commit; only B1.4 E2E tests, CI allocation, and evidence were added.
- **Development package version**: `0.111.0` (not the frozen `v0.112.0` release package)
- **Public hypertable retention**: **Disabled** (verified via raw-key guard stream tables returning `hypertable retention is disabled`).

### Installed-extension package digests (`58e9365a`, `pg18,e2e-unsafe-test-hooks`)

| Architecture | `pg_trickle.so` SHA-256 | `pg_trickle--0.111.0.sql` SHA-256 |
|---|---|---|
| `linux/arm64` | `f1d5db736720179fb1deb4194a6e9f5bd108d7e7a4411fb7cfd2bded4db46e26` | `d5f53db0ad66e0a5531c6d127ee80bbf866bf69ea9260be968bd0ee9e3155f63` |
| `linux/amd64` | `7c0eff0d3999be87d42514c95c5c4f3f3a4ea728b77b718e7bb595782de1248d` | `d702de59a16c51712e51407f16fdcdf576fd087232a2f87b6dbea11a12666208` |

## B1.4 installed-extension operational matrix (`tests/e2e_timescaledb_recovery_tests.rs`)

Three feature-gated operational tests (`#[cfg(feature = "e2e-unsafe-test-hooks")] #[ignore]`):
- `test_timescaledb_b14_restart_and_scheduler` (R01–R12)
- `test_timescaledb_b14_logical_backup_restore` (B01–B14)
- `test_timescaledb_b14_metadata_and_failures` (O4 legacy/malformed metadata & O7 failure boundaries)

| PostgreSQL / TimescaleDB | Arch | Result | OID shift verified | Time |
|---|---|---|---:|---:|
| 18.7 / 2.31.2 | ARM64 | 3/3 PASS | `18501 → 20848` | 14.73s |
| 18.7 / 2.32.1 | ARM64 | 3/3 PASS | `18498 → 20842` | 14.15s |
| 18.7 / 2.32.3 | ARM64 | 3/3 PASS | `18498 → 20842` | 14.48s |
| 18.7 / 2.31.2 | AMD64 | 3/3 PASS | `18501 → 20848` | 27.36s |
| 18.7 / 2.32.1 | AMD64 | 3/3 PASS | `18498 → 20842` | 37.66s |
| 18.7 / 2.32.3 | AMD64 | 3/3 PASS | `18498 → 20842` | 30.20s |
| **Total** | | **18/18 PASS** | **0 failed, 0 retried, 0 skipped** | |

Logs: `b14-{arm64,amd64}-pg18.7-ts{2.31.2,2.32.1,2.32.3}.log`.

### Key operational findings verified

- **Restart & scheduler resumption (R01–R12)**: Durable baselines, typed cutoffs, consumer frontiers, and pending committed CDC survive real container restarts identically. Savepoint/transaction rollbacks leave no durable promotion. When a transient historical chunk is created and dropped while the scheduler is paused, post-restart autonomous scheduler resumption recovers `cons_missing` with zero ghost rows and never fabricates a baseline. Surviving expired range (`2024-03-02`, cutoff `2024-03-03`) rejects certification with `incomplete` / `ExpiredRangeRemains`, matches Oracle A, differs from Oracle B, preserves peer baseline/frontier isolation, propagates downstream, and resumes `DIFFERENTIAL` catch-up.
- **Logical backup & OID-shifted restore (B01–B14)**: Using the supported TimescaleDB restore workflow (`timescaledb_pre_restore()`, single-worker `pg_restore --exit-on-error`, `timescaledb_post_restore()`), `pgtrickle.validate_recovery()` reports `CDC_CLONE_DETECTED` / `OPERATOR_INTERVENTION_REQUIRED`, and `pgtrickle.recover_capture_instance()` invalidates cloned frontiers to `NULL` with `SUSPENDED` + `needs_reinit = true`. Both hypertable OID and chunk OIDs shift across restore. Attempting protected recovery against pre-remap stale `source_relid` fails closed (`disappeared`), and stale copied `source_oid` or `query_hash` on live `source_relid` fails closed (`hypertable TRIM source or grouping query changed`). Exported definitions preserve `time_bucket()` SQL and `defining_search_path`. Compressed chunks survive restore; freshly recreated consumers start with unknown (`NULL`) baseline; `ExpiredRangeRemains`, downstream propagation, late data, and `DIFFERENTIAL` catch-up all pass.
- **Legacy & malformed metadata (O4 / O7)**: Absent baseline returns `NULL` (unknown, not empty). Corrupt baseline JSON and missing `members` array fail closed during protected recovery with `invalid hypertable TRIM baseline` while leaving peer consumer frontier and pending CDC untouched. Stale `source_oid` fails closed; stale `dimension_id` rejects certification with `incomplete` without promoting baseline. Note: malformed baseline JSON is parsed on protected recovery rather than ordinary `DIFFERENTIAL` refreshes.

## TimescaleDB upgrade edges on reused PostgreSQL 18.7 data directory (O5 — ARM64)

Complete transcript: `ts-upgrade-edges-arm64.log` (bound to `b11a-58e9365a-arm64-*`, `0.111.0` dev package).

| Upgrade edge | Intermediate versions | Baselines preserved | Post-upgrade `rec_a` | Downstream | Post-upgrade diff | Result |
|---|---|---:|---|---|---|---:|
| `2.31.2 → 2.32.1` | `2.32.1/0.111.0` | `true` | `FULL incomplete ExpiredRangeRemains` | `mismatch=0` | `DIFFERENTIAL` | **PASS** |
| `2.32.1 → 2.32.3` | `2.32.3/0.111.0` | `true` | `FULL incomplete ExpiredRangeRemains` | `mismatch=0` | `DIFFERENTIAL` | **PASS** |
| `2.31.2 → 2.32.3` | `2.32.3/0.111.0` | `true` | `FULL incomplete ExpiredRangeRemains` | `mismatch=0` | `DIFFERENTIAL` | **PASS** |
| `2.31.2 → 2.32.1 → 2.32.3` | `2.32.1/0.111.0`, `2.32.3/0.111.0` | `true` (both steps) | `FULL incomplete ExpiredRangeRemains` | `mismatch=0` | `DIFFERENTIAL` | **PASS** |

Each edge started with a rowstore + compressed chunk (`convert_to_columnstore`), two consumers with independent `hypertable_trim_baseline` cutoffs (`2024-03-03` / `2024-03-04`), pending committed CDC at distinct frontiers, persisted `time_bucket()` SQL, and a downstream stream table.

## TimescaleDB upgrade edges on reused PostgreSQL 18.7 data directory (O5 — AMD64, added in B1.5)

Complete transcript: `ts-upgrade-edges-amd64.log` (bound to `b11a-58e9365a-amd64-*`, `0.111.0` dev package).

| Upgrade edge | Intermediate versions | Baselines preserved | Post-upgrade diff | Downstream | Result |
|---|---|---:|---|---|---:|
| `2.31.2 → 2.32.1` | `2.32.1/0.111.0` | `true` | `DIFFERENTIAL` | `mismatch=0` | **PASS** |
| `2.32.1 → 2.32.3` | `2.32.3/0.111.0` | `true` | `DIFFERENTIAL` | `mismatch=0` | **PASS** |
| `2.31.2 → 2.32.3` | `2.32.3/0.111.0` | `true` | `DIFFERENTIAL` | `mismatch=0` | **PASS** |
| `2.31.2 → 2.32.1 → 2.32.3` | `2.32.1/0.111.0`, `2.32.3/0.111.0` | `true` (both steps) | `DIFFERENTIAL` | `mismatch=0` | **PASS** |

## Both extension upgrade orderings (O6 — AMD64, published `0.110.0` → `0.111.0` dev candidate, added in B1.5)

Complete transcript: `pgt-ts-extension-orderings-amd64.log`.
- Published `0.110.0` `pg_trickle.so` SHA-256: `7655a1644737c6dd4a7c2e709edd94b170014a30ec78b7009cce344cad4d827e`
- Candidate `0.111.0` (`58e9365a`) `pg_trickle.so` SHA-256: `7c0eff0d3999be87d42514c95c5c4f3f3a4ea728b77b718e7bb595782de1248d`

| Ordering | Transition | `legacy_baselines_count` | Oracle / downstream | Result |
|---|---|---:|---|---|
| A (`ts_then_pgt`) | `2.31.2/0.110.0 → 2.32.3/0.110.0 → 2.32.3/0.111.0` (+ `rebuild_cdc_triggers()`) | `0` | `0 / 0` | **PASS** |
| B (`pgt_then_ts`) | `2.31.2/0.110.0 → 2.31.2/0.111.0` (+ `rebuild_cdc_triggers()`) `→ 2.32.3/0.111.0` | `0` | `0 / 0` | **PASS** |

**Upgrade finding preserved (`pgt-ts-extension-ordering-A-pre-rebuild-error.log`)**: Calling `pgtrickle.refresh_stream_table()` on a pre-upgrade `0.110.0` hypertable consumer immediately after `ALTER EXTENSION pg_trickle UPDATE TO '0.111.0'` without first running `pgtrickle.rebuild_cdc_triggers()` fails with `ERROR: column "capture_relid" does not exist` because `src/catalog.rs:3358` queries `capture_relid` on the legacy change buffer before `rebuild_cdc_triggers()` adds it.

## Repository checks

- `cargo fmt --all -- --check`: **PASS**
- `python3 scripts/ci_pr_suite.py --list`: **PASS** (includes all 3 B1.4 tests)
- `python3 scripts/gen_plans_index.py --check`: **PASS**
- `just check-docs-drift`: **PASS** (`169` GUCs, `200` `#[pg_extern]` functions)
- `git diff --check`: **PASS**
- `just lint`: **PASS** (`exit=0`, see `lint.log`)

## Preserved earlier milestones and remaining integrated replay

Because no production Rust code changed relative to `58e9365a` (only `origin/main` `#2036`/`#2047` merged cleanly and B1.4 tests/evidence added):
- **B1.0a**: 48/48 witness-group outcomes preserved on `58e9365a` (pending #2071 reconciliation & replay).
- **B1.1a**: 6/6 configuration witnesses preserved on `58e9365a` / `de1d8de` (pending #2071 reconciliation & W7 replay).
- **B1.2R**: 35/35 logical cases, 210/210 outcomes preserved on `58e9365a` / `de1d8de` (pending #2071 reconciliation & replay).
- **B1.3**: 84/84 witness-group outcomes preserved on `58e9365a` (pending #2071 reconciliation & replay).

## Milestone disposition summary

| Milestone | Final disposition |
|---|---|
| B1.R (reconciliation with `origin/main` `ed45249a`) | **Reconciled** (`b255d961`; PR #2071 still open at `fe296e8b`) |
| B1.0a | Preserved (48/48 on `58e9365a`; pending #2071 replay) |
| B1.1a | Preserved (6/6 on `58e9365a` / `de1d8de`; pending #2071 replay) |
| B1.2 | Preserved (210/210 on `58e9365a` / `de1d8de`; pending #2071 replay) |
| B1.3 | Preserved (84/84 on `58e9365a`; pending #2071 replay) |
| **B1.4** | **Partial** — development-qualified across all 6 configs (**18/18 operational test runs**) + **4/4 ARM64 TimescaleDB upgrade edges** on `58e9365a`; **final integrated qualification requires merged PR #2071 reconciliation, AMD64 upgrade-edge replay, and replay of B1.0a–B1.4 on the finalized runtime package** |
| B1.5–B1.6 | Outstanding |
| Stage B2 | **Blocked** (public hypertable retention disabled) |
| PR 6 | Outstanding |
| Frozen `v0.112.0` package | Outstanding (`0.111.0` dev packages used) |
