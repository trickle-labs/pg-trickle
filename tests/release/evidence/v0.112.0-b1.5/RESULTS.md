# Stage B1.5 Qualification Results — Privileges, Negative Admission, and Security Qualification

## Candidate and reconciliation provenance

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **remains draft**)
- **Starting PR head**: `9d7cf960fa4ee3a66173677782c4eaa225e35e4e` (tree `8145994794afd4d049120014d558ed3e746752bb`)
- **Reconciled `origin/main`**: `ed45249af8a41e6d2642ac360d453bd66964468e` (via `b255d961`, preserving `#2036`, `#1890`, `#2033`, and `#2047`)
- **Independent PR #2071 status**: **OPEN / unmerged** (`fix/transient-hypertable-chunk-ghost-row`, head updated during session from `fe296e8b377f7dfdc84ea8255cbe6f0969d75533` to `2c1fbebe2c661c27179a2fdc79b04163dee27474`). `has_pending_removed_hypertable_capture()` in `src/catalog.rs` remains untouched pending #2071 merge and final integrated Stage B1 replay.
- **Installed-extension image provenance**: Prebuilt `pg_trickle_e2e_timescaledb:b11a-58e9365a-{arch}-{ver}` images built from runtime source `58e9365a` (`pg18,e2e-unsafe-test-hooks`). No production Rust code changed relative to `58e9365a` / `9d7cf960`; only `tests/e2e_timescaledb_security_tests.rs`, `.github/ci-suites.json`, and evidence files were added/updated.
- **Development package version**: `0.111.0` (not the frozen `v0.112.0` release package)
- **Public hypertable retention**: **Disabled** (verified for owners and superusers across `set_stream_table_partition_retention` and `create_stream_table_with_retention`).

### Installed-extension package digests (`58e9365a`, `pg18,e2e-unsafe-test-hooks`)

| Architecture | `pg_trickle.so` SHA-256 | `pg_trickle--0.111.0.sql` SHA-256 |
|---|---|---|
| `linux/arm64` | `f1d5db736720179fb1deb4194a6e9f5bd108d7e7a4411fb7cfd2bded4db46e26` | `d5f53db0ad66e0a5531c6d127ee80bbf866bf69ea9260be968bd0ee9e3155f63` |
| `linux/amd64` | `7c0eff0d3999be87d42514c95c5c4f3f3a4ea728b77b718e7bb595782de1248d` | `d702de59a16c51712e51407f16fdcdf576fd087232a2f87b6dbea11a12666208` |

## Six-configuration B1.5 installed-extension matrix (`tests/e2e_timescaledb_security_tests.rs`)

Three feature-gated tests (`#[cfg(feature = "e2e-unsafe-test-hooks")] #[ignore]`):
- `test_timescaledb_b15_roles_and_negative_admission` (P01–P16, disabled-feature matrix, atomic savepoint/txn rejection, consumer isolation, native PG retention control)
- `test_timescaledb_b15_identity_rls_and_hooks` (trusted hypertable classification vs lookalikes/inheritance, shadow `time_bucket`, unsupported SQL shapes/layouts, metadata ACLs, RLS rejection, non-`SECURITY DEFINER` hooks)
- `test_timescaledb_b15_transactional_and_concurrency_security` (stale `source_oid` fail-closed after chunk removal, peer isolation, baseline restore + `FULL` recovery + subsequent `DIFFERENTIAL`, concurrent unauthorized DDL isolation)

| PostgreSQL / TimescaleDB | Arch | Result | Time | Log |
|---|---|---|---:|---|
| 18.7 / 2.31.2 | ARM64 | **3/3 PASS** | 6.28s | `b15-arm64-pg18.7-ts2.31.2.log` |
| 18.7 / 2.32.1 | ARM64 | **3/3 PASS** | 6.36s | `b15-arm64-pg18.7-ts2.32.1.log` |
| 18.7 / 2.32.3 | ARM64 | **3/3 PASS** | 6.45s | `b15-arm64-pg18.7-ts2.32.3.log` |
| 18.7 / 2.31.2 | AMD64 | **3/3 PASS** | 15.63s | `b15-amd64-pg18.7-ts2.31.2.log` |
| 18.7 / 2.32.1 | AMD64 | **3/3 PASS** | 15.66s | `b15-amd64-pg18.7-ts2.32.1.log` |
| 18.7 / 2.32.3 | AMD64 | **3/3 PASS** | 14.86s | `b15-amd64-pg18.7-ts2.32.3.log` |
| **Total** | | **18/18 PASS** | **0 failed, 0 retried, 0 skipped** | |

## Key security and authorization findings

1. **Public disabled-feature boundary preserved**: `set_stream_table_partition_retention` (`TRIM` and `RETAIN`) and `create_stream_table_with_retention` reject hypertable sources with `hypertable retention is disabled` for both stream-table owners and superusers, leaving zero partial registration, retention metadata, frontier, or peer-consumer changes across savepoint and transaction rollbacks.
2. **Restricted-role hypertable creation contract observed**: Creating a stream table on a TimescaleDB hypertable as a non-superuser requires `pgtrickle_admin` (plus `pgtrickle_operator` for `refresh_stream_table`, since `pgtrickle_admin` is `NOINHERIT`), source ownership, and `USAGE`/`EXECUTE` on `pgtrickle_changes`. Missing source `SELECT` or missing schema privileges are rejected atomically with no ghost registration.
3. **Trusted identity & metadata integrity**: `TRUST_SQL`, `OBSERVE_SQL`, and `FUNCTION_SQL` run under `SET LOCAL search_path = pg_catalog, pg_temp` and verify `pg_depend` (`deptype = 'e'`) extension ownership. Lookalike views/tables, native inheritance hierarchies, shadow `time_bucket` functions, unsupported SQL shapes (`HAVING`, origin, `time_bucket_gapfill`), and unsupported layouts (integer dimension, 2D hash dimension) are all rejected conservatively.
4. **RLS contract**: Non-bypass owners creating `DIFFERENTIAL` stream tables over RLS-enabled hypertables are deterministically rejected with the repository's existing RLS guard.
5. **Test-hook boundary**: All four Stage B1 hooks (`hypertable_proof_test`, `hypertable_retention_candidate_test`, `hypertable_trim_baseline_test`, `hypertable_trim_reconcile_test`) are invoker-security (`prosecdef = false`), gated behind `e2e-unsafe-test-hooks`, and absent from `docs/` and `sql/` (`hook_docs_sql_hits=0`). Unrelated roles invoking `hypertable_trim_reconcile_test` are rejected with `permission denied`.
6. **Stale baseline timing**: Ordinary `DIFFERENTIAL` refresh without a topology change does not re-read `hypertable_trim_baseline.source_oid`; once a chunk removal (`drop_chunks`) forces protected recovery, stale `source_oid` fails closed with `hypertable TRIM source or grouping query changed during protected recovery` while preserving peer consumer state.

## Closed B1.4 upgrade qualification gaps (executed in this session)

See updated `tests/release/evidence/v0.112.0-b1.4/RESULTS.md` for full transcripts:
- **AMD64 TimescaleDB upgrade edges**: **4/4 PASS** (`2.31.2 → 2.32.1`, `2.32.1 → 2.32.3`, `2.31.2 → 2.32.3`, `2.31.2 → 2.32.1 → 2.32.3`), all preserving baselines with `post_upgrade_diff=DIFFERENTIAL`, `oracle_mismatch=0`, `downstream_mismatch=0`.
- **Both genuine extension upgrade orderings (AMD64, published `0.110.0` → `0.111.0` dev candidate)**:
  - **Ordering A (`ts_then_pgt`)**: `2.31.2/0.110.0 → 2.32.3/0.110.0 → 2.32.3/0.111.0`, `legacy_baselines_count=0`, `oracle_mismatch=0`, `downstream_mismatch=0`, **PASS** (after `pgtrickle.rebuild_cdc_triggers()`).
  - **Ordering B (`pgt_then_ts`)**: `2.31.2/0.110.0 → 2.31.2/0.111.0 → 2.32.3/0.111.0`, `legacy_baselines_count=0`, `oracle_mismatch=0`, `downstream_mismatch=0`, **PASS** (after `pgtrickle.rebuild_cdc_triggers()`).
- **Upgrade finding preserved**: Refreshing a legacy `0.110.0` hypertable consumer immediately after `ALTER EXTENSION pg_trickle UPDATE TO '0.111.0'` without first running `pgtrickle.rebuild_cdc_triggers()` fails with `ERROR: column "capture_relid" does not exist` (`pgt-ts-extension-ordering-A-pre-rebuild-error.log`). Tracked as a real operational/upgrade finding for B1.6 / `0.111.0` upgrade migration.

## Repository checks

- `cargo fmt --all -- --check`: **PASS**
- `just lint`: **PASS** (`lint.log`)
- `python3 scripts/ci_pr_suite.py --list`: **PASS** (includes all 3 B1.5 tests)
- `python3 scripts/gen_plans_index.py --check`: **PASS**
- `just check-docs-drift`: **PASS** (`169` GUCs, `200` `#[pg_extern]` functions)
- `git diff --check`: **PASS**
- Hook exclusion check (`docs/`, `sql/`): `hook_docs_sql_hits=0`

## Milestone disposition summary

| Milestone | Disposition |
|---|---|
| B1.R | Reconciled with `origin/main` `ed45249a` via `b255d961`; PR #2071 still **OPEN** at `2c1fbebe` |
| B1.0a | Preserved (48/48 on `58e9365a`; pending #2071 replay) |
| B1.1a | Preserved (6/6 on `58e9365a` / `de1d8de`; pending #2071 replay) |
| B1.2 | Preserved (210/210 on `58e9365a` / `de1d8de`; pending #2071 replay) |
| B1.3 | Preserved (84/84 on `58e9365a`; pending #2071 replay) |
| B1.4 | **Development-complete** (18/18 operational + 4/4 ARM64 & 4/4 AMD64 TS upgrades + 2/2 AMD64 `0.110.0→0.111.0` extension orderings with `rebuild_cdc_triggers()`; pre-rebuild `capture_relid` finding preserved; pending #2071 integrated replay) |
| **B1.5** | **Partial (development-complete)** — **18/18 PASS** across all 6 configs on `58e9365a`; pending #2071 merge, reconciliation, and final integrated B1.0a–B1.5 replay |
| B1.6 | Remaining acceptance requirements (`#2071` reconciliation, `capture_relid` upgrade migration decision, full integrated replay, final package freeze) |
| Stage B2 | **Blocked** (public hypertable retention disabled) |
| PR 6 | Outstanding |
| Frozen `v0.112.0` package | Outstanding (`0.111.0` dev packages used) |
