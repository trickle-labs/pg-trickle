# Stage B1.3 Qualification Results — Retention-Specific Lifecycle and SQL Composition

## Candidate and reconciliation provenance

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **remains draft**)
- **Starting PR head**: `65bb72495bcb2be4817dda2a9a47576536d44fc1`
- **Reconciled `main` in PR #1889**: `3e66fc9fbe8b3956a92b392aed00916bd895291b` (includes merged #1890 at `3e66fc9f`, #2069 at `0c385ce0`, and #2033 at `6320486e`)
- **Latest `origin/main` observed**: `d89cc40980d09176017375eb5b99ece5aa36113e` (`#2036`, not merged into this draft revision)
- **Independent PR #2071 status**: **OPEN / unmerged** (`fix/transient-hypertable-chunk-ghost-row`, head `fe296e8b377f7dfdc84ea8255cbe6f0969d75533` observed after matrix run). `has_pending_removed_hypertable_capture()` in `src/catalog.rs` remains untouched pending #2071 merge and final Stage B1 reconciliation.
- **Installed-extension image provenance**: Prebuilt `b11a-58e9365a-{arch}-{ver}` images built from runtime source `58e9365a` (`pg18,e2e-unsafe-test-hooks`). No production Rust code changed relative to `58e9365a` in this commit; only B1.3 E2E test code, CI allocation, documentation, and evidence were added.
- **Development package version**: `0.111.0` (not the frozen `v0.112.0` release package)
- **Public hypertable retention**: **Disabled** (verified in every configuration via `set_stream_table_partition_retention('b13_raw_guard', 'TRIM', 'ts', '2024-03-03')` returning `hypertable retention is disabled`).

### Installed-extension package digests (`58e9365a`, `pg18,e2e-unsafe-test-hooks`)

| Architecture | `pg_trickle.so` SHA-256 | `pg_trickle--0.111.0.sql` SHA-256 |
|---|---|---|
| `linux/arm64` | `f1d5db736720179fb1deb4194a6e9f5bd108d7e7a4411fb7cfd2bded4db46e26` | `d5f53db0ad66e0a5531c6d127ee80bbf866bf69ea9260be968bd0ee9e3155f63` |
| `linux/amd64` | `7c0eff0d3999be87d42514c95c5c4f3f3a4ea728b77b718e7bb595782de1248d` | `d702de59a16c51712e51407f16fdcdf576fd087232a2f87b6dbea11a12666208` |

## B1.3 installed-extension matrix (`test_timescaledb_b13_retention_composition`)

| PostgreSQL / TimescaleDB | Arch | Logical witness groups | Time | Status |
|---|---|---:|---:|---|
| 18.7 / 2.31.2 | ARM64 | 14/14 | 16.94s | PASS |
| 18.7 / 2.32.1 | ARM64 | 14/14 | 18.13s | PASS |
| 18.7 / 2.32.3 | ARM64 | 14/14 | 8.96s | PASS |
| 18.7 / 2.31.2 | AMD64 | 14/14 | 14.47s | PASS |
| 18.7 / 2.32.1 | AMD64 | 14/14 | 13.88s | PASS |
| 18.7 / 2.32.3 | AMD64 | 14/14 | 14.02s | PASS |
| **Total** | | **84/84** | | **0 failed, 0 retried, 0 skipped** |

All 14 witness groups passed on every configuration:
- `M01-L01-rollover`: Ordinary rollover stays `DIFFERENTIAL` with `trim_reconciliation = null` (no false certification).
- `L19-savepoint-rollback`: Savepoint rollback after trial proof leaves baseline unchanged.
- `M03-L05-L08-aligned-union`: Two adjacent complete expired chunks dropped; exact `COUNT(*)`, `COUNT(v)`, `SUM(v)`, `AVG(v)`, `MIN(v)`, `MAX(v)` with NULL inputs match both Oracle A and Oracle B (`qualified`, `removed_members = 2`); consumer A baseline promoted.
- `M05-L07-L17-L18-multi-downstream`: Peer consumer B with stricter cutoff (`2024-03-04`) remains completely untouched while A recovers, then rejects certification with `incomplete` / `ExpiredRangeRemains`, matches live-source Oracle A, differs from cutoff Oracle B, leaves B's baseline unchanged; downstream stream table propagates committed parent A reconstruction accurately.
- `M02-L02-L03-late-chunk`: Late historical chunk before cutoff (`2024-02-28`) matches live source and does not certify.
- `M04-L06-non-aligned`: Non-aligned cutoff (`2024-03-03 01:00:00+00` on 1-day bucket) rejected by retention candidate proof.
- `M06-L09-L10-attach-reattach`: `CALL detach_chunk` and `CALL attach_chunk` trigger protected `Reinitialize` (`action = FULL`), match live source, and do not certify reattachment.
- `M07-L11-split`: `CALL split_chunk` triggers protected `Reinitialize` and matches live source.
- `M08-L12-L13-compression`: `compress_chunk` triggers conservative `Reinitialize`; `decompress_chunk` matches live source (`Reinitialize` or `NoData`); subsequent healthy write resumes `DIFFERENTIAL` (L20).
- `M09-M10-L04-L14-autonomous-transient`: Autonomous TimescaleDB retention policy (`schedule_interval => interval '1 second'`) runs in the background worker and drops transient `2020-01-01` chunk; both independent consumers recover via `Reinitialize` with zero ghost rows and exact live-source results.
- `M11-SQL-having-rejected`: `MIN`/`MAX` with `HAVING` works in ordinary `DIFFERENTIAL` mode and is rejected by retention proof (`havingQual` non-null).
- `M12-SQL-bookends-histogram-rejected`: `first()`, `last()`, and filtered `histogram()` work in ordinary `FULL` mode and are rejected by retention proof (non-`pg_catalog` aggregates / `DIFFERENTIAL` gate).
- `M13-SQL-join-rejected`: Mixed join with native dimension table tracks dimension updates in ordinary `DIFFERENTIAL` mode and is rejected by retention proof (`rtable.len() != 2`).
- `M15-SQL-gapfill-rejected`: `time_bucket_gapfill()` works in ordinary `FULL` mode and is rejected by retention proof.

## Repository checks

- `just fmt`: passed.
- `python3 scripts/ci_pr_suite.py --list`: passed (includes `test_timescaledb_b13_retention_composition`).
- `just check-docs-drift`: passed (`169` GUCs, `200` `#[pg_extern]` functions, `docs/GUC_CATALOG.md` and `docs/SQL_API_CATALOG.md` up to date).
- `python3 scripts/gen_plans_index.py --check`: passed.
- `git diff --check`: passed.
- `just lint`: see `lint.log` in this directory.

## Preserved earlier milestones

Because no production Rust code changed relative to `58e9365a`:
- **B1.0a**: 6/6 configurations, 48/48 witness groups preserved ([v0.112.0-b1.0a/RESULTS.md](../v0.112.0-b1.0a/RESULTS.md)).
- **B1.1a**: 6/6 configuration witnesses preserved from `58e9365a` / `de1d8de`.
- **B1.2R**: 35/35 logical cases, 210/210 outcomes preserved from `58e9365a` / `de1d8de`.

## Milestone status summary

| Milestone | Status |
|---|---|
| B1.R (reconciliation with #2033 & #1890) | Reconciled |
| B1.0a (semantic equivalence, typed boundaries, certification) | Preserved (48/48 on `58e9365a`; pending #2071 reconciliation) |
| B1.1a | Preserved (6/6 on `58e9365a` / `de1d8de`; pending #2071 reconciliation) |
| B1.2 | Preserved (35/35 logical, 210/210 outcomes on `58e9365a` / `de1d8de`; pending #2071 reconciliation) |
| **B1.3 (retention-specific lifecycle & SQL composition)** | **Partial** — development-qualified across all 6 configs (**84/84 outcomes, 0 failed/retried/skipped** on `58e9365a`); **final integrated Stage B1 qualification requires merged PR #2071 reconciliation and requalification of B1.0a, B1.1a (W7), B1.2 (210/210), and B1.3** |
| B1.4–B1.6 | Outstanding |
| Stage B2 | Blocked |
| PR 6 | Outstanding |
| Frozen `v0.112.0` package qualification | Outstanding |
