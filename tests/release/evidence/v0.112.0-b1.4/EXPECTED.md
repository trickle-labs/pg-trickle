# B1.4 Frozen Witness Ledger — Retention-Specific Restart, Backup, Restore, and Upgrade Qualification

## Scope and contract

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **draft**)
- **Target milestone**: `v0.112.0` (B1.4 only; **not** public TRIM activation, **not** completion of Stage B1)
- **Public hypertable retention**: **Disabled** (TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal all remain disabled)
- **Source-driven contract**: Source removal occurs independently. `pg_trickle` reconciles the current live source through protected execution and may certify retention semantics only when the complete cutoff, identity, topology, capture, and baseline proof is qualified.
- **#2071 coordination**: At freeze time, PR #2071 (`fix/transient-hypertable-chunk-ghost-row`, head `fe296e8b377f7dfdc84ea8255cbe6f0969d75533`) is **open and unmerged**. B1.4 development preserves the existing Stage B1 `has_pending_removed_hypertable_capture()` helper from `58e9365a` without redesigning it. Final integrated Stage B1 qualification requires reconciling merged #2071, removing the duplicate helper, and replaying B1.0a, B1.1a (W7), B1.2 (210/210), B1.3, and B1.4 on the finalized integrated package.

## Durable-state contract (O1)

Based on inspection of `src/catalog.rs` (`get_hypertable_trim_baseline`, `store_hypertable_trim_baseline`, `protected_hypertable_trim_check`, `reconcile_source_descendants`) and `src/dvm/retention/hypertable/backend.rs`:

| State | Restart expectation | Logical restore expectation |
|---|---|---|
| Consumer retention baseline (`column_snapshot->'hypertable_trim_baseline'`) | Durable committed state preserved across restart | Copied by `pg_dump`; stale `source_oid` fails closed during protected recovery |
| Typed cutoff (`cutoff`) | Exact JSON representation preserved (`DATE`/`TIMESTAMP`/`TIMESTAMPTZ`) | Preserved as typed JSON value; not promoted without qualified proof |
| Source identity (`source_oid`) | Existing relation OID unchanged; verified against `dep.source_relid` | Relation OID shifts on restore; mismatch fails closed |
| Logical chunk membership (`members`) | Revalidated against live `timescaledb_information.chunks` | Revalidated against restored chunks; mismatch requires protected recovery |
| Query identity (`query_hash`) | Preserved and verified via `compute_defining_query_hash()` | Persisted SQL resolved; mismatch fails closed |
| Capture identity | Trigger and capture-function continuity preserved | Rebuilt via `pgtrickle.rebuild_cdc_triggers()` after `timescaledb_post_restore()` |
| Consumer frontier | Committed safe frontier preserved | Independent consumers keep safe state or undergo protected reconstruction |
| Pending CDC | Committed change-buffer rows preserved | Change buffers rebuilt safely; never advance frontier from copied buffer LSN alone |
| Downstream results | Committed consistency maintained | Reconciled after upstream recovery |
| Refresh history | Durable `refresh_id` and provenance preserved (never tuple `xmin`) | Restored history alone does not certify continuity |

## Independent semantic oracles

- **Oracle A — Current live-source equivalence**: Defining SQL executed directly against the current live source.
- **Oracle B — Retention cutoff equivalence**: Defining SQL with typed `time_key >= cutoff` applied to source contributions before grouping and aggregation.
- A consumer may match Oracle A without matching Oracle B (`ExpiredRangeRemains` / `PartialChunk`). In that case, ordinary recovery may succeed, retention certification remains rejected, and the retention baseline is **not** promoted.

## Fixed restart & scheduler witness inventory (O2 — R01–R12)

Executed against a real PostgreSQL restart (same container & durable data directory) via `test_timescaledb_b14_restart_and_scheduler`:

| ID | Scenario | Required disposition |
|---|---|---|
| R01 | Healthy committed retention baseline | Durable baseline JSON, cutoff, `source_oid`, `query_hash`, and `members` preserved identically across restart |
| R02 | Missing baseline | Remains absent (`NULL`); not inferred as empty membership; ordinary recovery emits `trim_reconciliation = null` |
| R03 | Stale baseline (surviving expired range `2024-03-02` with cutoff `2024-03-03`) | Rejects certification with `incomplete` / `ExpiredRangeRemains`, matches Oracle A, differs from Oracle B, baseline unchanged |
| R04 | Pending committed CDC across restart | Buffer row count and consumer frontier obligations preserved exactly across restart |
| R05 | Two consumers at different frontiers | Independent frontiers and retention baselines preserved across restart without cross-consumer advancement |
| R06 | Source chunk removal before restart | Discontinuity detected after restart; protected `REINITIALIZE` reconciles live source accurately |
| R07 | Transient historical chunk created and dropped while scheduler paused before restart | Scheduler resumes after restart, runs protected recovery with zero ghost rows (via `has_pending_removed_hypertable_capture()`), matches Oracle A |
| R08 | Aborted reconciliation (transaction rollback / savepoint) before restart | No unauthorized durable baseline or frontier promotion visible after restart |
| R09 | Columnstore/compressed source across restart | Conservative recovery rules preserved; exact results after restart |
| R10 | Persisted time-series SQL (`time_bucket('1 day', ts)`) across restart | Correct expression and identity resolution across restart |
| R11 | Downstream stream table across restart | Exact subsequent propagation of committed upstream state |
| R12 | Subsequent healthy differential maintenance | Differential catch-up resumes after post-restart recovery |

## Fixed logical backup & restore witness inventory (O3 — B01–B14)

Executed using the supported TimescaleDB logical restore workflow (`shared_preload_libraries = 'timescaledb'`, `pg_trickle.enabled = off`, OID filler table, `timescaledb_pre_restore()`, single-worker `pg_restore --exit-on-error`, `timescaledb_post_restore()`, re-enable `pg_trickle`, `rebuild_cdc_triggers()`) via `test_timescaledb_b14_logical_backup_restore`:

| ID | Scenario | Required observation |
|---|---|---|
| B01 | Rowstore hypertable with valid baseline | Baseline survives dump/restore and is revalidated against restored source identity |
| B02 | OID-shifted restored hypertable | Source OID verified different from pre-backup OID; stale `hypertable_trim_baseline.source_oid` fails closed |
| B03 | OID-shifted logical chunks | Restored chunk OIDs verified distinct; membership revalidated against live restored chunks |
| B04 | Missing legacy retention metadata | Remains absent (`NULL`); not inferred as empty membership |
| B05 | Stale source/dimension identity | Fail-closed rejection during protected recovery |
| B06 | Stale persisted query identity (`query_hash`) | Fail-closed rejection (`hypertable TRIM source or grouping query changed during protected recovery`) |
| B07 | Pending consumer frontier at backup | Safe restore disposition; no unauthorized advancement from copied buffer LSN |
| B08 | Multiple consumers at distinct frontiers | Independent restored obligations preserved |
| B09 | Compressed/columnstore data | Compressed chunk preserved across restore; safe capture rebuild and topology reconciliation |
| B10 | Persisted supported `time_bucket()` SQL | Correct restored expression resolution under non-default `search_path` |
| B11 | Upstream and downstream stream tables | Correct dependency reconstruction and exact downstream propagation |
| B12 | Surviving expired source range | No unqualified retention certification; baseline not promoted |
| B13 | Late data after restore | Exact Oracle A & B evaluation after post-restore insert |
| B14 | Subsequent healthy maintenance | `DIFFERENTIAL` refresh resumes cleanly after restore recovery |

## Legacy metadata & operational failure inventory (O4 / O7 — F01–F10)

Executed via `test_timescaledb_b14_metadata_and_failures`:

| ID | Scenario | Required disposition |
|---|---|---|
| M-ABSENT | Baseline absent | Returns `None` / SQL `NULL` (unknown, not empty) |
| M-MALFORMED | Malformed typed range / corrupt baseline JSON | Fail closed (`invalid hypertable TRIM baseline`) |
| M-OLD-SRC | Stale `source_oid` | Fail closed (`source or grouping query changed`) |
| M-OLD-QUERY | Stale `query_hash` | Fail closed (`source or grouping query changed`) |
| M-OLD-DIM | Stale `dimension_id` | Fail closed / rejects certification |
| M-MISSING-MEMBERS | Missing logical member array | Fail closed (`invalid hypertable TRIM baseline`) |
| M-UNSUPPORTED-VER | Unsupported schema / unknown extra fields or version mismatch | Conservative disposition |
| F01 | Aborted reconciliation before restart | No committed partial state |
| F03 | Restore identity mismatch | Fail closed |
| F05 | Malformed baseline | No baseline promotion |
| F08 | Subsequent successful protected recovery | Exact durable result after qualified baseline reset/re-establishment |
| F09 | Peer consumer still pending | Shared CDC ownership preserved |
| F10 | Later healthy maintenance | Correct `DIFFERENTIAL` catch-up |

## TimescaleDB upgrade graph (O5)

Pinned images on PostgreSQL 18.7 carry direct SQL update scripts for all candidate edges:
- `timescaledb--2.31.2--2.32.1.sql` (**supported**)
- `timescaledb--2.32.1--2.32.3.sql` (**supported**)
- `timescaledb--2.31.2--2.32.3.sql` (**supported**)
- Chained: `2.31.2 → 2.32.1 → 2.32.3` (**supported**)

Each executed upgrade witness verifies:
- Installed starting and target `extversion`
- Valid consumer-specific baseline, pending CDC, independent consumer frontiers, persisted `time_bucket()` SQL, rowstore + compressed chunk, downstream result, and subsequent `DIFFERENTIAL` catch-up
- Intermediate version evidence retained for the chained upgrade

## pg_trickle upgrade & extension ordering (O6)

- Direct-upgrade floor policy verified (`v0.106.1`).
- Public hypertable retention is disabled in released packages (`v0.110.0` / `v0.111.0`), so no genuine older released package contains enabled Stage B1 baselines.
- Development packages reporting `0.111.0` are not frozen `v0.112.0` release artifacts.
- Legacy-to-candidate upgrade and both extension orderings (`TimescaleDB first → pg_trickle`, `pg_trickle first → TimescaleDB`) are tracked separately from Stage B1 baseline persistence.

## Required configuration matrix (O9)

### Restart, restore, metadata/failure witnesses (`e2e-unsafe-test-hooks`)

| PostgreSQL / TimescaleDB | AMD64 | ARM64 |
|---|---|---|
| 18.7 / 2.31.2 | Required | Required |
| 18.7 / 2.32.1 | Required | Required |
| 18.7 / 2.32.3 | Required | Required |
| Native PostgreSQL 18.7 | Controls preserved | Controls preserved |

### Supported TimescaleDB upgrade edges

| Edge | ARM64 | AMD64 |
|---|---|---|
| `2.31.2 → 2.32.1` | Required | Planned / Hosted |
| `2.32.1 → 2.32.3` | Required | Planned / Hosted |
| `2.31.2 → 2.32.3` | Required | Planned / Hosted |
| `2.31.2 → 2.32.1 → 2.32.3` | Required | Planned / Hosted |

## Preserved / replay milestones

- B1.0a: 48/48 witness-group outcomes (`6` configs)
- B1.1a: 6/6 configuration witnesses (including W7)
- B1.2: 35/35 logical cases, 210/210 outcomes (`6` configs)
- B1.3: 84/84 witness-group outcomes (`6` configs)
- Native PostgreSQL controls + PR 3C regressions
