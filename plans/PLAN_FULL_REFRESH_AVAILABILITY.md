# Design Plan: Availability-Preserving FULL Refresh with Protected Shadow Construction, CDC Catch-Up, and Atomic Cutover

| Field | Value |
|---|---|
| **Status** | Proposed — Architectural Review |
| **Priority** | P1 — Availability and large-scale operational safety |
| **Target repository** | `trickle-labs/pg-trickle` |
| **Path** | `plans/PLAN_FULL_REFRESH_AVAILABILITY.md` |
| **Tracking issue** | [#1519](https://github.com/trickle-labs/pg-trickle/issues/1519) |
| **Related issues / PRs** | [#1486](https://github.com/trickle-labs/pg-trickle/issues/1486), [#1503](https://github.com/trickle-labs/pg-trickle/pull/1503), [#1504](https://github.com/trickle-labs/pg-trickle/pull/1504), [#1511](https://github.com/trickle-labs/pg-trickle/pull/1511), [#1515](https://github.com/trickle-labs/pg-trickle/pull/1515), [#1516](https://github.com/trickle-labs/pg-trickle/pull/1516), [#1520](https://github.com/trickle-labs/pg-trickle/issues/1520), [#1540](https://github.com/trickle-labs/pg-trickle/pull/1540), [#1552](https://github.com/trickle-labs/pg-trickle/issues/1552) |
| **Baseline reviewed** | `main` at `9d35c1f2d0ffd42c376a33c0b31292fb875eb349` (`v0.109.0`) |
| **Last updated** | 2026-12-03 |

---

## 1. Executive Summary

PR [#1504](https://github.com/trickle-labs/pg-trickle/pull/1504) (incorporating `#1503` and `#1516`) and PR [#1540](https://github.com/trickle-labs/pg-trickle/pull/1540) (closing `#1520`) resolved the planner-hint mismatch, elective FULL cost-model bias, and database-wide reader/scheduler frontier holdback reported in [#1486](https://github.com/trickle-labs/pg-trickle/issues/1486). They deliberately did **not** change the lock profile of the FULL refresh execution path itself.

Whenever a FULL refresh or reinitialization is still required — whether configured (`FULL`), triggered by `needs_reinit` (DDL, view re-inlining, partition changes, function-body change), triggered by missing/reset frontier, drift repair, or elected by `AUTO` on genuinely large churn — the current executor holds:

1. `SHARE` locks on every source table, partition descendant, and upstream stream-table storage relation for the entire rebuild (`cdc::lock_source_relations`, `cdc::lock_stream_table_sources`), blocking all source `INSERT`/`UPDATE`/`DELETE` writers.
2. `ACCESS EXCLUSIVE` lock on the target stream table and all its indexes via `TRUNCATE` (`execute_full_refresh_target`, `execute_manual_full_refresh_target`), blocking all target readers.

On the original `#1486` workload (`silver.umsatzstatistik`: 25M rows, 11 GB, 61 columns, `UNION ALL` of two source tables with downstream `gold.umsatz_kunde_monat`), a FULL rebuild runs for **~500–530 seconds (~8.5 minutes)**, stalling source ingestion for ~500 seconds and target readers for ~6–8 minutes.

This document specifies an **availability-preserving FULL refresh protocol** that:

- Builds the new materialization and its indexes into an isolated shadow relation **without holding source `SHARE` locks or target `ACCESS EXCLUSIVE` locks during the bulk scan and index build**.
- Establishes a **mathematically exact snapshot-to-CDC boundary** (`Snap_0 == state(sources) @ F_0`) via a brief (~10–50 ms) source-fenced `pg_export_snapshot()` handoff and a WAL-logged durable CDC retention pin written before releasing source locks.
- Catches the shadow relation up across bounded, non-blocking iterative differential rounds using a dedicated side-effect-free **`ShadowCatchupExecutor`** fed by the unified `cdc::compute_safe_upper_bound` proof from `#1540`.
- Stages downstream stream-table deltas (`changes_pgt_<id>`) **outside** the target `ACCESS EXCLUSIVE` window, then executes a **bounded metadata-only atomic cutover** (relation rename swap with **deferred post-commit retirement** so in-flight waiting readers never fail with `could not open relation with OID`).
- Preserves every existing correctness, durability, and fail-closed guarantee (ADR-004 single-transaction frontier durability, ADR-006 fail-closed admission, `#1540` writer/prepared-transaction visibility fencing, exact multiset equivalence). Unsupported shapes fall back safely and explicitly to the existing locked FULL path.

---

## 2. Audit of Current Architecture & Reusable Infrastructure

All references below were verified against `main` at `9d35c1f2` (`v0.109.0`).

### 2.1 Existing FULL Refresh Paths

| Subsystem | Concrete Files & Functions | Current Behavior & Availability Impact |
|---|---|---|
| **Scheduled / Worker FULL** | `src/scheduler/mod.rs`: `execute_scheduled_refresh` (lines 3295–3860)<br>`src/refresh/merge/mod.rs`: `execute_full_refresh` (line 71), `execute_full_refresh_target` (line 78), `post_full_refresh_cleanup` (line 417) | Acquires `FOR UPDATE SKIP LOCKED` on `pgt_stream_tables`, then `lock_stream_table_source_catalogs`, then `lock_source_relations` (`SHARE` on all sources + partition descendants + upstream ST storage). Captures `source_bound = get_current_wal_lsn()` under locks. Runs `TRUNCATE` (`ACCESS EXCLUSIVE` on target + indexes), `INSERT INTO target ...`, pre/post `EXCEPT ALL` downstream diff capture into `changes_pgt_<id>`, `setop_state::rebuild_for_full_refresh`, `window_state::prepare_for_protected_refresh`, and `finalize_success`. All inside **one** transaction. |
| **Scheduled Reinitialization** | `src/refresh/orchestrator.rs`: `execute_reinitialize_refresh` (line 352)<br>`src/api/refresh_ops.rs`: `reinit_rewrite_if_needed` (line 604) | Calls `execute_full_refresh_target(&refresh_st)` (holding source `SHARE` + target `ACCESS EXCLUSIVE`), then rewrites `defining_query` / `defining_query_hash`, updates `partition_descendant_oids` snapshots, clears `needs_reinit`. |
| **Manual FULL & Reinit** | `src/api/refresh_ops.rs`: `refresh_stream_table_impl` (line 182), `execute_manual_refresh` (line 319), `execute_manual_full_refresh` (line 664), `execute_manual_full_refresh_target` (line 695), `finalize_manual_full_refresh` (line 682) | Runs inside a single caller SQL transaction (`#[pg_extern]`). Acquires `pg_try_advisory_xact_lock(pgt_id)`, `assert_capture_ready()`, `FOR UPDATE SKIP LOCKED` on `pgt_stream_tables`, `lock_stream_table_source_catalogs`, `lock_source_relations` (`SHARE`), `TRUNCATE` (`ACCESS EXCLUSIVE`), `INSERT`, downstream diff capture, and `finalize_success`. |
| **Differential Fallback to FULL** | `src/refresh/merge/mod.rs`: `execute_differential_refresh_inner` (line 1090)<br>`src/scheduler/mod.rs`: lines 3747–3850 | Elective fallbacks (cost/ratio/planner) already honour explicit `DIFFERENTIAL` and `full_policy` (`#1503`, `#1516`). Hard fallbacks (e.g., `QueryTooComplex`, RLS active, invalid `INTERSECT` private state, `frontier IS NULL`) still enter `execute_full_refresh`, taking source `SHARE` + target `ACCESS EXCLUSIVE` mid-transaction and recomputing the post-lock baseline frontier (`#1417`). |

### 2.2 Existing Protected Shadow Rebuild (`ALTER QUERY`)

| File & Function | What It Already Does | Why It Is **Not** Availability-Preserving Today |
|---|---|---|
| `src/api/alter.rs`: `alter_stream_table_query` (line 957) | Uses `in_shadow_build` / `shadow_table_name` columns on `pgt_stream_tables`, builds `__pgt_shadow_<pgt_id>` via `setup_storage_table`, populates via `execute_manual_full_refresh`, swaps via `atomic_swap_shadow_table`. | 1. Executes in a **single transaction**.<br>2. Calls `cdc::lock_source_relations(&source_oids)` (`SHARE` locks) at line 1228 **before** creating or populating the shadow table.<br>3. Calls `ensure_storage_authorization_is_replaceable` (line 647) which runs `LOCK TABLE <live> IN ACCESS EXCLUSIVE MODE` **before** building the shadow table!<br>4. Does **zero** CDC catch-up — sources are frozen for the entire rebuild.<br>5. Calls `DROP TABLE __pgt_old_<id> RESTRICT` inside the swap transaction (risking waiting-reader OID errors and buffer-drop latency under `ACCESS EXCLUSIVE`).<br>6. Rebuilds every active downstream ST synchronously via `execute_manual_full_refresh` inside the same transaction! |
| `src/api/alter.rs`: `resume_or_rollback_shadow_build` (line 583) | Cleans up an abandoned `__pgt_shadow_*` relation and resets `in_shadow_build` / `shadow_table_name`. | Only called on a subsequent `ALTER QUERY` — never invoked by `recover_from_crash()` or the scheduler loop. |
| `src/api/alter.rs`: `ensure_storage_authorization_is_replaceable` (line 639) | Checks non-default `relacl`, `relrowsecurity`, `relforcerowsecurity`, column `attacl`, `pg_policy`, and `pg_default_acl` on the table and its inheritance descendants. | Takes `ACCESS EXCLUSIVE` immediately (must be refactored into a read-only pre-check at Phase 0 + a re-verification inside the cutover lock). |
| `src/api/publication.rs`: `ensure_storage_replacement_allowed` (line 478) | Rejects storage replacement if `pgt_publication_bindings` or `downstream_publication_name` is attached. | Reusable directly as an eligibility gate + cutover re-check. |
| `src/api/mod.rs`: `setup_storage_table` (line 1675), `view_evolution_status` (line 3662) | Creates storage table, partitions, `__pgt_row_id` index (unique/non-unique/covering/hash-probe), `REPLICA IDENTITY`, DML guard trigger, auto GROUP BY / DISTINCT indexes. Exposes `in_shadow_build` and `shadow_table_name` for observability. | Creates indexes **before** bulk `INSERT` (for 25M rows, building indexes *after* bulk load is much faster and produces compact B-trees with lower WAL). Needs a `defer_indexes` option for shadow bulk build. |

### 2.3 CDC Frontier Fencing, Garbage Collection & Compaction

| File & Function | Existing Mechanism | Gaps & Hazards for Multi-Transaction Shadow FULL |
|---|---|---|
| `src/cdc/mod.rs`: `FRONTIER_SOURCES` (line 3251), `lock_consumer_sources` (line 3303), `compute_safe_upper_bound` (line 3391), `WriterFences` (line 3340), `strict_frontier` (line 3385) | Unified `#1540` discovery of sources, partition descendants, upstream ST storage, and registered change buffers. Non-blocking probe tracks per-relation active writers (`virtualtransaction`) and 2PC prepared transactions (`pg_prepared_xacts`), excludes read-only snapshots and self-backend, and applies strict `< insert_lsn` cut for unlogged safety. | **Directly reusable** for Phase 1 lock discovery (`lock_consumer_sources`) and Phase 3 catch-up rounds (`compute_safe_upper_bound` with persistent `WriterFences`). Must be carefully verified with unlogged buffers at Phase 1 boundary (see §5.1). |
| `src/cdc/mod.rs`: `create_change_buffer_table` (line 1159) | Change buffers have `change_id BIGSERIAL` (`CACHE 1`), `lsn PG_LSN`, `action CHAR(1)` (`I`/`D`/`T`/`S`), `source_xid XID`, `source_commit_at TIMESTAMPTZ`, `__pgt_row_id BYTEA`, typed columns. Triggers stamp `pg_current_wal_insert_lsn()`. | `source_xid` is 32-bit `XID` (not `xid8`), nullable on pre-v0.90 migrated buffers, and `NULL` in `changes_pgt_<id>` (`src/refresh/codegen.rs:1345`). Cannot safely be the sole visibility key without migration + wraparound logic. |
| `src/refresh/codegen.rs`: `cleanup_change_buffers_by_frontier` (line 462), `cleanup_st_change_buffers_by_frontier` (line 621)<br>`src/cdc/mod.rs`: `detach_consumed_partitions` (line 1940) | Deletes / detaches buffer rows `<= MIN(st.frontier->'sources'->oid->>'lsn')` across consumers with non-NULL frontiers. | **CRITICAL GAP #1 (GC destroys catch-up interval)**:<br>• If `st.frontier IS NULL` (initial load or cleared frontier), `cleanup_change_buffers_by_frontier` **ignores `st`** (`AND st.frontier IS NOT NULL`), so sibling consumers will delete rows `> L_0` needed for shadow catch-up!<br>• If `st.frontier` ever advances past `shadow_frontier` (or if a future mode allows concurrent live differential refreshes), GC would delete `(L_0, F_live]`.<br>• Both cleanup functions + `detach_consumed_partitions` **must consult a durable shadow-build retention pin** (`pgt_shadow_builds.pin_frontier`). |
| `src/cdc/mod.rs`: `compact_change_buffer` (line 1506) | Collapses `I`/`D` pairs within `(prev_lsn, new_lsn]` when a source has a single consumer, immediate PK, and no `TRUNCATE` barrier. | **CRITICAL GAP #2 (Compaction destroys snapshot-splitting history)**: If compaction ever ran on `(L_1, L_3]` while an active shadow build took `Snap_0` at `L_2` (`L_1 < L_2 < L_3`), collapsing `I(k) @ L_1.5 + D(k) @ L_2.5 -> ∅` would erase `D(k)` even though `Snap_0` saw `I(k)`. `compact_change_buffer` and `compact_st_change_buffer` **must refuse compaction** whenever any active shadow build references that source. |

### 2.4 Scheduler, Parallel Workers, Strict Graphs & Downstream Propagation

| File & Function | Existing Mechanism | Gaps & Constraints |
|---|---|---|
| `src/scheduler/dispatch.rs`: `spawn_refresh_worker` (line 45), `pg_trickle_refresh_worker_main` (line 107) | Dynamic BGW runs multiple sequential `BackgroundWorker::transaction(...)` blocks and installs PostgreSQL's native `die()` on `SIGTERM` so long SPI statements abort cleanly. | **Highly reusable**: a dynamic BGW is the natural execution host for multi-transaction shadow FULL, and a lightweight helper BGW (or coordinator-to-worker latch) enables the brief 2-backend `pg_export_snapshot()` handoff without blocking other databases or the coordinator loop. |
| `src/scheduler/mod.rs`: `execute_worker_singleton`, `execute_worker_atomic_group`, `execute_worker_fused_chain`, `check_skip_needed`, `recover_from_crash` (line 944) | `check_skip_needed` uses `FOR UPDATE SKIP LOCKED` on `pgt_stream_tables`. `recover_from_crash` only flips `pgt_refresh_history.status = 'RUNNING'` to `'FAILED'`. | 1. While a multi-transaction shadow build runs across transactions, `FOR UPDATE` is **not** held continuously between phases — `pgt_stream_tables.in_shadow_build` (plus an active `pgt_shadow_builds` row and/or worker PID check) must prevent competing refreshes from mutating the live table.<br>2. `recover_from_crash()` does **not** currently clean up abandoned shadow builds, retired tables, or stale retention pins! |
| `src/refresh/delta_stage.rs`: `DeltaStage::prepare` (line 46), `stage_bounded_source` (line 266) | Stages `(prev, new]` CDC into `pg_temp.__pgt_cdc_<pgt>_<oid>` and reconstructs `source @ new_lsn` via lock-free inverse temp view (when no post-bound CDC exists) or temp table (when post-bound CDC exists). | Reusable for **catch-up rounds** (Phase 3), subject to the `#1552` watch item: when post-bound CDC exists on a 25M-row source, materializing the full inverse temp table in `stage_bounded_source` is expensive for join/aggregate queries (note: for scan-only/projection/`UNION ALL` queries like `silver.umsatzstatistik`, `Scan` delta does not even read `__pgt_bound_*`, so `DeltaStage` should skip `stage_bounded_source` when the DVM delta SQL does not reference `__pgt_bound_<pgt>_<oid>`!). |
| `src/refresh/mod.rs`: `finalize_success` (line 1007)<br>`src/lib.rs`: `_bump_contract_generation` (line 301), `pgt_stream_tables_output_delta_contract_guard` (line 1104) | `finalize_success` commits frontier, history, cost summary (`#1516`), `output_delta::finalize`, and outbox rows in one transaction. Changing `pgt_relid` fires `_bump_contract_generation()` (which invalidates `#1516` cost history and `pgt_centroid_states`!) and fires `pgt_stream_tables_output_delta_contract_guard` (which raises `55006` if any Delta V1 consumer is active!). | **CRITICAL GAP #3 (`pgt_relid` trigger side effects)**:<br>• Active Delta V1 consumers (`pgt_output_delta_consumers`) are explicitly blocked from `pgt_relid` swaps (fail closed in v1).<br>• `_bump_contract_generation` bumps `contract_generation` whenever `OLD.pgt_relid IS DISTINCT FROM NEW.pgt_relid`, which would discard `#1516` cost-model evidence after every shadow FULL unless storage-only swaps preserve or explicitly carry over cost contract identity (see §9, Q2). |
| `src/refresh/codegen.rs`: `capture_diff_to_table` (line 1330), `capture_full_refresh_diff_to_st_buffer` (line 1421) | Computes exact multiset diff (`row_number() OVER (PARTITION BY __pgt_row_id ORDER BY tableoid, ctid)`) between `__pgt_pre_<pgt_id>` and post-refresh storage, inserting `D`/`I` rows into `changes_pgt_<pgt_id>`. | Currently requires copying the entire 25M-row pre-state into `pg_temp.__pgt_pre_<pgt_id>` **inside** the locked transaction. With a shadow table, `live` **is** the pre-state and `shadow` **is** the post-state — no 25M-row pre-copy needed, and the diff can be computed **before** acquiring `ACCESS EXCLUSIVE` on `live`! |
| `src/hooks.rs`: `handle_alter_table` (line 1436), `handle_st_storage_dropped` (line 2655) | Tracks DDL on upstream sources (`needs_reinit` / `SUSPENDED` / `bump_contract_generation`) and drops of ST storage tables. | `handle_alter_table` currently ignores `ALTER TABLE` on a stream table's *own* storage (e.g., user adding an index, constraint, ACL, RLS, or trigger while a shadow build is in progress). Cutover **must** re-validate live storage metadata under `ACCESS EXCLUSIVE` before swapping, and DDL hooks must ignore drops of `__pgt_retired_*` / `__pgt_shadow_*` private relations. |

---

## 3. Evaluation of Alternative Protocols

Per Issue `#1519`, we explicitly evaluate alternative **snapshot**, **catch-up**, and **cutover** mechanisms rather than assuming any existing primitive is sufficient.

### 3.1 Snapshot & Proved CDC Interval Protocols

**Fundamental Theorem (Why Naive Snapshot + LSN Fails):**
In PostgreSQL trigger-based CDC (`src/cdc/mod.rs:2668`), triggers record `lsn = pg_current_wal_insert_lsn()` at **statement execution time**, whereas MVCC snapshots (`GetTransactionSnapshot()`) partition transactions by **commit time**. Two concurrent transactions $T_1, T_2$ can satisfy:
$$\text{lsn}(T_1) < \text{lsn}(T_2) \quad\text{while}\quad \text{commit}(T_2) < \text{Snap}_0 < \text{commit}(T_1).$$
Consequently, **no scalar LSN $L_0$ exists** that cleanly partitions `changes_<oid>` into "visible in $\text{Snap}_0$" versus "not visible in $\text{Snap}_0$" when concurrent writers are active at the instant $\text{Snap}_0$ is taken. Choosing any scalar $L_0$ without fencing either **drops** $T_1$ (silent data loss) or **double-applies** $T_2$ (multiset/aggregate corruption).

We evaluate three protocols that actually respect this theorem:

| Protocol | Mechanism | Source Writer Blocking | Correctness Proof & Requirements | Verdict |
|---|---|---|---|---|
| **S1: Brief Source-Fenced Exported Snapshot** | Helper session (`REPEATABLE READ`) acquires brief `SHARE` locks on `FRONTIER_SOURCES` (bounded `lock_timeout`), freezes `Snap_0`, reads $L_0$, calls `pg_export_snapshot()`. Builder session (`REPEATABLE READ`) calls `SET TRANSACTION SNAPSHOT`. Helper writes WAL-logged `pgt_shadow_builds` retention pin (advancing WAL strictly $> L_0$) and commits, releasing `SHARE` locks (~10–50 ms). | **Brief (~10–50 ms)** at Phase 1 start only; **0 ms** during 8-minute bulk load and index build. | **Exact partition**: every write before release is in $\text{Snap}_0$ with $\text{lsn} \le L_0$; every write after release is outside $\text{Snap}_0$ with $\text{lsn} > L_0$ (even for unlogged tables/buffers, because the WAL-logged catalog pin commit strictly advances `pg_current_wal_insert_lsn()` before releasing `SHARE`). Zero change to `changes_<oid>` schema. Handles 2PC prepared txns automatically (`RowExclusiveLock` blocks `SHARE`). | **Selected for v1.** |
| **S2: Lock-Free `pg_snapshot` + `source_xid` Filtering** | Builder starts `REPEATABLE READ` (0 source locks), captures `snap = pg_current_snapshot()`, queries `changes_<oid>` during Round 1 with `NOT pg_visible_in_snapshot(source_xid, snap)` from a proven floor $L_{\text{floor}}$. | **0 ms** even at Phase 1 start. | **Blocked today**: `changes_<oid>.source_xid` is 32-bit `XID` (wraparound-unsafe against `xid8` `pg_snapshot`), nullable on pre-v0.90 upgraded buffers, and `NULL` on `changes_pgt_<id>`. Also requires proving no `xip[]` row was already GC'd below $L_{\text{floor}}$, scanning potentially large pre-snapshot `changes_<oid>` ranges without an index on `source_xid`, and handling `TRUNCATE` barriers during `xip[]`. | **Rejected for v1.** Revisit only if a future major version migrates buffers to non-null `xid8` with proven floor retention and S1's ~20 ms fence proves unacceptable. |
| **S3: Lock-Free Inverse Reconstruction (`DeltaStage::stage_bounded_source`)** | Pick safe $L_0$ via `compute_safe_upper_bound`; run bulk query against inverse views `live_source ⊖ changes(lsn > L_0)`. | **0 ms** at Phase 1 start. | Inverse view must anti-join / window-partition all 25M rows against every post-$L_0$ change, causing catastrophic memory/temp spill (cf. `#1552`: 14 ms → 288 s on 25.7M rows). Any post-$L_0$ `TRUNCATE` aborts the entire 8-minute build. | **Rejected** for bulk Phase 2 build (remains used only for bounded Phase 3 differential catch-up when needed). |

### 3.2 Catch-Up Protocols

| Protocol | Mechanism | Why Sufficient or Insufficient | Verdict |
|---|---|---|---|
| **C1: Direct Reuse of `execute_differential_refresh_with_tuning`** | Call existing `src/refresh/merge/mod.rs:1078` pointed at the stream table. | **Insufficient and unsafe**: (1) hardcodes `st.pgt_name`, `st.pgt_relid`, prepared statement `__pgt_merge_{pgt_id}`, and merge template cache; (2) can electively fall back to `execute_full_refresh(st)`, which would `TRUNCATE` the **live** table; (3) invokes `cleanup_change_buffers_by_frontier`, `compact_change_buffer`, `output_delta`, `centroid_stage`, `update_append_only`, and downstream capture against live catalog state; (4) fails on `FullOnly` queries (ADR-006). | **Rejected** as direct call; only pure DVM SQL generation & `DeltaStage` primitives are reusable. |
| **C2: Dedicated `ShadowCatchupExecutor` (Bounded Iterative Rounds)** | Extract a side-effect-free differential apply routine parameterized by `(target_schema, target_name, target_relid, prev_frontier, new_frontier)` that: (a) uses `compute_safe_upper_bound` with persistent `WriterFences` across rounds; (b) stages `(F_{k-1}, F_k]` via `DeltaStage` (skipping `stage_bounded_source` when the DVM SQL does not reference `__pgt_bound_*`!); (c) applies explicit DML (`DELETE`/`UPDATE`/`INSERT`) to `__pgt_shadow_*`; (d) **forbids** elective FULL fallback, GC, compaction, downstream capture, and live catalog mutation; (e) advances `pgt_shadow_builds.shadow_frontier` and `pin_frontier` after each committed round until remaining delta $\le$ threshold. | Preserves exact Z-set/multiset semantics across arbitrary concurrent `INSERT`/`UPDATE`/`DELETE` and 2PC txns without locking sources or live target. Strictly requires the defining query to pass ADR-006 `IncrementalAdmission::Admitted`. | **Selected for v1.** |
| **C3: Zero-Change Static Cutover (for `FullOnly` queries)** | Build shadow at `Snap_0` (via S1), then at cutover acquire brief `SHARE` on sources and verify `NOT EXISTS (changes WHERE lsn > L_0)`; if unchanged, swap; else abort and fall back to ordinary locked FULL. | Works **only** when sources receive zero writes for the entire 8-minute build (fails continuously under ERP ingestion like `#1486`). | **Deferred** (out of v1 scope; `FullOnly` queries remain ineligible in v1 and fall back cleanly to ordinary FULL). |

### 3.3 Cutover / Publication Protocols

| Protocol | Mechanism | Target Reader Blocking | Target Identity & Dependencies | Safety & PostgreSQL 18 Risks | Verdict |
|---|---|---|---|---|---|
| **P1: Relation Rename Swap with Deferred Retirement** | Inside bounded `ACCESS EXCLUSIVE` (`lock_timeout`): re-check eligibility, rename `live` indexes → `__pgt_retired_*`, rename `live` → `__pgt_retired_<pgt_id>_<gen>`, rename `shadow` → `<live_name>`, rename `shadow` indexes → `<live_name>_*`, update `pgt_stream_tables` + downstream `pgt_dependencies.source_relid` + commit `changes_pgt_<id>` diff + history. **Do NOT `DROP` retired table in cutover txn.** Drop `__pgt_retired_*` in a post-commit Phase 6 transaction once safe. | **~5–20 ms** metadata-only `ACCESS EXCLUSIVE`. Waiting readers that already resolved `old_oid` wake up after commit and read `__pgt_retired_*` cleanly (consistent MVCC pre-cutover snapshot, **zero OID errors**!). | Changes `pg_class.oid` (`pgt_relid`). **Cannot** preserve external views, matviews, FKs, composite types, rules, logical publications, or long-lived session `PREPARE`d plans bound to `old_oid` once `__pgt_retired_*` is dropped. | 100% pure SQL/SPI DDL; **zero `unsafe` C catalog surgery**; WAL-logged and crash-safe; handles arbitrary physical `attnum` layouts (even repairing legacy auxiliary column order); avoids `DropRelationsAllBuffers` inside `ACCESS EXCLUSIVE`. | **Selected for v1** (with strict eligibility gate blocking OID-bound external dependents). |
| **P2: Relation Rename Swap with Immediate `DROP RESTRICT`** (current `atomic_swap_shadow_table`) | Same as P1, except runs `DROP TABLE __pgt_old RESTRICT` inside the `ACCESS EXCLUSIVE` cutover transaction. | Adds `DropRelationsAllBuffers` latency (11 GB buffer scan) inside `ACCESS EXCLUSIVE` AND causes concurrent readers waiting on `AccessShareLock(old_oid)` to fail with `ERROR: could not open relation with OID ...`. | Same OID change constraints as P1. | Strictly worse reader availability than P1 for zero correctness benefit. | **Rejected** in favor of P1. |
| **P3: OID-Preserving Physical Storage Swap (`finish_heap_swap` / `swap_relation_files`, `pg_repack`-style)** | Swap `relfilenode`, `reltoastrelid`, `relfrozenxid`, `relminmxid`, and index `relfilenode`s while keeping `pg_class.oid` (`pgt_relid`) unchanged. | ~5–20 ms **only if** index filenodes are swapped without reindexing. (PG18's exported `finish_heap_swap()` calls `reindex_relation()` inside `ACCESS EXCLUSIVE` — unacceptable for 25M rows!) | Preserves `pg_class.oid`, views, FKs, `pg_depend`, `pgt_relid`, cached plans, and `contract_generation`. Still incompatible with logical publications (bypasses logical WAL) and partitioned tables (`relkind = 'p'`). | **High kernel risk**: `swap_relation_files()` is `static` in PG18 `cluster.c`; reimplementing it in `unsafe` Rust/C requires exact physical `TupleDesc` parity including `attisdropped` slots (which `CREATE TABLE` cannot produce if columns were ever dropped or reordered), manual TOAST + index `relfilenode` + `pg_depend` + `relcache` invalidation, and breaks across PG major versions (PG19) and `ann_maintenance` filenode tracking. | **Rejected for v1.** Tracked as an optional Phase-2 research experiment (§9, Q5) only if OID-bound view/FK support is demanded. |
| **P4: View / Single-Partition Indirection** | Expose stream table as a SQL `VIEW` or 1-partition parent over alternating backing tables `_a`/`_b`. | ~5 ms view replace or partition attach/detach. | Breaks `CREATE INDEX ON st`, user triggers, `relkind = 'r'` assumptions across pg_trickle and client tools, and requires migrating existing stream tables. | Incompatible with existing pg_trickle storage contract. | **Rejected.** |
| **P5: In-Place Differential Apply (`Shadow - Live` into Live)** | Apply full diff via `DELETE`/`INSERT` on existing live table. | No `ACCESS EXCLUSIVE`, only `ROW EXCLUSIVE`. | Preserves OID. | Causes 2× heap/index bloat, massive WAL amplification, and multi-minute autovacuum storms on 25M rows (the exact failure mode reported in `#1486` point 4); does not reclaim bloat on FULL rebuild. | **Rejected** for FULL rebuild (ordinary `DIFFERENTIAL` already serves small/medium deltas). |

---

## 4. Formal Correctness Invariants

Every implementation PR and qualification test must enforce these seven non-negotiable invariants:

### Invariant I-1: Exact Snapshot-to-Frontier Partition (`Snap_0 ≡ F_0`)
At Phase 1 (`SNAPSHOT_FENCING`):
1. The Helper session acquires `SHARE` locks on the complete `FRONTIER_SOURCES` relation set for `pgt_id` (sources, partition descendants, upstream ST storage, and registered durable change buffers) in `cdc::lock_consumer_sources` order (sources before buffers, ascending OID).
2. While those `SHARE` locks are held, no regular backend or 2PC prepared transaction holds a conflicting write lock (`RowExclusiveLock` or higher) on any source or buffer.
3. The Helper session freezes `REPEATABLE READ` snapshot `Snap_0`, computes $L_0 = \max(\text{pg\_current\_wal\_insert\_lsn}(), \max_i \text{MAX}(\text{lsn}_i))$ per source (establishing $F_0$), and exports `Snap_0` via `pg_export_snapshot()`.
4. The Builder session imports `Snap_0` via `SET TRANSACTION SNAPSHOT`.
5. **Before releasing `SHARE` locks**, the Helper session inserts the durable `pgtrickle.pgt_shadow_builds` row (recording `baseline_frontier = F_0`, `pin_frontier = F_0`, `state = 'BUILDING'`) into the **WAL-logged** catalog table and commits.
6. Because the Helper's catalog commit emits WAL records while `SHARE` locks are still held, `pg_current_wal_insert_lsn()` strictly advances beyond $L_0$ before any subsequent writer can acquire `RowExclusiveLock`.
   - **Consequence**: Every write visible in `Snap_0` has $\text{lsn} \le L_0$ (never replayed); every write invisible in `Snap_0` executes after Helper commits and has $\text{lsn} > L_0$ (guaranteed replayed), **even if a source buffer is `UNLOGGED`**.

### Invariant I-2: Exact Multiset Equality Under Concurrent DML & 2PC
Let $Q$ be the stream table's defining query (with bag/multiset semantics) and $D(F)$ be the committed database state of all sources at proven frontier $F$:
- After Phase 2 (Bulk Build under `Snap_0`), $\text{Shadow} \equiv_{\text{bag}} Q(D(F_0))$ with exact V3 `__pgt_row_id` and required auxiliary columns (`__pgt_count`, `__pgt_sum_*`, etc.).
- Each Phase 3 catch-up round $k$ advances `Shadow` from $F_{k-1}$ to $F_k$, where $F_k$ is computed by `cdc::compute_safe_upper_bound` (covering active writers, partition descendants, buffers, and `pg_prepared_xacts`) with $F_k \ge F_{k-1}$. By DVM soundness (ADR-002, ADR-006), $\text{Shadow} \equiv_{\text{bag}} Q(D(F_k))$.
- **TRUNCATE barrier rule**: If any `action = 'T'` row appears in any source change buffer in $(F_0, F_k]$ (or post-bound in `DeltaStage`), the shadow build **aborts immediately and fails closed** (never attempts differential catch-up across a `TRUNCATE`).
- **2PC rule**: A prepared transaction active before Phase 1 blocks the brief Phase 1 `SHARE` lock (timing out cleanly if `shadow_snapshot_lock_timeout_ms` expires). A prepared transaction opened after Phase 1 holds `RowExclusiveLock` on its source, so `compute_safe_upper_bound` holds $F_k$ strictly below it until `COMMIT PREPARED` or `ROLLBACK PREPARED`. No prepared transaction's changes can ever be skipped or double-applied.

### Invariant I-3: MVCC Horizon Isolation & Unrelated-Stream Non-Interference
- The Builder session runs Phase 2 in `REPEATABLE READ` holding **only `AccessShareLock`** on source relations and writing only to its private shadow table `__pgt_shadow_<pgt_id>_<gen>`.
- Because it holds **no write locks** on any source or source change buffer, PR `#1540`'s `compute_safe_upper_bound` **does not hold back unrelated stream tables** during the 8-minute bulk build.
- **Honest PostgreSQL horizon cost**: Holding a `REPEATABLE READ` snapshot for ~8 minutes holds back `GlobalVisState` (`xmin` horizon) for autovacuum across the cluster during Phase 2, identical to running an 8-minute `SELECT` or `pg_dump`. Phase 2 therefore closes its `REPEATABLE READ` transaction **immediately** after the bulk `INSERT` completes — index creation (`CREATE INDEX`) and `ANALYZE` run in Phase 2b (`READ COMMITTED`) after releasing `Snap_0`! Additionally, `shadow_max_build_duration_s` bounds maximum `xmin` pin duration.

### Invariant I-4: Unbreakable CDC Retention Pin & Compaction Exclusion
- From the instant Helper commits Phase 1 until Phase 4 (`CUTOVER`) commits (or abort clears it), `pgtrickle.pgt_shadow_builds` stores `pin_frontier` (initialized to $F_0$, monotonically advanced to $F_k$ as each catch-up round commits).
- **Mandatory GC contract**:
  1. `cleanup_change_buffers_by_frontier` (`src/refresh/codegen.rs:462`), `detach_consumed_partitions` (`src/cdc/mod.rs:1940`), and `cleanup_st_change_buffers_by_frontier` (`src/refresh/codegen.rs:621`) MUST compute:
     $$\text{safe\_gc\_lsn}(s) = \min\!\Big(\min_{\text{consumers}} \text{frontier}[s],\; \min_{\text{active shadow builds on } s} \text{pin\_frontier}[s]\Big)$$
     and MUST **skip GC entirely** for source $s$ if any active shadow build referencing $s$ is in `SNAPSHOT_FENCING` (pre-pin) or has a NULL pin entry for $s$.
  2. `compact_change_buffer` (`src/cdc/mod.rs:1506`) and `compact_st_change_buffer` (`src/cdc/mod.rs:1655`) MUST return `CompactionResult::BelowThreshold` (no-op) whenever any active shadow build references that source.
- **Consequence**: Even when `st.frontier IS NULL` (initial load or cleared frontier) and sibling consumers advance rapidly, CDC rows in $(F_{k-1}, \infty)$ can **never** be deleted, detached, or compacted out from under an active shadow build.

### Invariant I-5: Monotonic Frontier & Single-Transaction Atomic Publication (ADR-004)
- Monotonicity check: Before Phase 1 commits, if `st.frontier` is non-NULL ($F_{\text{old}}$), verify $F_0 \ge F_{\text{old}}$ for every source (guaranteed under `SHARE` locks because $F_{\text{old}}$ was already committed before Phase 1). At cutover, $F_{\text{cut}} \ge F_0 \ge F_{\text{old}}$; live refreshes on `pgt_id` are paused while `in_shadow_build = TRUE`, so `st.frontier` cannot advance past $F_0$ concurrently.
- Atomicity (ADR-004): In Phase 4 (`CUTOVER`), all of the following execute and commit inside **one** PostgreSQL transaction:
  1. Publication of pre-computed downstream diff into `changes_pgt_<pgt_id>` (if downstream ST consumers exist).
  2. Index and relation renames (`live` → `__pgt_retired_*`, `shadow` → `<live_name>`).
  3. Catalog updates: `pgt_stream_tables` (`pgt_relid`, `frontier = F_cut`, `is_populated = TRUE`, `needs_reinit = FALSE` if reinit, `in_shadow_build = FALSE`, `shadow_table_name = NULL`, `data_timestamp`, `last_refresh_at`, `effective_refresh_mode = 'FULL'`, `refresh_reason`), downstream `pgt_dependencies.source_relid = new_relid`, `pgt_shadow_builds.state = 'RETIRED_PENDING_DROP'` (`pin_frontier = NULL`), `pgt_refresh_history` (`COMPLETED`), and `pgt_cost_model_summary`.
- If **any** step fails or `lock_timeout` expires, PostgreSQL rolls back the entire cutover transaction cleanly: the live relation, its frontier, downstream `pgt_dependencies`, and `changes_pgt_<pgt_id>` remain untouched.

### Invariant I-6: Downstream Stream-Table Consistency Without Extended Target Locking
- When `ST` has deferred downstream `STREAM_TABLE` consumers (e.g., `#1486`'s `silver.umsatzstatistik` → `gold.umsatz_kunde_monat`):
  1. Because `live` is frozen at $F_{\text{old}}$ while `in_shadow_build = TRUE`, Phase 3.5 (`STAGING_DIFF`) computes the exact multiset diff `(shadow @ F_cut) ⊖ (live @ F_old)` into private staging table `__pgt_shadow_diff_<pgt_id>_<gen>` holding only `AccessShareLock` on `live` and `shadow` — **zero reader blocking, zero 25M-row pre-copy**.
  2. In Phase 4 (`CUTOVER`), after acquiring `FOR UPDATE` on `pgt_stream_tables(self)` and all direct downstream `pgt_stream_tables` rows in ascending `pgt_id` order, the executor inserts `__pgt_shadow_diff_*` into `changes_pgt_<pgt_id>` **before** taking `ACCESS EXCLUSIVE` on `live`.
  3. Only after that `INSERT` completes does Phase 4 acquire `ACCESS EXCLUSIVE` on `live` + `shadow` (bounded by `shadow_cutover_lock_timeout_ms`) for the ~5–20 ms metadata rename and catalog commit.
  4. Downstream consumers' `frontier` keys (`"pgt_<pgt_id>"`) and `changes_pgt_<pgt_id>` are keyed by immutable `pgt_id` (not `pgt_relid`), so updating `pgt_dependencies.source_relid` atomically preserves uninterrupted differential maintenance for every downstream ST.

### Invariant I-7: Crash, Cancellation & Concurrent-DDL Fail-Closed Safety
- A crash (`SIGKILL`, OOM, backend termination, postmaster restart) or `cancel_shadow_refresh()` at **any** phase before Phase 4 commit leaves the live table, live frontier, and live downstreams 100% unmodified. On startup (`recover_from_crash`) or periodic scheduler maintenance, the reaper drops orphaned `__pgt_shadow_*` / `__pgt_shadow_diff_*` relations, clears `pin_frontier`, resets `in_shadow_build = FALSE`, and marks the build `ABORTED`.
- A crash **after** Phase 4 commit and before Phase 6 retirement leaves the new table live and authoritative; the reaper simply finishes dropping `__pgt_retired_*` and `__pgt_shadow_diff_*`.
- Concurrent DDL on any source (`hooks.rs` bumps `contract_generation` / sets `needs_reinit` / suspends ST) or on the live target itself (new view/FK/ACL/RLS/policy/trigger/index) is detected via `contract_generation` + catalog re-verification under `ACCESS EXCLUSIVE` at cutover, aborting the shadow build cleanly without corrupting live state.

---

## 5. Conservative Initial Eligibility Matrix & Safe Fallback Behavior

Availability-preserving shadow FULL is **opt-in / fail-closed** in v1: a stream table uses the shadow path **only** when every dimension below is `Eligible`. Any ineligible dimension cleanly falls back to the existing locked FULL path (subject to `#1503` `full_policy` and explicit `DIFFERENTIAL` rules) and records an explicit typed reason code.

### 5.1 v1 Eligibility Matrix

| Dimension | Eligible in v1 | Ineligible in v1 (Fail Closed → Ordinary FULL) | Reason / Future Path |
|---|---|---|---|
| **Query Admission (ADR-006)** | Defining query passes `IncrementalAdmission::Admitted` (including `UNION ALL`, filters, projections, joins, algebraic & group-rescan aggregates, distinct, CTEs). | `IncrementalAdmission::FullOnly`, TopK (`topk_limit IS NOT NULL`), recursive CTE / cyclic SCC (`scc_id IS NOT NULL`), `temporal_mode = TRUE`, `INTERSECT`/`EXCEPT` with private `setop_state`, runtime `window_state`, `centroid_stage`. | Catch-up requires proven DVM delta rules; private state tables (`setop_state`, `window_state`, `centroid_stage`) bind to `pgt_relid`/generation and require dedicated shadow-state protocols later. |
| **Retention Policy** | Non-retention streams (`has_unreconstructible_history == false`). | Sealed `RETAIN` streams (`has_unreconstructible_history == true`). | Sealed history cannot be reconstructed from sources; existing live-group `DELETE`+`INSERT` stays authoritative. |
| **Refresh Trigger & Caller Context** | Scheduled singleton FULL / REINITIALIZE (dynamic BGW), explicit async/procedure shadow refresh (`CALL pgtrickle.refresh_stream_table_concurrent(...)` or queued BGW). | Inside an explicit user transaction block (`IsTransactionBlock()`), `refresh_graph_strict` (`EXTERNAL` orchestration), multi-member `atomic_group` / `repeatable_read_group` / `fused_chain`, `ALTER QUERY` (uses its own schema-migration rebuild). | Multi-transaction protocol cannot commit intermediate phases inside a user transaction block or atomic graph transaction. |
| **Source Types & CDC Modes** | Local `TABLE` sources (`relkind IN ('r', 'p')`, `relpersistence = 'p'`) in `cdc_mode = 'TRIGGER'`, with valid registered change buffers and no active source RLS for the stream owner (`first_rls_source_for_role == None`). | `cdc_mode IN ('WAL', 'TRANSITIONING')`, `STREAM_TABLE` upstream sources (Phase 2 extension), `FOREIGN_TABLE`, `MATVIEW`, `UNLOGGED` source tables, RLS-restricted sources. | Keeps v1 snapshot fence & catch-up strictly within local transactional trigger CDC; upstream `STREAM_TABLE` and `WAL` mode follow in PR 7+ once proven. |
| **Target Storage Layout** | Standard heap table (`relkind = 'r'`, `storage_backend = 'heap'`, `st_partition_key IS NULL`, `st_placement = 'local'`), optional `storage_fillfactor`. | Partitioned target (`relkind = 'p'`), columnar backend, Citus distributed/reference placement. | Partitioned targets have child partition OIDs and custom partition bounds; deferred to Phase 2. |
| **Target Indexes & Constraints** | Extension-managed `__pgt_row_id` index (`<name>_row_id_idx`), auto GROUP BY / DISTINCT indexes, and **non-expression, non-partial, non-ANN B-tree user indexes** (cloned automatically onto shadow after bulk load), plus `NOT NULL` / column defaults. | Expression indexes, partial indexes with volatile/subquery predicates, GIN/GiST/BRIN/Hash/HNSW/IVFFlat (`ann_maintenance`) indexes, user `CHECK`/`EXCLUDE`/`UNIQUE` constraints (other than `__pgt_row_id`). | Cloning standard B-tree indexes via `pg_get_indexdef` is deterministic and covers `#1486` warehouse reporting indexes; ANN/expression/constraint replication is deferred to keep v1 fail-closed. |
| **External OID Dependents (`pg_depend`)** | Zero external objects depending on `pgt_relid` or its row type (`pg_type` `typrelid = pgt_relid`). | Any regular view, materialized view, foreign key referencing `st`, rule, SQL/PLpgSQL function with composite/rowtype dependency, or extension object referencing `pgt_relid`. | Rename swap changes `pg_class.oid`; pre-checked at Phase 0 and re-checked under `ACCESS EXCLUSIVE` at Phase 4. |
| **Authorization, Triggers & Publications** | Default table privileges (`ensure_storage_authorization_is_replaceable` read-only check passes), no RLS/policies on target, no user triggers (`has_user_triggers == false`), no logical publication (`pgt_publication_bindings` / `downstream_publication_name` absent). | Custom `GRANT`/column ACLs, target RLS/policies, user triggers, attached logical publication. | Reuses existing `ensure_storage_authorization_is_replaceable` and `publication::ensure_storage_replacement_allowed` contracts. (Custom ACL replication can be added once audited.) |
| **Downstream Consumers** | Zero downstream consumers **OR** deferred `STREAM_TABLE` consumers (`DIFFERENTIAL` / `AUTO` / `FULL`, enabled in PR 5 to cover `#1486`'s `silver → gold`). | `IMMEDIATE` downstream STs (IVM triggers bound to `old_relid`), active Delta V1 `pgt_output_delta_consumers`, attached outbox / embedding outbox, `pgt_distance_subscriptions`. | `pgt_stream_tables_output_delta_contract_guard` explicitly blocks `pgt_relid` mutation for active Delta V1 consumers; deferred ST consumers are supported cleanly via Phase 3.5 diff staging + atomic `changes_pgt_<id>` insert. |
| **Minimum Scale / Activation Policy** | Configurable GUC `pg_trickle.full_refresh_strategy = 'auto' \| 'shadow' \| 'locked'` (default `'auto'` once qualified; `'locked'` during staged rollout) + `pg_trickle.shadow_full_min_bytes` (e.g., default `64 MB` so tiny 100-row tables don't pay 2-backend handoff overhead). | Tables smaller than `shadow_full_min_bytes` when strategy is `'auto'`, or when strategy is `'locked'`. | Keeps sub-millisecond FULL refreshes fast while automatically protecting large tables. |

### 5.2 Safe Fallback & Availability-Aware Cost Selection

1. **Pre-flight ineligibility (Phase 0)**: Immediately executes ordinary locked FULL (if permitted by `full_policy` / requested mode) with zero wasted work, logging a `DEBUG1` / `pgt_refresh_history` note with a typed reason (`SHADOW_INELIGIBLE_OID_DEPENDENT`, `SHADOW_INELIGIBLE_FULL_ONLY_QUERY`, `SHADOW_INELIGIBLE_INDEX_TYPE`, etc.).
2. **Runtime abort during Phases 1–4**:
   - Causes: `SHADOW_LOCK_TIMEOUT` (Phase 1 or Phase 4 exceeded retry budget), `SHADOW_TRUNCATE_BARRIER`, `SHADOW_CATCHUP_NONCONVERGENT`, `SHADOW_CONTRACT_CHANGED`, `SHADOW_MAX_DURATION_EXCEEDED`, `SHADOW_DISK_BUDGET_EXCEEDED`.
   - Action: Cleanly drop shadow/diff tables, release `pin_frontier`, clear `in_shadow_build`, record `ABORTED` in `pgt_shadow_builds` and `FAILED` (or fallback) in `pgt_refresh_history`.
   - **Never silently fall back to an 8-minute blocking `TRUNCATE` on an elective `AUTO` FULL**!
     - If the FULL was **elective** (`AUTO` cost/ratio choice while a valid `DIFFERENTIAL` path exists): aborting shadow FULL returns to `DIFFERENTIAL` (or skips to next tick) rather than unexpectedly imposing an 8-minute outage!
     - If the FULL was **mandatory** (`needs_reinit`, `FULL` mode, `frontier IS NULL`, explicit operator request): respect a configurable `pg_trickle.shadow_full_fallback = 'defer' | 'locked'` (default `'defer'` for scheduled ticks so an overloaded window retries later rather than unexpectedly taking an 8-minute outage; operator can explicitly invoke locked FULL or set `'locked'`).
3. **Availability-aware cost model note**: With shadow FULL available, `cost_model_prefers_full` (`src/refresh/orchestrator.rs:231`) should distinguish:
   - **Locked FULL** (high availability penalty; `#1503` already prevents elective FULL for explicit `DIFFERENTIAL`, and `AUTO` should require a larger margin or opt-in above `shadow_full_min_bytes` when shadow FULL is ineligible), vs.
   - **Shadow FULL** (low blocking penalty, ~2× temporary disk space + catch-up overhead; eligible for `AUTO` once qualified).

---

## 6. State Machine, Catalog Schema, Transaction Boundaries, Lock Ordering & Recovery

### 6.1 Durable Catalog Schema (`pgtrickle.pgt_shadow_builds`)

Reuse existing `pgt_stream_tables.in_shadow_build` and `pgt_stream_tables.shadow_table_name` (keeping `pgtrickle.view_evolution_status()` backward-compatible!) and add one durable state table in `pgtrickle`:

```sql
CREATE TABLE IF NOT EXISTS pgtrickle.pgt_shadow_builds (
    build_id              BIGSERIAL PRIMARY KEY,
    pgt_id                BIGINT NOT NULL
                          REFERENCES pgtrickle.pgt_stream_tables(pgt_id) ON DELETE CASCADE,
    generation            BIGINT NOT NULL,
    state                 TEXT NOT NULL CHECK (state IN (
                              'PREPARING', 'SNAPSHOT_FENCING', 'BUILDING',
                              'INDEXING', 'CATCHING_UP', 'STAGING_DIFF',
                              'CUTOVER', 'RETIRED_PENDING_DROP',
                              'COMPLETED', 'ABORTING', 'ABORTED', 'FAILED'
                          )),
    trigger_kind          TEXT NOT NULL CHECK (trigger_kind IN (
                              'SCHEDULED_FULL', 'SCHEDULED_REINIT',
                              'MANUAL_FULL', 'MANUAL_REINIT', 'ELECTIVE_AUTO'
                          )),
    worker_pid            INT,
    helper_pid            INT,
    live_relid            OID NOT NULL,
    shadow_relid          OID,
    shadow_table_name     TEXT NOT NULL,
    diff_table_name       TEXT,
    retired_relid         OID,
    retired_table_name    TEXT,
    start_contract_gen    BIGINT NOT NULL,
    target_needs_reinit   BOOLEAN NOT NULL DEFAULT FALSE,
    baseline_frontier     JSONB,           -- F_0 captured at Phase 1
    shadow_frontier       JSONB,           -- F_k currently applied to shadow
    pin_frontier          JSONB,           -- Active CDC retention floor (NULL once retired/aborted)
    catchup_rounds        INT NOT NULL DEFAULT 0,
    last_catchup_rows     BIGINT NOT NULL DEFAULT 0,
    snapshot_lock_ms      BIGINT,
    bulk_build_ms         BIGINT,
    index_build_ms        BIGINT,
    catchup_total_ms      BIGINT,
    diff_stage_ms         BIGINT,
    cutover_lock_ms       BIGINT,
    error_code            TEXT,
    error_detail          TEXT,
    started_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at          TIMESTAMPTZ
);

-- At most one active (non-terminal) shadow build per stream table.
CREATE UNIQUE INDEX IF NOT EXISTS pgt_shadow_builds_one_active_per_st_idx
    ON pgtrickle.pgt_shadow_builds (pgt_id)
    WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED');

-- Fast lookup for CDC GC / compaction retention pins.
CREATE INDEX IF NOT EXISTS pgt_shadow_builds_active_pins_idx
    ON pgtrickle.pgt_shadow_builds (pgt_id)
    WHERE pin_frontier IS NOT NULL OR state = 'SNAPSHOT_FENCING';
```

Shared-memory coordination (`src/shmem.rs`): add a fixed-size slot table `ShadowHandoffSlot[MAX_SHADOW_HANDOFFS]` protected by a `PgLwLock` storing `(build_id, snapshot_id: [u8; 64], state: Exported | Imported | Aborted, helper_pid, builder_pid)` plus backend latch wakeup (`SetLatch`), enabling deterministic < 5 ms `pg_export_snapshot()` handoff between Helper BGW and Builder BGW with zero polling sleep.

### 6.2 State Machine

```
                      ┌─────────────────────────────────────────┐
                      │               PREPARING                 │
                      │  (Txn 0: eligibility, reserve row,      │
                      │   in_shadow_build=TRUE, create empty    │
                      │   unindexed __pgt_shadow_<id>_<gen>)    │
                      └────────────────────┬────────────────────┘
                                           │
                                           ▼
                      ┌─────────────────────────────────────────┐
                      │            SNAPSHOT_FENCING             │
                      │  (Helper Txn 1a + Builder Txn 2 start:  │
                      │   brief SHARE on FRONTIER_SOURCES,      │
                      │   pg_export_snapshot → SET SNAPSHOT,    │
                      │   WAL-logged pin_frontier=F_0, COMMIT)  │
                      └────────────────────┬────────────────────┘
                                           │ SHARE released (~10–50ms)
                                           ▼
                      ┌─────────────────────────────────────────┐
                      │                BUILDING                 │
                      │  (Builder Txn 2, REPEATABLE READ:       │
                      │   INSERT INTO shadow SELECT <query>,    │
                      │   COMMIT → releases Snap_0 xmin!)       │
                      └────────────────────┬────────────────────┘
                                           │
                                           ▼
                      ┌─────────────────────────────────────────┐
                      │                INDEXING                 │
                      │  (Txn 2b, READ COMMITTED:               │
                      │   CREATE INDEX __pgt_row_id + auto +    │
                      │   cloned user B-trees, REPLICA IDENTITY,│
                      │   DML guard trigger, ANALYZE shadow)    │
                      └────────────────────┬────────────────────┘
                                           │
                                           ▼
                      ┌─────────────────────────────────────────┐
                ┌────►│              CATCHING_UP                │
                │     │  (Txn 3..K, READ COMMITTED, 0 source    │
                │     │   SHARE locks: compute_safe_upper_bound │
                │     │   → ShadowCatchupExecutor(F_{k-1}, F_k] │
                │     │   → advance shadow_frontier & pin)      │
                └─────┴────────────────────┬────────────────────┘
                 pending > threshold       │ pending ≤ threshold
                                           ▼
                      ┌─────────────────────────────────────────┐
                      │        STAGING_DIFF (if downstreams)    │
                      │  (Txn K+1, READ COMMITTED, AccessShare  │
                      │   on live & shadow: compute exact       │
                      │   shadow ⊖ live → __pgt_shadow_diff_*)  │
                      └────────────────────┬────────────────────┘
                                           │
                                           ▼
                      ┌─────────────────────────────────────────┐
                      │                 CUTOVER                 │
                      │  (Txn K+2, single atomic tx:            │
                      │   1. lock self + downstream catalog rows│
                      │   2. INSERT diff → changes_pgt_<id>     │
                      │   3. bounded ACCESS EXCLUSIVE live+shdw │
                      │   4. re-verify eligibility + RENAMEs    │
                      │   5. update catalog/frontier/history    │
                      │   6. clear pin_frontier, COMMIT!)       │
                      └────────────────────┬────────────────────┘
                                           │ live table published!
                                           ▼
                      ┌─────────────────────────────────────────┐
                      │          RETIRED_PENDING_DROP           │
                      │  (Txn K+3+, post-commit grace/retry:    │
                      │   DROP TABLE __pgt_retired_* RESTRICT,  │
                      │   DROP __pgt_shadow_diff_*, COMPLETED)  │
                      └─────────────────────────────────────────┘

Any failure / timeout / TRUNCATE / DDL / cancel in PREPARING..CUTOVER
──► ABORTING ──► drop shadow & diff tables, clear pin_frontier & in_shadow_build ──► ABORTED / FAILED
```

### 6.3 Detailed Transaction Boundaries

| Phase | Txn(s) & Isolation | Locks Held | Key Operations |
|---|---|---|---|
| **0. PREPARING** | Txn 0 (`READ COMMITTED`) | `pg_advisory_xact_lock(pgt_id)`, `FOR UPDATE` on `pgt_stream_tables(pgt_id)`. | Run full eligibility check (§5.1). Insert `pgt_shadow_builds(state='PREPARING')`, set `in_shadow_build = TRUE, shadow_table_name = '__pgt_shadow_<id>_<gen>'`. Create empty **unindexed** shadow relation (`setup_storage_table` with `defer_indexes = true`), set owner and fillfactor. Commit. |
| **1. SNAPSHOT_FENCING** | Helper Txn 1a (`REPEATABLE READ`, read-only until Step 4) + Builder Txn 2 (`REPEATABLE READ`) | Helper: `SET LOCAL lock_timeout = shadow_snapshot_lock_timeout_ms`; `SHARE` on `FRONTIER_SOURCES` (`lock_consumer_sources` order).<br>Builder: none yet. | 1. Helper updates state → `SNAPSHOT_FENCING`? **No** — Helper must NOT assign an XID before `pg_export_snapshot()`! Builder sets state → `SNAPSHOT_FENCING` in a pre-step Txn 0b (so GC already blocks before Helper locks!).<br>2. Helper acquires `SHARE` on `FRONTIER_SOURCES`, runs `SELECT 1` (freezes `Snap_0`), reads $L_0$ + per-buffer max LSN → $F_0$, verifies $F_0 \ge F_{\text{old}}$, calls `pg_export_snapshot()`, writes `snap_id` into `ShadowHandoffSlot` and signals Builder latch.<br>3. Builder opens Txn 2 (`REPEATABLE READ`), runs `SET TRANSACTION SNAPSHOT '<snap_id>'`, updates slot to `Imported`, signals Helper latch.<br>4. Helper inserts/updates `pgt_shadow_builds` (`state='BUILDING'`, `baseline_frontier=F_0`, `shadow_frontier=F_0`, `pin_frontier=F_0`) — **WAL-logged!** — and **commits**, releasing all `SHARE` locks (~10–50 ms total). |
| **2a. BUILDING** | Builder Txn 2 (`REPEATABLE READ`, imported `Snap_0`) | `AccessShareLock` on sources; `RowExclusiveLock` on private `__pgt_shadow_*`. **Zero locks on live target.** | Under `with_stream_owner(st)`, execute bulk `INSERT INTO __pgt_shadow_* (<cols>) <insert_body>` (handling `UNION ALL`, `pgt_count`, aggregate aux columns, `original_query` if `needs_reinit`). **Commit immediately** so `Snap_0` `xmin` horizon is released! |
| **2b. INDEXING** | Txn 2b (`READ COMMITTED`) | `ShareLock`/`AccessExclusiveLock` on private `__pgt_shadow_*` only. **Zero source or live locks.** | Create `__pgt_row_id` index (and auto GROUP BY / DISTINCT indexes + cloned eligible user B-tree indexes), set `REPLICA IDENTITY`, install DML guard trigger, run `ANALYZE __pgt_shadow_*`. Update state → `CATCHING_UP`. Commit. |
| **3. CATCHING_UP** | Txn 3..K (`READ COMMITTED`, one txn per round) | `AccessShareLock` on sources + buffers; `RowExclusiveLock` on private `__pgt_shadow_*`. **Zero source `SHARE` locks, zero live locks.** | Retain `WriterFences` in worker memory across rounds. Each round: verify `contract_generation` unchanged & `state == 'CATCHING_UP'`; call `compute_safe_upper_bound(&mut fences, Some(vec![pgt_id]), margin)` → $F_k$; verify no `action = 'T'` in $(F_{k-1}, F_k]$; run `ShadowCatchupExecutor(shadow, F_{k-1}, F_k)`; update `shadow_frontier = F_k`, `pin_frontier = F_k`, `catchup_rounds += 1`; commit. Loop until pending rows $\le$ `shadow_catchup_cutover_rows` (or abort on non-convergence). |
| **3.5. STAGING_DIFF** *(only if downstream ST consumers exist)* | Txn K+1 (`READ COMMITTED`) | `AccessShareLock` on `live` and `shadow`; `RowExclusiveLock` on private `__pgt_shadow_diff_*`. | Verify `pgt_stream_tables.frontier == F_old` (live frozen). Compute exact multiset diff `(shadow @ F_cut) ⊖ (live @ F_old)` (using `capture_diff_to_table`'s `row_number()` multiset formula without copying `live` to `pg_temp`!) into logged private table `pgtrickle_changes.__pgt_shadow_diff_<id>_<gen>`. Update state → `CUTOVER`. Commit. |
| **4. CUTOVER** | Txn K+2 (`READ COMMITTED`, **single atomic commit**) | Strictly ordered (§6.4):<br>1. `pg_advisory_xact_lock(pgt_id)`<br>2. `FOR UPDATE` on `pgt_stream_tables` (self + direct downstreams, ascending `pgt_id`)<br>3. `RowExclusiveLock` on `changes_pgt_<id>` (if downstreams)<br>4. Bounded `ACCESS EXCLUSIVE` on `live`, `shadow` (`SET LOCAL lock_timeout = shadow_cutover_lock_timeout_ms`) | 1. Re-verify `start_contract_gen`, `in_shadow_build`, and `live` frontier == $F_{\text{old}}$; if `needs_reinit`, run `reinit_rewrite_if_needed` + update `partition_descendant_oids` snapshots.<br>2. If downstreams: `INSERT INTO changes_pgt_<id>` from `__pgt_shadow_diff_*` (uncommitted; `live` still readable!).<br>3. Acquire `LOCK TABLE live, shadow IN ACCESS EXCLUSIVE MODE` under short `lock_timeout`.<br>4. Re-verify zero new external `pg_depend` dependents, no new ACL/RLS/policies/user triggers/publications/unsupported user indexes.<br>5. Pure metadata renames: `live` indexes → `__pgt_retired_*`, `live` → `__pgt_retired_<id>_<gen>`, `shadow` → `<live_name>`, `shadow` indexes → `<live_name>_*`.<br>6. Update `pgt_dependencies.source_relid = shadow_relid` (downstreams), `pgt_stream_tables` (`pgt_relid = shadow_relid`, `frontier = F_cut`, `is_populated = TRUE`, `needs_reinit = FALSE`, `in_shadow_build = FALSE`, `shadow_table_name = NULL`, `data_timestamp`, `last_refresh_at`), `pgt_shadow_builds` (`state = 'RETIRED_PENDING_DROP'`, `retired_relid = old_relid`, `pin_frontier = NULL`), `pgt_refresh_history` (`COMPLETED`), `pgt_cost_model_summary`.<br>7. Invalidate template/merge caches (`bump_cache_generation`, `signal_dag_invalidation`). **COMMIT!** |
| **6. RETIRED_PENDING_DROP** | Txn K+3+ (`READ COMMITTED`) | `SET LOCAL lock_timeout = 500ms`; `ACCESS EXCLUSIVE` on `__pgt_retired_*` only (no readers arrive for it after cutover commit!). | Wait briefly (or check `pg_locks` for zero `AccessShareLock` holders on `retired_relid`), then `DROP TABLE __pgt_retired_* RESTRICT` and `DROP TABLE IF EXISTS __pgt_shadow_diff_*`. Update `pgt_shadow_builds.state = 'COMPLETED'`, `completed_at = now()`. Run `post_full_refresh_cleanup` on sources. |

### 6.4 Strict Global Lock Ordering & Deadlock-Freedom Proof

Every transaction in `pg_trickle` observes a strict partial order over lock classes:

```
Level 1: pg_advisory_xact_lock(pgt_id)                    [ascending pgt_id]
Level 2: pgt_stream_tables row lock (FOR UPDATE)          [ascending pgt_id: self + downstreams]
Level 3: Source relations (SHARE)                         [ascending OID, parents & leaves]
Level 4: Source change buffers (SHARE / RowExclusive)     [ascending OID — strictly AFTER sources!]
Level 5: Target live & shadow storage (ACCESS EXCLUSIVE)  [live_relid, then shadow_relid]
```

**Verification against all concurrent actors:**
- **Source OLTP writers**: Acquire Level 3 (`RowExclusiveLock` on source) → Level 4 (`RowExclusiveLock` on `changes_<oid>` via AFTER trigger). **Same order (3 → 4)** as Phase 1 Helper (`lock_consumer_sources`). Phase 2, 3, 3.5, and 4 acquire **no** Level 3 write/SHARE locks. → **Deadlock-free.**
- **Live target readers**: Acquire only Level 5 (`AccessShareLock` on `live`). Never acquire Levels 1–4. → **Deadlock-free.**
- **Competing manual/scheduled refresh on same `pgt_id`**: Acquires Level 1 (`pg_try_advisory_xact_lock`) → Level 2 (`FOR UPDATE SKIP LOCKED`), then checks `in_shadow_build = TRUE` and skips. → **Deadlock-free.**
- **Downstream ST refresh (`D` depending on `ST`)**: Acquires Level 1 (`D`) → Level 2 (`pgt_stream_tables(D)`). Phase 4 Cutover acquires Level 2 on `self` and all `D` in ascending `pgt_id` order **before** Level 4 (`changes_pgt_<self>`) and Level 5 (`live`). (Careful: to prevent cycle if `self.pgt_id > D.pgt_id`, Phase 4 MUST acquire Level 1 and Level 2 for `{self} ∪ downstreams` sorted together in **strictly ascending `pgt_id` order**!) → **Deadlock-free.**
- **Strict graph (`refresh_graph_strict`)**: Acquires Level 2 on all graph members in ascending `pgt_id` order first, then Level 3 → Level 4 (`lock_consumer_sources`). Exact same global order (2 → 3 → 4). → **Deadlock-free.**
- **`ALTER STREAM TABLE` / `DROP STREAM TABLE`**: Acquires Level 1 → Level 2 (`lock_alter_target`). If `in_shadow_build = TRUE`, `ALTER`/`DROP` either aborts the active shadow build cleanly (signaling `pg_cancel_backend(worker_pid)` + cleanup) or waits/rejects explicitly. → **Deadlock-free.**
- **CDC GC & compaction**: Acquires source advisory lock (`0x5047_5400 | oid` or `oid`) → Level 4 (`DELETE` on buffer). Never acquires Levels 1–3 or 5. → **Deadlock-free.**

### 6.5 Timeout & Lock-Queue Protection Behavior

PostgreSQL's lock manager is FIFO: a long-waiting `SHARE` or `ACCESS EXCLUSIVE` waiter queues *all subsequent compatible requests behind it* (classic lock-queue amplification). To prevent our brief Phase 1 (`SHARE`) and Phase 4 (`ACCESS EXCLUSIVE`) locks from ever turning into multi-second stalls behind a slow query:

| GUC | Default | Purpose |
|---|---|---|
| `pg_trickle.full_refresh_strategy` | `'locked'` (Phase 1 rollout) → `'auto'` (post-qualification) | `'locked'` \| `'shadow'` \| `'auto'`. |
| `pg_trickle.shadow_full_min_bytes` | `67108864` (64 MB) | Minimum `pg_total_relation_size(pgt_relid)` for `'auto'` to select shadow FULL. |
| `pg_trickle.shadow_snapshot_lock_timeout_ms` | `1000` (1 s) | `SET LOCAL lock_timeout` per attempt in Phase 1 (`SHARE` fence). Retry up to 5 times with jittered backoff (200 ms–2 s) before aborting Phase 1 cleanly (zero bulk work wasted). |
| `pg_trickle.shadow_cutover_lock_timeout_ms` | `500` (500 ms) | `SET LOCAL lock_timeout` per attempt in Phase 4 (`ACCESS EXCLUSIVE`). If a long reader is active, retry up to `shadow_cutover_max_retries` (default 10) with backoff (and run an extra catch-up round between retries if new CDC accumulated!) before aborting cleanly. |
| `pg_trickle.shadow_max_catchup_rounds` | `10` | Maximum Phase 3 rounds before declaring `SHADOW_CATCHUP_NONCONVERGENT`. |
| `pg_trickle.shadow_catchup_cutover_rows` | `10000` | Pending CDC row threshold to transition from Phase 3 → Phase 3.5/4. |
| `pg_trickle.shadow_max_build_duration_s` | `7200` (2 h) | Hard ceiling on total shadow build elapsed time (caps `GlobalVisState` / CDC pin retention). |
| `pg_trickle.shadow_max_pin_buffer_bytes` | `0` (0 = unlimited, or operator cap e.g. `4 GB`) | Safety fuse: abort shadow build if pinned source change buffers grow beyond budget. |
| `pg_trickle.shadow_full_fallback` | `'defer'` | `'defer'` (retry later; never surprise-outage) \| `'locked'` (fall back to locked FULL on mandatory FULL failure). |

### 6.6 Crash Recovery, Cancellation & Operational Controls

1. **Startup recovery (`recover_from_crash` in `src/scheduler/mod.rs:944`) & periodic reaper (`scheduler_loop.rs`)**:
   - Query `pgt_shadow_builds WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED')`.
   - For each row where `worker_pid` is no longer a live `pg_trickle` refresh worker backend (`NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = worker_pid AND application_name LIKE 'pg_trickle%')`):
     - If `state == 'RETIRED_PENDING_DROP'`: retry `DROP TABLE IF EXISTS <retired_table_name> RESTRICT` + `DROP TABLE IF EXISTS <diff_table_name>`; once dropped, mark `COMPLETED`.
     - Otherwise (`PREPARING..CUTOVER` — cutover did **not** commit): `DROP TABLE IF EXISTS <shadow_table_name> CASCADE`, `DROP TABLE IF EXISTS <diff_table_name>`, set `pgt_stream_tables.in_shadow_build = FALSE, shadow_table_name = NULL`, set `pgt_shadow_builds.state = 'ABORTED', pin_frontier = NULL, error_code = 'SHADOW_WORKER_CRASHED', completed_at = now()`.
     - Also release any orphaned `ShadowHandoffSlot` in shared memory.
2. **Operator cancellation & quiesce**:
   - New SQL function `pgtrickle.cancel_shadow_refresh(name TEXT) RETURNS BOOLEAN`: sets `state = 'ABORTING'`, signals `pg_cancel_backend(worker_pid)` / `helper_pid`, waits briefly, or lets the reaper clean up.
   - `pgtrickle.quiesce()` (`src/api/recovery.rs`) and `pgtrickle.recover_capture_instance()` must check for active shadow builds and abort/drain them cleanly before quiescing or repairing capture ownership.
   - `pgtrickle.view_evolution_status()` (`src/api/mod.rs:3662`) plus a richer `pgtrickle.shadow_build_status()` view expose `state`, `catchup_rounds`, `pin_frontier`, `snapshot_lock_ms`, `cutover_lock_ms`, and elapsed time.

---

## 7. Comprehensive Qualification Plan

Every claim in `#1519` must be backed by real runtime evidence — **no synthetic skips, no row-count-only proxies, no assumed EXPLAIN plans**.

### 7.1 Tier 1 — Pure Rust Unit Tests (`just test-unit`)
- Eligibility classifier (`classify_shadow_full_eligibility`): exhaustive matrix tests covering every eligible and ineligible dimension in §5.1.
- State machine transition table (`ShadowBuildState::can_transition_to`): reject every illegal transition; verify terminal states always clear `pin_frontier`.
- Convergence & retry policy logic: shrinking backlog → cutover; non-converging backlog → `SHADOW_CATCHUP_NONCONVERGENT`; lock-timeout backoff schedules.
- Retention-pin minimum-LSN math: `MIN(consumer_frontiers ∪ active_shadow_pins)` including NULL-frontier consumers, multiple concurrent shadow builds on shared sources, and `SNAPSHOT_FENCING` pre-pin blocking.

### 7.2 Tier 2 — Correctness, Concurrency & Fault-Injection E2E Tests (`just test-light-e2e` / `just test-e2e`)
New dedicated E2E test suites using Testcontainers (`tests/common/mod.rs`):

1. **`tests/e2e_shadow_full_correctness_tests.rs`**:
   - **Continuous concurrent DML across all phases**: background writer continuously executes `INSERT`, `UPDATE` (including key-changing updates), and `DELETE` across Phase 1, 2a, 2b, 3, 3.5, and 4 using deterministic failpoint pauses (`PGTRICKLE_TEST_SHADOW_PAUSE_PHASE`). Assert exact bidirectional `EXCEPT ALL` = 0 against the defining query at `F_cut` (both keyed and keyless `UNION ALL`, joins, and algebraic/rescan aggregates).
   - **2PC Prepared Transactions**:
     - (a) Prepared txn open *before* Phase 1: verify Phase 1 waits or times out cleanly without advancing past it; after `COMMIT PREPARED`, shadow build includes it exactly once.
     - (b) Prepared txn opened *during* Phase 2 and committed *during* Phase 3: verify `compute_safe_upper_bound` holds catch-up below it until `COMMIT PREPARED`, then applies it exactly once.
     - (c) Prepared txn rolled back via `ROLLBACK PREPARED`: verify zero phantom rows.
   - **Unlogged buffer equal-LSN witness**: unlogged `changes_<oid>`, writer firing immediately after Phase 1 `SHARE` release; verify WAL-logged pin commit guarantees `writer_lsn > L_0` and zero missed rows.
   - **CDC retention pin & compaction exclusion under active sibling consumer**:
     - Stream table `ST_A` (`frontier IS NULL`) runs shadow build while sibling `ST_B` on the same source advances 20 ticks and triggers `cleanup_change_buffers_by_frontier`, `detach_consumed_partitions`, and `compact_change_buffer`. Verify every row `> F_0` survives until `ST_A` finishes catch-up, and GC reclaims them immediately after `ST_A` commits!
   - **Downstream `STREAM_TABLE` propagation (`silver → gold`)**:
     - Continuous writes to base sources while `silver` runs shadow FULL; verify `gold` refreshes differentially across `silver`'s cutover with zero full rebuild of `gold`, and exact bidirectional `EXCEPT ALL` = 0 on **both** `silver` and `gold`.
   - **Waiting readers during cutover (Deferred Retirement witness)**:
     - Hold an active `AccessShareLock` reader on `live`, start cutover, queue a second reader behind cutover's `ACCESS EXCLUSIVE`, release first reader so cutover commits, then assert the queued second reader completes with **zero errors** (no `could not open relation with OID`) and subsequent readers see the new data; verify `__pgt_retired_*` is subsequently dropped in Phase 6.
   - **Unrelated-stream non-interference (PR `#1540` preservation)**:
     - While `ST_A` holds its `REPEATABLE READ` snapshot in Phase 2, verify unrelated `ST_B` continues advancing differentially with zero holdback warnings and zero `NO_DATA` stalls.

2. **`tests/e2e_shadow_full_fault_tests.rs`**:
   - **Fail-closed negative cases**: `TRUNCATE` on source during Phase 2/3 → clean abort; concurrent `ALTER TABLE` on source → `contract_generation` mismatch abort; concurrent `CREATE VIEW` / `GRANT` / `CREATE INDEX` (expression/GIN) on live target during Phase 2 → caught at Phase 4 re-check, clean abort; active Delta V1 consumer / logical publication / sealed `RETAIN` / `FullOnly` query → Phase 0 ineligible fallback.
   - **Crash & rollback matrix**: inject backend termination (`pg_terminate_backend` / failpoint error) at **every** phase (`PREPARING`, `SNAPSHOT_FENCING`, `BUILDING`, `INDEXING`, `CATCHING_UP`, `STAGING_DIFF`, `CUTOVER` before commit, `RETIRED_PENDING_DROP` after commit). Verify:
     - Live table data + frontier are 100% intact (pre-cutover crash) or 100% published (post-cutover crash).
     - `recover_from_crash()` / reaper drops all orphaned `__pgt_shadow_*`, `__pgt_shadow_diff_*`, `__pgt_retired_*` relations, releases `pin_frontier`, clears `in_shadow_build`, and subsequent refreshes succeed.
   - **Upgrade compatibility**: install `0.109.0`, run `ALTER EXTENSION pg_trickle UPDATE` to the new version, verify `pgt_shadow_builds` and triggers work on upgraded catalogs.

### 7.3 Tier 3 — Original `#1486` Scale Qualification (25M Rows, 11 GB, 61 Columns)

Create a reproducible benchmark harness under `benchmarks/full-refresh-availability/` modelling the exact `#1486` topology:

- **Schema**: Two source tables (`erp_sales_a` ~23M rows, `erp_sales_b` ~2M rows; 61 columns mixing `bigint`, `numeric`, `text`, `date`, `timestamptz`; ~11 GB total), `silver.umsatzstatistik` (`UNION ALL` with casts and `rtrim(translate(...))`, `schedule = '30s'`, `AUTO`, with reporting B-tree indexes), plus downstream `gold.umsatz_kunde_monat` (`GROUP BY` + `SUM`/`COUNT` over `silver.umsatzstatistik`).
- **Concurrent workload during FULL refresh**:
  - Ingestion loop: continuous batches of 1,000–20,000 `INSERT`s (plus a separate mixed `INSERT`/`UPDATE`/`DELETE` run) into `erp_sales_a` every 5–10 seconds, recording per-statement latency and `pg_locks` wait events.
  - Reader loop: continuous point lookups and range aggregations on `silver.umsatzstatistik` and `gold.umsatz_kunde_monat`, recording per-query latency and error count (must be **0 errors**).
  - Unrelated stream table `other_st`: continuous 1,000-row injections every 10s to verify zero cross-stream stall.
- **Required Evidence Artifacts** (comparing **Ordinary Locked FULL** vs **Shadow FULL** on identical hardware & PG18 settings):
  1. **Availability metrics**:
     - Source writer p50 / p99 / **max** wait time on `ShareLock` (Target: Locked ~500 s → Shadow < 100 ms in Phase 1, 0 ms in Phases 2–4).
     - Target reader p50 / p99 / **max** wait time on `AccessExclusiveLock` (Target: Locked ~500 s → Shadow < 50 ms in Phase 4, 0 reader errors).
     - Measured Phase 1 `snapshot_lock_ms` and Phase 4 `cutover_lock_ms` from `pgt_shadow_builds` + `pg_locks` sampler.
     - Unrelated `other_st` max refresh latency during the 25M-row build.
  2. **Resource & runtime metrics**:
     - Per-phase wall-clock breakdown (`snapshot_lock_ms`, `bulk_build_ms`, `index_build_ms`, `catchup_total_ms`, `diff_stage_ms`, `cutover_lock_ms`, `retire_ms`).
     - Peak disk usage (confirm ~2× relation size + diff staging), peak `changes_<oid>` row count & bytes under retention pin, total WAL generated, and post-build autovacuum activity.
  3. **Query plan & correctness witnesses**:
     - Actual `EXPLAIN (ANALYZE, BUFFERS)` for: (a) Phase 2 bulk load, (b) Phase 3 catch-up delta & apply (verifying index scan on `row_probe_v1(__pgt_row_id)` / `__pgt_row_id` and confirming `#1552` does NOT trigger a 25M-row copy!), (c) Phase 3.5 diff staging, and (d) first post-cutover differential refresh on `silver` and `gold`.
     - Exact bidirectional `EXCEPT ALL` = 0 verification on both `silver.umsatzstatistik` and `gold.umsatz_kunde_monat` immediately after cutover and after 5 subsequent differential cycles.

---

## 8. Phased Implementation Breakdown (Independently Reviewable PRs)

Each PR below is scoped to be independently buildable, lint-clean (`just fmt`, `just lint`), and verified by focused tests before merging.

| PR | Title & Scope | Primary Files | Explicit Acceptance Criteria |
|---|---|---|---|
| **PR 1** | **Catalog Schema, State Machine & CDC Retention Pin / Compaction Guards** | `src/lib.rs`, `sql/` upgrade migration, `src/catalog.rs`, `src/refresh/codegen.rs`, `src/cdc/mod.rs`, `src/scheduler/mod.rs` (reaper hook) | • `pgtrickle.pgt_shadow_builds` created (fresh + upgrade SQL).<br>• Pure state machine & pin-frontier calculation unit-tested.<br>• `cleanup_change_buffers_by_frontier`, `cleanup_st_change_buffers_by_frontier`, `detach_consumed_partitions`, `compact_change_buffer`, `compact_st_change_buffer` all respect active pins and `SNAPSHOT_FENCING`.<br>• E2E test proves sibling GC & compaction cannot delete rows above an active shadow pin, even when `st.frontier IS NULL`. |
| **PR 2** | **Eligibility Classifier, Safe Fallback & GUC Configuration** | `src/config/scheduler.rs`, `src/config/mod.rs`, `src/refresh/shadow_eligibility.rs` (new), `src/api/alter.rs` (refactor read-only auth check), `docs/CONFIGURATION.md` | • Read-only `check_storage_authorization_is_replaceable` extracted from `src/api/alter.rs` (no `ACCESS EXCLUSIVE` at pre-check).<br>• Full §5.1 eligibility classifier with unit + E2E tests for every ineligible case (views, FKs, ACLs, RLS, publications, Delta V1 consumers, `FullOnly`, `RETAIN`, ANN/expression indexes, WAL mode, partitioned targets).<br>• All new GUCs documented with `///` comments (`full_refresh_strategy` defaults to `'locked'` until PR 7 qualification passes). |
| **PR 3** | **Brief Source-Fenced Snapshot Handoff & Unindexed Shadow Bulk Build (Phases 0–2)** | `src/shmem.rs`, `src/scheduler/dispatch.rs`, `src/api/mod.rs` (`setup_storage_table` `defer_indexes`), `src/refresh/shadow_build.rs` (new) | • Shmem `ShadowHandoffSlot` + Helper BGW `pg_export_snapshot()` → Builder BGW `SET TRANSACTION SNAPSHOT` → WAL-logged pin commit before releasing `SHARE`.<br>• Builder commits `REPEATABLE READ` immediately after bulk `INSERT`, then builds `__pgt_row_id` + auto + eligible user B-tree indexes and `ANALYZE`s in Phase 2b.<br>• E2E tests verify exact `Snap_0 ≡ F_0`, unlogged-buffer equal-LSN safety, 2PC lock wait/timeout, and zero unrelated-stream holdback (`#1540`). |
| **PR 4** | **Side-Effect-Free `ShadowCatchupExecutor` & Convergence Loop (Phase 3)** | `src/refresh/shadow_catchup.rs` (new), `src/refresh/delta_stage.rs` (skip unused `stage_bounded_source`), `src/refresh/merge/` | • Parameterized differential apply targeting `__pgt_shadow_*` with zero elective FULL fallback, zero GC/compaction, zero live-catalog mutation.<br>• Retains `WriterFences` across bounded rounds via `compute_safe_upper_bound`.<br>• Fails closed on `TRUNCATE` barrier, `contract_generation` drift, or non-convergence.<br>• E2E tests verify exact multiset equality under continuous concurrent `INSERT`/`UPDATE`/`DELETE` and 2PC txns. |
| **PR 5** | **Atomic Cutover, Deferred Retirement, Downstream ST Diff Staging & Crash Recovery (Phases 3.5–6)** | `src/refresh/shadow_cutover.rs` (new), `src/refresh/codegen.rs`, `src/scheduler/mod.rs` (`recover_from_crash`), `src/scheduler/scheduler_loop.rs`, `src/hooks.rs`, `src/api/recovery.rs` | • Pre-cutover diff staging (`__pgt_shadow_diff_*`) for deferred downstream STs.<br>• Strict ascending `pgt_id` locking across `{self} ∪ downstreams`; `INSERT INTO changes_pgt_<id>` before bounded `ACCESS EXCLUSIVE` rename swap.<br>• Post-commit Phase 6 deferred retirement (`DROP TABLE __pgt_retired_* RESTRICT`).<br>• Full crash/rollback E2E test matrix at every phase boundary + waiting-reader zero-error witness + `silver → gold` differential continuity. |
| **PR 6** | **Scheduler & Operator Integration, Observability, Cancellation & Documentation** | `src/scheduler/mod.rs`, `src/api/refresh_ops.rs`, `src/api/mod.rs`, `docs/SQL_REFERENCE.md`, `docs/ARCHITECTURE.md`, `docs/TROUBLESHOOTING.md` | • Wire shadow FULL into scheduled singleton FULL / REINITIALIZE dispatch and expose `CALL pgtrickle.refresh_stream_table_concurrent(name)` + `pgtrickle.cancel_shadow_refresh(name)` + `pgtrickle.shadow_build_status()`.<br>• Preserve `quiesce()` and `ALTER`/`DROP` cancellation safety.<br>• Update `docs/ARCHITECTURE.md`, `docs/SQL_REFERENCE.md`, `docs/GUC_CATALOG.md`. |
| **PR 7** | **Scale Qualification (#1486 25M-Row Harness) & Default Rollout Decision** | `benchmarks/full-refresh-availability/`, `plans/PLAN_FULL_REFRESH_AVAILABILITY.md` (evidence appendix) | • Run full §7.3 25M-row, 61-column `silver → gold` benchmark comparing Locked FULL vs Shadow FULL.<br>• Publish actual `EXPLAIN (ANALYZE, BUFFERS)`, `pg_locks` wait histograms, cutover lock duration, disk/WAL usage, and exact `EXCEPT ALL` = 0 witnesses.<br>• Flip `full_refresh_strategy` default from `'locked'` to `'auto'` only after all qualification gates pass. |

---

## 9. Unresolved Architectural Questions & Required Pre-Implementation Experiments

Resolve each item below before merging the corresponding PR (PR numbers noted):

1. **Q1 — Cross-BGW `pg_export_snapshot()` & Dynamic Worker Slot Budget (before PR 3):**
   - *Question*: Does PostgreSQL 18 allow a `BackgroundWorker` (Helper) to call `pg_export_snapshot()` while holding `SHARE` relation locks and hand off via `SET TRANSACTION SNAPSHOT` to a second `BackgroundWorker` (Builder) without hitting any `max_worker_processes` starvation or snapshot-directory permission issue when `pg_trickle.max_dynamic_refresh_workers` is saturated?
   - *Required experiment*: Prototype a minimal 2-BGW handoff test on PostgreSQL 18.7; verify exact lock hold time (< 50 ms), verify `pg_export_snapshot()` succeeds after `LOCK TABLE ... IN SHARE MODE` (confirming no XID is assigned by `LOCK TABLE`), verify WAL-logged catalog `INSERT` after `pg_export_snapshot()` advances `pg_current_wal_insert_lsn()` strictly past $L_0$, and decide whether the Helper runs as a dedicated reserved slot or on the per-database coordinator thread (which must **not** stall if `lock_timeout` waits 1 s — a short-lived helper BGW or dedicated fence worker is safer).

2. **Q2 — `contract_generation` & `#1516` Cost-Evidence Continuity Across `pgt_relid` Swaps (before PR 5):**
   - *Question*: Currently `_bump_contract_generation()` (`src/lib.rs:301`) increments `contract_generation` whenever `OLD.pgt_relid IS DISTINCT FROM NEW.pgt_relid`. Because `#1516` binds `pgt_refresh_history` / cost-model evidence to `contract_generation`, every shadow FULL rename swap would invalidate historical cost evidence unless handled explicitly!
   - *Options*:
     - (a) Add a transaction-local GUC `pg_trickle.internal_storage_swap = 'true'` checked by `_bump_contract_generation()` so a **semantics-preserving** shadow FULL swap (identical `defining_query`, `defining_query_hash`, schema, and contract) does **not** bump `contract_generation`, while `ALTER QUERY` (which changes `defining_query`) still bumps it.
     - (b) Allow `contract_generation` to bump and carry over comparable cost records.
   - *Recommendation*: Option (a) is cleaner and preserves external contract digests (`stream_table_contract` in `src/api/integration.rs`) for non-semantic storage swaps — **provided** we verify no caller assumes `contract_generation` uniquely identifies `pgt_relid` (audit `pgt_centroid_states`, `pgt_ann_maintenance_requests`, `pgt_output_delta_logs`, and `stream_table_contract`, all of which are either ineligible in v1 or explicitly updated).

3. **Q3 — Long-Lived Session `PREPARE`d Statements & Cached Plans Across Deferred Retirement (before PR 5):**
   - *Question*: When a client session holds a long-lived `PREPARE`d statement or PL/pgSQL cached plan referencing `silver.umsatzstatistik`, what exact error or automatic re-plan behavior occurs in PostgreSQL 18 (a) immediately after Phase 4 `RENAME` commit (while `__pgt_retired_*` still exists), and (b) after Phase 6 `DROP TABLE __pgt_retired_*`?
   - *Required experiment*: Run a PG18 test with `PREPARE q AS SELECT ... FROM st`, execute `q` before cutover, between Phase 4 and Phase 6, and after Phase 6. Document exact behavior in `docs/TROUBLESHOOTING.md` and use the result to decide whether OID-preserving swap (Q5) is needed for prepared-statement-heavy workloads.

4. **Q4 — Phase 3.5 Downstream Diff Staging Cost at 25M-Row Scale (before PR 5 / PR 7):**
   - *Question*: For `#1486` (`silver.umsatzstatistik` 25M rows → `gold.umsatz_kunde_monat`), comparing 25M-row `live` vs 25M-row `shadow` via `capture_diff_to_table`'s `row_number() OVER (PARTITION BY __pgt_row_id ...)` full-outer comparison may take tens of seconds and spill significant temp space even outside `ACCESS EXCLUSIVE`.
   - *Required experiment*: Benchmark `shadow ⊖ live` on 25M rows (61 columns) using: (a) current `capture_diff_to_table` query, vs. (b) hash-partitioned / `EXCEPT ALL` / `__pgt_row_id` anti-join + row-image comparison, vs. (c) checking whether an elective FULL (where `needs_reinit = false` and `live` is uncorrupted at `F_old`) can safely derive the downstream diff from the CDC window `(F_old, F_cut]` vs requiring full `shadow ⊖ live` for `needs_reinit` / drift repair. **Never** skip full comparison when `needs_reinit = true` or drift is possible.

5. **Q5 — Future Feasibility of OID-Preserving Storage Swap (`P3`) for Views/FKs/Publications (post-v1 research):**
   - *Question*: Should a future release support shadow FULL on stream tables that have dependent SQL views or foreign keys (which fail Phase 0 under Rename Swap)?
   - *Required experiment*: Only if demanded after v1 ships, prototype whether PostgreSQL 18 exposes a safe path to preserve `pg_class.oid` without `reindex_relation()` inside `ACCESS EXCLUSIVE` and without fragile `pg_class.relfilenode` surgery across PG18/PG19, including exact handling of `attisdropped` columns and TOAST tables.

6. **Q6 — Interaction With `#1552` (`stage_bounded_source` 25M-Row Copy) During Catch-Up (before PR 4):**
   - *Question*: Issue `#1552` (reported in `#1486`'s latest comment) shows `stage_bounded_source` copying all 25.7M rows of an upstream table into a temp table when post-bound CDC exists. During Phase 3 catch-up under continuous ingestion, post-bound CDC **will** frequently exist!
   - *Required action*: Audit `DeltaStage::stage_source` (`src/refresh/delta_stage.rs:208`) so `stage_bounded_source` is invoked **only** for source OIDs whose `__pgt_bound_<pgt>_<oid>` relation is actually referenced by the generated DVM delta SQL (e.g., scans/projections/`UNION ALL` and purely algebraic deltas that do not rescan live sources skip `stage_bounded_source` completely!). Verify this fix with `EXPLAIN (ANALYZE, BUFFERS)` in PR 4 and PR 7.

7. **Q7 — Manual Invocation Ergonomics (`refresh_stream_table` vs `CALL` Procedure) (before PR 6):**
   - *Question*: Because `pgtrickle.refresh_stream_table(name)` is a SQL `FUNCTION` (which PostgreSQL executes inside a single outer transaction), it cannot natively commit intermediate phases. Should manual availability-preserving FULL be exposed via:
     - (a) a PostgreSQL `PROCEDURE` (`CALL pgtrickle.refresh_stream_table_concurrent('...')`) that commits between phases or enqueues + polls a dynamic BGW, and/or
     - (b) an async enqueue function `pgtrickle.start_shadow_full_refresh('...') RETURNS BIGINT` returning `build_id`?
   - *Recommendation*: Provide `pgtrickle.start_shadow_full_refresh(name) -> build_id` (works everywhere, including inside scripts/poolers) plus a synchronous wrapper `PROCEDURE pgtrickle.refresh_stream_table_concurrent(name)` that enqueues a dynamic BGW job and polls for completion while keeping `refresh_stream_table(name)` 100% backward-compatible with explicit transaction blocks.
