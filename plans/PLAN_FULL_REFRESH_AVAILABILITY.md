# Design Plan: Availability-Preserving FULL Refresh with Protected Shadow Construction, CDC Catch-Up, and Atomic Cutover

| Field | Value |
|---|---|
| **Status** | Proposed — Revised After Architectural Review |
| **Priority** | P1 — Availability and large-scale operational safety |
| **Target repository** | `trickle-labs/pg-trickle` |
| **Path** | `plans/PLAN_FULL_REFRESH_AVAILABILITY.md` |
| **Tracking issue** | [#1519](https://github.com/trickle-labs/pg-trickle/issues/1519) |
| **Related issues / PRs** | [#1486](https://github.com/trickle-labs/pg-trickle/issues/1486), [#1503](https://github.com/trickle-labs/pg-trickle/pull/1503), [#1504](https://github.com/trickle-labs/pg-trickle/pull/1504), [#1511](https://github.com/trickle-labs/pg-trickle/pull/1511), [#1515](https://github.com/trickle-labs/pg-trickle/pull/1515), [#1516](https://github.com/trickle-labs/pg-trickle/pull/1516), [#1520](https://github.com/trickle-labs/pg-trickle/issues/1520), [#1540](https://github.com/trickle-labs/pg-trickle/pull/1540), [#1552](https://github.com/trickle-labs/pg-trickle/issues/1552), [#1554](https://github.com/trickle-labs/pg-trickle/pull/1554) |
| **Baseline reviewed** | `main` at `9d35c1f2d0ffd42c376a33c0b31292fb875eb349` (`v0.109.0`) |
| **Last updated** | 2026-12-03 |

---

## 1. Executive Summary

PR [#1504](https://github.com/trickle-labs/pg-trickle/pull/1504) (incorporating `#1503` and `#1516`) and PR [#1540](https://github.com/trickle-labs/pg-trickle/pull/1540) (closing `#1520`) resolved the planner-hint mismatch, elective FULL cost-model bias, and database-wide reader/scheduler frontier holdback reported in [#1486](https://github.com/trickle-labs/pg-trickle/issues/1486). They deliberately did **not** change the lock profile of the FULL refresh execution path itself.

Whenever a FULL refresh is still required — whether configured (`FULL`), triggered by missing/reset frontier, drift repair, or elected by `AUTO` on genuinely large churn — the current executor holds:

1. `SHARE` locks on every source table, partition descendant, and upstream stream-table storage relation for the entire rebuild (`cdc::lock_source_relations`, `cdc::lock_stream_table_sources`), blocking all source `INSERT`/`UPDATE`/`DELETE` writers.
2. `ACCESS EXCLUSIVE` lock on the target stream table and all its indexes via `TRUNCATE` (`execute_full_refresh_target`, `execute_manual_full_refresh_target`), blocking all target readers.

On the original `#1486` workload (`silver.umsatzstatistik`: 25M rows, 11 GB, 61 columns, `UNION ALL` of two source tables with downstream `gold.umsatz_kunde_monat`), a FULL rebuild runs for **~500–530 seconds (~8.5 minutes)**, stalling source ingestion for ~500 seconds and target readers for ~6–8 minutes.

This document specifies an **availability-preserving FULL refresh protocol** scoped conservatively to solve `#1486` first (same-query FULL on logged local heap sources for scans, projections, and `UNION ALL`, plus deferred downstream stream-table propagation) before expanding to broader query shapes and semantic reinitialization:

- **Phase 0 primitive proof gate**: Experimentally proves all eligible PostgreSQL 18 primitives (`READ COMMITTED` post-lock `pg_export_snapshot()` → `REPEATABLE READ` import, WAL boundary on unlogged buffers, unified retention synchronization, pre-existing `REPEATABLE READ` / `PREPARE` plan behavior, deferred rename retirement, and Q1 worker-slot accounting) **before** production implementation begins; PG 18.7 evidence narrowed v1 by rejecting partitioned/inheritance sources after a post-export `ATTACH PARTITION` changed the Builder-visible source set.
- **Shadow construction without long source/target locks**: Acquires brief (`NOWAIT` / short-wait bounded by phase deadline) `SHARE` locks in a `READ COMMITTED` fencing helper, exports a strictly post-lock snapshot `Snap_0` before assigning an XID, hands off to a `REPEATABLE READ` builder, and commits a WAL-logged durable retention pin (`pin_frontier = F_0`) under a unified per-source retention lock before releasing `SHARE`.
- **Monotonic, side-effect-free CDC catch-up**: Catches the shadow relation up across bounded iterative rounds using a dedicated `ShadowCatchupExecutor` with baseline-seeded `WriterFences`, explicitly distinguishing holdback from convergence and forbidding elective FULL fallback, GC, compaction, and live catalog mutation.
- **Independent downstream publication & bounded cutover**: Stages row images/multiplicities (`shadow ⊖ live`) outside target `ACCESS EXCLUSIVE`, stamps a freshly proved publication LSN (`L_pub`) into `changes_pgt_<id>` inside cutover while holding writer locks and re-verifying downstream topology, verifies a canonical storage-contract fingerprint under target `ACCESS EXCLUSIVE`, and performs a metadata-only rename swap with **deferred post-commit retirement**.
- **Honest availability vs. freshness & reader-isolation contract**: Preserves `READ COMMITTED` reader availability (while documenting that `live` remains frozen/stale during the rebuild and explicitly stating pre-existing `REPEATABLE READ` snapshot semantics matching PostgreSQL `TRUNCATE`). Keeps `locked` as the default past initial scale qualification and lets operators express a hard availability requirement (`shadow_required`) independent of correctness fallbacks.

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
| `src/cdc/mod.rs`: `FRONTIER_SOURCES` (line 3251), `lock_consumer_sources` (line 3303), `compute_safe_upper_bound` (line 3391), `WriterFences` (line 3340), `strict_frontier` (line 3385) | Unified `#1540` discovery of sources, partition descendants, upstream ST storage, and registered change buffers. Non-blocking probe tracks per-relation active writers (`virtualtransaction`) and 2PC prepared transactions (`pg_prepared_xacts`), excludes read-only snapshots and self-backend, and applies strict `< insert_lsn` cut for unlogged safety. | **Two subtle incompatibilities that must be handled explicitly**:<br>1. `lock_consumer_sources()` calls `require_frontier_snapshot()` (rejecting any isolation level other than `READ COMMITTED`) and runs SPI catalog discovery *before* acquiring `SHARE` locks. The fencing helper must therefore run in `READ COMMITTED`, re-verify membership after locking, and export its snapshot strictly post-lock.<br>2. `compute_safe_upper_bound()` can return `0` when encountering an unobserved writer (`WriterFences::transition_writer_fences`, line 3374) or a prepared transaction (line 3442). Catch-up must seed `WriterFences` from Phase 1 and gate monotonicity explicitly. |
| `src/cdc/mod.rs`: `create_change_buffer_table` (line 1159) | Change buffers have `change_id BIGSERIAL` (`CACHE 1`), `lsn PG_LSN`, `action CHAR(1)` (`I`/`D`/`T`/`S`), `source_xid XID`, `source_commit_at TIMESTAMPTZ`, `__pgt_row_id BYTEA`, typed columns. Triggers stamp `pg_current_wal_insert_lsn()`. | `source_xid` is 32-bit `XID` (not `xid8`), nullable on pre-v0.90 migrated buffers, and `NULL` in `changes_pgt_<id>` (`src/refresh/codegen.rs:1345`). Cannot safely be the sole visibility key without migration + wraparound logic. |
| `src/refresh/codegen.rs`: `cleanup_change_buffers_by_frontier` (line 462), `cleanup_st_change_buffers_by_frontier` (line 621)<br>`src/cdc/mod.rs`: `detach_consumed_partitions` (line 1940) | Deletes / detaches buffer rows `<= MIN(st.frontier->'sources'->oid->>'lsn')` across consumers with non-NULL frontiers. `cleanup_change_buffers_by_frontier` locks `source_oid`; `cleanup_st_change_buffers_by_frontier` takes no advisory lock. | **CRITICAL GAP #1 (GC destroys catch-up interval & TOCTOU race)**:<br>• If `st.frontier IS NULL`, GC ignores `st`, allowing sibling consumers to delete rows `> L_0`.<br>• Checking a pin table alone is **insufficient**: a GC transaction can compute a stale `min_lsn` before a shadow build commits its pin and execute `DELETE` after `SHARE` is released.<br>• Requires a **unified per-source retention lock** across pin registration, GC, compaction, partition detach, buffer reset, and capture repair, plus frozen source/buffer OIDs on the build record. |
| `src/cdc/mod.rs`: `compact_change_buffer` (line 1506) | Collapses `I`/`D` pairs within `(prev_lsn, new_lsn]` under advisory lock `0x5047_5400 \| source_oid` (a different key from GC's `source_oid`!). | **CRITICAL GAP #2 (Compaction destroys snapshot-splitting history)**: Collapsing `I(k) @ L_1.5 + D(k) @ L_2.5 -> ∅` across `Snap_0 @ L_2` silently erases `D(k)`. `compact_change_buffer` and `compact_st_change_buffer` must acquire the **shared per-source retention lock** and refuse compaction whenever any active shadow build references that source. |

### 2.4 Scheduler, Parallel Workers, Strict Graphs & Downstream Propagation

| File & Function | Existing Mechanism | Gaps & Constraints |
|---|---|---|
| `src/scheduler/dispatch.rs`: `spawn_refresh_worker` (line 45), `pg_trickle_refresh_worker_main` (line 107) | Dynamic BGW runs multiple sequential `BackgroundWorker::transaction(...)` blocks and installs PostgreSQL's native `die()` on `SIGTERM` so long SPI statements abort cleanly. | **Highly reusable**: a dynamic BGW is the natural execution host for multi-transaction shadow FULL, and a lightweight helper BGW (or coordinator-to-worker latch) enables the brief 2-backend `pg_export_snapshot()` handoff without blocking other databases or the coordinator loop. |
| `src/scheduler/mod.rs`: `execute_worker_singleton`, `execute_worker_atomic_group`, `execute_worker_fused_chain`, `check_skip_needed`, `recover_from_crash` (line 944) | `check_skip_needed` uses `FOR UPDATE SKIP LOCKED` on `pgt_stream_tables`. `recover_from_crash` only flips `pgt_refresh_history.status = 'RUNNING'` to `'FAILED'`. | 1. While a multi-transaction shadow build runs across transactions, `FOR UPDATE` is **not** held continuously between phases — `pgt_stream_tables.in_shadow_build` plus an active `pgt_shadow_builds` row and worker-lifetime session advisory lock must prevent competing refreshes from mutating the live table.<br>2. `recover_from_crash()` does **not** currently clean up abandoned shadow builds, retired tables, or stale retention pins! |
| `src/refresh/delta_stage.rs`: `DeltaStage::prepare` (line 46), `stage_bounded_source` (line 266) | Stages `(prev, new]` CDC into `pg_temp.__pgt_cdc_<pgt>_<oid>` and reconstructs `source @ new_lsn` via lock-free inverse temp view (when no post-bound CDC exists) or temp table (when post-bound CDC exists). | Reusable for **catch-up rounds** (Phase 3), subject to `#1552` (a prerequisite): when post-bound CDC exists on a 25M-row source, materializing the full inverse temp table in `stage_bounded_source` is expensive. `DeltaStage` must skip `stage_bounded_source` when the DVM delta SQL does not reference `__pgt_bound_<pgt>_<oid>`. |
| `src/refresh/mod.rs`: `finalize_success` (line 1007)<br>`src/lib.rs`: `_bump_contract_generation` (line 301), `pgt_stream_tables_output_delta_contract_guard` (line 1104) | `finalize_success` commits frontier, history, cost summary (`#1516`), `output_delta::finalize`, and outbox rows in one transaction. Changing `pgt_relid` fires `_bump_contract_generation()` (which invalidates `#1516` cost history and `pgt_centroid_states`!) and fires `pgt_stream_tables_output_delta_contract_guard` (which raises `55006` if any Delta V1 consumer is active!). | **CRITICAL GAP #3 (`pgt_relid` trigger side effects)**:<br>• Active Delta V1 consumers (`pgt_output_delta_consumers`) are explicitly blocked from `pgt_relid` swaps (fail closed in v1).<br>• `_bump_contract_generation` legitimately bumps `contract_generation` whenever `pgt_relid` changes, so shadow FULL must explicitly carry forward compatible `#1516` cost evidence rather than suppressing the trigger (see §9, Q2). |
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
| **S1: Brief `READ COMMITTED` Source-Fenced Exported Snapshot** | Helper session runs in **`READ COMMITTED`**, acquires unified per-source retention locks and brief bounded `SHARE` locks on the frozen source & buffer set, then exports `Snap_0` and $L_0$ strictly post-lock and before XID assignment. Builder starts `REPEATABLE READ`, imports via first-command `ImportSnapshot()`, acquires `AccessShareLock NOWAIT` on all frozen source relations, marks `Imported`, and waits for `PinCommitted`. Helper commits the WAL-logged pin, then signals. | Brief bounded Phase 1 disruption; no bulk work or target lock. | Exact for v1's plain, non-inheritance source set once the active `pg_inherits` topology guard is installed. Handles pre-fence committed writers and 2PC by the post-lock fence; queued DDL aborts the Builder handoff instead of deadlocking it. | **Selected for v1** (Phase 0 primitives proven and CI allocation registered). |
| **S2: Lock-Free `pg_snapshot` + `source_xid` Filtering** | Builder starts `REPEATABLE READ` (0 source locks), captures `snap = pg_current_snapshot()`, queries `changes_<oid>` during Round 1 with `NOT pg_visible_in_snapshot(source_xid, snap)` from a proven floor $L_{\text{floor}}$. | **0 ms** even at Phase 1 start. | **Blocked today**: `changes_<oid>.source_xid` is 32-bit `XID` (wraparound-unsafe against `xid8` `pg_snapshot`), nullable on pre-v0.90 upgraded buffers, and `NULL` on `changes_pgt_<id>`. Also requires proving no `xip[]` row was already GC'd below $L_{\text{floor}}$, scanning potentially large pre-snapshot `changes_<oid>` ranges without an index on `source_xid`, and handling `TRUNCATE` barriers during `xip[]`. | **Rejected for v1.** Revisit only if a future major version migrates buffers to non-null `xid8` with proven floor retention and S1's brief fence proves unacceptable. |
| **S3: Lock-Free Inverse Reconstruction (`DeltaStage::stage_bounded_source`)** | Pick safe $L_0$ via `compute_safe_upper_bound`; run bulk query against inverse views `live_source ⊖ changes(lsn > L_0)`. | **0 ms** at Phase 1 start. | Inverse view must anti-join / window-partition all 25M rows against every post-$L_0$ change, causing catastrophic memory/temp spill (cf. `#1552`: 14 ms → 288 s on 25.7M rows). Any post-$L_0$ `TRUNCATE` aborts the entire 8-minute build. | **Rejected** for bulk Phase 2 build (remains used only for bounded Phase 3 differential catch-up when a DVM query actually reads `__pgt_bound_*`). |

### 3.2 Catch-Up Protocols

| Protocol | Mechanism | Why Sufficient or Insufficient | Verdict |
|---|---|---|---|
| **C1: Direct Reuse of `execute_differential_refresh_with_tuning`** | Call existing `src/refresh/merge/mod.rs:1078` pointed at the stream table. | **Insufficient and unsafe**: (1) hardcodes `st.pgt_name`, `st.pgt_relid`, prepared statement `__pgt_merge_{pgt_id}`, and merge template cache; (2) can electively fall back to `execute_full_refresh(st)`, which would `TRUNCATE` the **live** table; (3) invokes `cleanup_change_buffers_by_frontier`, `compact_change_buffer`, `output_delta`, `centroid_stage`, `update_append_only`, and downstream capture against live catalog state; (4) fails on `FullOnly` queries (ADR-006). | **Rejected** as direct call; only pure DVM SQL generation & `DeltaStage` primitives are reusable. |
| **C2: Dedicated `ShadowCatchupExecutor` (Baseline-Seeded, Monotonic Iterative Rounds)** | Extract a side-effect-free differential apply routine parameterized by `(target_schema, target_name, target_relid, prev_frontier, new_frontier)` that: (a) seeds `WriterFences` from Phase 1's proven writer-free fence (`previous_candidate = F_0`, empty writer map per fenced relation OID); (b) calls `compute_safe_upper_bound` and explicitly returns `CatchupResult::HeldBack` whenever `proposed_bound <= shadow_frontier` (distinguishing holdback from convergence and never rewinding `pin_frontier`); (c) stages `(F_{k-1}, F_k]` via `DeltaStage` (requiring `#1552` fix so `stage_bounded_source` is skipped when DVM SQL does not read `__pgt_bound_*`); (d) applies explicit DML to `__pgt_shadow_*`; (e) **forbids** elective FULL fallback, GC, compaction, downstream capture, and live catalog mutation; (f) advances `shadow_frontier` and `pin_frontier` monotonically via CAS after each committed round. | Preserves exact Z-set/multiset semantics across arbitrary concurrent `INSERT`/`UPDATE`/`DELETE` and 2PC txns without locking sources or live target. Strictly requires the defining query to pass ADR-006 `IncrementalAdmission::Admitted` (and in initial Phase 2 scope, scan/projection/`UNION ALL`). | **Selected for v1.** |
| **C3: Zero-Change Static Cutover (for `FullOnly` queries)** | Build shadow at `Snap_0` (via S1), then at cutover acquire brief `SHARE` on sources and verify `NOT EXISTS (changes WHERE lsn > L_0)`; if unchanged, swap; else abort and fall back to ordinary locked FULL. | Works **only** when sources receive zero writes for the entire 8-minute build (fails continuously under ERP ingestion like `#1486`). | **Deferred** (out of v1 scope; `FullOnly` queries remain ineligible in v1). |

### 3.3 Cutover / Publication Protocols

| Protocol | Mechanism | Target Reader Blocking & MVCC Semantics | Target Identity & Dependencies | Safety & PostgreSQL 18 Risks | Verdict |
|---|---|---|---|---|---|
| **P1: Relation Rename Swap with Deferred Retirement** | Inside bounded `NOWAIT`/short-wait `ACCESS EXCLUSIVE` (capped by absolute phase deadline): re-verify canonical storage-contract fingerprint & topology, rename `live` indexes → `__pgt_retired_*`, rename `live` → `__pgt_retired_<pgt_id>_<gen>`, rename `shadow` → `<live_name>`, rename `shadow` indexes → `<live_name>_*`, update `pgt_stream_tables` + downstream `pgt_dependencies.source_relid` + commit freshly-LSN-stamped `changes_pgt_<id>` diff + history. **Do NOT `DROP` retired table in cutover txn.** Drop `__pgt_retired_*` in a post-commit Phase 6 transaction once no active `AccessShareLock` holds it. | Metadata-only DDL + WAL/sync-rep commit latency. PG 18.7 queued `READ COMMITTED` readers and joins that waited on the old OID re-resolved after `RENAME` and observed the complete new relation with zero OID errors. **Caveat (explicitly documented in §4.2)**: pre-existing `REPEATABLE READ` transactions that have not yet touched `st` resolve `new_relid` via catalog visibility but scan tuples with their older snapshot, potentially seeing 0 rows (same PG MVCC caveat as `TRUNCATE`). | Changes `pg_class.oid` (`pgt_relid`). **Cannot** preserve catalog-OID dependents such as external views, matviews, FKs, composite types, rules, or logical publications. PG 18.7 custom/generic `PREPARE`d statements and PL/pgSQL cached plans transparently re-planned to the new OID immediately after the rename, including while a retirement `DROP` was queued. | 100% pure SQL/SPI DDL; **zero `unsafe` C catalog surgery**; WAL-logged and crash-safe; avoids `DropRelationsAllBuffers` inside `ACCESS EXCLUSIVE`. Reader & cached-plan edge cases passed the **Phase 0** PG 18.7 gates. | **Selected for v1** (`locked` remains default pending rollout decision). |
| **P2: Relation Rename Swap with Immediate `DROP RESTRICT`** (current `atomic_swap_shadow_table`) | Same as P1, except runs `DROP TABLE __pgt_old RESTRICT` inside the `ACCESS EXCLUSIVE` cutover transaction. | Adds `DropRelationsAllBuffers` latency (11 GB buffer scan) inside `ACCESS EXCLUSIVE` AND causes concurrent readers waiting on `AccessShareLock(old_oid)` to fail with `ERROR: could not open relation with OID ...`. | Same OID change constraints as P1. | Strictly worse reader availability than P1 for zero correctness benefit. | **Rejected** in favor of P1. |
| **P3: OID-Preserving Physical Storage Swap (`finish_heap_swap` / `swap_relation_files`, `pg_repack`-style)** | Swap `relfilenode`, `reltoastrelid`, `relfrozenxid`, `relminmxid`, and index `relfilenode`s while keeping `pg_class.oid` (`pgt_relid`) unchanged. | Brief `ACCESS EXCLUSIVE` **only if** index filenodes are swapped without reindexing. (PG18's exported `finish_heap_swap()` calls `reindex_relation()` inside `ACCESS EXCLUSIVE` — unacceptable for 25M rows!) | Preserves `pg_class.oid`, views, FKs, `pg_depend`, `pgt_relid`, cached plans, and `contract_generation`. Still incompatible with logical publications (bypasses logical WAL) and partitioned tables (`relkind = 'p'`). | **High kernel risk**: `swap_relation_files()` is `static` in PG18 `cluster.c`; reimplementing it in `unsafe` Rust/C requires exact physical `TupleDesc` parity including `attisdropped` slots, manual TOAST + index `relfilenode` + `pg_depend` + `relcache` invalidation, and breaks across PG major versions (PG19) and `ann_maintenance` filenode tracking. | **Rejected for v1.** Tracked as post-v1 research (§9, Q5) only if OID-bound view/FK support is demanded. |
| **P4: View / Single-Partition Indirection** | Expose stream table as a SQL `VIEW` or 1-partition parent over alternating backing tables `_a`/`_b`. | ~5 ms view replace or partition attach/detach. | Breaks `CREATE INDEX ON st`, user triggers, `relkind = 'r'` assumptions across pg_trickle and client tools, and requires migrating existing stream tables. | Incompatible with existing pg_trickle storage contract. | **Rejected.** |
| **P5: In-Place Differential Apply (`Shadow - Live` into Live)** | Apply full diff via `DELETE`/`INSERT` on existing live table. | No `ACCESS EXCLUSIVE`, only `ROW EXCLUSIVE`. | Preserves OID. | Causes 2× heap/index bloat, massive WAL amplification, and multi-minute autovacuum storms on 25M rows (the exact failure mode reported in `#1486` point 4); does not reclaim bloat on FULL rebuild. | **Rejected** for FULL rebuild (ordinary `DIFFERENTIAL` already serves small/medium deltas). |

---

## 4. Correctness Model: Established Properties, Assumptions, Proof Obligations & Target Invariants

To distinguish what is already proven from what must be experimentally validated before production implementation, this section separates established foundations, explicit assumptions, unresolved Phase 0 proof obligations, and the target protocol invariants.

### 4.1 Established Properties (Existing PostgreSQL & `pg_trickle` Guarantees)
- **Single-transaction frontier durability (ADR-004)**: Updating `pgt_stream_tables.frontier` inside the same transaction as target publication guarantees crash-atomic commit or rollback via PostgreSQL WAL.
- **Fail-closed DVM semantic admission (ADR-006)**: Queries passing `IncrementalAdmission::Admitted` have proven Z-set/multiset differential rules over flat typed V3 `__pgt_row_id` buffers.
- **Per-consumer source-writer visibility fencing (`#1540`)**: `cdc::compute_safe_upper_bound` covers sources, partition descendants, upstream ST storage, registered durable change buffers, active writers (`virtualtransaction`), and 2PC `pg_prepared_xacts`, while excluding read-only snapshots and self-backend.
- **Statement-level / row-level trigger capture atomicity (ADR-001)**: Trigger-based CDC writes into `changes_<oid>` in the source transaction and stamps `pg_current_wal_insert_lsn()` with `change_id BIGSERIAL` (`CACHE 1`).

### 4.2 Explicit Assumptions & Reader-Isolation Contract
- **Supported reader isolation (`READ COMMITTED`)**: Readers that arrive at cutover and wait on relation locks see complete old or new contents with zero OID errors. PG 18.7 invalidated and re-resolved queued single-table reads and multi-table joins after cutover commit, so statements that had waited on the old OID observed the complete **new** relation rather than `__pgt_retired_*`. This is not a universal freshness guarantee for a statement that acquired its snapshot before shadow construction: a deferred relation lookup (for example through a stable PL/pgSQL function) can resolve the new OID after cutover while scanning with the old statement snapshot.
- **Pre-existing `REPEATABLE READ` / `SERIALIZABLE` reader caveat (not MVCC-snapshot-safe for untouched targets)**: Because PostgreSQL resolves relation names via catalog visibility (`SnapshotCatalog`) while scanning heap tuples under the transaction snapshot, a `REPEATABLE READ` transaction that froze its snapshot *before* Phase 2a committed and *first resolves* the stream table *after* Phase 4 cutover will resolve `shadow_relid` and see **zero rows** (because `shadow`'s tuples were inserted by a later XID). PostgreSQL's own `TRUNCATE` (the existing locked FULL path) has this exact same caveat; Protocol P1 therefore does **not** claim universal MVCC-safe publication for pre-existing untouched `REPEATABLE READ` snapshots.
- **Availability vs. Freshness**: During the shadow rebuild (e.g., ~8 minutes on 25M rows), the live stream table remains **readable** (available) but is **frozen at $F_{\text{old}}$** (stale relative to a 30 s refresh schedule) until cutover publishes $F_{\text{cut}}$ and closes the lag.
- **v1 scope boundary**: Initial rollout (Phases 2–4) covers **same-query FULL refresh** on **logged local heap sources with no existing inheritance topology** (`relkind = 'r'`, no `pg_inherits` parent/child row at preflight, `relpersistence = 'p'`, `cdc_mode = 'TRIGGER'`) with **logged change buffers**. The active topology set is enforced by the existing `ddl_command_end` event trigger: a new `ATTACH PARTITION` / `INHERIT` edge involving a frozen source rolls back that DDL transaction. Semantic `needs_reinit`, unlogged sources/buffers, WAL mode, partitioned sources/targets, and OID-bound dependents remain excluded until explicitly qualified in Phase 5.

### 4.3 Resolved Phase 0 Proof Obligations (PostgreSQL 18.7)
The production implementation remains unstarted. The following PostgreSQL 18 behaviors are experimentally covered by the standalone executable suite in `tests/e2e_shadow_primitives_tests.rs`; actual observations are recorded in §7.3. The repository's CI policy allocates the standard cases to an isolated full-PG18 run and the feature-gated two-BGW prototype to a dedicated PG 18.7 step.

1. **PO-1 (Post-lock `READ COMMITTED` `pg_export_snapshot()` → `REPEATABLE READ` import + handoff `AccessShareLock`)**: Verify on PG 18.7 that a `READ COMMITTED` Helper BGW that acquires `SHARE` locks on all frozen source/buffer OIDs, re-verifies no partition descendant was attached during locking, and executes a constant-time `SELECT pg_export_snapshot(), pg_current_wal_insert_lsn()` strictly post-lock (prior to assigning an XID) produces a snapshot `Snap_0` such that: (a) every committed CDC entry in the fenced buffers has `lsn <= L_0`, (b) `Snap_0` includes every writer committed before `SHARE` acquisition and excludes every writer after `SHARE` release, and (c) Builder acquiring `AccessShareLock` on all frozen source relations *before* acknowledging `Imported` prevents any concurrent `TRUNCATE` or table-rewriting DDL between Helper commit and the bulk scan. **Result: PASS with protocol revisions.** A real two-pgrx-BGW prototype proved shared-memory/latch handoff, included a writer committing after discovery, and demonstrated that Helper termination rolls back an uncommitted pin. PG 18.7 rejected `SET TRANSACTION SNAPSHOT` through SPI after a prior pgrx transaction boundary, so the Builder requires a dedicated first-command `ImportSnapshot()` wrapper. Late `ATTACH PARTITION` and ordinary `ALTER ... INHERIT` changed the Builder-visible source set despite `AccessShareLock`; v1 rejects pre-existing partitioned topology and requires a persistent `ddl_command_end` guard for late edges. A queued DDL request also forced the Builder's `NOWAIT` handoff lock to fail instead of waiting.
2. **PO-2 (Constant-time WAL boundary advancement under `SHARE`)**: Verify that committing the WAL-logged `pgt_shadow_builds` pin row while `SHARE` locks are held strictly advances `pg_current_wal_insert_lsn()` past the constant-time $F_0 = L_0$ before any post-fence writer can fire a CDC trigger (including when a buffer is `UNLOGGED`, to prove safety if unlogged buffers are ever admitted later). **Result: PASS; UNLOGGED buffers remain ineligible.** The pin `INSERT` itself advanced `pg_current_wal_insert_lsn()` past $L_0$ while the post-fence writer remained blocked. The writer's trigger row was above $L_0$, and crash recovery preserved the logged source/pin while truncating the unlogged CDC buffer.
3. **PO-3 (Unified retention lock serialization)**: Verify that acquiring the shared per-source retention advisory lock across pin registration, GC (`cleanup_change_buffers_by_frontier`, `cleanup_st_change_buffers_by_frontier`), partition detach, compaction (`compact_change_buffer`), buffer reset, and capture repair completely eliminates the TOCTOU race where an in-flight destructive pass uses an obsolete `min_lsn`. **Result: PASS with a fresh-snapshot requirement.** Six destructive contenders serialized on one key and reverse ordering produced a valid linear order. A stale `REPEATABLE READ` transaction still observed the old frontier after waiting on the advisory lock, so every destructive path must establish `READ COMMITTED` visibility **after** lock acquisition before reading frontiers/pins/catalogs.
4. **PO-4 (Reader, cached-plan & retirement semantics — formerly Q3)**: Empirically verify and document exact PostgreSQL 18 behavior for: (a) untouched pre-existing `REPEATABLE READ` snapshots accessing the target post-cutover, (b) readers queued behind cutover's `ACCESS EXCLUSIVE`, (c) generic and custom `PREPARE`d statements before cutover, between Phase 4 and Phase 6, and after Phase 6 `DROP`, (d) PL/pgSQL cached plans and open cursors, (e) concurrent multi-table joins referencing the stream table, and (f) Phase 6 `DROP TABLE __pgt_retired_*` racing with relation resolution. **Result: PASS on PG 18.7.** Untouched old `REPEATABLE READ` snapshots saw zero new rows; queued ordinary readers and joins re-resolved to the new relation; custom/generic/PLpgSQL plans re-planned on rename and retirement; open cursors deferred bounded locks. A long `READ COMMITTED` statement that acquired its snapshot before cutover but resolved the target later through PL/pgSQL still saw zero rows, so the contract distinguishes statement-snapshot age from arrival-at-cutover behavior.

### 4.4 Target Protocol Invariants (I-1 through I-7)

#### Invariant I-1: Exact Post-Lock Snapshot-to-Frontier Partition (`Snap_0 ≡ F_0`)
At Phase 1 (`SNAPSHOT_FENCING`):
1. The Helper runs in **`READ COMMITTED`** (satisfying `require_frontier_snapshot()`).
2. Helper acquires the unified per-source retention locks and brief `NOWAIT`/short-wait `SHARE` locks on the build's frozen source + partition-descendant + change-buffer OID set (sources before buffers, ascending OID), then re-queries `pg_inherits` under those locks to confirm no partition was attached mid-lock (restarting the fence attempt if membership changed).
3. **Only after all `SHARE` locks are granted** (and with no XID assigned yet), Helper executes a **constant-time $O(1)$** `SELECT pg_export_snapshot(), pg_current_wal_insert_lsn()::text` (no per-buffer `MAX(lsn)` scan under `SHARE`!) to establish $F_0 = L_0$, verifying $F_0 \ge F_{\text{old}}$ (under `SHARE`, all committed trigger CDC rows necessarily have `lsn <= L_0`, verified in PO-1).
4. Helper publishes `snap_id` to `ShadowHandoffSlot` (`Exported`) and wakes Builder. Builder starts `REPEATABLE READ` Txn 2 and imports with a dedicated first-command `ImportSnapshot()` wrapper (`BackgroundWorker::transaction()` cannot be used because its SPI context establishes a snapshot before `SET TRANSACTION SNAPSHOT`). Builder **immediately acquires `LOCK TABLE <src> IN ACCESS SHARE MODE NOWAIT` on every frozen source relation** (compatible with Helper's `SHARE` and OLTP DML; bounded failure avoids queueing behind DDL), sets slot state to `Imported`, wakes Helper, and waits for `PinCommitted`.
5. Helper updates `pgtrickle.pgt_shadow_builds` (`state = 'BUILDING'`, `baseline_frontier = F_0`, `shadow_frontier = F_0`, `pin_frontier = F_0`) — **WAL-logged** — and **commits**, strictly advancing WAL past $F_0 = L_0$ before releasing `SHARE` and retention locks. Only *after* `COMMIT` succeeds does Helper transition the shmem slot to `PinCommitted` and wake Builder. If Helper fails before commit, it sets `Aborted` and Builder aborts Txn 2 without touching data.

#### Invariant I-2: Baseline-Seeded Monotonic Catch-Up & Exact Multiset Equality Under Concurrent DML & 2PC
Let $Q$ be the stream table's defining query (multiset semantics) and $D(F)$ the committed source state at frontier $F$:
- After Phase 2a (Bulk Build under `Snap_0`), $\text{Shadow} \equiv_{\text{bag}} Q(D(F_0))$ with exact V3 `__pgt_row_id` and required auxiliary columns.
- Before Round 1 of Phase 3 (`CATCHING_UP`), Builder **seeds** `WriterFences` from Phase 1's proven writer-free observation (`previous_candidate = F_0`, and every fenced source/buffer OID initialized with an empty active-writer map `{}`).
- Each round $k$ calls `compute_safe_upper_bound(&mut fences, Some(vec![pgt_id]), margin)` to obtain `proposed_bound`:
  ```rust
  if proposed_bound <= committed_shadow_frontier {
      // An active writer or 2PC prepared transaction prevents advancing past shadow_frontier.
      // Do NOT treat this as convergence, and NEVER rewind pin_frontier.
      return Ok(CatchupResult::HeldBack);
  }
  ```
- Only when `proposed_bound > committed_shadow_frontier` does `ShadowCatchupExecutor` apply $(F_{k-1}, F_k]$ to `Shadow` and advance `shadow_frontier` and `pin_frontier` monotonically via CAS.
- **TRUNCATE barrier rule**: Any `action = 'T'` row in $(F_0, F_k]$ (or post-bound in `DeltaStage`) aborts the build fail-closed immediately.
- **2PC rule**: Prepared transactions open before Phase 1 block Phase 1 `SHARE` (triggering retry/abort within the phase deadline). Prepared transactions opened after Phase 1 hold `RowExclusiveLock`, causing `compute_safe_upper_bound` to return `0` → `CatchupResult::HeldBack` until `COMMIT PREPARED` or `ROLLBACK PREPARED`, preventing both data loss and double-application.

#### Invariant I-3: MVCC Horizon Isolation, Extension-Owned Shadow Privacy & Unrelated-Stream Non-Interference
- Builder runs Phase 2a (`REPEATABLE READ`) holding only `AccessShareLock` on sources (acquired *before* Helper releases `SHARE`) and writing only to its **extension-owned** private shadow table. Because it holds no write locks on sources or source change buffers, `#1540`'s `compute_safe_upper_bound` does not hold back unrelated stream tables.
- **Persistent source-topology guard**: from `SNAPSHOT_FENCING` through the final cutover attempt, the `ddl_command_end` event trigger compares `pg_inherits` edges involving every frozen source against the immutable build-local topology. A concurrent `ATTACH PARTITION`, `DETACH`, or `INHERIT` command for a frozen source raises a typed `SHADOW_SOURCE_TOPOLOGY_CHANGED` error inside that DDL transaction, rolling it back before any new row can enter the defining query.
- **Extension-controlled shadow privacy**: `__pgt_shadow_*` is created owned by the extension/bootstrap superuser (not `original_owner`), has the DML guard trigger installed **at creation** (Phase 0, not Phase 2b), explicitly strips all `PUBLIC` and `pg_default_acl` grants, and is validated via its own `shadow_fingerprint` at Phase 4 cutover before `ALTER TABLE ... OWNER TO <original_owner>` transfers ownership atomically under `ACCESS EXCLUSIVE`. Neither `original_owner` nor any non-superuser role can `ALTER`, `DROP`, disable the DML guard, or mutate `__pgt_shadow_*` out-of-band.
- Builder commits Phase 2a **immediately** after bulk `INSERT` so `Snap_0`'s `GlobalVisState` (`xmin`) horizon is released before Phase 2b (`INDEXING` + `ANALYZE`, `READ COMMITTED`). Total `Snap_0` duration is strictly bounded by `shadow_max_build_duration_s`.

#### Invariant I-4: Synchronized CDC Retention Pin & Compaction Exclusion
- **Stronger concurrency contract**: *No destructive CDC operation (GC, partition detach, compaction, buffer reset, or capture repair) may act on an obsolete retention decision across the creation or advancement of a shadow snapshot boundary.*
- **Mechanism**:
  1. Every destructive CDC operation on source $s$ starts in `READ COMMITTED`, acquires a **single unified per-source retention advisory lock** (`pg_try_advisory_xact_lock(RETENTION_LOCK_NS, source_oid)` — replacing the mismatched keys and adding locking to `cleanup_st_change_buffers_by_frontier`) **before issuing the first frontier/pin/catalog query**, and holds it through `DELETE`/`DETACH`. If a caller entered with an older transaction snapshot, it must open a fresh transaction rather than relying on the lock to refresh MVCC visibility.
  2. Phase 1 Helper acquires the exact same per-source retention locks (in ascending `source_oid` order) while registering `pin_frontier = F_0`, guaranteeing linearizability between pin installation and every destructive reader.
  3. Under that lock, GC/detach computes:
     $$\text{safe\_gc\_lsn}(s) = \min\!\Big(\min_{\text{consumers}} \text{frontier}[s],\; \min_{\text{active builds whose frozen\_sources contain } s} \text{pin\_frontier}[s]\Big)$$
     and skips source $s$ completely if any active build referencing $s$ in `frozen_sources` is in `SNAPSHOT_FENCING` or has a NULL pin for $s$.
  4. Under that lock, `compact_change_buffer` and `compact_st_change_buffer` return `CompactionResult::BelowThreshold` (no-op) whenever any active build references $s$ in `frozen_sources`.

#### Invariant I-5: Monotonic Frontier & Single-Transaction Atomic Publication (ADR-004)
- Monotonicity: At Phase 1, $F_0 \ge F_{\text{old}}$; across Phase 3, $F_{\text{cut}} \ge \dots \ge F_1 \ge F_0 \ge F_{\text{old}}$; live refreshes on `pgt_id` are blocked while `in_shadow_build = TRUE`.
- Atomicity (ADR-004): Phase 4 (`CUTOVER`) commits downstream publication, metadata renames (`live` → `__pgt_retired_*`, `shadow` → `<live_name>`), catalog updates (`pgt_stream_tables`, downstream `pgt_dependencies.source_relid`, `pgt_shadow_builds.state = 'RETIRED_PENDING_DROP'` with `pin_frontier = NULL`, `pgt_refresh_history`, carried-forward cost evidence) in **one** PostgreSQL transaction. Any failure, fingerprint mismatch, deadlock (`40P01`), or lock timeout rolls back the entire cutover cleanly.

#### Invariant I-6: Independent Downstream CDC Publication Boundary & Explicit Topology Fencing
- Input frontier (`F_cut`, the source position reflected in `shadow`) and downstream publication LSN (`L_pub`, the position at which downstream consumers observe `ST`'s output delta) are **strictly independent boundaries**.
- **Explicit shared topology lock**: Downstream dependency registration (`create_stream_table`, `alter_stream_table_query`) and dependency removal (`drop_stream_table`) MUST acquire `SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $upstream_id FOR SHARE` before inserting or deleting `pgt_dependencies` rows for an upstream `STREAM_TABLE` (reusing existing catalog row-lock infrastructure with zero new lock primitives). Because Phase 4 (`CUTOVER`) acquires `FOR UPDATE` on `pgt_stream_tables(self)` (in addition to `ACCESS EXCLUSIVE` on `live`), downstream registration/removal and cutover are strictly serialized.
- Phase 3.5 (`STAGING_DIFF`) records `frozen_downstreams`, `diff_from_frontier = live_frontier` ($F_{\text{old}}$), and `diff_to_frontier = shadow_frontier` ($F_{\text{cut}}$), and stages **only signed row images and multiplicities** `(action, __pgt_row_id, user_cols)` — **never LSNs** — into extension-owned private logged table `pgtrickle_changes.__pgt_shadow_diff_<id>_<gen>`. **No additional catch-up rounds are permitted after entering `STAGING_DIFF` in v1** (preventing stale-diff skew).
- In Phase 4 (`CUTOVER`):
  1. Acquire advisory locks and `FOR UPDATE` row locks on `{self} ∪ current_direct_downstreams` in **strictly ascending `pgt_id` order**.
  2. Assert `diff_from_frontier == live_frontier`, `diff_to_frontier == shadow_frontier`, and `current_direct_downstreams == frozen_downstreams` (aborting fail-closed if any downstream was added, removed, or converted to `IMMEDIATE`).
  3. Call `cdc::set_sync_commit_for_buffer("changes_pgt_<id>")` and `cdc::validate_st_change_buffer(pgt_id, change_schema)`, then insert `__pgt_shadow_diff_*` into `changes_pgt_<id>` stamping a **fresh** `L_pub = pg_current_wal_insert_lsn()` (holding `RowExclusiveLock` on `changes_pgt_<id>` so `#1540` writer fencing prevents downstream consumers from advancing past `L_pub` until cutover commits!).
  4. Only *after* the buffer `INSERT` completes does Phase 4 acquire `ACCESS EXCLUSIVE` on `live` + `shadow` for the metadata-only rename, ownership transfer, and commit.

#### Invariant I-7: Durable Ownership, Fencing Tokens & Non-Cascading Crash Recovery
- **Worker-lifetime ownership lock**: The Builder BGW acquires a session-level advisory lock `pg_try_advisory_lock(SHADOW_BUILD_LOCK_NS, build_id)` at Phase 0 and holds it until terminal transition (`COMPLETED`/`ABORTED`/`FAILED`). Because PostgreSQL automatically releases session advisory locks on backend exit/crash, liveness detection is **immune to PID reuse**.
- **Generation fencing & CAS transitions**: Every state mutation executes `UPDATE pgtrickle.pgt_shadow_builds SET state = $new, ... WHERE build_id = $id AND generation = $gen AND state = $expected` under the build row lock, preventing cancellation/cutover and dual-reaper races.
- **Non-cascading cleanup inventory**: `pgt_shadow_builds` does **not** use `ON DELETE CASCADE` on `pgt_id` (uses `pgt_id BIGINT` without cascading delete, retaining `schema_name`, `shadow_relid`, `diff_relid`, `retired_relid`, and `generation`). If `drop_stream_table` runs concurrently, the durable cleanup inventory survives so no shadow/retired relation is ever orphaned.
- **OID-verified cleanup**: Reapers verify `(oid == stored_relid && relname == expected_private_name)` before executing `DROP TABLE ... RESTRICT` (never blind `DROP <name> CASCADE`).

---

## 5. Conservative Initial Eligibility Matrix, Storage Fingerprint & Availability Policy

Availability-preserving shadow FULL is **opt-in / fail-closed** in v1. Correctness eligibility and availability policy are decoupled: operators can express a hard availability requirement (`shadow_required`) so that adding a view, index, or grant never silently reintroduces an 8-minute blocking `TRUNCATE`.

### 5.1 Initial Eligibility Matrix (Narrowed Phase 2–4 Scope)

| Dimension | Eligible in Initial Rollout (Phases 2–4) | Ineligible Initially (Fail Closed — Expanded in Phase 5) | Reason / Future Path |
|---|---|---|---|
| **Query Shape & Admission (ADR-006)** | **Same-query FULL only** (`needs_reinit == false`): defining query passes `IncrementalAdmission::Admitted` and consists of **scans, filters, projections, and `UNION ALL`** (covering `#1486`'s `silver.umsatzstatistik` directly). | Semantic `needs_reinit` (view/function/schema re-inlining), joins, aggregates, `DISTINCT`, CTEs requiring multi-source inverse state, `IncrementalAdmission::FullOnly`, TopK (`topk_limit IS NOT NULL`), recursive CTE / cyclic SCC (`scc_id IS NOT NULL`), `temporal_mode = TRUE`, `INTERSECT`/`EXCEPT` with `setop_state`, runtime `window_state`, `centroid_stage`. | Narrowing initial scope solves `#1486` cleanly without coupling v1 to joins, aggregates, or semantic reinit query-contract mismatches (Phase 5 expands to joins/aggregates and frozen-contract reinit). |
| **Retention Policy** | Non-retention streams (`has_unreconstructible_history == false`). | Sealed `RETAIN` streams (`has_unreconstructible_history == true`). | Sealed history cannot be reconstructed from sources; existing live-group `DELETE`+`INSERT` stays authoritative. |
| **Refresh Trigger & Caller Context** | Scheduled singleton same-query FULL (dynamic BGW), explicit async/procedure shadow refresh (`start_shadow_full_refresh` / `CALL refresh_stream_table_concurrent`). | Inside an explicit user transaction block (`IsTransactionBlock()`), `refresh_graph_strict` (`EXTERNAL` orchestration), multi-member `atomic_group` / `repeatable_read_group` / `fused_chain`, `ALTER QUERY`, or `needs_reinit = TRUE`. | Multi-transaction protocol cannot commit intermediate phases inside a user transaction block or atomic graph transaction; semantic reinit requires a frozen build-local execution contract (Phase 5). |
| **Source Types & CDC Modes** | Logged plain local `TABLE` sources (`relkind = 'r'`, `relpersistence = 'p'`, no pre-existing parent/child row in `pg_inherits`) in `cdc_mode = 'TRIGGER'`, with **logged** (`relpersistence = 'p'`) registered change buffers and no active source RLS for the stream owner (`first_rls_source_for_role == None`). While a build is active, the DDL event trigger rejects new `pg_inherits` edges involving a frozen source. | `cdc_mode IN ('WAL', 'TRANSITIONING')`, `UNLOGGED` sources or `UNLOGGED` change buffers (even after the PO-2 boundary proof, because crash recovery loses their rows), partitioned parents (`relkind = 'p'`), pre-existing inheritance/partition descendants, `STREAM_TABLE` upstream sources, `FOREIGN_TABLE`, `MATVIEW`, RLS-restricted sources. | PO-1 proved that both `ATTACH PARTITION` and ordinary `ALTER ... INHERIT` are compatible with Builder `AccessShareLock` and can expose pre-existing late tuples. A point-in-time eligibility check is not enough: the active build must enforce an immutable `pg_inherits` contract transactionally through `ddl_command_end`. |
| **Target Storage Layout & Physical Contract** | Standard heap table (`relkind = 'r'`, `storage_backend = 'heap'`, `st_partition_key IS NULL`, `st_placement = 'local'`), default tablespace, standard column `STORAGE`/`COMPRESSION`, no identity/generated columns, no extended statistics (`pg_statistic_ext`), no comments (`pg_description`), no security labels (`pg_seclabel`). | Partitioned target (`relkind = 'p'`), columnar backend, Citus placement, custom tablespaces, non-default column storage/compression, identity or generated columns, extended statistics, table/column comments, security labels (unless explicitly cloned & fingerprinted in Phase 5). | Rename swap replaces the entire `pg_class` relation; any uncloned physical or metadata attribute would be silently lost. Rejecting non-default properties initially keeps the contract 100% lossless. |
| **Target Indexes & Constraints** | Extension-managed `__pgt_row_id` index (`<name>_row_id_idx`) and **non-unique, non-expression, non-partial, non-ANN B-tree user indexes** (cloned onto shadow in Phase 2b and included in the storage-contract fingerprint), plus `NOT NULL` / column defaults. | User-created **unique** indexes, expression indexes, partial indexes, GIN/GiST/BRIN/Hash/HNSW/IVFFlat (`ann_maintenance`) indexes, user `CHECK`/`EXCLUDE`/`UNIQUE`/`PRIMARY KEY` constraints (other than `__pgt_row_id`). | Cloning standard B-tree indexes covers `#1486` reporting indexes; any concurrent creation or drop of *even an eligible* B-tree index changes the storage-contract fingerprint and aborts cutover fail-closed rather than silently dropping or resurrecting an index. |
| **External OID Dependents (`pg_depend`)** | Zero external objects depending on `pgt_relid` or its row type (`pg_type` `typrelid = pgt_relid`). | Any regular view, materialized view, foreign key referencing `st`, rule, SQL/PLpgSQL function with composite/rowtype dependency, or extension object referencing `pgt_relid`. | Rename swap changes `pg_class.oid`; pre-checked in Phase 0 and re-verified under `ACCESS EXCLUSIVE` via the storage-contract fingerprint at Phase 4. |
| **Authorization, Triggers & Publications** | Default table privileges (`check_storage_authorization_is_replaceable` read-only check passes), no RLS/policies on target, no user triggers (`has_user_triggers == false`), **zero publication membership** — checking both `pgt_publication_bindings`/`downstream_publication_name` AND PostgreSQL `pg_publication` (`puballtables`), `pg_publication_namespace` (schema-level `FOR TABLES IN SCHEMA`), and `pg_publication_rel`. | Custom `GRANT`/column ACLs, target RLS/policies, user triggers, explicit or implicit (`FOR ALL TABLES` / `FOR TABLES IN SCHEMA`) logical publication membership. | Prevents silently breaking logical replication subscribers attached via cluster-wide or schema-wide publications independent of extension bindings. |
| **Downstream Consumers** | Phase 2: zero downstream consumers. Phase 3+: zero **OR** deferred `STREAM_TABLE` consumers (`DIFFERENTIAL` / `AUTO` / `FULL`, covering `#1486`'s `silver → gold`). | `IMMEDIATE` downstream STs (IVM triggers bound to `old_relid`), active Delta V1 `pgt_output_delta_consumers`, attached outbox / embedding outbox, `pgt_distance_subscriptions`. | `pgt_stream_tables_output_delta_contract_guard` blocks `pgt_relid` mutation for active Delta V1 consumers; deferred ST consumers are supported cleanly in Phase 3 via independent publication LSN & topology fencing. |
| **Pending Retirement Gate** | Zero prior `RETIRED_PENDING_DROP` generations for this `pgt_id` (enforcing `shadow_max_pending_retirements = 1`). | An earlier retired table is still awaiting drop (`state = 'RETIRED_PENDING_DROP'`). | Prevents unbounded storage accumulation when a long-running reader pins an older generation. |

#### Canonical Storage-Contract Fingerprint
During Phase 0 (`PREPARING`), pg_trickle computes a deterministic SHA-256 **storage-contract fingerprint** (`storage_fingerprint BYTEA`) over the live table's complete catalog state: `pg_class` (`reltablespace`, `relpersistence`, `reloptions`, `relacl`, `relrowsecurity`, `relforcerowsecurity`, `relowner`), `pg_attribute` (names, types, typmods, `attnotnull`, `attstorage`, `attcompression`, `attidentity`, `attgenerated`, `attacl`), `pg_index` (all index OIDs, definitions, uniqueness, predicates), `pg_constraint`, `pg_trigger`, `pg_policy`, `pg_statistic_ext`, `pg_description`, `pg_seclabel`, `pg_publication*` membership, and external `pg_depend` dependents. Under `ACCESS EXCLUSIVE` at Phase 4 (`CUTOVER`), the fingerprint is recomputed; **any difference** — including an added or dropped otherwise-eligible B-tree index — aborts cutover fail-closed.

### 5.2 Availability Strategy, Fallback Semantics & Cost Selection

Correctness and availability policies are configured independently via `pg_trickle.full_refresh_strategy`:

| Strategy | Preflight Eligible | Preflight Ineligible | Runtime Abort (Phases 1–4) |
|---|---|---|---|
| **`locked`** *(default through Phase 4 qualification)* | Existing blocking FULL. | Existing blocking FULL. | N/A |
| **`shadow_preferred`** | Shadow FULL. | Follows `shadow_full_fallback` (`defer` → skip/retry; `locked` → blocking FULL, subject to `#1503` `full_policy`). | Elective `AUTO` → return to `DIFFERENTIAL` / defer. Mandatory → follows `shadow_full_fallback` (default `defer`; never surprise-outage). |
| **`shadow_required`** | Shadow FULL. | **Never executes blocking FULL** — defers scheduled refresh with typed warning/reason (`SHADOW_REQUIRED_INELIGIBLE_*`) or raises explicit error for manual calls. | **Never executes blocking FULL** — aborts cleanly and defers/errors with typed reason (`SHADOW_ABORT_*`). |
| **`auto`** *(opt-in; separate rollout decision)* | Shadow FULL when `pg_total_relation_size >= shadow_full_min_bytes` and disk/pin budgets allow; otherwise locked FULL if tiny. | Respects `shadow_full_fallback` (never silently converts a large table > `shadow_full_min_bytes` into an 8-minute outage unless explicitly configured `'locked'`). | Same as `shadow_preferred`. |

- **Availability-aware cost selection**: `cost_model_prefers_full` (`src/refresh/orchestrator.rs:231`) retains existing `_bump_contract_generation()` semantics (do **not** suppress `contract_generation` with a GUC — see §9, Q2) and explicitly carries forward comparable cost samples across semantics-preserving shadow storage swaps so historical `#1516` cost evidence is not lost.

---

## 6. State Machine, Catalog Schema, Transaction Boundaries, Lock Ordering & Recovery

### 6.1 Durable Catalog Schema (`pgtrickle.pgt_shadow_builds`)

Reuse existing `pgt_stream_tables.in_shadow_build` and `pgt_stream_tables.shadow_table_name` (keeping `pgtrickle.view_evolution_status()` backward-compatible) and add one **non-cascading** durable state and cleanup-inventory table in `pgtrickle`:

```sql
CREATE TABLE IF NOT EXISTS pgtrickle.pgt_shadow_builds (
    build_id              BIGSERIAL PRIMARY KEY,
    pgt_id                BIGINT NOT NULL, -- Intentionally NO ON DELETE CASCADE so drop_stream_table never erases cleanup inventory
    pgt_schema            TEXT NOT NULL,
    pgt_name              TEXT NOT NULL,
    generation            BIGINT NOT NULL, -- Monotonic per-pgt_id fencing token
    state                 TEXT NOT NULL CHECK (state IN (
                              'PREPARING', 'SNAPSHOT_FENCING', 'BUILDING',
                              'INDEXING', 'CATCHING_UP', 'STAGING_DIFF',
                              'CUTOVER', 'RETIRED_PENDING_DROP',
                              'COMPLETED', 'ABORTING', 'ABORTED', 'FAILED'
                          )),
    trigger_kind          TEXT NOT NULL CHECK (trigger_kind IN (
                              'SCHEDULED_FULL', 'MANUAL_FULL', 'ELECTIVE_AUTO'
                          )),
    owner_lock_key        BIGINT NOT NULL, -- Session advisory lock key held for worker lifetime
    worker_pid            INT,             -- Diagnostic only; liveness is proven via owner_lock_key
    helper_pid            INT,             -- Diagnostic only
    live_relid            OID NOT NULL,
    shadow_relid          OID,
    shadow_table_name     TEXT NOT NULL,
    diff_relid            OID,
    diff_table_name       TEXT,
    retired_relid         OID,
    retired_table_name    TEXT,
    start_contract_gen    BIGINT NOT NULL,
    storage_fingerprint   BYTEA NOT NULL,  -- Canonical Phase 0 live storage-contract SHA-256 digest
    shadow_fingerprint    BYTEA,           -- Canonical shadow storage-contract SHA-256 digest (verified at cutover)
    frozen_sources        JSONB NOT NULL,  -- Immutable [{source_oid, buffer_oid, relkind}] inventory for retention sync
    frozen_downstreams    BIGINT[] NOT NULL DEFAULT '{}', -- Downstream pgt_id set frozen at Phase 3.5
    diff_from_frontier    JSONB,           -- Live frontier when __pgt_shadow_diff_* was staged (must match live at cutover)
    diff_to_frontier      JSONB,           -- Shadow frontier when __pgt_shadow_diff_* was staged (must match shadow at cutover)
    baseline_frontier     JSONB,           -- Constant-time F_0 = L_0 captured strictly post-lock at Phase 1
    shadow_frontier       JSONB,           -- F_k currently applied to shadow (strictly monotonic)
    pin_frontier          JSONB,           -- Active CDC retention floor (NULL once cutover commits or aborted)
    catchup_rounds        INT NOT NULL DEFAULT 0,
    no_progress_rounds    INT NOT NULL DEFAULT 0,
    last_catchup_rows     BIGINT NOT NULL DEFAULT 0,
    snapshot_queue_ms     BIGINT,
    snapshot_hold_ms      BIGINT,
    bulk_build_ms         BIGINT,
    index_build_ms        BIGINT,
    catchup_total_ms      BIGINT,
    diff_stage_ms         BIGINT,
    cutover_queue_ms      BIGINT,
    cutover_hold_ms       BIGINT,
    cutover_commit_ms     BIGINT,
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

-- Fast lookup for unified retention synchronization.
CREATE INDEX IF NOT EXISTS pgt_shadow_builds_active_pins_idx
    ON pgtrickle.pgt_shadow_builds (pgt_id)
    WHERE pin_frontier IS NOT NULL OR state = 'SNAPSHOT_FENCING';
```

Shared-memory coordination (`src/shmem.rs`): add a fixed-size slot table `ShadowHandoffSlot[MAX_SHADOW_HANDOFFS]` protected by a `PgLwLock` storing `(build_id, generation, snapshot_id: [u8; 64], state: Idle | Exported | Imported | PinCommitted | Aborted, helper_pid, builder_pid)` plus backend latch wakeup (`SetLatch`). Builder **must** observe `PinCommitted` (written by Helper *after* `COMMIT` of `pin_frontier = F_0` succeeds) before proceeding to Phase 2a.

### 6.2 State Machine

```
                      ┌───────────────────────────────────────────────┐
                      │                  PREPARING                    │
                      │  (Txn 0: acquire worker-lifetime owner lock,  │
                      │   eligibility + disk/pin preflight, compute   │
                      │   storage_fingerprint + frozen_sources,       │
                      │   in_shadow_build=TRUE, create extension-owned│
                      │   unindexed __pgt_shadow_<id>_<gen> w/ DML    │
                      │   guard + REVOKE ALL + no default grants)     │
                      └───────────────────────┬───────────────────────┘
                                              │
                                              ▼
                      ┌───────────────────────────────────────────────┐
                      │               SNAPSHOT_FENCING                │
                      │  (Txn 0b sets SNAPSHOT_FENCING; Helper Txn 1a │
                      │   in READ COMMITTED acquires unified retention│
                      │   locks + NOWAIT/short SHARE on frozen_sources│
                      │   → re-verify pg_inherits → O(1) post-lock    │
                      │   pg_export_snapshot() + L_0 → Builder imports│
                      │   in REPEATABLE READ + takes AccessShareLock  │
                      │   on frozen sources → Helper commits WAL pin  │
                      │   pin_frontier=F_0 → signals PinCommitted!)   │
                      └───────────────────────┬───────────────────────┘
                                              │ SHARE released
                                              ▼
                      ┌───────────────────────────────────────────────┐
                      │                   BUILDING                    │
                      │  (Builder Txn 2, REPEATABLE READ:             │
                      │   INSERT INTO shadow SELECT <query>,          │
                      │   COMMIT immediately → releases Snap_0 xmin!) │
                      └───────────────────────┬───────────────────────┘
                                              │
                                              ▼
                      ┌───────────────────────────────────────────────┐
                      │                   INDEXING                    │
                      │  (Txn 2b, READ COMMITTED:                     │
                      │   CREATE INDEX __pgt_row_id + cloned B-trees, │
                      │   REPLICA IDENTITY, ANALYZE shadow, record    │
                      │   shadow_fingerprint)                         │
                      └───────────────────────┬───────────────────────┘
                                              │
                                              ▼
                      ┌───────────────────────────────────────────────┐
                ┌────►│                 CATCHING_UP                   │
                │     │  (Txn 3..K, READ COMMITTED, 0 source SHARE:   │
                │     │   baseline-seeded WriterFences →              │
                │     │   compute_safe_upper_bound → HeldBack vs      │
                │     │   ShadowCatchupExecutor(F_{k-1}, F_k] →       │
                │     │   monotonic CAS advance shadow/pin frontier)  │
                └─────┴───────────────────────┬───────────────────────┘
                 HeldBack / pending > cut     │ converged (pending ≤ threshold)
                                              ▼
                      ┌───────────────────────────────────────────────┐
                      │         STAGING_DIFF (Phase 3+, if downst.)   │
                      │  (Txn K+1, READ COMMITTED, AccessShare only:  │
                      │   freeze downstream set; stage signed images  │
                      │   shadow ⊖ live WITHOUT LSNs into private     │
                      │   __pgt_shadow_diff_<id>_<gen>)               │
                      └───────────────────────┬───────────────────────┘
                                              │
                                              ▼
                      ┌───────────────────────────────────────────────┐
                      │                    CUTOVER                    │
                      │  (Txn K+2, single atomic tx:                  │
                      │   1. sorted advisory + FOR UPDATE on          │
                      │      {self} ∪ downstreams; verify topology    │
                      │   2. INSERT staged diff w/ FRESH L_pub into   │
                      │      changes_pgt_<id> (sync_commit + validate)│
                      │   3. NOWAIT/short ACCESS EXCLUSIVE live+shdw  │
                      │      under absolute phase deadline            │
                      │   4. re-verify storage_fingerprint + RENAMEs  │
                      │   5. update catalog/frontier/history/cost,    │
                      │      clear pin_frontier, COMMIT!)             │
                      └───────────────────────┬───────────────────────┘
                                              │ live table published!
                                              ▼
                      ┌───────────────────────────────────────────────┐
                      │             RETIRED_PENDING_DROP              │
                      │  (Txn K+3+, post-commit grace/retry:          │
                      │   verify OID+name → DROP __pgt_retired_*      │
                      │   RESTRICT, DROP __pgt_shadow_diff_*,         │
                      │   mark COMPLETED, run source GC)              │
                      └───────────────────────────────────────────────┘

Any failure / deadline / TRUNCATE / fingerprint drift / cancel in PREPARING..CUTOVER
──► ABORTING (CAS under owner lock) ──► OID-verified DROP shadow & diff,
    clear pin_frontier & in_shadow_build ──► ABORTED / FAILED
```

### 6.3 Detailed Transaction Boundaries

| Phase | Txn(s) & Isolation | Locks Held | Key Operations |
|---|---|---|---|
| **0. PREPARING** | Txn 0 (`READ COMMITTED`) + Builder session lock | Session advisory lock `(SHADOW_BUILD_LOCK_NS, build_id)` held for worker lifetime; Txn 0 holds `pg_advisory_xact_lock(pgt_id)` + `FOR UPDATE` on `pgt_stream_tables(pgt_id)`. | Verify zero pending retirements, disk headroom, and full §5.1 eligibility. Compute `storage_fingerprint` and `frozen_sources`. Insert `pgt_shadow_builds(state='PREPARING', generation=G)`. Set `in_shadow_build = TRUE`. Create empty **unindexed**, **extension-owned** private shadow relation (`defer_indexes = true`, owned by the extension/bootstrap superuser rather than `original_owner`), explicitly clear all `PUBLIC` and `pg_default_acl` grants, **install the DML guard trigger immediately at creation**, and set fillfactor. Commit. |
| **1. SNAPSHOT_FENCING** | Builder Txn 0b (`READ COMMITTED`) → Helper Txn 1a (**`READ COMMITTED`**) + Builder Txn 2 (`REPEATABLE READ`) | Helper: unified per-source retention advisory locks (ascending `source_oid`) + `NOWAIT`/short-wait `SHARE` on `frozen_sources` (sources before buffers, ascending OID), bounded by absolute `shadow_snapshot_deadline_ms`.<br>Builder: bounded `AccessShareLock NOWAIT` on all frozen source relations before setting `Imported`. | 1. Builder Txn 0b CAS-transitions build → `SNAPSHOT_FENCING` and commits.<br>2. Helper opens `READ COMMITTED` Txn 1a, acquires retention locks and `SHARE` locks on `frozen_sources`; on conflict it rolls back partial locks and retries.<br>3. Under all `SHARE` locks, Helper re-verifies `pg_inherits`, exports `Snap_0` and $L_0$ in $O(1)$, and verifies $F_0 \ge F_{\text{old}}$.<br>4. Helper publishes `snap_id` and wakes Builder. Builder starts Txn 2 with a first-command `ImportSnapshot()` wrapper, acquires every source `AccessShareLock` with `NOWAIT`, then sets `Imported` and waits. If queued DDL makes any `NOWAIT` fail, Builder aborts and Helper never commits a pin.<br>5. Helper commits the WAL-logged build/pin update, then transitions to `PinCommitted`. |
| **2a. BUILDING** | Builder Txn 2 (`REPEATABLE READ`, imported `Snap_0`) | `AccessShareLock` on sources (already held since Step 4 of Phase 1); `RowExclusiveLock` on private `__pgt_shadow_*`. **Zero locks on live target.** | Confirm slot == `PinCommitted` (abort if `Aborted`). Evaluate defining query under `with_stream_owner(st)` (enforcing owner source permissions/RLS) while writing to the extension-owned shadow relation with `SET LOCAL pg_trickle.internal_refresh = 'true'` (using transaction-scoped write access or extension-side `INSERT` so `original_owner` never owns `__pgt_shadow_*` prior to cutover). **Commit immediately** so `Snap_0`'s `xmin` horizon is released before indexing! |
| **2b. INDEXING** | Txn 2b (`READ COMMITTED`) | `ShareLock`/`AccessExclusiveLock` on private `__pgt_shadow_*` only. | Create `__pgt_row_id` index + cloned eligible user B-tree indexes, set `REPLICA IDENTITY`, `ANALYZE __pgt_shadow_*`, and record canonical `shadow_fingerprint`. CAS state → `CATCHING_UP`. Commit. |
| **3. CATCHING_UP** | Txn 3..K (`READ COMMITTED`, one txn per round) | `AccessShareLock` on sources + buffers; `RowExclusiveLock` on private `__pgt_shadow_*`. **Zero source `SHARE` locks, zero live locks.** | Seed `WriterFences` from Phase 1 (`previous_candidate = F_0`, empty writer map per fenced OID). Each round: verify `contract_generation` unchanged, budget/duration/pin-size within limits, and `state == 'CATCHING_UP'`; call `compute_safe_upper_bound(&mut fences, Some(vec![pgt_id]), margin)` → `proposed_bound`. If `proposed_bound <= shadow_frontier`: record `HeldBack` (increment `no_progress_rounds`, do **not** converge, do **not** rewind `pin_frontier`). Otherwise verify zero `action = 'T'` in $(F_{k-1}, F_k]$, run `ShadowCatchupExecutor(shadow, F_{k-1}, F_k)`, CAS-advance `shadow_frontier = F_k` and `pin_frontier = F_k`, commit. Exit to Phase 3.5/4 only when **not** held back and remaining pending rows $\le$ `shadow_catchup_cutover_rows`. |
| **3.5. STAGING_DIFF** *(Phase 3+, if downstreams exist)* | Txn K+1 (`READ COMMITTED`) | `AccessShareLock` on `live` and `shadow`; `RowExclusiveLock` on private `__pgt_shadow_diff_*`. | Record `frozen_downstreams`, `diff_from_frontier = live_frontier` ($F_{\text{old}}$), and `diff_to_frontier = shadow_frontier` ($F_{\text{cut}}$); verify diff volume $\le$ `shadow_max_diff_rows`. Stage **signed row images & multiplicities `(action, __pgt_row_id, user_cols)` without LSNs** into extension-owned private logged table `pgtrickle_changes.__pgt_shadow_diff_<id>_<gen>` (`REVOKE ALL FROM PUBLIC`). CAS state → `CUTOVER`. Commit. **No further catch-up rounds are permitted once `STAGING_DIFF` has committed.** |
| **4. CUTOVER** | Txn K+2 (`READ COMMITTED`, **single atomic commit**) | Sorted locks (§6.4):<br>1. `pg_advisory_xact_lock(id)` + `FOR UPDATE` on `pgt_stream_tables` for `{self} ∪ direct_downstreams` in **ascending `pgt_id` order**<br>2. `RowExclusiveLock` on `changes_pgt_<id>` (if downstreams)<br>3. `NOWAIT`/short-wait `ACCESS EXCLUSIVE` on `live`, `shadow` bounded by absolute `shadow_cutover_deadline_ms` | 1. Re-verify `start_contract_gen`, `in_shadow_build`, `live` frontier == $F_{\text{old}}$, `diff_from_frontier == live_frontier`, `diff_to_frontier == shadow_frontier`, and `current_direct_downstreams == frozen_downstreams` (serialized against downstream registration/removal via `FOR SHARE` on `pgt_stream_tables(self)`!).<br>2. If downstreams: call `set_sync_commit_for_buffer` + `validate_st_change_buffer`, then `INSERT INTO changes_pgt_<id>` from `__pgt_shadow_diff_*` stamping a **fresh** `L_pub = pg_current_wal_insert_lsn()` (live still readable!).<br>3. Acquire `LOCK TABLE live, shadow IN ACCESS EXCLUSIVE MODE` (`NOWAIT` or short wait, bounded by `shadow_cutover_deadline_ms`; on timeout or `40P01` deadlock, roll back cleanly and retry cutover lock acquisition only — never advancing `shadow_frontier` without re-staging).<br>4. Recompute **both** `storage_fingerprint` (on `live`) and `shadow_fingerprint` (on `shadow`) under `ACCESS EXCLUSIVE`; abort on **any** drift.<br>5. Pure metadata renames & ownership transfer: `ALTER TABLE <shadow> OWNER TO <original_owner>`, `live` indexes → `__pgt_retired_*`, `live` → `__pgt_retired_<id>_<gen>`, `shadow` → `<live_name>`, `shadow` indexes → `<live_name>_*`.<br>6. Update `pgt_dependencies.source_relid = shadow_relid` (downstreams), `pgt_stream_tables` (`pgt_relid = shadow_relid`, `frontier = F_cut`, `is_populated = TRUE`, `in_shadow_build = FALSE`, `shadow_table_name = NULL`, `data_timestamp`, `last_refresh_at`; `_bump_contract_generation` runs normally), carry forward compatible cost evidence, CAS `pgt_shadow_builds` (`state = 'RETIRED_PENDING_DROP'`, `retired_relid = old_relid`, `pin_frontier = NULL`), `pgt_refresh_history` (`COMPLETED`).<br>7. Invalidate caches (`bump_cache_generation`, `signal_dag_invalidation`). **COMMIT!** |
| **6. RETIRED_PENDING_DROP** | Txn K+3+ (`READ COMMITTED`) | `LOCK TABLE __pgt_retired_* IN ACCESS EXCLUSIVE MODE NOWAIT` (only after checking `pg_locks` shows zero `AccessShareLock` holders on `retired_relid`). | Verify `(oid == retired_relid && relname == retired_table_name)`, run `DROP TABLE __pgt_retired_* RESTRICT` and OID-verified `DROP TABLE __pgt_shadow_diff_* RESTRICT`. CAS `pgt_shadow_builds.state = 'COMPLETED'`, `completed_at = now()`. Run unified `post_full_refresh_cleanup` on sources. |

### 6.4 Deterministic Extension-Internal Lock Ordering & Deadlock Handling

External PostgreSQL transactions can acquire locks on user tables in arbitrary order, so **no extension can prove global deadlock freedom** across arbitrary external SQL. Instead, `pg_trickle` enforces a **strict deterministic lock order across all extension-controlled paths** and treats PostgreSQL deadlock detection (`SQLSTATE 40P01`) as a clean, retryable rollback at every phase boundary:

```
Level 1: pg_advisory_xact_lock(pgt_id)                    [ascending pgt_id across {self} ∪ downstreams]
Level 2: pgt_stream_tables row lock (FOR UPDATE)          [ascending pgt_id across {self} ∪ downstreams]
Level 3: Unified per-source retention advisory lock       [ascending source_oid: (RETENTION_LOCK_NS, oid)]
Level 4: Source relations (SHARE)                         [ascending OID, parents & leaves]
Level 5: Source / ST change buffers (SHARE / RowExclusive)[ascending OID — strictly AFTER sources!]
Level 6: Target live & shadow storage (ACCESS EXCLUSIVE)  [live_relid, then shadow_relid]
```

**Extension-internal actor verification:**
- **Source OLTP writers**: Acquire Level 4 (`RowExclusiveLock` on source) → Level 5 (`RowExclusiveLock` on `changes_<oid>` via AFTER trigger). Same order (4 → 5) as Phase 1 Helper. Phases 2–4 acquire no Level 4 write/SHARE locks.
- **CDC GC, partition detach, compaction, buffer reset & capture repair**: Acquire Level 3 (unified per-source retention lock) → Level 5 (`DELETE`/`DETACH` on buffer). Same order (3 → 5) as Phase 1 Helper (3 → 4 → 5).
- **Downstream ST registration/removal (`create_stream_table`, `alter_stream_table_query`, `drop_stream_table`)**: Acquire Level 2 `FOR SHARE` on the upstream `pgt_stream_tables` row before mutating `pgt_dependencies`, directly serializing with Phase 4 Cutover's Level 2 `FOR UPDATE` on `pgt_stream_tables(self)`.
- **Downstream ST refresh (`D`) & Cutover**: Both acquire Levels 1 and 2 in strictly ascending `pgt_id` order (`{self} ∪ direct_downstreams` sorted together in Phase 4) before touching Level 5 (`changes_pgt_<id>`) or Level 6 (`live`, `shadow`).
- **Strict graphs (`refresh_graph_strict`)**: Acquire Level 2 in ascending `pgt_id` order, then Level 4 → Level 5 (`lock_consumer_sources`).
- **Live target readers**: Acquire only Level 6 (`AccessShareLock` on `live`).
- **External deadlock safety**: If an external transaction touching both a source and a stream table in reverse order triggers `40P01`, the affected shadow phase rolls back cleanly (releasing all partial locks immediately) and retries within its phase deadline or aborts cleanly without mutating live state.

### 6.5 Bounded Lock Disruption, Deadlines & Resource / Freshness Budgets

PostgreSQL's `lock_timeout` applies **per individual lock acquisition**, not per transaction or phase, and waiting `SHARE` / `ACCESS EXCLUSIVE` requests cause FIFO lock-queue amplification for subsequent compatible requests. Commit-time WAL flush and synchronous replication (`synchronous_commit = remote_apply`) also contribute to lock hold time even for metadata-only DDL.

Accordingly:
- Phase 1 (`SHARE`) and Phase 4 (`ACCESS EXCLUSIVE`) default to **`NOWAIT` (or 25–50 ms per-lock timeout)** so a blocked attempt immediately rolls back all partial locks rather than holding locks on source A while waiting on source B or queuing readers behind `ACCESS EXCLUSIVE`.
- Retries use jittered backoff capped by an **absolute phase deadline** (`shadow_snapshot_deadline_ms`, `shadow_cutover_deadline_ms`).
- Metrics separately record **lock queue wait**, **lock hold duration**, **commit / WAL flush duration**, and **cumulative application disruption**.

| GUC | Default | Purpose |
|---|---|---|
| `pg_trickle.full_refresh_strategy` | `'locked'` *(retained past Phase 4 qualification)* | `'locked'` \| `'shadow_preferred'` \| `'shadow_required'` \| `'auto'`. |
| `pg_trickle.shadow_full_fallback` | `'defer'` | `'defer'` \| `'locked'` (applies to `shadow_preferred` / `auto`; ignored by `shadow_required`). |
| `pg_trickle.shadow_full_min_bytes` | `67108864` (64 MB) | Minimum relation size for `'auto'` to prefer shadow FULL. |
| `pg_trickle.shadow_snapshot_lock_wait_ms` | `25` (0 = `NOWAIT`) | Per-lock wait for Phase 1 `SHARE` (aligned with < 100 ms writer disruption target). |
| `pg_trickle.shadow_snapshot_deadline_ms` | `5000` (5 s) | Absolute phase deadline across Phase 1 retries (zero bulk work wasted on abort). |
| `pg_trickle.shadow_cutover_lock_wait_ms` | `25` (0 = `NOWAIT`) | Per-lock wait for Phase 4 `ACCESS EXCLUSIVE` (aligned with < 50 ms reader disruption target). |
| `pg_trickle.shadow_cutover_deadline_ms` | `10000` (10 s) | Absolute phase deadline across Phase 4 cutover lock retries (no extra catch-up rounds permitted once `STAGING_DIFF` commits in v1). |
| `pg_trickle.shadow_max_catchup_rounds` | `10` | Maximum Phase 3 rounds before `SHADOW_CATCHUP_NONCONVERGENT`. |
| `pg_trickle.shadow_max_no_progress_rounds` | `3` | Maximum consecutive `HeldBack` / zero-progress rounds before aborting cleanly. |
| `pg_trickle.shadow_catchup_cutover_rows` | `10000` | Pending CDC row threshold (when not held back) to transition from Phase 3 → Phase 3.5/4. |
| `pg_trickle.shadow_max_build_duration_s` | `1800` (30 min) | Hard ceiling on total build elapsed time (bounds `GlobalVisState` xmin horizon & live freshness lag). |
| `pg_trickle.shadow_max_pin_buffer_bytes` | `2147483648` (2 GB) | Hard ceiling on pinned source change-buffer growth during a build. |
| `pg_trickle.shadow_min_disk_headroom_factor` | `2.5` | Required free space multiplier of live relation size (accounts for shadow heap + indexes + sort temp + diff staging + pinned CDC + WAL + retired table). |
| `pg_trickle.shadow_max_concurrent_builds` | `1` | Per-database concurrency cap on simultaneous shadow FULL builds. |
| `pg_trickle.shadow_max_pending_retirements` | `1` | Maximum un-dropped `RETIRED_PENDING_DROP` generations per stream table before blocking new builds. |
| `pg_trickle.shadow_max_diff_rows` | `5000000` | Safety cap on Phase 3.5 downstream diff staging volume. |

### 6.6 Durable Ownership, Crash Recovery & Cancellation

1. **Liveness via session advisory lock (no PID-reuse races)**:
   - The Builder BGW holds `pg_try_advisory_lock(SHADOW_BUILD_LOCK_NS, build_id)` for its entire lifetime.
   - Both startup recovery (`recover_from_crash` in `src/scheduler/mod.rs:944`) and the periodic scheduler reaper (`scheduler_loop.rs`) scan `pgt_shadow_builds WHERE state NOT IN ('COMPLETED', 'ABORTED', 'FAILED')` and attempt `pg_try_advisory_xact_lock(SHADOW_BUILD_LOCK_NS, build_id)`.
   - If the lock cannot be acquired, the build is genuinely live; if acquired, the owner is definitively dead (or already exited) and the reaper holds exclusive cleanup ownership (preventing dual-reaper races).
2. **CAS & OID-verified cleanup**:
   - If `state == 'RETIRED_PENDING_DROP'` (cutover already committed): verify `(oid == retired_relid && relname == retired_table_name)` and zero `AccessShareLock` holders, then `DROP TABLE ... RESTRICT` + OID-verified `DROP` of `diff_relid`, CAS state → `COMPLETED`.
   - Otherwise (`PREPARING..CUTOVER` — cutover did **not** commit): CAS state → `ABORTING`, perform OID-verified `DROP TABLE ... RESTRICT` on `shadow_relid` and `diff_relid`, reset `pgt_stream_tables.in_shadow_build = FALSE, shadow_table_name = NULL` (if the stream table row still exists), CAS state → `ABORTED` (`pin_frontier = NULL`, `error_code = 'SHADOW_WORKER_CRASHED'`), and clear any orphaned `ShadowHandoffSlot`.
3. **Cancellation & lifecycle coordination**:
   - `pgtrickle.cancel_shadow_refresh(name TEXT) RETURNS BOOLEAN`: CAS-transitions non-terminal pre-cutover state → `ABORTING` (if Phase 4 already committed `RETIRED_PENDING_DROP`, cancellation returns `false` — no race with publication!), signals `pg_cancel_backend(worker_pid)` / `helper_pid` as a fast wake-up, and lets either the worker or reaper finalize OID-verified cleanup.
   - `pgtrickle.quiesce()` (`src/api/recovery.rs`), `recover_capture_instance()`, `alter_stream_table()`, and `drop_stream_table()` explicitly check for active builds, cancel/drain them, and rely on the non-cascading `pgt_shadow_builds` inventory so dropped stream tables never leak private relations.

---

## 7. Comprehensive Qualification Plan

Every claim in `#1519` must be backed by real runtime evidence — **no synthetic skips, no row-count-only proxies, no assumed EXPLAIN plans**.

### 7.1 Exact Frontier Reference Oracle (No Live-Query Skew)
Under continuous ingestion, comparing `st` against a live `SELECT <defining_query>` compares two different frontiers (`st @ F_cut` vs `sources @ now`), pausing ingestion *after* cutover still allows writes between `F_cut` and the pause, and replaying a commit-ordered mutation log is not automatically equivalent to a trigger-time LSN interval. Every correctness test must therefore:
1. Establish an **independently verifiable reference state at the exact published frontier `F_cut`** — either by (a) using a deterministic writer barrier *before* the final catch-up round so no writes commit above `F_cut` until verification completes (then resuming continuous writes and verifying subsequent differential ticks), or (b) recording exact per-transaction CDC LSN boundaries alongside source images to reconstruct the exact state at `F_cut`.
2. Verify **both** user-visible output columns **and** internal storage invariants: exact V3 `__pgt_row_id` multiset equality, auxiliary columns (`__pgt_count`, aggregate aux columns when Phase 5 enables aggregates), and index probe equivalence.

### 7.2 Tier 1 — Pure Rust Unit Tests (`just test-unit`)
- Eligibility classifier & canonical storage-contract fingerprint comparison (every eligible/ineligible case in §5.1, plus strategy matrix `locked | shadow_preferred | shadow_required | auto`).
- State machine CAS transition table (`ShadowBuildState::can_transition_to`) and handoff transitions (`Idle → Exported → Imported → PinCommitted | Aborted`).
- Baseline-seeded `WriterFences` monotonicity & `HeldBack` vs. convergence classifier (`proposed_bound <= shadow_frontier`).
- Unified retention-pin minimum-LSN math across `frozen_sources`, NULL-frontier consumers, multiple builds, and `SNAPSHOT_FENCING`.

### 7.3 Tier 2 — Mandatory Phase 0 Primitive Proofs & Concurrency / Fault E2E Suites
New Testcontainers E2E suites (`tests/common/mod.rs`) covering all **14 mandatory qualification cases** before enabling the feature:

1. **Phase 0 Primitive Proof Suite (`tests/e2e_shadow_primitives_tests.rs`) — Mandatory before Phase 1 merges**:
   - **Snapshot timing & constant-time WAL boundary**: writer commits *after* source discovery but *before* Phase 1 `SHARE` lock acquisition; verify post-lock `READ COMMITTED` `pg_export_snapshot()` + constant-time `L_0 = pg_current_wal_insert_lsn()` covers every committed CDC row (`row.lsn <= L_0`) with zero buffer scan under `SHARE` and excludes post-release writes (zero data loss, zero double-apply).
   - **Handoff DDL protection**: attempt concurrent `TRUNCATE` / table-rewriting `ALTER TABLE` on a frozen source right after Builder imports `Snap_0` and Helper commits; verify Builder's pre-`Imported` `AccessShareLock` blocks the DDL until Phase 2a finishes.
   - **Handoff failure**: Helper dies *after* Builder imports `Snap_0` but *before* Helper commits `pin_frontier = F_0`; verify Builder never observes `PinCommitted`, aborts Txn 2 cleanly, and leaves zero live corruption.
   - **MVCC publication & cached plans (PO-4)**: test (a) pre-existing untouched `REPEATABLE READ` snapshot accessing target post-cutover (explicitly documenting observed behavior), (b) queued `READ COMMITTED` readers during cutover (zero errors), (c) generic & custom `PREPARE`d statements across cutover and retirement, (d) PL/pgSQL cached plans & open cursors, (e) concurrent multi-table queries, and (f) retirement `DROP` racing with relation resolution.
   - **WAL boundary & crash durability**: verify WAL-logged pin commit under `SHARE` advances LSN strictly past $L_0$, plus postmaster crash test with unlogged CDC buffers (confirming why unlogged buffers remain excluded from v1).

   **Recorded PG 18.7 evidence (2026-12-03):**

   | Proof | Actual observation | Protocol consequence |
   |---|---|---|
   | Bounded `Exported → Imported → PinCommitted` handoff | SQLx and a real two-pgrx-BGW prototype both verified bounded handoffs. The Helper's `READ COMMITTED` discovery preceded a writer commit; the imported Builder saw that row and excluded a later post-fence writer. `pg_export_snapshot()` ran before XID assignment. `SET TRANSACTION SNAPSHOT` failed after a pgrx SPI transaction boundary, while a first-command `ImportSnapshot()` wrapper succeeded through shared-memory/latch acknowledgement. Terminating the Helper after an uncommitted pin insertion rolled back the pin and released locks; Builder aborted. | Require a dedicated first-command Builder transaction wrapper, pre-`Imported` `AccessShareLock NOWAIT`, and bounded waits on both participants. |
   | DDL, 2PC, and queued-lock fencing | A prepared transaction blocked the Helper until `COMMIT PREPARED`; its row was included. `TRUNCATE`, table-rewriting `ALTER`, and a queued `ACCESS EXCLUSIVE` request were witnessed deterministically. The queued DDL case forced Builder `LOCK ... NOWAIT` to fail and allowed DDL to finish after Helper abort. | Keep 2PC retry/abort behavior and pre-`Imported` locks; do not use unbounded Builder relation-lock waits. |
   | Source topology | Post-export `ATTACH PARTITION` and ordinary `ALTER ... INHERIT` both committed after Helper release while Builder held `AccessShareLock`; Builder saw `2` rows instead of the imported topology's `1`. | Reject pre-existing partitioned/inheritance sources and add a persistent `ddl_command_end` guard that rolls back late topology edges throughout the active build. |
   | WAL boundary / crash durability | The pin `INSERT` itself advanced `pg_current_wal_insert_lsn()` past $L_0$ while the writer remained blocked; the writer's trigger row was strictly above $L_0$. After `SIGKILL`/restart, the logged source/pin survived and the unlogged CDC buffer contained zero rows. | Keep pin commits logged; retain `UNLOGGED` buffers as ineligible. |
   | Retention serialization | Six destructive contenders queued on the unified key and observed committed frontier `60`; reverse ordering remained linearizable. A `REPEATABLE READ` contender that waited on the lock still saw its stale pre-lock frontier. | Lock before every retention/frontier query and require a fresh `READ COMMITTED` transaction; advisory exclusion alone does not refresh MVCC. |
   | `REPEATABLE READ` and queued readers | An untouched transaction that froze before shadow insertion saw `0` rows; queued ordinary readers/joins re-resolved to the complete new relation (`new`, join count `2`) without OID errors. A long `READ COMMITTED` statement that acquired its snapshot before shadow insertion but resolved the target later through PL/pgSQL also saw `0`. | Keep the old statement-snapshot caveat; only readers arriving after cutover obtain the complete-new result guarantee. |
   | Cached plans / cursors / retirement | Before cutover custom, generic, and PL/pgSQL plans returned `old`. Immediately after rename they all returned `new`, and still returned `new` after retirement. Open cursors made cutover and retirement `NOWAIT` lock probes fail. A cached-plan execution concurrent with queued retirement completed against the new relation while the `DROP` waited. | Prepared-plan behavior does not require an OID-preserving swap; retain deferred, OID-verified retirement and bounded `NOWAIT`. |
   | Q1 slot accounting and real BGWs | The actual pgrx Helper/Builder pair completed while the ordinary `max_dynamic_refresh_workers` quota was saturated by a long refresh. Under `max_worker_processes=4`, partial registration left only the Helper, which exited cleanly when Builder registration failed. Terminating either peer at `pin_pending` caused the uncommitted pin to roll back and all source locks to release. Direct Helper registration failed cleanly at full physical capacity while the scheduler remained alive. | Use a reserved transient Helper BGW outside the software pool, reject overlapping generations, preflight/register against PostgreSQL's physical capacity, and make every wait bounded by phase and peer liveness. Do not add a permanent per-database fence worker. |
   | CI qualification | `e2e_shadow_primitives_tests` is allocated as an isolated `full_only` PG 18 target; crash/termination/worker-exhaustion cases are marked dedicated and the target is excluded from parallel E2E contention. | Phase 0 remains production-unblocking only after the repository CI run executes this suite successfully. |

   Execution commands: the default isolated full-PG18 suite runs 18 cases with `cargo test --features pg18 --test e2e_shadow_primitives_tests -- --test-threads=1`; the feature-gated BGW slice runs 6 cases with `cargo test --features pg18,phase0-test-hooks --test e2e_shadow_primitives_tests test_q1_ -- --test-threads=1`. Combined feature-enabled verification runs **24/24 locally**. Tracking issue: `#1557` (part of `#1519`).

2. **Correctness & Concurrency Suite (`tests/e2e_shadow_full_correctness_tests.rs`)**:
   - **Continuous concurrent `INSERT`/`UPDATE`/`DELETE`** across every phase with exact frontier reference oracle (§7.1) verifying visible columns + `__pgt_row_id`.
   - **Frontier initialization & 2PC**: Round 1 catch-up encounters an already-active unknown writer and an open 2PC prepared transaction; verify `CatchupResult::HeldBack` (no rewind of `pin_frontier`, no false convergence), then exact convergence after `COMMIT PREPARED` and zero phantoms after `ROLLBACK PREPARED`.
   - **Retention race**: pause GC (`cleanup_change_buffers_by_frontier`) and compaction (`compact_change_buffer`) *after* checking eligibility (or contend on the unified per-source retention lock) while Phase 1 installs `pin_frontier`; verify zero rows `> F_0` are deleted, detached, or compacted even when `st.frontier IS NULL`.
   - **Downstream publication (`silver → gold`)**: downstream consumer advances *while* Phase 3.5 diff is staged; verify fresh `L_pub` stamped at Phase 4 cutover is never skipped by downstream, `gold` continues differentially with zero FULL rebuild, and exact reference oracle passes on both `silver` and `gold`.
   - **Topology mutation**: new downstream consumer is registered *during* Phase 2–3.5; verify Phase 4 detects topology drift and aborts fail-closed rather than silently dropping deltas.
   - **Unrelated-stream non-interference (`#1540`)**: unrelated stream tables continue advancing differentially during Phase 2a `REPEATABLE READ` with zero holdback warnings or `NO_DATA` stalls.

3. **Fault-Injection, Storage Drift & Operational Suite (`tests/e2e_shadow_full_fault_tests.rs`)**:
   - **Storage mutation**: a *supported* B-tree index is created or dropped on `live` during Phase 2; verify Phase 4 canonical storage-contract fingerprint catches the drift and aborts fail-closed (no lost or resurrected index). Also test new views, FKs, ACLs, RLS, `FOR ALL TABLES` / schema publications, and unsupported indexes.
   - **Semantic reinit exclusion (v1) / query consistency (Phase 5)**: verify `needs_reinit = TRUE` is rejected in v1 (Phase 2–4); in Phase 5 verify view/function change before catch-up uses the frozen build-local execution contract consistently across Phases 2 and 3.
   - **Cancellation vs. cutover race**: fire `cancel_shadow_refresh()` concurrently with Phase 4 commit; verify deterministic CAS outcome (either clean rollback to `ABORTED` or clean publication to `RETIRED_PENDING_DROP`, never split-brain).
   - **Crash & rollback matrix**: terminate worker/helper at every phase (`PREPARING` through `RETIRED_PENDING_DROP`) + concurrent `drop_stream_table` (verifying non-cascading `pgt_shadow_builds` inventory cleans up orphaned storage).
   - **Resource exhaustion & non-convergence**: simulate sustained ingestion exceeding catch-up throughput (`SHADOW_CATCHUP_NONCONVERGENT`), `shadow_max_pin_buffer_bytes` breach, `shadow_min_disk_headroom_factor` breach, worker exhaustion, WAL pressure, and stalled synchronous replication (`synchronous_commit = remote_apply` latency).
   - **Retirement overlap**: start a new refresh while an older generation is still in `RETIRED_PENDING_DROP`; verify `shadow_max_pending_retirements` gate blocks overlapping builds until retirement completes.
   - **Upgrade compatibility**: `ALTER EXTENSION pg_trickle UPDATE` from `0.109.0`.

### 7.4 Tier 3 — Original `#1486` Scale Qualification (25M Rows, 11 GB, 61 Columns)

Reproducible benchmark harness under `benchmarks/full-refresh-availability/` modelling the exact `#1486` topology (`erp_sales_a` ~23M rows + `erp_sales_b` ~2M rows, 61 columns, ~11 GB → `silver.umsatzstatistik` `UNION ALL` with reporting B-tree indexes → `gold.umsatz_kunde_monat` `SUM`/`COUNT`):

- **Concurrent workload**: deterministic 1,000–20,000 row batches (both insert-only and mixed `INSERT`/`UPDATE`/`DELETE`), two source writer clients paced at 5 transactions/second total, statement-level CDC, continuous point/range readers on `silver` and `gold`, and one unrelated-table writer at 1 transaction/second. The runner waits for a committed source transaction before each measured refresh and keeps source writes active through shadow catch-up.
- **Required Evidence Artifacts** (Locked FULL vs. Shadow FULL on identical hardware & PG 18.7 settings):
  1. **Availability & disruption breakdown**:
     - Source writer p50 / p99 / max wait on `ShareLock` (Target: Locked ~500 s → Shadow < 100 ms in Phase 1, 0 ms in Phases 2–4).
     - Target reader p50 / p99 / max wait on `AccessExclusiveLock` (Target: Locked ~500 s → Shadow < 50 ms in Phase 4, 0 `READ COMMITTED` reader errors).
     - Separate timings for `snapshot_queue_ms`, `snapshot_hold_ms`, `cutover_queue_ms`, `cutover_hold_ms`, `cutover_commit_ms` (including WAL flush), and cumulative application disruption.
     - Unrelated `other_st` max refresh latency and `silver` live-table staleness window (honest freshness reporting).
  2. **Resource & runtime metrics**:
     - Per-phase wall-clock breakdown, peak disk usage (verifying 2.5× headroom budget), peak pinned `changes_<oid>` bytes/rows, total WAL generated, and post-build autovacuum impact.
  3. **Query plan & exact correctness witnesses**:
     - Actual `EXPLAIN (ANALYZE, BUFFERS)` for Phase 2 bulk load, Phase 3 catch-up delta & apply (confirming index scan on `row_probe_v1(__pgt_row_id)` / `__pgt_row_id` and confirming `#1552` is fixed — zero 25M-row temp copy!), Phase 3.5 diff staging, and first post-cutover differential refresh on `silver` and `gold`.
     - Exact reference-oracle verification (§7.1) on both `silver` (including `__pgt_row_id`) and `gold` immediately after cutover and after 5 subsequent differential cycles.

For controlled 25M trials, both strategies run with the same test-container-only `pg_trickle.shadow_max_build_duration_s=7200` and `pg_trickle.shadow_max_pin_buffer_bytes=17179869184` ceilings. These are not extension-default changes; the default-limit 25M abort is retained as separate evidence below. The harness marks a run `SCALE_QUALIFIED` only at 25M rows with both workloads, a silver size within 15% of 11 GB, 2.5× free-disk headroom before every attempt, successful locked and shadow runs, all exact-frontier checks and five differential cycles passing, and actual `ANALYZE`/buffer plans present for each required phase. Reduced-size runs are smoke evidence only. The raw run directory links the host and Docker hardware capture, every run's PostgreSQL settings, pgbench logs, lifecycle samples, exact frontiers, oracle results, and full server log. Failed or aborted builds remain in the availability denominator.

---

## 8. Narrowed Phased Implementation Roadmap (Independently Reviewable PRs)

Implementation is narrowed to prove PostgreSQL primitives first and solve the `#1486` production shape before expanding to general query shapes and semantic reinitialization. **`full_refresh_strategy` remains `'locked'` by default through Phase 4 qualification**; automatic OID-changing activation requires a separate post-qualification rollout decision.

| Phase / PR | Scope | Primary Files | Explicit Acceptance Criteria |
|---|---|---|---|
| **Prereq (`#1552`)** | **Lazy `stage_bounded_source` in `DeltaStage`** | `src/refresh/delta_stage.rs`, `src/refresh/merge/` | • Skip `stage_bounded_source` whenever DVM delta SQL does not reference `__pgt_bound_<pgt>_<oid>`.<br>• Eliminates `#1552` 25.7M-row copy on `gold.umsatz_kunde_monat` (verified by `EXPLAIN`). |
| **Phase 0 (PR 0) — COMPLETE** | **Prove PostgreSQL 18 Primitives (Mandatory Gate)** | `tests/e2e_shadow_primitives_tests.rs`, `plans/PLAN_FULL_REFRESH_AVAILABILITY.md`, `.github/ci-suites.json` | • PG 18.7 executable proofs cover PO-1, PO-2, PO-3, PO-4, and a real two-BGW Q1 prototype with deterministic lock/latch coordination; no production shadow FULL executor is implemented or activated.<br>• Written evidence and protocol revisions are recorded in §7.3.<br>• The suite is registered in the isolated full-PG18 CI allocation, with a separate feature-gated Phase 0 BGW step. |
| **Phase 1 (PR 1)** | **Durable Lifecycle, Ownership Fencing, Unified Retention Sync & Budgets** | `src/lib.rs`, `sql/` upgrade migration, `src/catalog.rs`, `src/config/scheduler.rs`, `src/refresh/codegen.rs`, `src/cdc/mod.rs`, `src/scheduler/mod.rs` (`recover_from_crash`), `src/scheduler/scheduler_loop.rs`, `src/api/recovery.rs` | • Non-cascading `pgtrickle.pgt_shadow_builds` (fresh + upgrade SQL) with `generation`, `owner_lock_key`, `storage_fingerprint`, `shadow_fingerprint`, `frozen_sources`, `diff_from_frontier`, `diff_to_frontier`.<br>• Unified per-source retention lock across GC, ST-GC, partition detach, compaction, buffer reset, capture repair, and pin registration.<br>• Session-lock liveness, CAS transitions, OID-verified reaper, `cancel_shadow_refresh`, and §6.5 budgets/GUCs.<br>• Unit + E2E tests for retention races, crash recovery, concurrent `drop_stream_table`, and cancellation. |
| **Phase 2 (PR 2)** | **Minimal Same-Query Shadow FULL (Scans, Projections, `UNION ALL`, No Downstreams)** | `src/shmem.rs`, `src/scheduler/dispatch.rs`, `src/api/mod.rs` (`defer_indexes`, extension-owned shadow + Phase 0 DML guard), `src/api/alter.rs` (read-only auth check), `src/refresh/shadow_eligibility.rs`, `src/refresh/shadow_build.rs`, `src/refresh/shadow_catchup.rs`, `src/refresh/shadow_cutover.rs` | • §5.1 eligibility + canonical live `storage_fingerprint` & `shadow_fingerprint` + `locked \| shadow_preferred \| shadow_required \| auto` strategy.<br>• Extension-owned shadow relation with DML guard installed at creation (`OWNER TO <original_owner>` transferred only at cutover).<br>• `READ COMMITTED` Helper ($O(1)$ post-lock `L_0`) + Builder pre-`Imported` `AccessShareLock` + `Exported → Imported → PinCommitted` handoff + `NOWAIT`/short-wait phase-deadline locking.<br>• Baseline-seeded `ShadowCatchupExecutor` with explicit `HeldBack` handling.<br>• Atomic cutover (preserving `_bump_contract_generation` + carrying forward comparable cost samples) + deferred retirement.<br>• Passes all Phase 2 correctness, 2PC, fingerprint-drift, crash, and budget E2E tests. |
| **Phase 3 (PR 3)** | **Deferred Downstream ST Propagation (`silver → gold`) & Operator API** | `src/refresh/shadow_cutover.rs`, `src/refresh/codegen.rs`, `src/api/mod.rs` (upstream `FOR SHARE` on downstream registration/removal), `src/api/alter.rs`, `src/api/refresh_ops.rs`, `docs/SQL_REFERENCE.md`, `docs/ARCHITECTURE.md`, `docs/CONFIGURATION.md`, `docs/TROUBLESHOOTING.md` | • Explicit upstream `pgt_stream_tables FOR SHARE` lock in `create_stream_table`, `alter_stream_table_query`, and `drop_stream_table` serializing topology changes against Phase 4 `FOR UPDATE`.<br>• Phase 3.5 LSN-free diff staging (`__pgt_shadow_diff_*`) recording `diff_from_frontier` / `diff_to_frontier` (no extra catch-up after `STAGING_DIFF`); Phase 4 sorted `{self} ∪ downstreams` locking, frontier/topology assertion, `set_sync_commit_for_buffer`, `validate_st_change_buffer`, fresh `L_pub` stamp, and `pgt_dependencies.source_relid` migration.<br>• Exposes `start_shadow_full_refresh()`, `CALL refresh_stream_table_concurrent()`, `cancel_shadow_refresh()`, `shadow_build_status()`.<br>• Passes downstream advancement, topology mutation, and `silver → gold` differential continuity E2E tests. |
| **Phase 4 (PR 4)** | **Original `#1486` 25M-Row Scale Qualification** | `benchmarks/full-refresh-availability/`, `plans/PLAN_FULL_REFRESH_AVAILABILITY.md` (evidence appendix) | • Run full §7.4 25M-row, 11 GB, 61-column `silver → gold` benchmark comparing Locked FULL vs. Shadow FULL.<br>• Publish actual `EXPLAIN (ANALYZE, BUFFERS)`, queue/hold/commit histograms, disk/WAL/pin peaks, and exact reference-oracle witnesses.<br>• Keep `full_refresh_strategy = 'locked'` as default pending explicit OID-compatibility rollout decision. |
| **Phase 5 (Follow-on PRs)** | **Expand Eligibility & Identity Model** | `src/refresh/shadow_*.rs`, `src/lib.rs`, `src/catalog.rs` | • Extend eligibility to joins, aggregates (with auxiliary-column oracle verification), and frozen-contract semantic `needs_reinit`.<br>• Separate `semantic_generation` / `storage_generation` / `cost_model_generation` cleanly.<br>• Evaluate partitioned targets, tablespace/ACL/comment cloning, WAL CDC mode, and post-qualification default activation. |

---

## 9. Remaining Open Questions & Decisions

1. **Q1 — Helper Execution Host & Worker Slot Budget — RESOLVED (Phase 0):**
   - **Decision:** use a **reserved transient Helper BGW slot** outside the normal `max_dynamic_refresh_workers` pool. Do **not** add a permanently running fence worker per database, because that consumes one global `max_worker_processes` slot even when no shadow build is active. The Helper launch never runs in the per-database coordinator loop.
   - The reserved slot is only immune to the extension's software worker cap, not to PostgreSQL's physical `max_worker_processes`. Phase 1 preflight must reserve its separate capacity, reject overlapping generations, bound every shared-state wait by peer PID liveness, and cleanly abort a partially registered pair. Helper/Builder spawn failure must cancel or defer before `PinCommitted`, and metrics must distinguish extension-cap exhaustion from PostgreSQL spawn failure.
   - **PG 18.7 evidence:** a real two-pgrx-BGW Helper/Builder handoff completed while the ordinary refresh quota was saturated, proving the reserved path is independent of `max_dynamic_refresh_workers`. With `max_worker_processes=4`, only one transient refresh BGW fit; the next registration failed cleanly (`Worker spawn failed`), and direct Phase 0 Helper registration also failed cleanly while the scheduler remained alive. A Helper therefore cannot be assumed available merely because the extension's software cap reports spare capacity.
   - The Builder prototype could not use pgrx's `BackgroundWorker::transaction()` around `SET TRANSACTION SNAPSHOT`; it observed `SET TRANSACTION SNAPSHOT must be called before any query`. Phase 1 needs a safe wrapper that starts the transaction and calls PostgreSQL `ImportSnapshot()` before the Builder's first SPI command.
2. **Q2 — Cost-Evidence Carry-Forward vs. Three-Identity Generation Model (resolve in Phase 2 / Phase 5):**
   - **Decision for v1 (Phase 2)**: Do **not** suppress `_bump_contract_generation()` with a GUC; physical `pgt_relid` replacement legitimately bumps `contract_generation`. Instead, explicitly carry forward compatible cost-model history samples across semantics-preserving shadow FULL swaps so `#1516` cost evidence is preserved safely.
   - **Follow-on (Phase 5)**: Refactor `contract_generation` into distinct `semantic_generation`, `storage_generation`, and `cost_model_generation` columns.
3. **Q3 — Phase 3.5 Downstream Diff Staging Strategy at 25M-Row Scale (benchmark in Phase 3 / Phase 4):**
   - Benchmark `shadow ⊖ live` on 25M rows (61 columns) comparing `capture_diff_to_table`'s window query vs. hash-partitioned / `EXCEPT ALL` / `__pgt_row_id` anti-join + image comparison, and evaluate whether a verified same-query elective shadow FULL (where `live` is provably uncorrupted at $F_{\text{old}}$) can safely derive downstream diffs directly from the applied catch-up window $(F_{\text{old}}, F_{\text{cut}}]$ vs. full relation comparison (never skipping full comparison when drift repair or missing frontier triggered the rebuild).
4. **Q4 — Manual Invocation Ergonomics (confirm in Phase 3):**
   - Expose `pgtrickle.start_shadow_full_refresh(name) RETURNS BIGINT` (returns `build_id`, works inside scripts/poolers) plus a synchronous `PROCEDURE pgtrickle.refresh_stream_table_concurrent(name)` that enqueues a dynamic BGW build and polls until terminal state, keeping `refresh_stream_table(name)` 100% compatible with explicit transaction blocks.
5. **Q5 — Post-v1 Research: OID-Preserving Physical Swap (`P3`) for Catalog Dependents:**
   - PG 18.7 Phase 0 proved that custom/generic `PREPARE`d statements and PL/pgSQL cached plans re-plan transparently across P1's rename, so prepared plans do not motivate P3. Only if demand requires catalog-OID dependents such as views, FKs, composite types, or logical-publication bindings, evaluate in a separate RFC whether PostgreSQL 18/19 permits a safe OID-preserving swap without `reindex_relation()` inside `ACCESS EXCLUSIVE` and without fragile `relfilenode` / `attisdropped` catalog surgery.

### Harness run 20261206T120702Z-13129 (2026-12-06T12:07:02.640536+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `0` bytes.
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['ERROR']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['ERROR']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T120702Z-13129`](../benchmarks/full-refresh-availability/results/20261206T120702Z-13129).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | ERROR | n/a | n/a | n/a | failed/missing | silver 0/gold 0 | n/a |
- `insert/locked` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: n/a; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 0 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a.
| insert | shadow | ERROR | n/a | n/a | n/a | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: n/a; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 0 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a.
- Shadow attempt `2`: `missing`; build `not created`; error `none recorded`; details: ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

## Issue #1612 — bounded Shadow FULL catch-up preparation (2026-12-08)

**Status: qualification not run; no pass claimed.** Issue [#1612](https://github.com/trickle-labs/pg-trickle/issues/1612) remains open and linked to #1561. This change prepares a bounded experiment only. Production `full_refresh_strategy` stays `locked`; no eligibility changed.

### Source-grounded diagnosis

Observed in [run-2 insert shadow](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-2-insert-shadow/summary.json), [shadow build record](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-2-insert-shadow/shadow-builds.json), [server plans](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/postgres-server.log.gz), and [resource samples](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-2-insert-shadow/resource-samples.tsv.gz):

- The original #1486 shape was used: 25M rows, 61 columns, 92:8 sources, wide computed `UNION ALL` silver, reporting indexes, deferred gold `SUM`/`COUNT`, and unrelated stream. PostgreSQL was 18.7 on the 10-CPU/8-GiB container. The effective round limit was 10; no-progress was 3, cutover threshold 10,000 rows, build budget 7,200 seconds, and pin budget 16 GiB.
- The build reached all ten progressing rounds and failed specifically with `SHADOW_CATCHUP_NONCONVERGENT` after 3,450,494 ms (57.5 minutes). It had about 3,749 seconds of nominal build budget left. Peak pin sample was 5,846,392,832 bytes, below 16 GiB. Two HeldBack observations were transient; later rounds advanced, and the no-progress limit was not exhausted.
- `last_catchup_rows=87000` is applied target delta cardinality, not residual backlog. The `EXPLAIN` CDC-stage row counts were 6,115,002; 3,849,000; 2,466,000; 1,613,000; 1,072,000; 823,000; 548,000; 296,000; 153,000; and 87,000. These are input rows for each processed CDC window, not remaining rows above the frontier.
- The existing pending probe is bounded by `cutover_threshold + 1`; every non-converged round only establishes `pending > 10,000`. Its saturated result is a lower bound, not an exact count. The failed run did not record an exact residual-backlog trend or incoming writer rate by round. Shrinking window inputs are consistent with declining backlog, but do not establish it because writers continue generating CDC between rounds. The prepared harness estimates incoming CDC events per round from successful pgbench writer transactions, the logged round interval, and configured batch sizes; mixed transactions account for the UPDATE's two CDC images and the DELETE's one. This remains a workload estimate, not an exact CDC backlog delta.
- `INSERT INTO pg_temp.__pgt_delta_*` (DVM evaluation plus delta materialization) took about 438,112 ms in round 1 and 3,655 ms in round 10. Its temp writes were 984,442 blocks in round 1 and 2,554,655 blocks cumulatively across ten rounds (8 KiB blocks; about 19.49 GiB cumulative writes, not peak disk use). First-round temp reads were about 983,431 blocks. CDC staging was seconds, not minutes. Shadow target apply took about 257,374 ms in round 1 and 3,253 ms in round 10. Plans used the row-identity index in all ten rounds. There is no evidence yet of a missing row-ID index or a full relation scan as the primary cause.
- The retained first-round plan narrows the DVM cost: the staged CDC scan estimated 6,113,761 rows and produced 6,115,002, while the outer nested loop estimated 1,000 and produced 6,115,002; downstream `WindowAgg` nodes estimated 94 and produced 6,115,002. A wide external merge sort used 3,783,072 kB of disk; that statement read 983,431 and wrote 984,442 temp blocks. The plan also shows a `generate_series` Function Scan called 6,115,002 times, returning one row per call; the plan does not isolate that node's wall-time contribution. This is evidence of cardinality-estimation loss and spill after CDC staging, not evidence that `ANALYZE` of the staged CDC table failed. Reducing this spill is the first algorithmic investigation if the 20-round trial exhausts its time budget; compare the generated image-weight/dedup query shape and sort width using newly captured actual plans before changing DVM semantics.
- Existing telemetry distinguished the round-limit error, `last_catchup_rows`, frontier, and resource samples, but did not separate CDC input from applied output, record exact per-round phase timings, or expose the bounded pending value. The pin check was at round start and duration checks at round boundaries; neither interrupted expensive DVM/materialization/application work. A final converging round was allowed to succeed before the round-limit check, but build and pin budgets were not rechecked after the expensive round.
- Mixed shadow was **not started** in the latest run. The mixed locked FULL completed, but the operator stopped the run during exact-oracle construction; its summary remains `ABORTED` and carries no published latency percentiles or correctness result. Its raw pgbench transaction files are empty. A separate mixed locked pass used seed 1561, not the required mixed seed 1662. The successful insert locked arm used seed 1561 and passed exact-frontier plus five-cycle checks on the same host, but its saved setting was 10 rounds; it cannot serve as the matched control for this 20-round PostgreSQL profile. A previous 100K deferred topology recorded zero #1552 bounded-source temp-copy calls; no completed 25M shadow attempt reached the actual silver-to-gold diff stage, so that topology remains unqualified.

Unknowns remain: whether 20 rounds will converge; actual residual CDC backlog by round and exact incoming CDC rate; memory peak; per-round WAL; per-phase temp I/O and disk peak; cutover and downstream diff-stage costs on 25M; and exact shadow correctness at cutover and after five cycles. The artifacts above do not answer those questions.

The database preflight now executes the production `frontier_source_cte` against a synthetic 61-column CDC buffer before loading qualification data. Its exact multiset check covers unchanged rows, first-event INSERT/UPDATE/DELETE behavior, repeated updates, delete/reinsert, and a CDC event at the frontier boundary. The artifact `frontier-oracle-preflight.json` records the case list and zero-difference result. This strengthens the oracle-construction check; it is not evidence of shadow cutover correctness.

### Intervention and instrumentation

The qualification container sets `pg_trickle.shadow_max_catchup_rounds=20` for both strategy arms, leaving the product default at 10. The runner verifies the initial default is `locked`, applies `locked` to controls and `shadow_required` to shadow arms with `ALTER SYSTEM`/reload, verifies each active setting, and restores `locked`. `SHADOW_CATCHUP_START` records effective worker limits and the baseline frontier timestamp; the harness requires the worker to report 20 for a shadow arm. Each round event records attempt and progress round numbers, outcome, writer-fenced frontiers, CDC input estimate, materialized delta rows, applied rows, the saturated pending probe, HeldBack count, pin bytes, remaining time/round budgets, and stage timings. The CDC input count is explicitly an `ANALYZE` statistics estimate; actual plan rows and temp blocks remain available from `auto_explain`. The harness correlates round log timestamps with successful pgbench writer transactions to estimate incoming CDC events (the mixed UPDATE yields two images and DELETE one), and divides each CDC input estimate by the interval between applied frontiers and by that round's execution time. Those workload-based estimates help compare arrival and catch-up throughput but are not exact residual-backlog deltas. If the post-round duration or pin check fails, `SHADOW_CATCHUP_ABORT` records the reason, remaining budgets, and phase timings before the transaction rolls back. No unbounded backlog scan was added.

HeldBack round events mark the pending probe as unsampled (`pending_probe_sampled=false`, value `-1`); the runner rejects shadow evidence unless every round has a valid sampled or unsampled marker. The round handler now rechecks duration and pin budgets after expensive apply work and before transitioning to diff staging. Round exhaustion still aborts only a non-converged round; convergence on the final allowed round remains valid. The harness verifies the previous profile's `shadow_max_concurrent_builds=1` setting in addition to enforcing one attempt at a time. Tests cover progress through round 19 under a 20-round bound, non-convergence at 20, final-round convergence, and the independent duration, pin, and HeldBack limits. Existing E2E coverage exercises held open writers and prepared transactions, mixed DML with exact row-ID oracles, and the `locked` default; cancellation now also asserts the live rows and table OID survive, the pin clears, private relations are dropped, and shadow metadata resets.

Structured abort events now cover duration and pin limits, catch-up round exhaustion, HeldBack exhaustion, and worker interruption. Each includes the reason code, elapsed and remaining duration, measured pin bytes and remaining pin budget, remaining round/no-progress budgets, and available phase metrics. The pre-round timeout uses the last measured pin size; the runner's periodic pin and disk watchdogs remain the external bounds during long operations.

The scheduler's CDC buffer-size probe now uses a 100 ms `lock_timeout` inside a rollback-only subtransaction. That bounds waits on relations opened by `pg_total_relation_size` and restores the caller's timeout before the rest of the scheduler tick. If the probe cannot complete, it keeps the existing `None` behavior, which admits ordinary refresh work so buffers can continue draining. A local E2E fixture that locked the whole CDC buffer also blocked normal CDC polling, so it did not isolate the size probe and was removed; this does not establish #1605's unrelated-stream acceptance criterion. The #1605 incident's exact relation mapping and scheduler progress under its locked FULL topology still need direct verification during a focused controlled test or the next qualification preflight.

The harness now gates each 25M arm on availability evidence as well as correctness and resource evidence. Locked controls must show source-writer and silver-reader waits so they demonstrate the blocking baseline. A shadow arm passes the existing source-writer zero-wait target only when no writer wait is sampled or logged, and passes the silver-reader `<50 ms` target only when there is no sampled wait and no `log_lock_waits` event at its configured 50 ms threshold. The 10 Hz sampler and 50 ms server threshold are included in the result; they do not prove literal zero-duration waits below those detection limits. The gate also requires an unrelated `other_st` refresh to complete during the measured FULL, both silver/gold freshness samplers to run, all reader/writer workloads to produce samples, and no pgbench SQL errors. Exact refresh-history rows provide the unrelated stream's maximum refresh duration and maximum completion gap during the measured FULL. These values are reported rather than assigned a new freshness or gap limit. Plan summaries now separate CDC staging, delta materialization, and shadow application; `bounded_source_dvm_plan_records` identifies DVM plans that actually invoke `pgtrickle._bounded_stage_scan`.

The current #1552 optimization is preserved: `DeltaStage::ensure_bounded_sources` stages sources only when generated DVM SQL requires them. No full shadow copy was added. The five-cycle gold gate now checks refresh-history telemetry for every completed gold differential refresh and requires `bounded_sources_staged=0` for this delta-only SUM/COUNT consumer, alongside zero `__pgt_bound_*` temp-copy calls. Missing telemetry fails the gate. The failed 25M insert run stopped before downstream diff staging, so the next successful run must capture that actual stage and the gold differential refresh.

### Configuration versus algorithm changes

| Candidate | Expected benefit | Cost / risk | Evidence and order |
|---|---|---|---|
| Qualification-only round limit 10 → 20 | Allows more bounded opportunities to converge while writers continue | Adds at most ten windows; existing 7,200-second and 16-GiB limits still apply; no frontier or DML semantics change | Lowest complexity and correctness risk; first experiment |
| Reduce DVM materialization spill | Likely best performance gain if a 20-round attempt still times out | Requires plan-based query/memory work; changing DVM staging can affect semantics and disk use | Strongest observed bottleneck: 438 s, 7.51 GiB temp writes, and a 94-to-6.115M row estimate miss before a wide external sort in round 1; compare generated query shapes and fresh plans before changing DVM |
| Improve shadow apply/row-ID probes | Could reduce indexed target mutation cost | Moderate implementation cost; correctness risk around MERGE/identity contracts | Apply was expensive but used the row-ID index; inspect complete plans before changing it |
| Reduce SQL generation/planning overhead | Could save per-round overhead | Low semantic risk, but may have little impact | Not timed separately before this change; defer unless new phase timings show material cost |

Do not implement adaptive batching, insert-only fast paths, raw-WAL frontier changes, or a catch-up algorithm rewrite without evidence and correctness coverage.

### Prepared, unexecuted 25M procedure

A read-only preflight on 2026-12-09 found no running qualification container in the local Docker daemon (the listed containers were exited Testcontainers jobs), no `pgtrickle-ffavail-data-*` temp directory, and no #1612 ledger. Local process enumeration was unavailable because the macOS `sysmon` service was absent. GitHub #1605 remains open and its last issue body says a 25M attempt was in progress at capture; the local raw summary for that attempt records it as operator-aborted. This does not prove that no owner-run job is active on another host. Reconcile with the work owner and recheck the host, Docker containers, temp directories, and coordinator ledger immediately before execution. Before execution, run both self-checks, confirm no other qualification is active, build the intended extension image from the exact candidate worktree, record commit/source-diff/image identity, and verify the disk preflight. The coordinator repeats its disk-guard check and the harness check before image build. Before PostgreSQL starts, the runner requires free space for 2.5x the largest silver size accepted by the 11 GB ±15% scale gate. It starts two-second host free-space samples before the initial dataset and reporting-index construction, then sets the threshold to 2.5x the measured silver size before refresh. The coordinator cancels the process group if sampled free space falls below the current reserve or a sample is more than 25 seconds old. The runner enforces a single fixed container name, explicit 10-CPU/8-GiB limits, a maximum 7,200-second shadow timeout, and a 10-second external pin poll; PostgreSQL retains its boundary checks. The external shadow watcher also cancels if pin size exceeds 16 GiB or status/pin monitoring fails. PostgreSQL does not interrupt an expensive operation as soon as the time budget expires; the runner's 7,200-second watchdog cancels the build externally. Do not run `run.py` directly for a 25M arm because it bypasses the aggregate and disk watchdogs.

The coordinator's pass gate requires the recorded pre-container reserve, a host-disk sample timestamped inside dataset/index setup, the setup-time headroom record, the two-second sampler setting, and the measured pre-refresh reserve; missing or inconsistent disk evidence fails the arm. A 25M runner invocation also requires the coordinator's matching attempt ID, preventing accidental bypass of the aggregate and disk watchdogs. Each coordinator invocation archives its exact script with a SHA256 beside the aggregate ledger and links it from the published summary, preserving the staged execution procedure used for that evidence.

Final local recheck after the bounded E2E runs found no running Docker containers. GitHub #1605 is still open with no comments; its body still reports the 2026-12-07 run as active at evidence capture, while local `20261207T200855Z-15728/summary.json` records that insert/locked attempt as `ABORTED`. Local process inspection remains unavailable, so the owner must still reconcile any work running outside this Docker daemon before qualification.

The executable, unrun coordinator command is `python3 benchmarks/full-refresh-availability/qualify-25m-1612.py`. It runs self-check and image build within the aggregate deadline, then executes the staged arms below. The old insert locked result used 10 catch-up rounds in `pg_settings`, while the experimental profile requires 20. The locked path does not read this GUC, but the setting differs, so a matched insert locked control is included as the fourth arm. The prior mixed locked pass used seed 1561 instead of 1662, and the seed-1662 mixed locked attempt was aborted before measurements; a matched mixed locked control is also required. The persistent ledger refuses a second automatic sequence.

The commands below are the coordinator's child commands. Run the coordinator itself; direct `run.py` invocation bypasses aggregate and disk watchdogs.

1. Run insert-only with `shadow_required`, 20 rounds, seed 1561:
   `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode insert --strategy shadow --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200`
2. Only if that arm passes all correctness, availability, resource, and plan criteria, run mixed shadow with seed 1662:
   `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode mixed --strategy shadow --seed 1662 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200`
3. If mixed shadow passes, run the mixed locked control with seed 1662:
   `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode mixed --strategy locked --seed 1662 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200`
4. Run the matched insert locked control with seed 1561. The saved insert locked result used 10 catch-up rounds, so it does not prove exact PostgreSQL configuration parity with the 20-round experimental profile even though locked FULL does not read this GUC:
   `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode insert --strategy locked --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200`

Hard limits: four new full-scale attempts maximum, one active attempt, 10 CPUs, 8 GiB RAM, 7,200 seconds per shadow build, 16 GiB retained CDC, the existing 2.5x free-space reserve, and 12 hours aggregate wall time including setup, verification, and cleanup. The `qualify-25m-1612.py` coordinator enforces the 12-hour deadline, attempt sequence/count, fixed container guard, disk reserve watchdog, and one active container; its ledger prevents a second automatic run and its summary records every failed, aborted, incomplete, or deferred arm. The sequence uses at most four attempts: insert shadow, mixed shadow, mixed locked, and matched insert locked. Later arms are marked deferred after a failed gate. No automatic retries or round-limit escalation. All launched unsuccessful attempts remain in the availability denominator. The operator cancellation command and cleanup procedure are in the [harness README](../benchmarks/full-refresh-availability/README.md#prepared-25m-execution-order).

Acceptance remains the existing #1561 contract: writer/reader blocking, reader correctness, unrelated-stream progress, staleness, and resource budgets; exact frontier-aligned silver contents including identities; gold aggregate state at its published frontier; immediate oracle plus at least five differential cycles; no downstream FULL masking; and no leaked pins/private storage. Do not pause writers to manufacture convergence.

Decision gates: (1) converges within 20 and passes all criteria—qualify only this explicit experimental profile and retain `locked` default; (2) converges but costs exceed acceptance—investigate algorithmic efficiency; (3) backlog decreases but time expires—reduce per-round cost; (4) backlog is stable or grows—compare catch-up throughput to incoming CDC; (5) pin limit is reached—investigate retention/storage; (6) HeldBack limit is reached—investigate writer-fencing and transaction behavior; (7) any correctness violation—stop and investigate. Do not jump from 20 to 40, 50, or 100.

This preparation is not a qualification result and does not close #1612 or #1561.

### Interrupted full-scale run 20261207T182257Z-72183 (2026-12-07)

- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; runner SHA256: `1a051c60054d59431244897bb13c34d14cc67c20a93445619ef61f5632a7eeef`; source-diff SHA256: `37fc1b9f8957fdc172905f3ed16a9297ca9f80408f2daa7c936e0a444e381598`; PostgreSQL 18.7; default strategy `locked`.
- Hardware: macOS 27.2.1 ARM64; 10 logical CPUs; 34,359,738,368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8,319,438,848 RAM bytes). [Hardware/configuration capture](../benchmarks/full-refresh-availability/results/20261207T182257Z-72183/hardware.json).
- Outcome: **ABORTED — failed locked insert arm**. The 25M setup completed and the locked FULL was active for 12m45s before interruption at 18:54:42 UTC. The refresh did not return; no cutover oracle or differential cycles ran. The other three arms were not started. [Interruption record](../benchmarks/full-refresh-availability/results/20261207T182257Z-72183/interrupted-attempt.json).
- Evidence of scheduler stall: during the locked FULL, `pg_trickle_scheduler` waited on a transaction ID held by `ffavail-locked-full`. Its blocked statement was `RefreshRecord::settle_visibility_timestamps()` updating `pgt_refresh_history` tuple `(3,32)` (refresh 82, unrelated stream pgt_id 3). At the last observation, 213,692 lock samples included 32,901 queued-lock samples, retention pins were zero, and the unrelated stream had completed 80 refreshes, last at 18:41:22.406319 UTC. No later unrelated refresh completed while the FULL remained active.
- Follow-up: [#1603](https://github.com/trickle-labs/pg-trickle/issues/1603), linked to #1561 and related to [#1602](https://github.com/trickle-labs/pg-trickle/issues/1602). The shared history settlement is moved out of refresh transactions and remains in periodic scheduler maintenance.
- The PostgreSQL server log and pgbench logs are retained under the raw artifact directory. The interruption happened before lock/resource tables could be exported, so this arm has no latency percentiles and is counted as an aborted locked attempt, not excluded.

This run is recorded as aborted and not qualifying. The follow-up defect must be verified at full scale before qualification can pass.

### Interrupted 25M attempt 20261207T162625Z-43183 (insert/locked)

- Dataset: `25,000,000` rows; workload: `insert`; seed: `1561`; commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `ee42780b43acf2668c13eecdb55e1e7a82ee76e116471ea15de07aac830303f5`; runner SHA256: `5bfd53051fad5fb412854abb4d1c38924ddd96b20e31bc285c03bb0ad8a1fc01`.
- Hardware: [hardware capture](../benchmarks/full-refresh-availability/results/20261207T162625Z-43183/hardware.json). PostgreSQL settings were not captured before interruption; the [reproduction command](../benchmarks/full-refresh-availability/results/20261207T162625Z-43183/command.txt) is retained. Rebuilt image ID: `sha256:52939914fa8948532fb0c629aac49451cb59c647714b7b0886168120ba2abc1a`.
- Reproduction command: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- At `2026-12-07T16:57:01.765608Z`, `pg_trickle_scheduler` was waiting on `Lock / transactionid`, blocked by the active `ffavail-locked-full` transaction. The retirement queue was empty (`0`), showing the wait occurred before checking for cleanup work. The locked refresh began at `16:43:53.910132Z`; it was stopped before completion after the wait was confirmed.
- This is one aborted locked attempt in the availability denominator (`completed=0`, `passed=0`, outcome `ABORTED`). No shadow arm started in this interrupted run. Raw measurements remain under [`run-1-insert-locked/pgbench`](../benchmarks/full-refresh-availability/results/20261207T162625Z-43183/run-1-insert-locked/pgbench); the lock snapshot and interruption metadata are in [aborted-attempt.json](../benchmarks/full-refresh-availability/results/20261207T162625Z-43183/run-1-insert-locked/aborted-attempt.json). The aborted attempt is excluded from qualification claims and remains in the denominator.
- Follow-up [#1602](https://github.com/trickle-labs/pg-trickle/issues/1602) records the scheduler-progress defect. The fix is being verified before the paired 25M rerun.

### Preflight failure 20261207T162317Z-40240

The rebuilt image launched, but the database-level exact-comparator self-check
found that the user-column diagnostic counted rows missing by identity
(`3/2/3` observed instead of `3/2/1`). No dataset or strategy arm started.
The comparator was corrected; this preflight is preserved separately from the
availability denominator because no FULL refresh or shadow build was
attempted. Raw metadata and the image ID are in
[`preflight.json`](../benchmarks/full-refresh-availability/results/20261207T162317Z-40240/preflight.json).

## Phase 4 evidence review — 2026-12-07

**Qualification remains INCOMPLETE.** Both 25M shadow attempts are aborted and stay in the availability denominator. The 25M insert locked attempt completed its exact-frontier checks and five differential cycles; the mixed locked attempt failed availability because the unrelated stream made no progress during its FULL refresh. Neither result qualifies shadow FULL at production scale. Keep the default `full_refresh_strategy=locked`; no eligibility was expanded.

### Corrected plan classification

The initial per-run summaries used broader plan matching: control queries were counted as locked FULL work, and CDC publication could be counted as shadow catch-up. The retained server logs have been reprocessed with the current relation-aware classifier and the captured stream IDs and phase windows. This correction changes only plan classification, not measured latency, run outcomes, or the availability denominator. Each linked `plan-evidence-review.json` records the parser SHA256, raw-log SHA256, phase windows, actual `ANALYZE`/`BUFFERS` plan counts, and representative query text.

| Attempt | Actual analyzed plans in the FULL phase | Actual analyzed plans in later differential cycles | Result |
|---|---|---|---|
| [25M insert locked](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-1-insert-locked/plan-evidence-review.json) | 1 target silver INSERT | 16 silver, 9 gold | PASS; exact oracle and five cycles passed |
| [25M mixed locked](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-3-mixed-locked/plan-evidence-review.json) | 1 target silver INSERT | 18 silver, 10 gold | FAIL; no unrelated-stream refresh during the FULL window |
| [25M insert shadow](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-2-insert-shadow/plan-evidence-review.json) | 1 shadow bulk INSERT | No catch-up, diff staging, cutover, or later cycles | ABORTED at the 7,200-second ceiling |
| [25M mixed shadow](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-4-mixed-shadow/plan-evidence-review.json) | 1 shadow bulk INSERT | No catch-up, diff staging, cutover, or later cycles | ABORTED at the 7,200-second ceiling |
| [100K mixed shadow, completed](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-4-mixed-shadow/plan-evidence-review.json) | 1 shadow bulk INSERT, 2 downstream diff-stage plans, 0 catch-up rows | 20 silver, 5 gold | Reduced-scale only; exact oracle and five cycles passed; #1552 bounded-temp-copy delta was 0 |
| [100K insert shadow, catch-up held back](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768/run-2-insert-shadow/plan-evidence-review.json) | 1 shadow bulk INSERT, 3 catch-up plans | No diff staging, cutover, or later cycles | FAILED after 515,182 ms; 35,002 last catch-up rows and three no-progress rounds |

The 100K catch-up failure is a separate, post-#1597-fix run (`seed=1561`, fixed 1,000-row batches). The analyzed catch-up plan took 503,159 ms while the build was held back; the exact failure is `SHADOW_CATCHUP_HELDBACK`. This is corroborating performance evidence for the open [#1601 follow-up](https://github.com/trickle-labs/pg-trickle/issues/1601), not a production-scale result and not a root-cause diagnosis. It did not cut over, so no post-cutover oracle or five-cycle check was possible. Its attempted shadow build remains counted as a failure.

The 25M control runs and the completed 100K shadow run exercised the deferred silver-to-gold `SUM`/`COUNT` topology from #1552. Their captured bounded-temp-copy call deltas were zero. The completed 100K shadow run proves the diff-staging and later DVM plan capture works on a reduced dataset; it does not satisfy 25M qualification.

### Scheduler availability regression

The 25M mixed locked run exposed a scheduler wait that prevented unrelated streams from progressing. The capture-worker identity check now skips its heartbeat UPDATE on the scheduler gate, avoiding that transaction-ID wait while preserving heartbeat updates on recovery paths. The focused E2E regression `test_scheduler_progresses_while_capture_heartbeat_is_locked` passed (1 passed, 0 failed); follow-up [#1597 is closed](https://github.com/trickle-labs/pg-trickle/issues/1597). The fix was not replayed at 25M, so the 25M availability result remains failed and unchanged in the denominator.

### Qualification boundary

The full-scale run used commit `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce` plus the recorded local source diff; raw measurements, PostgreSQL settings, hardware capture, image ID, seed, and commands remain linked in the run records above. The post-fix 100K catch-up attempt used the same base commit with its distinct source-diff hash in its run record. The 1M and 5M sizes are supported by the harness but were not run. Resolve #1601, rerun both 25M workloads on the fixed candidate, capture all required phase plans, and pass exact-frontier checks immediately after cutover and after at least five differential cycles before marking #1561 qualified.

### Harness run 20261206T171043Z-72675 — interrupted full-scale attempt

- Requested dataset: 25M rows; modes: insert and mixed; seed: `1561`; only the insert pair completed far enough to record outcomes. Mixed mode was not started.
- Candidate commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; PostgreSQL 18.7; 10 logical CPUs; Docker 10 CPUs / 8.32 GB memory; silver relation size `11,714,961,408` bytes. Hardware: [`hardware.json`](../benchmarks/full-refresh-availability/results/20261206T171043Z-72675/hardware.json). PG settings: [`locked`](../benchmarks/full-refresh-availability/results/20261206T171043Z-72675/run-1-insert-locked/pg-settings.json), [`shadow`](../benchmarks/full-refresh-availability/results/20261206T171043Z-72675/run-2-insert-shadow/pg-settings.json).
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Outcome: **INCOMPLETE**. The availability denominator includes both insert attempts: locked `1/1` completed, `0/1` full passes (`FAIL`); shadow `0/1` completed, `0/1` full passes (`FAIL`). The raw run summary is [`partial-run-summary.json`](../benchmarks/full-refresh-availability/results/20261206T171043Z-72675/partial-run-summary.json); all raw logs and samples are retained in [`20261206T171043Z-72675`](../benchmarks/full-refresh-availability/results/20261206T171043Z-72675).

| Mode | Strategy | FULL result | Exact frontier | Subsequent differential cycles | Shadow lifecycle |
|---|---|---:|---|---|---|
| insert | locked | Completed in `2,563,436 ms` including `1,073 ms` commit | Passed for all silver columns and row IDs; gold output, row IDs, and five internal aggregate-state columns had zero differences | Failed before five cycles: `alter_stream_table(... refresh_mode => 'DIFFERENTIAL')` timed out at the old runner's 3,600-second limit during its required implicit FULL | n/a |
| insert | shadow | Failed after `26.75 min` | Not applicable: no cutover; the old runner's follow-on oracle was interrupted and is not counted | Not applicable: no cutover | `SHADOW_PIN_BUFFER_EXCEEDED`, `3,254,026,240` bytes pinned against the configured `2,147,483,648` byte limit. Snapshot queue/hold `49/22 ms`; bulk `961,534 ms`; index build `643,562 ms`; catch-up, diff staging, and cutover were not reached. |

During the shadow attempt, writer latency was p50/p95/p99/max `92.707/535.161/978.039/3,194.532 ms`; silver reader `1,964.327/5,019.545/6,792.364/9,405.376 ms`; gold reader `2.991/6.877/11.912/513.216 ms`; unrelated writer `11.362/25.674/87.084/347.597 ms`. Sampled lock wait/hold events were zero before failure. Peak change-buffer relation size was `3,241,517,056` bytes, peak pinned rows `7,705,000`, WAL generated `26,344,305,537` bytes, peak database plus WAL `42,660,189,887` bytes, and the unrelated stream completed 374 refreshes. One actual `EXPLAIN (ANALYZE, BUFFERS)` plan was captured for bulk construction; no catch-up or diff-staging plans exist because those phases did not run. The exact build error, plan log, lifecycle samples, and per-transaction logs are in the raw shadow directory.

The locked five-cycle attempt used the original 3,600-second runner timeout. The current runner now allows 7,200 seconds for the implicit FULL during the mode transition, holds the measured streams on a seven-day schedule outside deliberate cycles, separates dependent schedule changes, and skips post-cutover oracles when no cutover occurred. This older run was stopped during its full-width comparison after the shadow build had already failed; that comparison was not a cutover oracle. Its freshness samples are also invalid for comparison because the old runner reused the harness-start timestamp for each sequential dataset. The current runner anchors `MAX(ingested_at)` at each source setup completion. The full-scale result remains **not qualified**: it covers only the insert workload, has no shadow cutover, and has no five-cycle comparison.

This attempt remains in the denominator. The recorded pin-limit failure is the configured fail-closed guard operating as designed, so no product issue was opened from this run alone; it is a measured capacity limit, not a correctness defect.

### Harness run 20261206T120827Z-13256 (2026-12-06T12:08:27.641318+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `55066624` bytes.
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T120827Z-13256`](../benchmarks/full-refresh-availability/results/20261206T120827Z-13256).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | n/a | 0.0 | None | failed/missing | silver 0/gold 0 | n/a |
- `insert/locked` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=0.0/0.0/0.0/0.0; gold reader p50/p95/p99/max=0.0/0.0/0.0/0.0; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: n/a; freshness p95 ms: silver 29333329838.8919, gold 9160.8225; WAL bytes 37371973.0; peak DB+WAL bytes 484914879; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 886 refresh, 4500 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a.
| insert | shadow | FAIL | 6246 | 0.0 | None | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=0.0/0.0/0.0/0.0; gold reader p50/p95/p99/max=0.0/0.0/0.0/0.0; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer 100.0, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 29333384260.585102, gold 14564.7302; WAL bytes 183557242.0; peak DB+WAL bytes 1278277311; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 3377 refresh, 5122 differential; shadow stage queue/hold ms: snapshot None/None, cutover None/None; bulk/index/catch-up/diff stage ms: None/None/None/None.
- Shadow attempt `2`: `FAILED`; build `1`; error `SHADOW_SNAPSHOT_TIMEOUT`; details: `shadow snapshot handoff aborted`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T121336Z-14237 (2026-12-06T12:13:36.683195+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `55066624` bytes.
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T121336Z-14237`](../benchmarks/full-refresh-availability/results/20261206T121336Z-14237).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 17125 | 0.0 | None | failed/missing | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=0.0/0.0/0.0/0.0; gold reader p50/p95/p99/max=0.0/0.0/0.0/0.0; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer 711.8542500000001, silver reader 767.46135, gold reader None; lock hold p95 ms: source 719.2551999999996, target 715.5451999999998; commit ms: 48; freshness p95 ms: silver 29333634503.63125, gold 26425.5573; WAL bytes 356548385.0; peak DB+WAL bytes 964261567; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 98 refresh, 1425 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a.
| insert | shadow | FAIL | 6254 | 0.0 | None | failed/missing | silver 5/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=0.0/0.0/0.0/0.0; gold reader p50/p95/p99/max=0.0/0.0/0.0/0.0; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 29333773123.7584, gold 14203.280599999998; WAL bytes 183566797.0; peak DB+WAL bytes 1920456383; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 227 refresh, 1402 differential; shadow stage queue/hold ms: snapshot None/None, cutover None/None; bulk/index/catch-up/diff stage ms: None/None/None/None.
- Shadow attempt `2`: `FAILED`; build `1`; error `SHADOW_SNAPSHOT_TIMEOUT`; details: `shadow snapshot handoff aborted`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T122723Z-15916 (2026-12-06T12:27:23.165896+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `55066624` bytes.
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T122723Z-15916`](../benchmarks/full-refresh-availability/results/20261206T122723Z-15916).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 31839 | 3.8869100000000034 | None | failed/missing | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=2.27/3.007/3.8869100000000034/29235.239; gold reader p50/p95/p99/max=1.708/2.682/3.4874199999999984/52.651; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer 0.008, silver reader 0.008, gold reader None; lock hold p95 ms: source 0.008, target 0.008; commit ms: 32; freshness p95 ms: silver 31212.72055, gold 48352.7982; WAL bytes 947233192.0; peak DB+WAL bytes 1996830399; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 224 refresh, 1843 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a.
| insert | shadow | FAIL | 28183 | 5.6006799999999926 | None | failed/missing | silver 5/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=2.493/3.732/5.6006799999999926/70.856; gold reader p50/p95/p99/max=2.536/3.785/5.584299999999999/47.245; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer 0.034, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 286215.5028, gold 42186.2311; WAL bytes 1299172527.0; peak DB+WAL bytes 5583427263; retention pin growth bytes 225154344.0; unrelated completed refreshes 3; EXPLAIN/ANALYZE/BUFFERS records 576 refresh, 1719 differential; shadow stage queue/hold ms: snapshot 3215/11, cutover None/None; bulk/index/catch-up/diff stage ms: 16572/6979/None/None.
- Shadow attempt `2`: `FAILED`; build `1`; error `SHADOW_CATCHUP_HELDBACK`; details: `shadow catch-up held back for 3 consecutive rounds (limit 3)`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T125434Z-18675 (2026-12-06T12:54:34.810361+00:00)

- Dataset: `100000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; runner SHA256: `bb3002bdac96b88da4fe179b89f4e3c01af498ac43e36b08c63de40e32b8b231`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T125434Z-18675/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T125434Z-18675/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T125434Z-18675/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T125434Z-18675/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T125434Z-18675/run-4-mixed-shadow/pg-settings.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}, 'shadow': {'attempts': 2, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode both --seed 1561 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T125434Z-18675`](../benchmarks/full-refresh-availability/results/20261206T125434Z-18675).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 11569 | 3.2296399999999847 | None | failed/missing | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=1.993/2.535/3.2296399999999847/10303.156; gold reader p50/p95/p99/max=1.8/2.5350499999999996/3.5638300000000016/49.425; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer 484.81549999999993, silver reader 493.189, gold reader None; lock hold p95 ms: source 493.189, target 472.25525000000005; commit ms: 24; freshness p95 ms: silver 26252.292, gold 27628.2216; WAL bytes 221479465.0; peak DB+WAL bytes 681563839; retention pin growth bytes 0.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 15 refresh, 51 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/6; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=37262, internal=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=38806, internal=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| insert | shadow | FAIL | 602013 | 23.217199999999952 | 26507.022240000002 | failed/missing | silver 5/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=744.768/4930.535599999982/26507.022240000002/33263.869; silver reader p50/p95/p99/max=2.848/13.489/23.217199999999952/146.147; gold reader p50/p95/p99/max=2.885/13.460799999999988/22.79667999999999/137.915; unrelated writer p50/p95/p99/max=12.69/49.31789999999992/85.33252000000029/197.706. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 722841.6699999998, gold 570894.8751999999; WAL bytes 3335891589.0; peak DB+WAL bytes 6094460607; retention pin growth bytes 1068135600.0; unrelated completed refreshes 54; EXPLAIN/ANALYZE/BUFFERS records 2827 refresh, 1278 differential; shadow stage queue/hold ms: snapshot 24/10, cutover None/None; bulk/index/catch-up/diff stage ms: 4036/3492/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/0/0/7; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=0, internal=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=39946, internal=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.
| mixed | locked | FAIL | 14540 | 3.3993399999999965 | None | failed/missing | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=2.045/2.6298499999999985/3.3993399999999965/13251.13; gold reader p50/p95/p99/max=1.769/2.554/3.557220000000001/47.897; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer 389.0116499999999, silver reader 406.242, gold reader None; lock hold p95 ms: source 406.242, target 406.242; commit ms: 32; freshness p95 ms: silver 1705301.15415, gold 30649.58055; WAL bytes 295786315.0; peak DB+WAL bytes 4618122943; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 86 refresh, 57 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/8; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=37408, internal=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=37408, internal=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| mixed | shadow | FAIL | 9854 | 3.6570899999999966 | None | failed/missing | silver 5/gold 5 | 0 |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=2.123/2.787/3.6570899999999966/48.735; gold reader p50/p95/p99/max=2.146/2.8335/3.6760999999999986/49.951; unrelated writer p50/p95/p99/max=None/None/None/None. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 1874931.2791, gold 24694.0797; WAL bytes 188721824.0; peak DB+WAL bytes 4620367551; retention pin growth bytes 2543888.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 210 refresh, 343 differential; shadow stage queue/hold ms: snapshot 92/11, cutover None/None; bulk/index/catch-up/diff stage ms: 4851/3651/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/0/0/8; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=0, internal=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none); gold(user=0, rowid=0, all=37410, internal=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Shadow attempt `4`: `FAILED`; build `2`; error `SHADOW_CATCHUP_HELDBACK`; details: `shadow catch-up held back for 3 consecutive rounds (limit 3)`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T132839Z-26605 (2026-12-06T13:28:39.524402+00:00)

- Dataset: `100000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; runner SHA256: `7e2c25de127cb837136d6f13afdf08b0ddcc6403ab945b942940e02bef838d76`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T132839Z-26605/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T132839Z-26605/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T132839Z-26605/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T132839Z-26605/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T132839Z-26605/run-4-mixed-shadow/pg-settings.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['ERROR', 'ERROR']}, 'shadow': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['ERROR', 'ERROR']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T132839Z-26605`](../benchmarks/full-refresh-availability/results/20261206T132839Z-26605).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | ERROR | 8490 | n/a | n/a | failed/missing | silver 6/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: 29; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 8 refresh, 46 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/7; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| insert | shadow | ERROR | 11872 | n/a | n/a | failed/missing | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: 71; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 10 refresh, 48 differential; shadow stage queue/hold ms: snapshot 23/10, cutover 64/51; bulk/index/catch-up/diff stage ms: 2536/2975/28/5108; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/7; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| mixed | locked | ERROR | 20645 | n/a | n/a | failed/missing | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: 32; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 18 refresh, 50 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/7; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2004, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2012, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| mixed | shadow | ERROR | 11885 | n/a | n/a | failed/missing | silver 5/gold 5 | 0 |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: 87; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 10 refresh, 56 differential; shadow stage queue/hold ms: snapshot 27/14, cutover 80/55; bulk/index/catch-up/diff stage ms: 2530/2977/26/5049; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/8; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2004, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2006, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T133933Z-31221 (2026-12-06T13:39:33.755245+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; runner SHA256: `7e2c25de127cb837136d6f13afdf08b0ddcc6403ab945b942940e02bef838d76`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T133933Z-31221/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T133933Z-31221/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T133933Z-31221/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T133933Z-31221/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T133933Z-31221/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T133933Z-31221`](../benchmarks/full-refresh-availability/results/20261206T133933Z-31221).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 15696 | 13.651799999999989 | None | failed/missing | silver 6/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=2.121/3.176/13.651799999999989/11408.92; gold reader p50/p95/p99/max=2.05/3.752350000000002/31.183440000000047/99.062; unrelated writer p50/p95/p99/max=1.338/26.868999999999993/64.48592/80.94. Lock queue p95 ms: writer None, silver reader 462.1569999999999, gold reader None; lock hold p95 ms: source 386.22799999999995, target 398.51759999999985; commit ms: 44; freshness p95 ms: silver 26421.2455, gold 37793.985499999995; WAL bytes 80696523.0; peak DB+WAL bytes 457733823; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 11 refresh, 47 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/7; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| insert | shadow | FAIL | 11639 | 3.273 | None | failed/missing | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=None/None/None/None; silver reader p50/p95/p99/max=2.045/2.597/3.273/62.452; gold reader p50/p95/p99/max=2.074/2.657200000000001/3.3741200000000027/49.175; unrelated writer p50/p95/p99/max=0.977/2.2506/42.49115999999994/58.137. Lock queue p95 ms: writer None, silver reader 98.62599999999999, gold reader None; lock hold p95 ms: source 94.895, target 98.62599999999999; commit ms: 71; freshness p95 ms: silver 195819.635, gold 27608.1049; WAL bytes 2578270.0; peak DB+WAL bytes 1105991359; retention pin growth bytes 0.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 10 refresh, 46 differential; shadow stage queue/hold ms: snapshot 23/10, cutover 64/53; bulk/index/catch-up/diff stage ms: 2508/2985/34/5004; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/7; catch-up row-id index plans 0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T135314Z-36689 (2026-12-06T13:53:14.736041+00:00)

- Dataset: `100000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; runner SHA256: `ce7d19a000212db242a6f5e431d218447015014c309e75e4d77d119ed9ec4cdd`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-4-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-3-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689/run-4-mixed-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}, 'shadow': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T135314Z-36689`](../benchmarks/full-refresh-availability/results/20261206T135314Z-36689).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 8536 | 3.2187799999999953 | 100.421 | failed/missing | silver 6/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=100.421/100.421/100.421/100.421; silver reader p50/p95/p99/max=1.986/2.466/3.2187799999999953/7329.766; gold reader p50/p95/p99/max=1.874/2.514/3.5412000000000043/46.951; unrelated writer p50/p95/p99/max=0.978/13.533249999999999/49.27225/60.433. Lock queue p95 ms: writer None, silver reader 626.6526500000004, gold reader None; lock hold p95 ms: source 706.4417999999998, target 585.1215499999998; commit ms: 28; freshness p95 ms: silver 0.0, gold 26534.78965; WAL bytes 80551680.0; peak DB+WAL bytes 457512639; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 9 refresh, 49 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| insert | shadow | FAIL | 11929 | 3.842 | 106.951 | failed/missing | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=106.951/106.951/106.951/106.951; silver reader p50/p95/p99/max=2.066/2.686/3.842/65.577; gold reader p50/p95/p99/max=2.088/2.73225/3.8763499999999946/75.159; unrelated writer p50/p95/p99/max=1.08/16.0855/47.717899999999986/55.634. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: 67; freshness p95 ms: silver 162712.162, gold 27529.691150000002; WAL bytes 1133257.0; peak DB+WAL bytes 1106253503; retention pin growth bytes 0.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 10 refresh, 46 differential; shadow stage queue/hold ms: snapshot 24/11, cutover 60/51; bulk/index/catch-up/diff stage ms: 2491/2981/27/5221; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2000, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| mixed | locked | FAIL | 8680 | 3.2137700000000002 | 2171.95521 | failed/missing | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=278.23249999999996/1953.3760499999996/2171.95521/2226.6000000000004; silver reader p50/p95/p99/max=1.989/2.49/3.2137700000000002/7429.96; gold reader p50/p95/p99/max=1.848/2.548/3.7973799999999973/47.715; unrelated writer p50/p95/p99/max=1.01/1.797/42.50740000000004/52.685. Lock queue p95 ms: writer 362.7289, silver reader 380.04150000000004, gold reader None; lock hold p95 ms: source 380.04150000000004, target 379.3537; commit ms: 31; freshness p95 ms: silver 293214.14359999995, gold 24510.35175; WAL bytes 84392025.0; peak DB+WAL bytes 1749784255; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 9 refresh, 55 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2004, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2008, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
| mixed | shadow | FAIL | 11997 | 3.8956200000000027 | 141.79391999999999 | failed/missing | silver 5/gold 5 | 0 |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=133.852/141.1456/141.79391999999999/141.956; silver reader p50/p95/p99/max=2.181/2.8680999999999983/3.8956200000000027/62.482; gold reader p50/p95/p99/max=2.206/2.913/3.9499999999999997/51.523; unrelated writer p50/p95/p99/max=0.9495/3.265649999999999/41.88652999999996/52.136. Lock queue p95 ms: writer None, silver reader 120.08599999999998, gold reader None; lock hold p95 ms: source None, target 120.08599999999998; commit ms: 86; freshness p95 ms: silver 501097.35599999997, gold 25110.1078; WAL bytes 4858234.0; peak DB+WAL bytes 2635871935; retention pin growth bytes 337040.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 10 refresh, 52 differential; shadow stage queue/hold ms: snapshot 28/11, cutover 78/52; bulk/index/catch-up/diff stage ms: 2642/3051/35/5090; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2004, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=2006, internal=__pgt_aux_special_menge,__pgt_aux_special_wert, raw-json=__pgt_aux_special_menge,__pgt_aux_special_wert); passed `False`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T140516Z-39194 (2026-12-06T14:05:16.403155+00:00)

- Dataset: `100000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; runner SHA256: `e8b17e2b19e6187ab935dc06a3624ec3d275f7b66cc68f2cde99aaa82e0fc054`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-4-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-3-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194/run-4-mixed-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 2, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS', 'PASS']}, 'shadow': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 2, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS', 'PASS']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T140516Z-39194`](../benchmarks/full-refresh-availability/results/20261206T140516Z-39194).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | PASS | 9348 | 5.200320000000008 | 109.558 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=109.558/109.558/109.558/109.558; silver reader p50/p95/p99/max=2.278/3.344/5.200320000000008/7838.28; gold reader p50/p95/p99/max=2.114/3.3457500000000002/5.13655000000001/54.242; unrelated writer p50/p95/p99/max=0.9834999999999999/5.231499999999996/43.01280000000002/56.61. Lock queue p95 ms: writer None, silver reader 401.5955, gold reader None; lock hold p95 ms: source 497.46049999999997, target 400.6789; commit ms: 31; freshness p95 ms: silver 0.0, gold 27749.53195; WAL bytes 80643591.0; peak DB+WAL bytes 450664127; retention pin growth bytes 0.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 8 refresh, 51 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| insert | shadow | PASS | 12036 | 3.5104099999999963 | 102.253 | both | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=102.253/102.253/102.253/102.253; silver reader p50/p95/p99/max=2.03/2.621/3.5104099999999963/61.507; gold reader p50/p95/p99/max=2.064/2.689/3.5910699999999998/47.046; unrelated writer p50/p95/p99/max=0.843/2.5170000000000003/38.86929999999997/54.31. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: 72; freshness p95 ms: silver 199996.748, gold 27602.95955; WAL bytes 1189899.0; peak DB+WAL bytes 1156011711; retention pin growth bytes 0.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 10 refresh, 55 differential; shadow stage queue/hold ms: snapshot 33/11, cutover 65/51; bulk/index/catch-up/diff stage ms: 2575/3038/28/5138; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| mixed | locked | PASS | 8778 | 3.338470000000005 | 2273.2323699999997 | both | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=326.50300000000004/2054.673849999999/2273.2323699999997/2327.872; silver reader p50/p95/p99/max=2.005/2.523/3.338470000000005/7529.13; gold reader p50/p95/p99/max=1.862/2.548/3.7199999999999998/47.22; unrelated writer p50/p95/p99/max=0.871/2.753/44.11460000000004/54.455. Lock queue p95 ms: writer 452.31, silver reader 420.584, gold reader None; lock hold p95 ms: source 420.584, target 410.5655; commit ms: 31; freshness p95 ms: silver 304962.4102, gold 24593.462199999998; WAL bytes 86741328.0; peak DB+WAL bytes 1795290815; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 9 refresh, 53 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| mixed | shadow | PASS | 11996 | 3.4218600000000228 | 144.14360000000002 | both | silver 5/gold 5 | 0 |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=129.473/142.946/144.14360000000002/144.443; silver reader p50/p95/p99/max=2.05/2.626/3.4218600000000228/60.728; gold reader p50/p95/p99/max=2.076/2.692/3.4874300000000114/47.254; unrelated writer p50/p95/p99/max=0.79/1.991/42.28852999999996/53.0. Lock queue p95 ms: writer None, silver reader 100.6015, gold reader None; lock hold p95 ms: source None, target 100.6015; commit ms: 87; freshness p95 ms: silver 480152.719, gold 24712.194499999998; WAL bytes 3002505.0; peak DB+WAL bytes 2552731327; retention pin growth bytes 337040.0; unrelated completed refreshes 2; EXPLAIN/ANALYZE/BUFFERS records 11 refresh, 52 differential; shadow stage queue/hold ms: snapshot 27/15, cutover 79/51; bulk/index/catch-up/diff stage ms: 2528/3084/26/5215; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1/2/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T141628Z-40943 (2026-12-06T14:16:28.838894+00:00)

- Dataset: `100000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `ea046c038f9b1c490f3a943390aba1e13afe337d58fc8e9e799ee54663f9a2c9`; runner SHA256: `b7e0f9b94eab4081a5e6ae3babfd3e07b4e8a4f2aa182de518394704581f83f6`; image ID: `sha256:b4fb862de1c0757e92b50c6f43992db0a84d9c2d08d06072b280ed92c6911b8e`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-4-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-3-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943/run-4-mixed-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 2, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS', 'PASS']}, 'shadow': {'attempts': 2, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T141628Z-40943`](../benchmarks/full-refresh-availability/results/20261206T141628Z-40943).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | PASS | 11362 | 3.4336899999999986 | 10989.492639999999 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=35.866/77.32340000000008/10989.492639999999/11031.662; silver reader p50/p95/p99/max=2.034/2.619/3.4336899999999986/10066.462; gold reader p50/p95/p99/max=1.826/2.6653499999999983/4.05007/46.696; unrelated writer p50/p95/p99/max=1.159/3.7817499999999997/41.088750000000005/53.405. Lock queue p95 ms: writer 492.84800000000007, silver reader 492.84800000000007, gold reader None; lock hold p95 ms: source 492.84800000000007, target 465.09575000000007; commit ms: 32; freshness p95 ms: silver 26635.786650000002, gold 27271.423250000003; WAL bytes 210943566.0; peak DB+WAL bytes 662034111; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 17 refresh, 54 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| insert | shadow | FAIL | 602482 | 32.343859999999985 | 22631.70016000001 | both | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=219.99849999999998/15011.06629999998/22631.70016000001/26388.828; silver reader p50/p95/p99/max=2.916/13.998099999999976/32.343859999999985/251.208; gold reader p50/p95/p99/max=2.933/13.917/31.690439999999946/291.642; unrelated writer p50/p95/p99/max=15.25/130.86459999999994/421.26808000000113/1123.97. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 721948.0079999999, gold 575497.7889999999; WAL bytes 3067032561.0; peak DB+WAL bytes 6168041151; retention pin growth bytes 992208000.0; unrelated completed refreshes 55; EXPLAIN/ANALYZE/BUFFERS records 2857 refresh, 311 differential; shadow stage queue/hold ms: snapshot 73/11, cutover None/None; bulk/index/catch-up/diff stage ms: 4337/3659/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 3/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.
| mixed | locked | PASS | 11565 | 5.325060000000012 | 11068.09716 | both | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=40.604/117.34009999999972/11068.09716/11070.247000000001; silver reader p50/p95/p99/max=2.121/3.102/5.325060000000012/10248.189; gold reader p50/p95/p99/max=1.831/2.96/4.544419999999998/145.591; unrelated writer p50/p95/p99/max=1.046/4.79/57.697200000000045/70.924. Lock queue p95 ms: writer 481.08219999999994, silver reader 486.169, gold reader None; lock hold p95 ms: source 481.08219999999994, target 479.9518; commit ms: 27; freshness p95 ms: silver 1025993.5915, gold 30231.1008; WAL bytes 284376356.0; peak DB+WAL bytes 4541724351; retention pin growth bytes 0.0; unrelated completed refreshes 1; EXPLAIN/ANALYZE/BUFFERS records 27 refresh, 55 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| mixed | shadow | FAIL | 602311 | 24.470119999999994 | 9642.47542 | both | silver 0/gold 0 | n/a |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=156.596/7877.897099999996/9642.47542/11418.533; silver reader p50/p95/p99/max=2.822/13.681/24.470119999999994/212.498; gold reader p50/p95/p99/max=2.864/13.6405/24.139300000000016/206.352; unrelated writer p50/p95/p99/max=14.519/56.647499999999965/107.8959000000002/230.376. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 1721206.7878, gold 575592.7681999999; WAL bytes 3147447852.0; peak DB+WAL bytes 6895490751; retention pin growth bytes 1013418192.0; unrelated completed refreshes 55; EXPLAIN/ANALYZE/BUFFERS records 2876 refresh, 27 differential; shadow stage queue/hold ms: snapshot 31/14, cutover None/None; bulk/index/catch-up/diff stage ms: 4103/3624/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Shadow attempt `4`: `ABORTED`; build `2`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T144741Z-51067 (2026-12-06T14:47:41.810802+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `ea046c038f9b1c490f3a943390aba1e13afe337d58fc8e9e799ee54663f9a2c9`; runner SHA256: `b7e0f9b94eab4081a5e6ae3babfd3e07b4e8a4f2aa182de518394704581f83f6`; image ID: `sha256:b4fb862de1c0757e92b50c6f43992db0a84d9c2d08d06072b280ed92c6911b8e`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T144741Z-51067/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T144741Z-51067/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T144741Z-51067/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T144741Z-51067/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T144741Z-51067/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T144741Z-51067`](../benchmarks/full-refresh-availability/results/20261206T144741Z-51067).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 11438 | 3.2928199999999994 | 11059.459280000001 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=36.245/84.36099999999996/11059.459280000001/11106.122; silver reader p50/p95/p99/max=2.04/2.5860499999999993/3.2928199999999994/10174.501; gold reader p50/p95/p99/max=1.843/2.569/3.4405699999999997/47.393; unrelated writer p50/p95/p99/max=1.2025000000000001/3.5852500000000003/44.23225/57.661. Lock queue p95 ms: writer 494.3829999999999, silver reader 494.3829999999999, gold reader None; lock hold p95 ms: source 494.3829999999999, target 464.9459999999999; commit ms: 27; freshness p95 ms: silver 23520.65, gold 12506.632; WAL bytes 0.0; peak DB+WAL bytes 391820991; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 14 refresh, 59 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| insert | shadow | FAIL | 601330 | 10.219099999999976 | 248.26147999999975 | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=66.164/166.70109999999997/248.26147999999975/635.858; silver reader p50/p95/p99/max=2.609/6.349/10.219099999999976/131.095; gold reader p50/p95/p99/max=2.641/6.356/10.225/124.514; unrelated writer p50/p95/p99/max=7.784/19.9555/37.9855/79.3. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 722697.321, gold 577396.3347499999; WAL bytes 2897270467.0; peak DB+WAL bytes 6448453311; retention pin growth bytes 982128000.0; unrelated completed refreshes 55; EXPLAIN/ANALYZE/BUFFERS records 3244 refresh, 0 differential; shadow stage queue/hold ms: snapshot 26/12, cutover None/None; bulk/index/catch-up/diff stage ms: 4088/3489/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 3/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261206T211343Z-17829 (2026-12-06T21:13:43.892601+00:00)

- Dataset: `25000000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `ea046c038f9b1c490f3a943390aba1e13afe337d58fc8e9e799ee54663f9a2c9`; runner SHA256: `35a54bc59b6375bcb12afe7508b8a03d1686c71603866090fce42eb727ecde66`; image ID: `sha256:6eb470e39dba1f417c1bf2dd0e279a5c4e9fed465d46111921b9f0126867e1c8`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-4-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-3-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829/run-4-mixed-shadow/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 50.0, 'outcomes_in_denominator': ['PASS', 'FAIL']}, 'shadow': {'attempts': 2, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261206T211343Z-17829`](../benchmarks/full-refresh-availability/results/20261206T211343Z-17829).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | PASS | 2572521 | 2623.4269999999997 | 2571467.17335 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=54.9435/584.857/2571467.17335/2571616.44; silver reader p50/p95/p99/max=925.6949999999999/2087.2565/2623.4269999999997/3052.068; gold reader p50/p95/p99/max=1.794/3.754/5.484/909.516; unrelated writer p50/p95/p99/max=6.751/15.062/40.614399999999954/358.107. Lock queue p95 ms: writer 361.735499999998, silver reader 363.2145999999997, gold reader None; lock hold p95 ms: source 361.68849999999867, target 363.04589999999996; commit ms: 900; freshness p95 ms: silver 2572592.39975, gold 2886967.097; WAL bytes 27629456935.0; peak DB+WAL bytes 41460348607; retention pin growth bytes 0.0; unrelated completed refreshes 3; EXPLAIN/ANALYZE/BUFFERS records 52 refresh, 245 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| insert | shadow | FAIL | 7203623 | 8307.94884 | 1352.896379999997 | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=116.457/581.9555999999991/1352.896379999997/14543.727; silver reader p50/p95/p99/max=3102.027/7028.8405999999995/8307.94884/20640.113; gold reader p50/p95/p99/max=3.815/8.494/12.851/668.18; unrelated writer p50/p95/p99/max=11.156/24.48759999999999/62.12649000000008/355.03. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 7695906.260399999, gold 7057580.831599999; WAL bytes 62742581387.0; peak DB+WAL bytes 66670425791; retention pin growth bytes 12179644416.0; unrelated completed refreshes 461; EXPLAIN/ANALYZE/BUFFERS records 4974 refresh, 0 differential; shadow stage queue/hold ms: snapshot 48/14, cutover None/None; bulk/index/catch-up/diff stage ms: 998934/648863/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.
| mixed | locked | FAIL | 2580695 | 2540.6951 | 2579547.9890799997 | both | silver 6/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=60.604/303.6403999999992/2579547.9890799997/2580277.285; silver reader p50/p95/p99/max=910.508/2030.28125/2540.6951/4334.498; gold reader p50/p95/p99/max=1.77/3.678/5.388/705.521; unrelated writer p50/p95/p99/max=6.623/15.608/68.77359999999935/596.648. Lock queue p95 ms: writer 370.21799999999996, silver reader 365.20094999999935, gold reader None; lock hold p95 ms: source 370.21799999999996, target 364.94475; commit ms: 896; freshness p95 ms: silver 840570.229, gold 2665424.1364499996; WAL bytes 6502476655.0; peak DB+WAL bytes 46035179199; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 40 refresh, 259 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| mixed | shadow | FAIL | 7202620 | 10014.580960000003 | 16192.473429999995 | failed/missing | silver 0/gold 0 | n/a |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=126.0835/2348.1307999999945/16192.473429999995/27022.786; silver reader p50/p95/p99/max=2991.902/6501.4114/10014.580960000003/30023.607; gold reader p50/p95/p99/max=3.823/8.59/14.99/574.908; unrelated writer p50/p95/p99/max=11.434/27.785599999999974/83.10155999999988/385.232. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 6424683.869999997, gold 5980059.134199998; WAL bytes 63220084969.0; peak DB+WAL bytes 67005650623; retention pin growth bytes 11774461936.0; unrelated completed refreshes 519; EXPLAIN/ANALYZE/BUFFERS records 5627 refresh, 0 differential; shadow stage queue/hold ms: snapshot 39/16, cutover None/None; bulk/index/catch-up/diff stage ms: 951020/664395/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 5/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Shadow attempt `4`: `ABORTED`; build `2`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T073509Z-17768 (2026-12-07T07:35:09.700862+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `6ab21ea3a449c3d6bc867a7f083620fafa8f92d57c727dd061e947c4d845072b`; runner SHA256: `bafe1c88c89ff3ed029de1f16e1ba4da1e4ded935401b6d1eeb9185aebd18746`; image ID: `sha256:7bc9330f8974e708bf0da36a87944fef7a7ab5e525d976b1b0269b6d1f3f1e61`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T073509Z-17768`](../benchmarks/full-refresh-availability/results/20261207T073509Z-17768).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 11395 | 3.5402000000000045 | 11037.72573 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=37.5625/76.66419999999997/11037.72573/11062.621; silver reader p50/p95/p99/max=2.051/2.635/3.5402000000000045/10121.465; gold reader p50/p95/p99/max=1.8265/2.62/3.7351499999999906/48.957; unrelated writer p50/p95/p99/max=1.25/17.95625/45.9725/53.603. Lock queue p95 ms: writer 489.374, silver reader 489.374, gold reader None; lock hold p95 ms: source 489.374, target 463.516; commit ms: 26; freshness p95 ms: silver 14318.877, gold 12206.284; WAL bytes 0.0; peak DB+WAL bytes 391976639; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 9 refresh, 62 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/28; catch-up row-id index plans 0; later silver/gold differential plans 21/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| insert | shadow | FAIL | 515182 | 9.872550000000047 | 186.52063999999987 | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=63.799/140.8059/186.52063999999987/302.112; silver reader p50/p95/p99/max=2.519/6.14/9.872550000000047/87.882; gold reader p50/p95/p99/max=2.56/6.191/9.914679999999992/80.65; unrelated writer p50/p95/p99/max=8.654/21.304699999999986/41.182020000000016/67.668. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 508039.509, gold 506249.26300000004; WAL bytes 2404542803.0; peak DB+WAL bytes 5474358975; retention pin growth bytes 877944832.0; unrelated completed refreshes 360; EXPLAIN/ANALYZE/BUFFERS records 3014 refresh, 0 differential; shadow stage queue/hold ms: snapshot 25/11, cutover None/None; bulk/index/catch-up/diff stage ms: 3913/3415/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 2/3/0/0; catch-up row-id index plans 1; later silver/gold differential plans 0/0.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `2`: `FAILED`; build `1`; error `SHADOW_CATCHUP_HELDBACK`; details: `shadow catch-up held back for 3 consecutive rounds (limit 3)`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T081525Z-34683 (2026-12-07T08:15:25.713090+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `f0928e2275c58a1d95454d20c5809f15a59e0f3c240737507ca5d06237d4b3c5`; runner SHA256: `2256855304a71a0d5a5ef73c04894ac3951de60ec21226ca2e3ce3e5c22ead3d`; image ID: `sha256:2dab9197a94c08d32e38859fcfc59d4649c2f341865a7e67074dd13806eea9eb`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T081525Z-34683/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T081525Z-34683/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T081525Z-34683/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T081525Z-34683/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T081525Z-34683/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T081525Z-34683`](../benchmarks/full-refresh-availability/results/20261207T081525Z-34683).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 11317 | 3.294689999999999 | 10948.471660000001 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=37.3795/83.41359999999992/10948.471660000001/10972.759; silver reader p50/p95/p99/max=2.049/2.584450000000001/3.294689999999999/10063.036; gold reader p50/p95/p99/max=1.816/2.568/3.3507200000000013/46.64; unrelated writer p50/p95/p99/max=1.126/17.09225/45.381249999999994/53.358. Lock queue p95 ms: writer 685.6605, silver reader 685.6605, gold reader None; lock hold p95 ms: source 685.6605, target 647.9020999999995; commit ms: 36; freshness p95 ms: silver 14363.486, gold 12256.026; WAL bytes 0.0; peak DB+WAL bytes 391550655; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 11 refresh, 60 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/28; catch-up row-id index plans 0; later silver/gold differential plans 21/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
| insert | shadow | PASS | 28922 | 4.168 | 96.35483999999981 | both | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=35.8725/64.67155/96.35483999999981/121.353; silver reader p50/p95/p99/max=2.154/2.966/4.168/107.703; gold reader p50/p95/p99/max=2.181/3.013/4.261960000000006/46.926; unrelated writer p50/p95/p99/max=1.471/16.71519999999991/51.27731999999999/52.233. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: 2123; freshness p95 ms: silver 32595.676050000002, gold 30606.135449999998; WAL bytes 82250253.0; peak DB+WAL bytes 1780627135; retention pin growth bytes 43712512.0; unrelated completed refreshes 15; EXPLAIN/ANALYZE/BUFFERS records 336 refresh, 130 differential; shadow stage queue/hold ms: snapshot 25/11, cutover 2114/92; bulk/index/catch-up/diff stage ms: 3998/3481/8755/9279; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/6/3/31; catch-up row-id index plans 2; later silver/gold differential plans 23/8.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=none); gold(user=0, rowid=0, all=0, internal=none, raw-json=none); passed `True`.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Interrupted 25M attempt 20261207T082336Z-35581 (insert/locked)

- Dataset: `25000000` rows; seed: `1561`; commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `f0928e2275c58a1d95454d20c5809f15a59e0f3c240737507ca5d06237d4b3c5`; runner SHA256: `2256855304a71a0d5a5ef73c04894ac3951de60ec21226ca2e3ce3e5c22ead3d`.
- Hardware and PostgreSQL configuration: [captured hardware](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/hardware.json), [server settings](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/run-1-insert-locked/pg-settings.json); command: [command.txt](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/command.txt).
- The locked FULL completed with `25,056,000` rows inserted in `2,513,645 ms`. The independent immediate exact-frontier oracle passed with zero differences for silver user values and row IDs, and gold output, row IDs, and aggregate state: [refresh history](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/run-1-insert-locked/refresh-history.json), [oracle result](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/run-1-insert-locked/oracle-immediate.json).
- The attempt was interrupted around 10:10 UTC while `alter_stream_table(... refresh_mode => 'DIFFERENTIAL')` was active. That mode change starts another FULL refresh; the live backend had been active for `12m 09s` with no lock wait. No writer-driven differential cycle started, so there is no after-five-cycles oracle. Record this as `ABORTED`, one nonpassing locked attempt in the availability denominator.
- During the measured FULL interval, source writer pgbench recorded zero completed transactions; readers and the unrelated source writer continued. The raw p50/p95/p99/max samples, locks, resources, WAL, and PostgreSQL plan log are preserved in [the attempt directory](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/run-1-insert-locked/) and [server log](../benchmarks/full-refresh-availability/results/20261207T082336Z-35581/postgres-server.log.gz).
- This incomplete attempt used the earlier runner, which configured silver as FULL and switched it to DIFFERENTIAL before cycle testing. The revised runner configures silver as DIFFERENTIAL in both arms and requests the locked FULL with a transaction-local `pg_trickle.force_full_refresh=on`; the separate 100K validation at `20261207T101236Z-51339` confirmed five cycles and both exact oracles without that mode-change FULL.

### Harness run 20261207T101236Z-51339 (2026-12-07T10:12:36.071984+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `f0928e2275c58a1d95454d20c5809f15a59e0f3c240737507ca5d06237d4b3c5`; runner SHA256: `5abf5d677889a44b58a0f72f29205f29cc74c299e879d75ef1e726679f9a8ef1`; image ID: `sha256:2dab9197a94c08d32e38859fcfc59d4649c2f341865a7e67074dd13806eea9eb`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T101236Z-51339/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T101236Z-51339/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T101236Z-51339/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T101236Z-51339/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T101236Z-51339/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T101236Z-51339`](../benchmarks/full-refresh-availability/results/20261207T101236Z-51339).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 11644 | 3.361649999999998 | 10928.465939999998 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=36.456500000000005/85.58865000000003/10928.465939999998/11176.428; silver reader p50/p95/p99/max=2.05/2.615/3.361649999999998/10214.975; gold reader p50/p95/p99/max=1.832/2.543/3.49709/44.759; unrelated writer p50/p95/p99/max=1.436/20.143399999999964/47.04901000000001/53.863. Lock queue p95 ms: writer 394.51800000000003, silver reader 394.51800000000003, gold reader None; lock hold p95 ms: source 394.51800000000003, target 392.3988; commit ms: 42; freshness p95 ms: silver 14344.062, gold 12172.199; WAL bytes 0.0; peak DB+WAL bytes 391894719; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 12 refresh, 61 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/33; catch-up row-id index plans 0; later silver/gold differential plans 26/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| insert | shadow | PASS | 28612 | 3.789959999999992 | 92.7754100000001 | both | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=36.4905/64.83864999999999/92.7754100000001/124.555; silver reader p50/p95/p99/max=2.15/2.853/3.789959999999992/68.585; gold reader p50/p95/p99/max=2.183/2.9215499999999994/3.804/44.626; unrelated writer p50/p95/p99/max=1.441/3.343799999999996/33.192719999999824/54.774. Lock queue p95 ms: writer None, silver reader 93.0615, gold reader None; lock hold p95 ms: source None, target 93.0615; commit ms: 1828; freshness p95 ms: silver 32513.03875, gold 30449.369099999996; WAL bytes 82287223.0; peak DB+WAL bytes 1685518015; retention pin growth bytes 43704320.0; unrelated completed refreshes 16; EXPLAIN/ANALYZE/BUFFERS records 336 refresh, 54 differential; shadow stage queue/hold ms: snapshot 26/12, cutover 1819/57; bulk/index/catch-up/diff stage ms: 4071/3430/8327/9540; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/5/3/32; catch-up row-id index plans 1; later silver/gold differential plans 25/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T101900Z-52054 (2026-12-07T10:19:00Z)

- Dataset: `25000000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `f0928e2275c58a1d95454d20c5809f15a59e0f3c240737507ca5d06237d4b3c5`; runner SHA256: `5abf5d677889a44b58a0f72f29205f29cc74c299e879d75ef1e726679f9a8ef1`; image ID: `sha256:2dab9197a94c08d32e38859fcfc59d4649c2f341865a7e67074dd13806eea9eb`; PostgreSQL: `18.7`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-4-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-3-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054/run-4-mixed-shadow/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 50.0, 'outcomes_in_denominator': ['PASS', 'FAIL']}, 'shadow': {'attempts': 2, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'ABORTED']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T101900Z-52054`](../benchmarks/full-refresh-availability/results/20261207T101900Z-52054).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | PASS | 2536877 | 2502.662899999999 | 2535473.6246399996 | both | silver 6/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=54.1785/517.8221499999986/2535473.6246399996/2535641.402; silver reader p50/p95/p99/max=935.187/2051.3247499999998/2502.662899999999/3757.624; gold reader p50/p95/p99/max=1.774/3.539/4.678/945.069; unrelated writer p50/p95/p99/max=7.574999999999999/14.9278/19.539449999999988/660.455. Lock queue p95 ms: writer 359.347, silver reader 364.37200000000007, gold reader None; lock hold p95 ms: source 359.347, target 364.14250000000004; commit ms: 787; freshness p95 ms: silver 800829.1950000001, gold 2601710.2355000004; WAL bytes 6504513491.0; peak DB+WAL bytes 45750064831; retention pin growth bytes 0.0; unrelated completed refreshes 4; EXPLAIN/ANALYZE/BUFFERS records 17 refresh, 70 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/31; catch-up row-id index plans 0; later silver/gold differential plans 20/11.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| insert | shadow | FAIL | 7203420 | 6635.844999999999 | 1242.702000000001 | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=90.504/516.789/1242.702000000001/5842.397; silver reader p50/p95/p99/max=2575.6885/4345.973850000003/6635.844999999999/12799.042; gold reader p50/p95/p99/max=3.247/7.198/11.547/795.364; unrelated writer p50/p95/p99/max=10.669/25.327999999999964/58.81768000000002/1175.545. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 7632900.6954, gold 7055415.276199999; WAL bytes 69338674913.0; peak DB+WAL bytes 79802406591; retention pin growth bytes 12178751488.0; unrelated completed refreshes 585; EXPLAIN/ANALYZE/BUFFERS records 5716 refresh, 0 differential; shadow stage queue/hold ms: snapshot 75/13, cutover None/None; bulk/index/catch-up/diff stage ms: 931321/597340/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/8/0/0; catch-up row-id index plans 3; later silver/gold differential plans 0/0.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.
| mixed | locked | FAIL | 2600757 | 2561.513699999999 | 2599677.51642 | both | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=63.381/373.0540999999996/2599677.51642/2600267.501; silver reader p50/p95/p99/max=973.0554999999999/2080.656/2561.513699999999/4579.522; gold reader p50/p95/p99/max=1.786/3.806/5.626/914.449; unrelated writer p50/p95/p99/max=6.839/16.038/56.846799999999725/611.311. Lock queue p95 ms: writer 376.50204999999966, silver reader 373.507, gold reader None; lock hold p95 ms: source 376.48299999999995, target 373.1736999999998; commit ms: 707; freshness p95 ms: silver 859298.709, gold 2690345.0256; WAL bytes 28334616692.0; peak DB+WAL bytes 46005256719; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 17 refresh, 62 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/37; catch-up row-id index plans 0; later silver/gold differential plans 23/14.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| mixed | shadow | ABORTED | n/a | n/a | n/a | failed/missing | silver 0/gold 0 | n/a |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: n/a; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 0 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
- Shadow attempt `4`: `NOT_STARTED`; build `not created`; error `Stopped during setup because the existing pg_trickle_e2e:latest image used the pre-fix capture gate; no shadow build or measured refresh started.`; details: ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T181434Z-66859 (2026-12-07T18:14:34.395415+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `37fc1b9f8957fdc172905f3ed16a9297ca9f80408f2daa7c936e0a444e381598`; runner SHA256: `f759c7ff95cd2eaf21969b536bed2e6760f33e21a4fc61b6691fadf4544d5688`; image ID: `sha256:89b82f68c18bfbca24325bd816298eeb81992358faf341160959f287e1b3cc66`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T181434Z-66859/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T181434Z-66859/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T181434Z-66859/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T181434Z-66859/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T181434Z-66859/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T181434Z-66859`](../benchmarks/full-refresh-availability/results/20261207T181434Z-66859).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | n/a | 3.72641 | 6123.280620000009 | failed/missing | silver 0/gold 0 | n/a |
- `insert/locked` latency ms: writer p50/p95/p99/max=41.371/73.36989999999999/6123.280620000009/8324.205; silver reader p50/p95/p99/max=2.163/2.8230499999999994/3.72641/7281.841; gold reader p50/p95/p99/max=2.006/2.802/3.9775599999999978/50.316; unrelated writer p50/p95/p99/max=1.61/17.0855/48.09689999999998/56.568. Lock queue p95 ms: writer 583.5055, silver reader 583.5055, gold reader None; lock hold p95 ms: source 583.5055, target 564.8505999999998; commit ms: n/a; freshness p95 ms: silver 8859.951000000001, gold 12615.733; WAL bytes 0.0; peak DB+WAL bytes 481760959; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 178 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.
| insert | shadow | PASS | 42349 | 4.071 | 87.95474999999999 | both | silver 5/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=38.708/72.47425000000001/87.95474999999999/131.093; silver reader p50/p95/p99/max=2.15/2.981/4.071/142.437; gold reader p50/p95/p99/max=2.21/3.063/4.120680000000001/67.25; unrelated writer p50/p95/p99/max=1.4485000000000001/12.045499999999999/37.89104999999988/51.621. Lock queue p95 ms: writer None, silver reader 130.672, gold reader None; lock hold p95 ms: source None, target 130.672; commit ms: 3253; freshness p95 ms: silver 32195.74215, gold 30272.247799999997; WAL bytes 84755464.0; peak DB+WAL bytes 1207826111; retention pin growth bytes 43712512.0; unrelated completed refreshes 16; EXPLAIN/ANALYZE/BUFFERS records 434 refresh, 61 differential; shadow stage queue/hold ms: snapshot 88/11, cutover 3242/125; bulk/index/catch-up/diff stage ms: 6186/3536/15924/11890; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/10/3/32; catch-up row-id index plans 2; later silver/gold differential plans 25/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T181816Z-67897 (2026-12-07T18:18:16.980981+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `37fc1b9f8957fdc172905f3ed16a9297ca9f80408f2daa7c936e0a444e381598`; runner SHA256: `1a051c60054d59431244897bb13c34d14cc67c20a93445619ef61f5632a7eeef`; image ID: `sha256:89b82f68c18bfbca24325bd816298eeb81992358faf341160959f287e1b3cc66`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T181816Z-67897/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T181816Z-67897/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T181816Z-67897/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T181816Z-67897/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T181816Z-67897/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 600`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T181816Z-67897`](../benchmarks/full-refresh-availability/results/20261207T181816Z-67897).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 11545 | 3.805749999999978 | 11210.28585 | both | silver 6/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=38.381/82.70509999999969/11210.28585/11397.238; silver reader p50/p95/p99/max=2.105/2.813/3.805749999999978/10083.177; gold reader p50/p95/p99/max=1.837/2.748/3.929/50.938; unrelated writer p50/p95/p99/max=1.485/3.4189/39.483799999999924/52.125. Lock queue p95 ms: writer 405.182, silver reader 405.182, gold reader None; lock hold p95 ms: source 404.0177999999999, target 398.1968; commit ms: 23; freshness p95 ms: silver 14992.075, gold 12535.194000000001; WAL bytes 0.0; peak DB+WAL bytes 392132287; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 14 refresh, 61 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/33; catch-up row-id index plans 0; later silver/gold differential plans 26/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| insert | shadow | PASS | 27798 | 3.7247100000000066 | 98.28226000000004 | both | silver 6/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=36.355000000000004/66.07119999999998/98.28226000000004/105.603; silver reader p50/p95/p99/max=2.172/2.853/3.7247100000000066/87.217; gold reader p50/p95/p99/max=2.19/2.915/3.7698500000000057/48.678; unrelated writer p50/p95/p99/max=1.537/14.8845999999999/57.22403999999998/59.481. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: 1895; freshness p95 ms: silver 32600.688299999994, gold 30521.34285; WAL bytes 82558809.0; peak DB+WAL bytes 1693120191; retention pin growth bytes 43712512.0; unrelated completed refreshes 15; EXPLAIN/ANALYZE/BUFFERS records 329 refresh, 59 differential; shadow stage queue/hold ms: snapshot 25/12, cutover 1886/74; bulk/index/catch-up/diff stage ms: 3946/3409/8076/9128; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/5/3/33; catch-up row-id index plans 1; later silver/gold differential plans 26/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T190532Z-87668 (2026-12-07T19:05:32.360126+00:00)

- Dataset: `25000000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `1baa2ed533b10eb841c916d58e98d5eb2d04e2eb729f7d75512c6361b7235dc1`; runner SHA256: `12755a530600138687a741e6785181fbca1450e13af3ff0a21cd11e855f372c0`; image ID: `sha256:1546f7d08d5f0a8733913c7b433c1793db329bb7ec04828720726f82ae93d57b`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T190532Z-87668/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T190532Z-87668/run-1-insert-locked/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T190532Z-87668/run-1-insert-locked/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['ABORTED']}, 'shadow': {'attempts': 0, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': None, 'pass_rate_pct': None, 'outcomes_in_denominator': []}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T190532Z-87668`](../benchmarks/full-refresh-availability/results/20261207T190532Z-87668).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | ABORTED | n/a | n/a | n/a | failed/missing | silver 0/gold 0 | n/a |
- `insert/locked` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: n/a; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 0 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T200855Z-15728 (2026-12-07T20:08:55.403413+00:00)

- Dataset: `25000000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `ca21544be496535d8f8162bae2e03ef37273105a3e5b4cf88cd0e507555e939b`; runner SHA256: `12755a530600138687a741e6785181fbca1450e13af3ff0a21cd11e855f372c0`; image ID: `sha256:2877616d9708a49feab9905617dd5b405b2c7efcfac96f83653120d822d92eb9`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T200855Z-15728/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T200855Z-15728/run-1-insert-locked/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T200855Z-15728/run-1-insert-locked/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['ABORTED']}, 'shadow': {'attempts': 0, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': None, 'pass_rate_pct': None, 'outcomes_in_denominator': []}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T200855Z-15728`](../benchmarks/full-refresh-availability/results/20261207T200855Z-15728).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | ABORTED | n/a | n/a | n/a | failed/missing | silver 0/gold 0 | n/a |
- `insert/locked` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: n/a; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 0 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T205804Z-26765 (2026-12-07T20:58:04.161798+00:00)

- Dataset: `100000` rows; workloads: `insert`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `a35ffedb5c36b3d5bed5cbbcdbd9f3bd735df20e9a602ab3ad1f2f9d2d829100`; runner SHA256: `12755a530600138687a741e6785181fbca1450e13af3ff0a21cd11e855f372c0`; image ID: `sha256:da2ebc750b53d70bda9e3f88613382cd58ef171888b978a5b2b7aa258c24e25c`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `49725440` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T205804Z-26765/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T205804Z-26765/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T205804Z-26765/run-2-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T205804Z-26765/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T205804Z-26765/run-2-insert-shadow/summary.json).
- Qualification result: **NOT_QUALIFIED**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 100.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}, 'shadow': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert --seed 1561 --batch-min 1000 --batch-max 1000`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T205804Z-26765`](../benchmarks/full-refresh-availability/results/20261207T205804Z-26765).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | FAIL | 12599 | 3.4019199999999983 | 12275.468330000002 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=36.4155/77.77689999999983/12275.468330000002/12491.739; silver reader p50/p95/p99/max=2.074/2.645/3.4019199999999983/11192.289; gold reader p50/p95/p99/max=1.821/2.6282999999999954/3.8839100000000073/50.514; unrelated writer p50/p95/p99/max=1.6355/19.08444999999997/46.39813000000001/53.467. Lock queue p95 ms: writer 393.43399999999997, silver reader 399.2895, gold reader None; lock hold p95 ms: source 391.7609999999999, target 390.92449999999997; commit ms: 25; freshness p95 ms: silver 14426.94, gold 12269.024; WAL bytes 0.0; peak DB+WAL bytes 392222399; retention pin growth bytes 0.0; unrelated completed refreshes 0; EXPLAIN/ANALYZE/BUFFERS records 46 refresh, 60 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/33; catch-up row-id index plans 0; later silver/gold differential plans 26/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| insert | shadow | PASS | 28129 | 3.756789999999979 | 86.83963000000006 | both | silver 5/gold 5 | 0 |
- `insert/shadow` latency ms: writer p50/p95/p99/max=36.376000000000005/67.06524999999992/86.83963000000006/100.143; silver reader p50/p95/p99/max=2.176/2.880649999999994/3.756789999999979/71.65; gold reader p50/p95/p99/max=2.202/2.939/3.8169100000000036/46.386; unrelated writer p50/p95/p99/max=1.44/17.795199999999877/44.40299999999992/53.439. Lock queue p95 ms: writer None, silver reader 98.928, gold reader None; lock hold p95 ms: source None, target 98.928; commit ms: 1906; freshness p95 ms: silver 32572.642549999997, gold 30467.3122; WAL bytes 82537948.0; peak DB+WAL bytes 1672378047; retention pin growth bytes 43704320.0; unrelated completed refreshes 16; EXPLAIN/ANALYZE/BUFFERS records 332 refresh, 57 differential; shadow stage queue/hold ms: snapshot 25/11, cutover 1896/58; bulk/index/catch-up/diff stage ms: 4057/3496/8124/9162; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/5/3/32; catch-up row-id index plans 1; later silver/gold differential plans 25/7.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261207T210358Z-27771 (2026-12-07T21:03:58.050073+00:00)

- Dataset: `25000000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `a35ffedb5c36b3d5bed5cbbcdbd9f3bd735df20e9a602ab3ad1f2f9d2d829100`; runner SHA256: `12755a530600138687a741e6785181fbca1450e13af3ff0a21cd11e855f372c0`; image ID: `sha256:da2ebc750b53d70bda9e3f88613382cd58ef171888b978a5b2b7aa258c24e25c`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-3-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-4-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-3-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771/run-4-mixed-shadow/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 2, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS', 'PASS']}, 'shadow': {'attempts': 2, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL', 'FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261207T210358Z-27771`](../benchmarks/full-refresh-availability/results/20261207T210358Z-27771).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | PASS | 2517243 | 2425.12509 | 2516960.80278 | both | silver 6/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=57.063500000000005/157.17825000000002/2516960.80278/2517001.686; silver reader p50/p95/p99/max=833.4695/1938.0673499999987/2425.12509/3396.606; gold reader p50/p95/p99/max=1.8/3.786/5.829/632.985; unrelated writer p50/p95/p99/max=6.71/14.83/22.47179999999987/493.482. Lock queue p95 ms: writer 358.9515, silver reader 359.50509999999986, gold reader None; lock hold p95 ms: source 358.9515, target 359.34175000000005; commit ms: 733; freshness p95 ms: silver 798877.07, gold 2596341.9574; WAL bytes 5960956293.0; peak DB+WAL bytes 45745780415; retention pin growth bytes 0.0; unrelated completed refreshes 1188; EXPLAIN/ANALYZE/BUFFERS records 1470 refresh, 57 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/31; catch-up row-id index plans 0; later silver/gold differential plans 20/11.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| insert | shadow | FAIL | 7203859 | 5298.147400000001 | 595.7655000000005 | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=83.755/253.8515/595.7655000000005/2797.924; silver reader p50/p95/p99/max=2369.498/3731.138/5298.147400000001/10192.962; gold reader p50/p95/p99/max=3.142/6.34/10.995/567.069; unrelated writer p50/p95/p99/max=9.587499999999999/22.6909/53.58652000000004/582.743. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 7629918.706799999, gold 7052690.024599999; WAL bytes 70632838894.0; peak DB+WAL bytes 80520156863; retention pin growth bytes 12180054016.0; unrelated completed refreshes 636; EXPLAIN/ANALYZE/BUFFERS records 6532 refresh, 0 differential; shadow stage queue/hold ms: snapshot 79/13, cutover None/None; bulk/index/catch-up/diff stage ms: 895071/615415/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/12/0/0; catch-up row-id index plans 4; later silver/gold differential plans 0/0.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.
| mixed | locked | PASS | 2582886 | 2157.2903199999996 | 2582281.7042599996 | both | silver 6/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=60.549/638.698699999999/2582281.7042599996/2582339.381; silver reader p50/p95/p99/max=873.545/1785.5479999999998/2157.2903199999996/4234.047; gold reader p50/p95/p99/max=1.814/3.783/5.283/804.201; unrelated writer p50/p95/p99/max=6.6754999999999995/14.218799999999998/19.737610000000004/790.264. Lock queue p95 ms: writer 370.0195, silver reader 367.8555, gold reader None; lock hold p95 ms: source 370.0195, target 367.75049999999993; commit ms: 703; freshness p95 ms: silver 839097.5009999999, gold 2674255.52; WAL bytes 27031242043.0; peak DB+WAL bytes 45955446463; retention pin growth bytes 0.0; unrelated completed refreshes 1216; EXPLAIN/ANALYZE/BUFFERS records 1623 refresh, 61 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/37; catch-up row-id index plans 0; later silver/gold differential plans 23/14.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| mixed | shadow | FAIL | 4443660 | 5913.272820000007 | 881.4661199999985 | failed/missing | silver 0/gold 0 | n/a |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=90.081/361.32919999999973/881.4661199999985/2579.483; silver reader p50/p95/p99/max=2272.152/4257.444799999999/5913.272820000007/10725.993; gold reader p50/p95/p99/max=3.086/6.608/11.929049999999814/855.641; unrelated writer p50/p95/p99/max=9.378499999999999/22.67725/48.874800000000114/483.617. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 5117285.476749999, gold 4530854.3475; WAL bytes 49218174800.0; peak DB+WAL bytes 66323306175; retention pin growth bytes 7561609216.0; unrelated completed refreshes 550; EXPLAIN/ANALYZE/BUFFERS records 5381 refresh, 0 differential; shadow stage queue/hold ms: snapshot 33/14, cutover None/None; bulk/index/catch-up/diff stage ms: 892903/630110/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/5/0/0; catch-up row-id index plans 2; later silver/gold differential plans 0/0.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `4`: `ABORTED`; build `2`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261208T041623Z-14553 (2026-12-08T04:16:23.105636+00:00)

- Dataset: `25000000` rows; workloads: `mixed`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `348b3ffe3ed7a65b1e4cdcf4411907bd6a523c22740531afc9365241fd5d749e`; runner SHA256: `12755a530600138687a741e6785181fbca1450e13af3ff0a21cd11e855f372c0`; image ID: `sha256:31cdc120537005edaab1e5c9c8c4ec3d62ed8d054129f62b9097233ce7ce543f`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261208T041623Z-14553/hardware.json).
- Runtime PostgreSQL settings: [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261208T041623Z-14553/run-1-mixed-locked/pg-settings.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261208T041623Z-14553/run-2-mixed-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261208T041623Z-14553/run-1-mixed-locked/summary.json), [`shadow/mixed`](../benchmarks/full-refresh-availability/results/20261208T041623Z-14553/run-2-mixed-shadow/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 1, 'completed': 1, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 100.0, 'outcomes_in_denominator': ['PASS']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode mixed --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261208T041623Z-14553`](../benchmarks/full-refresh-availability/results/20261208T041623Z-14553).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| mixed | locked | PASS | 2513754 | 2074.47912 | 2362008.0281799943 | both | silver 5/gold 5 | 0 |
- `mixed/locked` latency ms: writer p50/p95/p99/max=86.189/160.54889999999997/2362008.0281799943/2513696.7320000003; silver reader p50/p95/p99/max=781.969/1665.4144999999999/2074.47912/3390.631; gold reader p50/p95/p99/max=1.813/3.737/5.252/548.01; unrelated writer p50/p95/p99/max=6.5405/14.27475/23.28351000000001/495.631. Lock queue p95 ms: writer 353.55720000000036, silver reader 356.5171499999998, gold reader None; lock hold p95 ms: source 353.55720000000036, target 356.49134999999995; commit ms: 1068; freshness p95 ms: silver 786873.872, gold 2592926.4123; WAL bytes 5449487871.0; peak DB+WAL bytes 45742716607; retention pin growth bytes 0.0; unrelated completed refreshes 1170; EXPLAIN/ANALYZE/BUFFERS records 8169 refresh, 211 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/32; catch-up row-id index plans 0; later silver/gold differential plans 22/10.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| mixed | shadow | FAIL | 3849762 | 127696.86265000002 | 12700570.02012 | failed/missing | silver 0/gold 0 | n/a |
- `mixed/shadow` latency ms: writer p50/p95/p99/max=366643.322/12524316.553/12700570.02012/12760442.911; silver reader p50/p95/p99/max=1511.2365/3573.412599999999/127696.86265000002/1073956.849; gold reader p50/p95/p99/max=2.55/5.422/10.276/1069938.684; unrelated writer p50/p95/p99/max=70530.34150000001/828314.8601999999/1001590.3562399992/1069615.639. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 6955703.24655, gold 6376608.014749999; WAL bytes 43688248089.0; peak DB+WAL bytes 58276107967; retention pin growth bytes 6528909312.0; unrelated completed refreshes 722; EXPLAIN/ANALYZE/BUFFERS records 5077 refresh, 0 differential; shadow stage queue/hold ms: snapshot 64/15, cutover None/None; bulk/index/catch-up/diff stage ms: 750446/499827/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/6/0/0; catch-up row-id index plans 2; later silver/gold differential plans 0/0.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `2`: `ABORTED`; build `1`; error `SHADOW_CANCELLED`; details: `Cancelled by cancel_shadow_refresh()`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.

### Harness run 20261208T113515Z-46602 (2026-12-08T11:35:15.759628+00:00)

- Dataset: `25000000` rows; workloads: `both`; seed: `1561`.
- Commit: `3bcd530f4d9dbe1a0fb37cab5a676f5f750098ce`; source diff SHA256: `348b3ffe3ed7a65b1e4cdcf4411907bd6a523c22740531afc9365241fd5d749e`; runner SHA256: `12755a530600138687a741e6785181fbca1450e13af3ff0a21cd11e855f372c0`; image ID: `sha256:31cdc120537005edaab1e5c9c8c4ec3d62ed8d054129f62b9097233ce7ce543f`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Full hardware capture](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/hardware.json).
- Runtime PostgreSQL settings: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-1-insert-locked/pg-settings.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-2-insert-shadow/pg-settings.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-3-mixed-locked/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`locked/insert`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-1-insert-locked/summary.json), [`shadow/insert`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-2-insert-shadow/summary.json), [`locked/mixed`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602/run-3-mixed-locked/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 2, 'completed': 2, 'passed_correctness_and_cycles': 1, 'completion_rate_pct': 100.0, 'pass_rate_pct': 50.0, 'outcomes_in_denominator': ['PASS', 'ABORTED']}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --rows 25000000 --mode both --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/20261208T113515Z-46602`](../benchmarks/full-refresh-availability/results/20261208T113515Z-46602).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies |
|---|---|---:|---:|---:|---:|---|---:|---:|
| insert | locked | PASS | 2571713 | 2536.908539999996 | 2134324.1518999957 | both | silver 5/gold 5 | 0 |
- `insert/locked` latency ms: writer p50/p95/p99/max=79.94/127.82999999999946/2134324.1518999957/2571464.656; silver reader p50/p95/p99/max=905.7850000000001/2091.10815/2536.908539999996/5248.027; gold reader p50/p95/p99/max=1.783/3.676/5.16/639.682; unrelated writer p50/p95/p99/max=5.763/13.243099999999995/22.997699999999977/283.784. Lock queue p95 ms: writer 360.22289999999987, silver reader 360.9645, gold reader None; lock hold p95 ms: source 360.2135, target 360.9343499999999; commit ms: 778; freshness p95 ms: silver 13615985.553000001, gold 3487992.0470000003; WAL bytes 6422413760.0; peak DB+WAL bytes 45747721919; retention pin growth bytes 0.0; unrelated completed refreshes 1190; EXPLAIN/ANALYZE/BUFFERS records 8309 refresh, 222 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/31; catch-up row-id index plans 0; later silver/gold differential plans 22/9.
- Exact-frontier oracle `oracle_immediate`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
- Exact-frontier oracle `oracle_after_five_cycles`: silver(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); gold(user=0, rowid=0, all=0, internal=none, raw-json=skipped after exact match); passed `True`.
| insert | shadow | FAIL | 3450494 | 4060.584000000003 | 432.17488 | failed/missing | silver 0/gold 0 | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=58.508/179.1163999999999/432.17488/1670.947; silver reader p50/p95/p99/max=1379.304/2611.1415/4060.584000000003/9008.433; gold reader p50/p95/p99/max=2.299/4.554/7.766/1255.494; unrelated writer p50/p95/p99/max=7.6080000000000005/18.721/44.330750000000094/761.017. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source None, target None; commit ms: None; freshness p95 ms: silver 4140457.4359499994, gold 3557781.21285; WAL bytes 44869713754.0; peak DB+WAL bytes 58866849471; retention pin growth bytes 5846392832.0; unrelated completed refreshes 934; EXPLAIN/ANALYZE/BUFFERS records 5499 refresh, 0 differential; shadow stage queue/hold ms: snapshot 79/12, cutover None/None; bulk/index/catch-up/diff stage ms: 758113/498406/None/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/30/0/0; catch-up row-id index plans 10; later silver/gold differential plans 0/0.
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `2`: `FAILED`; build `1`; error `SHADOW_CATCHUP_NONCONVERGENT`; details: `shadow catch-up exceeded shadow_max_catchup_rounds (10) without converging`.
| mixed | locked | ABORTED | 2509578 | n/a | n/a | failed/missing | silver 0/gold 0 | n/a |
- `mixed/locked` latency ms: writer p50/p95/p99/max=n/a/n/a/n/a/n/a; silver reader p50/p95/p99/max=n/a/n/a/n/a/n/a; gold reader p50/p95/p99/max=n/a/n/a/n/a/n/a; unrelated writer p50/p95/p99/max=n/a/n/a/n/a/n/a. Lock queue p95 ms: writer n/a, silver reader n/a, gold reader n/a; lock hold p95 ms: source n/a, target n/a; commit ms: 786; freshness p95 ms: silver n/a, gold n/a; WAL bytes n/a; peak DB+WAL bytes n/a; retention pin growth bytes n/a; unrelated completed refreshes n/a; EXPLAIN/ANALYZE/BUFFERS records 8075 refresh, 0 differential; shadow stage queue/hold ms: snapshot n/a/n/a, cutover n/a/n/a; bulk/index/catch-up/diff stage ms: n/a/n/a/n/a/n/a; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 0/0/0/0; catch-up row-id index plans 0; later silver/gold differential plans 0/0.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.
### Coordinated #1612 qualification sequence (2026-12-09T08:13:57.713375+00:00)

- Result: **INCOMPLETE**; all four planned arms passed: `False`; matching candidate, image, hardware, and PostgreSQL configuration: `False`.
- Aggregate runner status: `STOPPED`; stop reason: `startup profile validation failure; attempt remained INCOMPLETE before dataset setup`.
- Coordinator SHA256: `f702f4528d0d7476d460797a8050712bce420f620eb23df5a53516c2748c4808`; source: [`benchmarks/full-refresh-availability/results/qualification-coordinator-1612-1796803808-18248.py`](../benchmarks/full-refresh-availability/results/qualification-coordinator-1612-1796803808-18248.py).
- Machine-readable sequence record: [`benchmarks/full-refresh-availability/results/qualification-summary-1612-20261209T081357.713317Z.json`](../benchmarks/full-refresh-availability/results/qualification-summary-1612-20261209T081357.713317Z.json).
- Availability counts include every launched attempt, including failures, aborts, and incomplete runs; deferred arms are listed separately and are not measured attempts.
- Attempt 1 classification is `startup profile validation failure`; startup validation stopped before dataset setup, so this attempt exercised no catch-up work.

| Arm | State | Outcome | Refresh state | Passed gates | Raw summary |
|---|---|---|---|---:|---|
| insert shadow | FINISHED | INCOMPLETE | n/a | False | [artifact directory](../benchmarks/full-refresh-availability/results/1612-attempt-1-insert-shadow) |
| mixed shadow | DEFERRED | DEFERRED | n/a | False | n/a |
| mixed locked control | DEFERRED | DEFERRED | n/a | False | n/a |
| insert locked control | DEFERRED | DEFERRED | n/a | False | n/a |

Availability denominator by strategy:
- `locked`: 0 attempts, 0 completed, 0 passed; outcomes `[]`.
- `shadow`: 1 attempts, 0 completed, 0 passed; outcomes `['INCOMPLETE']`.

This coordinator record does not close #1612 or #1561 by itself.

### #1612 retry diagnosis and remediation (2026-12-09)

The 25M attempt completed shadow catch-up and failed before cutover in Phase 3.5. Treat this as an observed implementation failure, not a correctness pass: the exact post-cutover oracle and five downstream cycles did not run.

#### Findings from the retained attempt

- Catch-up converged within the existing profile: 20 rounds captured, 14 progress rounds, 6 held-back rounds, 18,027,002 applied delta rows versus an 18,026,960 estimate, and 8,000 final pending rows below the 10,000 cutover threshold. The 16 GiB retention pin remained within budget. This does not support changing catch-up limits.
- Phase 3.5 compared 25,000,000 old live rows with 43,090,000 shadow rows. The executed `row_number()` plan produced 1 delete plus 18,090,001 inserts: 18,090,002 logical row images, above the unchanged 5,000,000 default. The staged image count is therefore a real safety-limit failure, not cardinality amplification introduced by the query. Since the build failed before cutover, no independent old-to-shadow oracle result exists for this attempt.
- The captured plan sorted both wide relations before matching duplicate `__pgt_row_id` occurrences. The old and shadow external sorts used 8,266,528 KB and 14,234,528 KB of disk respectively; the sort plan width was 313 and the CTE scans exposed width 1,808. The root plan reported 7,481,831 temporary blocks read and 7,482,215 written (8 KiB blocks), with a 46,716,230,864-byte peak temporary directory and 3,321,970 ms execution time. The runner's sampled temp-I/O totals were zero, so those aggregate metrics do not replace the actual `auto_explain` plan evidence.
- The attempt also recorded about 45.0 GB WAL and a 122.4 GB peak host data-volume increase. Raising the row-image cap would let this workload proceed into a large staging and publication transaction; no such default change is authorized here.
- Source writer waits are a separate availability observation. The retained logs show writer backends contending with each other on `ExclusiveLock` for an extension of `erp_sales_a` before Phase 3.5 began. They do not show a Phase 3.5 or cutover table lock causing those waits. The acceptance gate continues to fail on any observed source-writer wait; do not exempt extension locks. A future authorized qualification should correlate lock snapshots by PID, application, relation and statement with host disk and storage telemetry around the wait. Missing a short wait in the 68.6 ms median sampler is not proof that it did not happen.
- The coordinator's later missing-sample signal occurred during artifact compression: the runner removed the raw JSONL after producing gzip, while the coordinator still expected the raw path. That cleanup watchdog was distinct from the database's `SHADOW_DIFF_TOO_LARGE` result.

#### Phase 3.5 implementation

The staged diff now uses a narrow `__pgt_row_id`/`ctid` full join only when runtime catalog checks prove both relations are ordinary, non-inherited heaps with non-null bytea row IDs and row IDs are unique. Uniqueness is proven by a valid immediate unique bytea B-tree index or by a valid row-probe B-tree plus a duplicate-free probe scan. The row probe is a deterministic function of the full row ID; exact row IDs still drive the join. Duplicate IDs, missing proof, partitioned relations, and other unsupported shapes retain occurrence-number matching. No index plan is forced.

The fast path fetches full rows only after matching narrow tuple identifiers and emits the same delete/insert images for changed rows. Both paths stop staging at `shadow_max_diff_rows + 1`; an over-limit transaction reports that lower bound and rolls back before metadata publication or cutover. The configured 5,000,000 default and the source-writer availability gate remain unchanged. Deterministic E2E cases cover nullable 61-column rows, duplicate and empty inputs, exact multiset/row-ID oracles, downstream publication, five differential cycles, and old-live preservation when the cap is exceeded.

The alternatives do not change the decision: `EXCEPT ALL` still needs to compare wide rows and can sort or hash the same large relation; a larger cap changes the accepted resource bound; deriving the diff from catch-up CDC is not proven equivalent when old live storage differs from the source snapshot. Segmented staging could reduce per-transaction work later, but it must preserve atomic visibility, crash cleanup, retention pins, and a total logical-image cap. It would not remove the 18,090,002 required row images in this attempt.

#### Coordinator finalization

Each runner case now records `workload`, `finalizing`, and `finished` lifecycle states. While workload is active, missing, stale, or low free-space samples still interrupt the attempt. During finalization, the coordinator checks current free space on the data volume even if its sample file is being compressed or the sample is stale; aggregate and process deadlines remain active until runner exit. It can read the completed gzip sample when the raw JSONL has been removed. Compression writes a `.gz.partial`, atomically renames it, then removes the raw file, so interruption leaves the raw evidence available. Watchdog and cleanup errors are recorded separately and do not replace a database `FAIL` or `ERROR` outcome.

#### Qualification boundary and evidence

No further 25M qualification or large dataset load was started. The measured logical diff exceeds the current cap, so a new 25M attempt must wait for a separately authorized decision on the safety limit or a correctness-preserving approach that lowers the logical image count. Keep the existing qualification profile, 7,200-second timeout, 16 GiB pin, 20 catch-up rounds, disk reserve, locked default, and availability thresholds intact unless their owner explicitly changes them.

The original 56-entry evidence manifest and its matching byte-for-byte plan snapshot (`benchmarks/full-refresh-availability/results/qualification-plan-snapshot-1612-retry-20261209-a.md`) remain unchanged locally for full-bundle verification. The complete 236 MiB attempt bundle, including raw pgbench logs and the interrupted partial gzip, also remains local. A selected portable subset is committed with the [portable evidence manifest](../benchmarks/full-refresh-availability/results/qualification-portable-evidence-1612-retry-20261209-a.sha256); it includes a cleaned copy of the diagnosis ([qualification-diagnosis-1612-retry-20261209-a.md](../benchmarks/full-refresh-availability/results/qualification-diagnosis-1612-retry-20261209-a.md)), command and metrics-only hardware records, summaries, PostgreSQL settings, round metrics, lock samples, build-state samples, and server log. The original Docker capture and duplicate runner snapshot stay local; the captured runner SHA256 matches `benchmarks/full-refresh-availability/run.py` at base commit `6655a9bf2f4510ce53b4518eab6ee30fcaa654aa`. The portable manifest verifies only those committed files; it does not claim to cover the local-only bundle. The added remediation evidence is not an independent review or a 25M installed-extension qualification.

### #1612 verifier correction and preflight-only result (2026-12-09)

- Root cause: the first attempt compared the intended 16 GiB integer with PostgreSQL's rounded `GUC_REAL` display text. `GucSetting<f64>` stored the exact `2^34` value and the catch-up getter converted it to the same exact `u64`; only the text display rounded to `1.71799e+10` (`17179900000` when parsed as an integer).
- The corrected harness reads the exact integer through `pgtrickle._shadow_max_pin_buffer_bytes()`, the same getter used in the catch-up safety check, and verifies the startup setting source. The no-dataset report is [qualification-preflight-1612-20261209.json](../benchmarks/full-refresh-availability/results/qualification-preflight-1612-20261209.json).
- The installed test image was `pg_trickle_e2e:1612-pin-preflight-20261209-amd64`, image ID `sha256:ba010b428744287beaeeb4519ac00466cd8144e66748b4e1c65fa61d1b43a67d`, `linux/amd64`, matching the prior attempt. It was built from this workspace's `src/` diff (`05f7bdc88ffff08a2084d69bd684934abd44dbe13002c3602359e533ba596eb2`) using the repository E2E Dockerfile with one Cargo build job; the E2E binary compiled from the current test diff (`03be4a52878eeb130f0c30c3a3f543d82b15e2359ad9d092aa180bec30dc374c`).
- The small preflight observed `17179869184` bytes before and after selecting `shadow_required`, with 20 catch-up rounds. It verified all startup profile settings and units, source provenance, CPU/memory/shared-memory container caps, and the existing seven-case frontier oracle. The focused catch-up E2E passed, including the worker log check for exact pin bytes and `max_rounds=20`; the lifecycle GUC E2E passed with defaults `locked` and 10 rounds.
- Preflight exit 2 is an environment blocker, not a profile failure: Docker reports 8,319,438,848 total bytes (7.748 GiB), 270,495,744 bytes below the 8 GiB container cap. After empty PostgreSQL startup, Docker VM `MemAvailable` is 7,536,902,144 bytes (7.019 GiB), 1,004 MiB below that cap. The current disk report has 242,109,444,096 free bytes against the unchanged 31,625,000,000-byte requirement.
- No 25M dataset or qualification workload was started. Attempt 1 remains `INCOMPLETE` with its original checksum-verified evidence and consumed authorization. Do not begin another full-scale attempt until separately authorized and Docker memory plus overhead are sufficient; recheck active host workloads immediately beforehand.
- The retry preflight-only result is [qualification-preflight-1612-retry-20261209-a.json](../benchmarks/full-refresh-availability/results/qualification-preflight-1612-retry-20261209-a.json).

### Harness run 20261209T141203Z-79896 (2026-12-09T14:12:03.925083+00:00)

- Dataset: `25000000` rows; workloads: `insert`; seed: `1561`.
- Commit: `6655a9bf2f4510ce53b4518eab6ee30fcaa654aa`; source diff SHA256: `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`; runner SHA256: `404c373188a180d9e9274a5b7cce17ec76ebba7737b5963f275e70cb21f2b1d4`; image ID: `sha256:ba010b428744287beaeeb4519ac00466cd8144e66748b4e1c65fa61d1b43a67d`; PostgreSQL: `18.7 (Debian 18.7-1.pgdg12+2)`; silver size: `11714961408` bytes.
- Hardware: `macOS-27.2.1-arm64-arm-64bit-Mach-O` `arm64`; 10 logical CPUs; 34359738368 host RAM bytes; Docker 29.10.1 (10 CPUs, 8319438848 RAM bytes). [Portable metrics-only hardware summary](../benchmarks/full-refresh-availability/results/qualification-hardware-1612-retry-20261209-a.json); the original Docker capture remains local.
- Runtime PostgreSQL settings: [`shadow/insert`](../benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow/run-1-insert-shadow/pg-settings.json).
- Per-attempt workload configuration and raw measurements: [`shadow/insert`](../benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow/run-1-insert-shadow/summary.json).
- Qualification result: **INCOMPLETE**.
- Availability denominator: `{'locked': {'attempts': 0, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': None, 'pass_rate_pct': None, 'outcomes_in_denominator': []}, 'shadow': {'attempts': 1, 'completed': 0, 'passed_correctness_and_cycles': 0, 'completion_rate_pct': 0.0, 'pass_rate_pct': 0.0, 'outcomes_in_denominator': ['FAIL']}}`; all attempted strategy runs are counted, including failures.
- Reproduction: `python3 benchmarks/full-refresh-availability/run.py --image pg_trickle_e2e:1612-pin-preflight-20261209-amd64 --rows 25000000 --mode insert --strategy shadow --seed 1561 --batch-min 1000 --batch-max 1000 --build-timeout-seconds 7200 --artifact-dir /Users/grove/projects/pg-trickle1/benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow --qualification-id 1612-retry-20261209-a-attempt-1 --host-data-dir /var/folders/vq/593qxcm57l90w1dlpywl_7nw0000gn/T/pgtrickle-ffavail-data-1612-retry-20261209-a-attempt-1`.
- Raw artifacts: [`benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow`](../benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow).

| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies | #1552 gold staged |
|---|---|---:|---:|---:|---:|---|---:|---:|---|
| insert | shadow | FAIL | 7001344 | 3784.960140000002 | 954.0480000000014 | failed/missing | silver 0/gold 0 | n/a | n/a |
- `insert/shadow` latency ms: writer p50/p95/p99/max=59.400999999999996/222.14139999999972/954.0480000000014/5701.364; silver reader p50/p95/p99/max=1385.412/2284.8035/3784.960140000002/16215.474; gold reader p50/p95/p99/max=2.231/4.301/7.577/684.274; unrelated writer p50/p95/p99/max=6.608/18.475949999999994/54.83630000000021/629.601. Lock queue p95 ms: writer None, silver reader None, gold reader None; lock hold p95 ms: source 68.573, target None; commit ms: None; freshness p95 ms: silver 4219102.3809, gold 6887585.1553; WAL bytes 45001149469.0; peak DB+WAL bytes 66492102335; retention pin growth bytes 6177841152.0; temp bytes/files 0.0/0.0; host disk minimum free bytes 125627498496; unrelated completed refreshes 1770; EXPLAIN/ANALYZE/BUFFERS records 10870 refresh, 0 differential; shadow stage queue/hold ms: snapshot 74/21, cutover None/None; bulk/index/catch-up/diff stage ms: 756047/543638/2348928/None; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: 1/1761/2/0; catch-up row-id index plans 12; later silver/gold differential plans 0/0.
- Availability gates: assessed `True`, passed `False`, checks `{'lock_monitor_sampled': True, 'source_writer_and_readers_ran': True, 'unrelated_stream_completed_during_full': True, 'freshness_was_sampled': True, 'workload_has_no_sql_errors': True, 'source_writer_has_no_observed_wait': False, 'silver_reader_wait_below_50ms': True}`; source writer lock-log events `8`, silver reader lock-log events `0`; unrelated refreshes during measured FULL `1779`, max refresh duration `758.451 ms`, max completion gap `24585.836 ms`.
- Shadow catch-up telemetry: worker max rounds `20`; rounds captured `20`; staged CDC estimate `18026960`; applied delta rows `18027002`; termination `{'state': 'FAILED', 'reason_code': 'SHADOW_DIFF_TOO_LARGE', 'reason': 'Phase 3.5 diff has 18090002 rows, above pg_trickle.shadow_max_diff_rows (5000000)', 'progress_rounds': 14, 'rounds_remaining_of_20': 6, 'elapsed_ms': 7001344, 'approx_duration_budget_remaining_ms': 198656, 'peak_reported_pin_bytes': 7454187520, 'pin_budget_remaining_bytes': 9725681664}`; round details: [`round-metrics.json`](../benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow/run-1-insert-shadow/round-metrics.json).
- Shadow catch-up witness: `COMMITTED`; after baseline frontier `True`; result ``.
- Shadow attempt `1`: `FAILED`; build `1`; error `SHADOW_DIFF_TOO_LARGE`; details: `Phase 3.5 diff has 18090002 rows, above pg_trickle.shadow_max_diff_rows (5000000)`.

This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.
### Coordinated #1612 qualification sequence (2026-12-09T16:26:22.573225+00:00)

- Result: **INCOMPLETE**; all four planned arms passed: `False`; matching candidate, image, hardware, and PostgreSQL configuration: `True`.
- Aggregate runner status: `STOPPED`; stop reason: `insert shadow exited 1 or failed an acceptance gate`.
- Coordinator SHA256: `e6c15a44ab64132e59a593734364106bd192268d44838aeab37286fe1dc48900`; source: [`benchmarks/full-refresh-availability/results/qualification-coordinator-1612-retry-20261209-a.py`](../benchmarks/full-refresh-availability/results/qualification-coordinator-1612-retry-20261209-a.py).
- Machine-readable sequence record: [`benchmarks/full-refresh-availability/results/qualification-summary-1612-20261209T162622.573153Z.json`](../benchmarks/full-refresh-availability/results/qualification-summary-1612-20261209T162622.573153Z.json).
- Availability counts include every launched attempt, including failures, aborts, and incomplete runs; deferred arms are listed separately and are not measured attempts.

| Arm | State | Outcome | Refresh state | Passed gates | Raw summary |
|---|---|---|---|---:|---|
| insert shadow | FINISHED | FAIL | FAILED | False | [`summary.json`](../benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow/summary.json) |
| mixed shadow | DEFERRED | DEFERRED | n/a | False | n/a |
| mixed locked control | DEFERRED | DEFERRED | n/a | False | n/a |
| insert locked control | DEFERRED | DEFERRED | n/a | False | n/a |

Availability denominator by strategy:
- `locked`: 0 attempts, 0 completed, 0 passed; outcomes `[]`.
- `shadow`: 1 attempts, 0 completed, 0 passed; outcomes `['FAIL']`.

This coordinator record does not close #1612 or #1561 by itself.

### Remediation candidate checks (2026-12-09)

The code and harness checks below ran against working-tree candidate based on `6655a9bf2f4510ce53b4518eab6ee30fcaa654aa`. The binary source and E2E-test diff SHA256 was `75285bbcad8b82557a36b504bb9545599ce5aff69261968f560cc0d647f01f35`; the availability-runner, coordinator, and watchdog-test diff SHA256 was `bd1849cf2cfbaa86015e53b85c094c55b0ec5fd6759e169f8aba657bbe173193`. These hashes bind the working-tree diffs to the stated base; the E2E image below was built directly from that candidate workspace.

- `DYLD_LIBRARY_PATH=/private/tmp/codex-llhttp-compat just --shell /opt/homebrew/bin/bash fmt` and the matching `lint` command passed; lint emitted zero warnings. The temporary library path works around the host Cargo/libgit2 and Homebrew llhttp version mismatch.
- `DYLD_LIBRARY_PATH=/private/tmp/codex-llhttp-compat /opt/homebrew/bin/bash scripts/run_unit_tests.sh pg18` passed: 2,760 passed, 0 failed.
- `python3 -m unittest discover -s scripts -p 'test_*.py'` passed: 239 tests, 1 skipped. The focused `scripts.test_shadow_qualification_watchdog` suite passed all 4 tests.
- `python3 benchmarks/full-refresh-availability/run.py --self-check`, `python3 benchmarks/full-refresh-availability/qualify-25m-1612.py --self-check`, `python3 scripts/ci_pr_suite.py --list`, and `git diff --check` passed.
- The final E2E image was `sha256:aa29cba5af3c4b7959e9437b949210942f8723572f5a901c73d0ac74f1e56f66` (`linux/amd64`, built 2026-12-09 18:37:25 UTC) from the candidate source and test diff above. `DYLD_LIBRARY_PATH=/private/tmp/codex-llhttp-compat /opt/homebrew/bin/bash scripts/run_e2e_tests.sh --test e2e_shadow_full_tests --retries 0 --no-fail-fast` passed all 17 tests, with 0 skipped. An earlier run exposed an assertion that expected private relation inventory to be cleared; the test was corrected to verify the relations were dropped and the active marker cleared, then the suite passed against the rebuilt image.
- The E2E result covers small deterministic fixtures and five differential cycles; it does not provide the missing 25M exact oracle, five post-cutover cycles, or a passing source-writer availability result. The candidate checks are revision-bound implementation evidence, not scale qualification.

### Owner-approved availability attribution clarification (2026-12-09)

The owner approved applying the existing #1561 source-writer thresholds to
blocking attributable to the Shadow FULL refresh strategy: Phase 1
(`SNAPSHOT_FENCING`) must remain under 100 ms; Phases 2–4 (`BUILDING`,
`INDEXING`, `CATCHING_UP`, `STAGING_DIFF`, and `CUTOVER`) allow zero waits.
The harness attributes a wait to the refresh only when the blocker PID matches
the active shadow build's registered worker or helper PID. Proven ordinary
writer-to-writer contention, including relation-extension waits, remains
measured and reported separately. It is not erased or combined with the
strategy-specific threshold.

Background-worker candidates without an exact active-build PID match, mixed
blockers, missing blocker identity, and unassigned phases produce an
`INCONCLUSIVE` availability result. They never imply zero shadow-induced
blocking. Exact known threshold violations remain failures. The sampler and
PostgreSQL logs retain phase, waiter and blocker identities, lock kind, target,
and mode where available. Reader availability, workload, and correctness
requirements remain unchanged.

This decision governs future qualification reports only. Historical attempts
retain their original outcomes and gate results. In particular, the 2026-12-09
attempt remains failed under the broader gate then in force; its captured
relation-extension waits were writer-to-writer contention, while refresh
causality was not established. Its summary's 8 waits / 88.294 ms and raw-log
parser's 6 waits / 56.081 ms discrepancy remains unresolved. This policy
clarification does not authorize a new full-scale run or change any historical
artifact or manifest.

### Phase-based disk budget reassessment (2026-12-10; proposal only)

The prior 402 GB component sum is superseded for planning review by the
phase-lifetime model in
[`benchmarks/full-refresh-availability/README.md`](../benchmarks/full-refresh-availability/README.md#2026-12-10-phase-based-disk-reassessment-proposal-only-gate-unchanged).
That model uses the prior attempt's measured 67.376 GB growth at `STAGING_DIFF`
entry, counts stage plus publication-copy overlap at cutover, and models the
published buffer with oracle/downstream temporary work. Its adverse peak is
297,124,946,133 bytes before contingency. Adding 10%, the unchanged
31,625,000,000-byte reserve, and an illustrative 73,275,162,112-byte stop
runway yields 431,737,602,859 bytes. This is not a validated resource bound:
full-scale staging and oracle never completed, WAL slot retention and Docker VM
free capacity are unknown, and the stop runway extrapolates one observed disk
rate. Keep the existing 500,000,000,000-byte initial-free-space gate and all
production/qualification limits unchanged. No qualification or preflight is
authorized by this reassessment.

### Disk safety follow-up (2026-12-10; active gate unchanged)

The coordinator adds a separate 100,000,000,000-byte soft-stop buffer above the
exact 31,625,000,000-byte protected reserve, giving a 131,625,000,000-byte
soft-stop threshold. It samples the host data filesystem every 2 seconds and
the Docker VM root asynchronously on a 10-second start-to-start cadence;
missing, invalid, stale, or unreliable telemetry fails closed. Host samples
older than 10 seconds and Docker VM telemetry missing or stale for 20 seconds
trigger the emergency path. It targets the exact attempt label, gives
PostgreSQL a 2-second Docker stop grace, verifies termination, escalates to
`docker kill` if needed, then cancels the runner process group with short
waits. Host PGDATA is not deleted until Docker confirms the owned container is
gone.

The configured worst case for Docker CLI timeouts is 21 seconds (list 4,
inspect label 4, stop 4, inspect state 3, kill 3, verify state 3); runner
SIGINT/SIGTERM/SIGKILL waits add 15 seconds. A 20-second VM telemetry
startup/stale stop plus the coordinator's 2-second poll gives a nominal total
of 58 seconds when the daemon, kernel, and filesystem respond within their
command and sampling bounds. This is not guaranteed under uninterruptible I/O
or a stalled daemon. A real labeled read-only container stopped and was
verified in 2.136 seconds. A hung synthetic child that ignored SIGINT
escalated to SIGTERM and stopped in about 5.05 seconds with Docker stop
mocked. These tests do not prove PostgreSQL cancellation latency. The existing
300-second path remains for ordinary watchdog/operator cancellation. The fixed
100 GB cushion is a planning allowance, not a proven maximum write volume after
a trigger.

The adverse phase estimate plus 10%, reserve, and soft-stop buffer yields a
calculated candidate of 458,462,440,747 bytes (458.462 GB / 426.98 GiB). The
expected and conservative arithmetic candidates are 318,359,155,341 bytes and
424,600,294,697 bytes. None is an approved replacement gate because no
successful full-scale stage/cutover/oracle run or hard stopping-growth bound
exists. Keep 500,000,000,000 bytes on both host and Docker VM. The earlier
389,120,000,000-byte (389.12 GB) and 349 GiB measurements were insufficient.
A later read-only host measurement before the Rust test build was
495,941,578,752 bytes free (495.942 GB / 461.88 GiB). The read after the build
was 488,591,376,384 bytes (488.591 GB / 455.04 GiB). After removing only this
scratch checkout's generated Cargo build cache, the latest read was
495,042,641,920 bytes free (495.043 GB / 461.04 GiB), 4,957,358,080 bytes
(4.957 GB / 4.62 GiB) below the active requirement and 36.580 GB above the
adverse arithmetic candidate. Neither the earlier 389.12 GB measurement nor
349 GiB meets the unchanged active gate; the latest measurement also fails it.

Read-only Docker inspection found a VM root with 920,426,311,680 bytes
available of 977,896,124,416 bytes, and a sparse Docker.raw file with
994,662,416,384 logical bytes and 9,843,032,064 allocated bytes in the latest
inspection. Docker reported 16,787,615,744 bytes of memory, 10 CPUs, 3.165 GB
of images, zero containers, zero local volumes, and 2.47 GB of build cache. An
earlier inventory's 105.7 GB of local volumes remains historical and untouched
in this task. The qualification preflight checks for zero replication slots,
`wal_keep_size=0`, archive mode off, no archive command/library, and the
observed WAL/checkpoint profile. It does not treat `max_wal_size` as a hard cap
or remove slots. Focused predicate tests pass, but an isolated PostgreSQL 18
fixture could not complete its `docker exec` settings query within the 5-second
CLI bound; the connection reported administrative termination. Thus actual
candidate runtime WAL state remains unverified and is a preflight prerequisite.
No large-diff preflight, qualification arm, or lower gate was activated.

The phase estimates with the 10% contingency, protected reserve, and separate
100 GB stop buffer produce expected, conservative, and adverse arithmetic
requirements of 318,359,155,341 bytes, 424,600,294,697 bytes, and
458,462,440,747 bytes. The adverse value is not a defensible replacement gate:
staging publication, downstream work, oracle overlap, WAL retention, cleanup,
and post-trigger filesystem growth still lack successful full-scale evidence.
Historical pre-run note: at that earlier measurement the machine was
4,957,358,080 bytes below the 500,000,000,000-byte gate; the owner-provided
389.12 GB and 349 GiB figures were also below it. This was superseded before
the 2026-12-10 attempt, whose recorded initial free space is documented below.
The 500,000,000,000-byte gate remains active.

### Single authorized 25M insert-shadow attempt (2026-12-10)

- Attempt `1612-phase35-20261209-retry01-attempt-1` used the published candidate commit and immutable image recorded in the credential-free summary.
- Outcome: **FAIL; qualification INCOMPLETE**. The worker exhausted all 20 progressing catch-up rounds with `SHADOW_CATCHUP_NONCONVERGENT`; the saturated pending probe remained above the 10,000-row convergence threshold. It applied 23,461,002 delta rows across 20 progressing and 7 held-back round events.
- The build consumed 4,736,486 ms and failed before Phase 3.5. Signed-image cardinality and the narrow Phase 3.5 path were not measured. There was no cutover, post-cutover oracle, or downstream differential cycle.
- The exact 16 GiB pin budget and 7,200-second build limit were verified. Peak worker-reported pin use was 9,695,092,736 bytes. Host disk growth peaked at 72,946,053,120 bytes; the disk soft-stop did not trigger.
- Availability remains **INCONCLUSIVE** under the approved attribution policy. Ordinary writer-to-writer relation-extension waits are reported separately; sampled source-writer waits without proven attribution remain unresolved.
- The coordinator stopped after the single insert-shadow arm. The other arms were deferred. Cleanup and watchdog error counts were zero. #1612 and #1561 remain open and unqualified.
- Full catch-up round metrics, resource measurements, availability classification, and comparison with the previous failed attempt are in the [credential-free attempt summary](../benchmarks/full-refresh-availability/results/1612-phase35-20261210-attempt-1-summary.md). Raw logs remain private and were not committed.

### Catch-up comparison and bounded next decision (2026-12-12)

The [comparative analysis](../benchmarks/full-refresh-availability/results/qualification-catchup-comparison-1612-20261212.md)
reconciles both 25M attempts' round telemetry, exact throughput denominators,
frontier movement, HeldBack time, phase costs, probe saturation, availability
attribution, and Docker VM-disk samples. It finds that the later attempt began
with a smaller first CDC-window estimate but ran about 20 minutes longer at a
lower wall-clock applied rate while incoming writer throughput stayed near
4.9–5.0K rows/s. The final applied windows shrank to 43K rows over 6.988 s;
all 20 progressing events advanced their frontier. This supports a possible
convergence trend, but the exact convergence probe remained at its 10,001-row
lower bound and does not reveal the exact pending count.

The comparison corrects the published latest summary's `median applied rate`:
19,100.8 rows/s is SQL shadow-apply time only. The later attempt's
progress-round wall applied rate was 6,589.5 rows/s and its end-to-end catch-up
elapsed rate was 6,586.8 rows/s. New harness output uses separate SQL-apply,
round-wall-applied, and estimated round-wall CDC-input field names; historical
raw JSON remains unchanged.

The same analysis corrects the summary's claim that Docker VM root samples were
absent: the coordinator recorded 565 usable samples with a 912,960,557,056-byte
minimum and no watchdog error or trigger. The metric is `df` on the labeled
container root, not the Docker Desktop virtual-disk file. Availability remains
INCONCLUSIVE: 132 sampled relation-extension wait rows lack blocker identity;
they remain unresolved, not zero shadow blocking.

Recommendation for owner review: a qualification-only 30-progress-round
ceiling is plausible from the contracting final-round sequence, but should not
be activated automatically. The additional ten rounds are estimated at about
4.5 minutes only if they behave like the latest ten; they would consume time
needed for staging and cutover. The prior 3,321,970-ms Phase 3.5 would not fit
the remaining time, while the optimized Phase 3.5 implementation has not been
measured at 25M. The latest 23,461,002 applied delta rows are not the exact
live-to-shadow signed diff; their arithmetic difference to the 25M cap is
1,538,998 rows, but this is not measured cap margin. Keep the current
20-round, 25M-image, 7,200-second and 16-GiB limits unchanged until the owner
reviews those risks. No subsequent full-scale attempt is recommended at this
point; #1612 and #1561 remain open and unqualified.
