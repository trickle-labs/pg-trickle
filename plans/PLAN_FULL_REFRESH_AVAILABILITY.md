# Design Plan: Availability-Preserving FULL Refresh with Protected Shadow Construction, CDC Catch-Up, and Atomic Cutover

| Field | Value |
|---|---|
| **Status** | Suspended indefinitely — research preserved |
| **Priority** | Deferred without a target release |
| **Target repository** | `trickle-labs/pg-trickle` |
| **Path** | `plans/PLAN_FULL_REFRESH_AVAILABILITY.md` |
| **Tracking issue** | [#1519](https://github.com/trickle-labs/pg-trickle/issues/1519) |
| **Related issues / PRs** | [#1486](https://github.com/trickle-labs/pg-trickle/issues/1486), [#1503](https://github.com/trickle-labs/pg-trickle/pull/1503), [#1504](https://github.com/trickle-labs/pg-trickle/pull/1504), [#1511](https://github.com/trickle-labs/pg-trickle/pull/1511), [#1515](https://github.com/trickle-labs/pg-trickle/pull/1515), [#1516](https://github.com/trickle-labs/pg-trickle/pull/1516), [#1520](https://github.com/trickle-labs/pg-trickle/issues/1520), [#1540](https://github.com/trickle-labs/pg-trickle/pull/1540), [#1552](https://github.com/trickle-labs/pg-trickle/issues/1552), [#1554](https://github.com/trickle-labs/pg-trickle/pull/1554) |
| **Baseline reviewed** | `main` at `9d35c1f2d0ffd42c376a33c0b31292fb875eb349` (`v0.109.0`) |
| **Last updated** | 2026-12-26 (suspension only, original baseline retained) |

---

> **Programme suspended.** The [handoff](performance/REPORT_FULL_REFRESH_PROGRAMME_SUSPENSION.md)
> records superseding decisions and resumption gates. Read proposed phases
> below as historical scope. A2 remains unqualified. Locked FULL stays default,
> Shadow FULL stays contained and every safety requirement remains binding.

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

- **Concurrent workload**: continuous 1,000–20,000 row ingestion batches (both insert-only and mixed `INSERT`/`UPDATE`/`DELETE`), continuous point/range readers on `silver` and `gold`, plus an unrelated stream table `other_st`.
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

---

## 8. Narrowed Phased Implementation Roadmap (Independently Reviewable PRs)

Implementation is narrowed to prove PostgreSQL primitives first and solve the `#1486` production shape before expanding to general query shapes and semantic reinitialization. **`full_refresh_strategy` remains `'locked'` by default through Phase 4 qualification**; automatic OID-changing activation requires a separate post-qualification rollout decision.

**Release containment and follow-on sequencing (2026-12-23):** v0.110.0 was shipped with Shadow FULL execution contained and the locked FULL default. That containment is not a qualification verdict. Phases 6–8 below are independent future enhancements, not v0.111.0 commitments or authorization to lift containment. Preserve all earlier evidence, thresholds, safety and qualification requirements; finish [#1561](https://github.com/trickle-labs/pg-trickle/issues/1561), [#1562](https://github.com/trickle-labs/pg-trickle/issues/1562), the convergence work (#1601, #1612), and outstanding Shadow-specific lifecycle, correctness and budget work (#1643, #1644, #1645, #1646, #1649) before extending production admission. A separate qualified rollout decision remains necessary. Roadmap phases refer to implementation milestones, not the numbered transactions/stages of the lifecycle in §6 (in particular, roadmap Phase 6 is not lifecycle Phase 6 retirement).


| Phase / PR | Scope | Primary Files | Explicit Acceptance Criteria |
|---|---|---|---|
| **Prereq (`#1552`)** | **Lazy `stage_bounded_source` in `DeltaStage`** | `src/refresh/delta_stage.rs`, `src/refresh/merge/` | • Skip `stage_bounded_source` whenever DVM delta SQL does not reference `__pgt_bound_<pgt>_<oid>`.<br>• Eliminates `#1552` 25.7M-row copy on `gold.umsatz_kunde_monat` (verified by `EXPLAIN`). |
| **Phase 0 (PR 0) — COMPLETE** | **Prove PostgreSQL 18 Primitives (Mandatory Gate)** | `tests/e2e_shadow_primitives_tests.rs`, `plans/PLAN_FULL_REFRESH_AVAILABILITY.md`, `.github/ci-suites.json` | • PG 18.7 executable proofs cover PO-1, PO-2, PO-3, PO-4, and a real two-BGW Q1 prototype with deterministic lock/latch coordination; no production shadow FULL executor is implemented or activated.<br>• Written evidence and protocol revisions are recorded in §7.3.<br>• The suite is registered in the isolated full-PG18 CI allocation, with a separate feature-gated Phase 0 BGW step. |
| **Phase 1 (PR 1)** | **Durable Lifecycle, Ownership Fencing, Unified Retention Sync & Budgets** | `src/lib.rs`, `sql/` upgrade migration, `src/catalog.rs`, `src/config/scheduler.rs`, `src/refresh/codegen.rs`, `src/cdc/mod.rs`, `src/scheduler/mod.rs` (`recover_from_crash`), `src/scheduler/scheduler_loop.rs`, `src/api/recovery.rs` | • Non-cascading `pgtrickle.pgt_shadow_builds` (fresh + upgrade SQL) with `generation`, `owner_lock_key`, `storage_fingerprint`, `shadow_fingerprint`, `frozen_sources`, `diff_from_frontier`, `diff_to_frontier`.<br>• Unified per-source retention lock across GC, ST-GC, partition detach, compaction, buffer reset, capture repair, and pin registration.<br>• Session-lock liveness, CAS transitions, OID-verified reaper, `cancel_shadow_refresh`, and §6.5 budgets/GUCs.<br>• Unit + E2E tests for retention races, crash recovery, concurrent `drop_stream_table`, and cancellation. |
| **Phase 2 (PR 2)** | **Minimal Same-Query Shadow FULL (Scans, Projections, `UNION ALL`, No Downstreams)** | `src/shmem.rs`, `src/scheduler/dispatch.rs`, `src/api/mod.rs` (`defer_indexes`, extension-owned shadow + Phase 0 DML guard), `src/api/alter.rs` (read-only auth check), `src/refresh/shadow_eligibility.rs`, `src/refresh/shadow_build.rs`, `src/refresh/shadow_catchup.rs`, `src/refresh/shadow_cutover.rs` | • §5.1 eligibility + canonical live `storage_fingerprint` & `shadow_fingerprint` + `locked \| shadow_preferred \| shadow_required \| auto` strategy.<br>• Extension-owned shadow relation with DML guard installed at creation (`OWNER TO <original_owner>` transferred only at cutover).<br>• `READ COMMITTED` Helper ($O(1)$ post-lock `L_0`) + Builder pre-`Imported` `AccessShareLock` + `Exported → Imported → PinCommitted` handoff + `NOWAIT`/short-wait phase-deadline locking.<br>• Baseline-seeded `ShadowCatchupExecutor` with explicit `HeldBack` handling.<br>• Atomic cutover (preserving `_bump_contract_generation` + carrying forward comparable cost samples) + deferred retirement.<br>• Passes all Phase 2 correctness, 2PC, fingerprint-drift, crash, and budget E2E tests. |
| **Phase 3 (PR 3)** | **Deferred Downstream ST Propagation (`silver → gold`) & Operator API** | `src/refresh/shadow_cutover.rs`, `src/refresh/codegen.rs`, `src/api/mod.rs` (upstream `FOR SHARE` on downstream registration/removal), `src/api/alter.rs`, `src/api/refresh_ops.rs`, `docs/SQL_REFERENCE.md`, `docs/ARCHITECTURE.md`, `docs/CONFIGURATION.md`, `docs/TROUBLESHOOTING.md` | • Explicit upstream `pgt_stream_tables FOR SHARE` lock in `create_stream_table`, `alter_stream_table_query`, and `drop_stream_table` serializing topology changes against Phase 4 `FOR UPDATE`.<br>• Phase 3.5 LSN-free diff staging (`__pgt_shadow_diff_*`) recording `diff_from_frontier` / `diff_to_frontier` (no extra catch-up after `STAGING_DIFF`); Phase 4 sorted `{self} ∪ downstreams` locking, frontier/topology assertion, `set_sync_commit_for_buffer`, `validate_st_change_buffer`, fresh `L_pub` stamp, and `pgt_dependencies.source_relid` migration.<br>• Exposes `start_shadow_full_refresh()`, `CALL refresh_stream_table_concurrent()`, `cancel_shadow_refresh()`, `shadow_build_status()`.<br>• Passes downstream advancement, topology mutation, and `silver → gold` differential continuity E2E tests. |
| **Phase 4 (PR 4)** | **Original `#1486` 25M-Row Scale Qualification** | `benchmarks/full-refresh-availability/`, `plans/PLAN_FULL_REFRESH_AVAILABILITY.md` (evidence appendix) | • Run full §7.4 25M-row, 11 GB, 61-column `silver → gold` benchmark comparing Locked FULL vs. Shadow FULL.<br>• Publish actual `EXPLAIN (ANALYZE, BUFFERS)`, queue/hold/commit histograms, disk/WAL/pin peaks, and exact reference-oracle witnesses.<br>• Keep `full_refresh_strategy = 'locked'` as default pending explicit OID-compatibility rollout decision. |
| **Phase 5 (Follow-on PRs)** | **Expand Eligibility & Identity Model** | `src/refresh/shadow_*.rs`, `src/lib.rs`, `src/catalog.rs` | • Extend eligibility to joins, aggregates (with auxiliary-column oracle verification), and frozen-contract semantic `needs_reinit`.<br>• Separate `semantic_generation` / `storage_generation` / `cost_model_generation` cleanly.<br>• Evaluate partitioned targets, tablespace/ACL/comment cloning, WAL CDC mode, and post-qualification default activation. |

| **Phase 6 (follow-on PRs, [#1800](https://github.com/trickle-labs/pg-trickle/issues/1800))** | **Keep the active generation fresh during shadow construction** | Shared scheduler, retention, `src/refresh/shadow_*.rs`, catalog/frontiers, installed E2E and availability harness | • Blocked by #1561, #1562, #1643, #1644, #1645, #1646, #1649.<br>• Independently maintain active and candidate frontiers, with exact retention and fenced publication against the actual live state.<br>• Qualify live freshness, exact downstream continuity, recovery, bounded waits and resource limits against the frozen-live baseline (§8.1). |
| **Phase 7 (follow-on PRs, [#1801](https://github.com/trickle-labs/pg-trickle/issues/1801))** | **Availability-preserving ALTER QUERY / semantic deployment** | Shared shadow lifecycle, `src/api/alter.rs`, scheduler/catalog, SQL API/docs, installed E2E | • Blocked by #1562, #1800.<br>• Private candidate semantic contract, source/column capture, stable logical identity and bounded atomic publication; initially compatible output contracts only.<br>• Exact old-to-new downstream transition and fail-closed PostgreSQL dependency checks; qualify concurrent deployment, failure and upgrade paths (§8.2). |
| **Phase 8 (follow-on PRs, [#1802](https://github.com/trickle-labs/pg-trickle/issues/1802))** | **Opt-in availability-preserving dbt stream-table deployments** | `dbt-pgtrickle/macros/materializations/stream_table.sql`, macro wrappers, integration tests, documentation and changelog | • Blocked by #1800, #1801.<br>• Route opt-in unchanged FULL and changed SQL through qualified engine operations, not raw swaps or drop/recreate.<br>• Verify capability detection, idempotent durable completion, DAG ordering, legacy behavior and dbt transaction semantics (§8.3). |

### 8.1 Phase 6 — Dual-generation live freshness (#1800)

The initial same-query protocol (§4–§6) freezes `live` at its old publication
frontier. It provides reader availability but not refresh-schedule freshness.
A later, separately qualified protocol should let the active generation
continue admitted differential refreshes while private candidate storage is
built and incrementally caught up. Reuse the existing Shadow FULL lifecycle;
do not create an independent refresh engine or change the original frozen-live
correctness proof retroactively.

**Required design/proof before runtime implementation:**

- Begin with qualified same-query deferred stream tables and local CDC. Separate
  active/candidate execution state, frontiers, retention consumers and generation
  ownership. Use the unified per-source retention lock to prove the retained
  history suffices for both independently advancing consumers, including
  compaction, reset, repair and cancellation. Candidate work must not advance the
  live frontier or emit candidate output before publication.
- Reconcile live refresh dispatch, candidate ownership and worker limits. Allow
  ordinary differential refresh of active storage; defer or reject competing
  FULL/reinitialization, unsupported synchronous or strict atomic graph paths,
  concurrent incompatible DDL or ambiguous generation ownership.
- A diff staged against a moving live table is not sufficient: the §4–§6
  frozen-live equality check cannot be dropped. Prove a bounded final publication
  protocol that reconciles staged signed row images/multiplicities with the actual
  committed active generation/frontier, and preserves downstream publication
  ordering. Fence and revalidate both generation identities, frontiers, topology
  and storage contracts. Stage expensive work outside target ACCESS EXCLUSIVE;
  the publication transaction must atomically commit the replacement,
  catalog/frontier state, exact downstream transition and durable outcome.
- On pre-publication cancellation, admission failure, budget exhaustion or
  crash, the old generation remains serving and refreshable. After a committed
  publication, failed retirement is recoverable housekeeping, not permission to
  republish or fall back to blocking FULL. An availability-required request must
  fail/defer closed if no safe path can complete.
- Before enabling admission, specify quantitative budgets for live and
  candidate lag, convergence, worker slots, disk/index headroom, pinned CDC,
  WAL and unrelated scheduler impact. Measure reader availability, source
  writer waits and live freshness separately; expose both frontiers/lag/build
  progress, cancellation and terminal outcome. Do not promise literal
  lock-free execution or convergence under arbitrary write load.

**Qualification gate:** Installed E2E with concurrent INSERT/UPDATE/DELETE,
prepared transactions, long readers, live refresh/catch-up races, topology and
DDL drift, failures at each lifecycle stage and restart/retirement reconciliation.
At publication and after at least five differential cycles compare exact visible
rows, row IDs, multiplicities, auxiliary state and downstream output against
the reference oracle. Compare on matching reproducible workloads against the
qualified frozen-live baseline, including the original 25M-row topology where
applicable, reporting source/reader waits, active and candidate lag, WAL,
disk and pin peaks, unrelated progress and failed attempts. Retain previous
qualification gates, document support/diagnostics/recovery and require an
explicit rollout decision.

### 8.2 Phase 7 — Availability-preserving ALTER QUERY (#1801)

Use Phase 6's shared lifecycle to deploy changed defining SQL without freezing
the active definition during candidate construction. The existing synchronous,
transactional ALTER QUERY and `create_or_replace_stream_table()` semantics
remain supported; the multi-transaction operation is a distinct opt-in contract,
not an implicit change to those APIs.

- Freeze the new semantic execution contract as in Phase 5, including rewritten
  SQL, admitted plan, dependencies, captured columns, search path, function/view
  references, owner and permissions, auxiliary state and query hash. Safely
  register any newly required sources/capture columns before proving the
  candidate baseline and retain the old generation's obligations until safe
  retirement. Detect semantics or topology drift rather than silently catching
  up with a different query.
- Start with compatible output schemas and qualified deferred streams.
  Candidate indexes, constraints, row identity, owner/grants/RLS, replica
  identity, guard triggers and supported storage properties must be valid before
  publication. Unsupported or incompatible layouts must be rejected before live
  mutation; no silent loss of privileges or dependent objects.
- At a proved publication frontier, atomically publish the candidate definition
  and hash, storage/semantic generations, stable logical `pgt_id` and public
  name, dependency edges/frontier metadata and exact old-to-new signed output
  transition. Ensure downstream managed streams receive the right ordered
  delta and converge under the new semantics. Do not claim per-model cutover
  makes a multi-model graph deployment atomic.
- A PostgreSQL rename does not rebind ordinary persisted catalog dependencies.
  Ordinary views, foreign keys, composite types, publications, external delta
  consumers and other OID-bound objects require an explicit compatibility
  contract: preserve/rebind only if independently qualified, otherwise reject
  preflight. No CASCADE, silent stale dependents or unproved OID-preserving
  catalog surgery. Any physical-swap research remains subject to Q5.
- Design a capability-detectable start/status/wait/cancel interface with a
  durable operation identity. Reconcile retries, timeouts, concurrent deployment,
  cancellation and lost connection against the durable outcome. Reject an
  unsupported caller transaction context before effects. Failure before
  publication leaves the active contract unchanged; post-publication reversal
  is a separate validated deployment, not an unconditional rename-back.

**Qualification gate:** Prove snapshot/capture changes across admitted added
and removed sources/columns, live freshness under ingestion, exact new output
(including auxiliary state and downstream aggregates) immediately after cutover
and after at least five subsequent differential cycles. Exercise DDL/function/
view drift, dependency eligibility, permissions/indexes, prepared plans and
cursors, pre-/mid-/post-publication errors, cancellation and crash/restart.
Measure bounded waits, freshness, resource and scheduler impact; validate fresh
install and supported upgrades and the unchanged legacy transaction semantics.
Broader schema changes, strict or immediate graph contracts, remote CDC and
unsupported storage remain out of scope until independently qualified.

### 8.3 Phase 8 — Opt-in dbt deployments (#1802)

Expose only the qualified engine operations in the existing Jinja-only
`dbt-pgtrickle` materialization on stock dbt-postgres. A proposed configuration
(not a currently supported API or final naming decision) is:

```jinja
{{ config(
    materialized='stream_table',
    schedule='5s',
    zero_downtime={'enabled': true}
) }}
```

| Model run | Opt-in behavior, subject to qualified admission |
|---|---|
| First creation | Normal creation. |
| Existing unchanged SQL, ordinary run | No-op or admitted configuration-only update. |
| Existing changed SQL | One semantic deployment through Phase 7. |
| Existing unchanged SQL, `--full-refresh` | One Phase 6 availability-preserving rebuild. |
| Existing changed SQL, `--full-refresh` | One semantic deployment, not two rebuilds. |
| Required availability unavailable (old/contained engine, ineligible model/graph/layout) | Model-specific diagnostic; no destructive DDL or silent blocking fallback. |
| Opt-in absent/disabled | Preserve existing materialization and full-refresh behavior. |

Use existing safe SQL quoting and macro conventions, hooks, cache/returned
relations and explicit supported transaction boundaries. Start/wait/status/
cancel must not keep a blocking dbt transaction open or roll back required
operation registration. Do not report success before durable publication;
resolve ambiguous connection loss/retries by build identity and leave cleanup
to the engine. Downstream `ref()` models run only after the committed upstream
generation is visible; do not promise atomic deployment of an entire dbt DAG.

**Qualification gate:** Compile tests with and without opt-in; installed dbt
integration (`just test-dbt`) covers all paths in the table, DAG selection,
continuing readers/writers and freshness, exact downstream results, supported
metadata and permissions, model config incompatibilities, unavailable APIs,
timeouts, cancellation, interrupted connections and idempotent reruns. Check
legacy behavior and the supported dbt versions. Document configuration,
capability/containment, measured contract and limitations, operation monitoring,
resource budgets, recovery and migration in the package README, integration
docs and changelog. Do not introduce a macro-local rename/backfill/CDC engine.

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
