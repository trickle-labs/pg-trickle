<!-- AUTO-GENERATED — do not edit by hand.
     Run `python3 scripts/gen_catalogs.py` to regenerate.
     CI fails if this file is out of date with source code. -->

# GUC Reference — pg_trickle

**171 configuration parameters** extracted from `src/config/`.

See [docs/CONFIGURATION.md](CONFIGURATION.md) for full descriptions and usage examples.


| GUC name | Type | Default | Description |
|----------|------|---------|-------------|
| `pg_trickle.adaptive_batch_coalescing` | `bool` | `true` | Disable if the batched query plan is unexpectedly slow (rare). |
| `pg_trickle.adaptive_merge_strategy` | `bool` | `false` | Default `false` — the fixed `merge_strategy` GUC governs. |
| `pg_trickle.adaptive_workers` | `bool` | `false` | Worker admission remains bounded by `max_dynamic_refresh_workers`; the adaptive target starts at the configured floor and moves one worker at a time after three matching observations. |
| `pg_trickle.adaptive_workers_max` | `int4` | `8` | v0.90.0: Upper bound for adaptive worker demand. |
| `pg_trickle.adaptive_workers_min` | `int4` | `1` | v0.90.0: Lower bound for adaptive worker demand. |
| `pg_trickle.agg_diff_cardinality_threshold` | `int4` | `1000` | Set to 0 to disable the cardinality warning. |
| `pg_trickle.aggregate_fast_path` | `bool` | `true` | B-1: Aggregate fast-path — use explicit DML instead of MERGE for GROUP BY queries where all aggregates are algebraically invertible (COUNT, SUM, AVG, etc.). |
| `pg_trickle.algebraic_drift_reset_cycles` | `int4` | `0` | Set to 0 to disable periodic drift reset (default). |
| `pg_trickle.allow_circular` | `bool` | `false` | When `false` (default), cycle detection rejects any stream table creation that would introduce a cycle in the dependency graph. |
| `pg_trickle.analyze_before_delta` | `bool` | `true` | PERF-5: Analyze staged CDC windows before every delta execution. |
| `pg_trickle.auto_backoff` | `bool` | `true` | This prevents CPU runaway when a stream table's refresh cost exceeds its schedule budget and an operator is not available to respond manually. |
| `pg_trickle.auto_index` | `bool` | `true` | When enabled, `create_stream_table()` automatically creates indexes on GROUP BY keys, DISTINCT columns, and adds INCLUDE clauses to the `__pgt_row_id` index for stream tables with ≤ 8 output columns when the identity and output values have a bounded combined size. |
| `pg_trickle.backpressure_consecutive_limit` | `int4` | `3` | Default: 3 cycles. |
| `pg_trickle.block_source_ddl` | `bool` | `true` | Default is `true` (enabled) as of v0.11.0 — set to `false` to restore the previous permissive behavior (DDL triggers reinitialization instead of blocking). |
| `pg_trickle.buffer_alert_threshold` | `int4` | `1000000` | When any source table's change buffer exceeds this number of rows, a `BufferGrowthWarning` alert is emitted. |
| `pg_trickle.buffer_partitioning` | `text` | `"off"` | Controls whether change buffer tables use `PARTITION BY RANGE (lsn)`: - `"off"` (default): Unpartitioned heap tables (current behaviour). |
| `pg_trickle.cdc_capture_mode` | `text` | `"discard"` | Use `pgtrickle.cdc_capture_mode()` to inspect the active mode at runtime. |
| `pg_trickle.cdc_mode` | `text` | `"trigger"` | - `"trigger"` (default): Use trigger-based CDC. |
| `pg_trickle.cdc_paused` | `bool` | `false` | Default: `false` (CDC writes are enabled). |
| `pg_trickle.cdc_trigger_mode` | `text` | `"statement"` | Changing this GUC takes effect for newly created stream tables. |
| `pg_trickle.change_buffer_durability` | `ChangeBufferDurability` | `—` | This GUC supersedes `pg_trickle.unlogged_buffers` (which is now a compatibility alias: `true` maps to `"unlogged"`, `false` to `"logged"`). |
| `pg_trickle.change_buffer_schema` | `text` | `"pgtrickle_changes"` | Schema name for change buffer tables. |
| `pg_trickle.citus_st_lock_lease_ms` | `int4` | `60000` | Default: 60 000 ms (60 seconds). |
| `pg_trickle.citus_worker_retry_ticks` | `int4` | `5` | Default: 5 ticks. |
| `pg_trickle.cleanup_use_truncate` | `bool` | `true` | Compatibility setting. |
| `pg_trickle.columnar_backend` | `text` | `"none"` | When set, `create_stream_table()` uses the specified columnar backend and routes differential refresh to the `delete_insert` strategy (columnar backends are append-only). |
| `pg_trickle.commit_timestamp_tracking` | `bool` | `false` | Default: `false` (disabled to avoid overhead when `track_commit_timestamp` is off). |
| `pg_trickle.compact_threshold` | `int4` | `100000` | Set to 0 to disable compaction. |
| `pg_trickle.connection_pooler_mode` | `text` | `"off"` | Overrides the per-ST `pooler_compatibility_mode` for all stream tables. |
| `pg_trickle.cost_cache_capacity` | `int4` | `256` | Default: 256. |
| `pg_trickle.cost_model_safety_margin` | `float8` | `0.8` | Elective FULL requires DIFF duration to exceed FULL duration times the maximum of 1.0, prediction_ratio, and cost_model_safety_margin. |
| `pg_trickle.deep_join_l0_scan_threshold` | `int4` | `4` | Default: 4 (matches the previously hardcoded `DEEP_JOIN_L0_SCAN_THRESHOLD`). |
| `pg_trickle.default_schedule_seconds` | `int4` | `1` | Default: 1 s. |
| `pg_trickle.delta_amplification_threshold` | `float8` | `100.0` | Set to 0.0 to disable amplification detection. |
| `pg_trickle.delta_enable_nestloop` | `bool` | `true` | When disabled, `SET LOCAL enable_nestloop = off` is applied before running generated delta SQL, including shadow catch-up. |
| `pg_trickle.delta_work_mem` | `int4` | `0` | Set to 0 (default) to inherit the session `work_mem`. |
| `pg_trickle.delta_work_mem_cap_mb` | `int4` | `256` | PERF-004 (v0.70.0): Default changed from 0 (disabled) to 256 MB. |
| `pg_trickle.diff_output_format` | `text` | `"split"` | Controls how the DI-2 aggregate UPDATE-split surfaces changes: - `"split"` (default): Emit DELETE+INSERT pairs for aggregate UPDATEs. |
| `pg_trickle.differential_max_change_ratio` | `float8` | `0.15` | Set to 0.0 to disable adaptive fallback (always use DIFFERENTIAL). |
| `pg_trickle.disk_headroom_mb` | `int4` | `1024` | This is a warning threshold, not a promise about PostgreSQL or source-table growth. |
| `pg_trickle.distinct_agg_max_values_per_group` | `int4` | `10000` | `COUNT(DISTINCT x)`, `SUM(DISTINCT x)`, and `AVG(DISTINCT x)` use scoped PostgreSQL re-aggregation for affected groups. |
| `pg_trickle.drain_timeout` | `int4` | `60` | Default: 60 seconds. |
| `pg_trickle.drain_timeout_max_seconds` | `int4` | `86400` | v0.85.0: Hard upper bound for explicit drain waits. |
| `pg_trickle.dvm_decision_trace` | `bool` | `false` | When enabled, the DVM logs JSON events containing operator paths, output schemas, snapshot plans, and generated delta CTEs. |
| `pg_trickle.enable_centroid_state` | `bool` | `false` | Enable experimental algebraic maintenance for supported vector averages. |
| `pg_trickle.enable_change_buffer_fanout` | `bool` | `true` | Disable only if the shared cache is producing incorrect change-detection results (should not occur in practice). |
| `pg_trickle.enable_fused_refresh` | `bool` | `false` | Deprecated compatibility setting; CTE-fused execution is disabled for correctness. |
| `pg_trickle.enable_output_delta_qualification` | `bool` | `false` | Enable the constrained Delta V1 recovery qualification API. |
| `pg_trickle.enable_trace_propagation` | `bool` | `false` | When `true`, trace context is propagated through refresh cycles for distributed tracing with OpenTelemetry. |
| `pg_trickle.enable_vector_agg` | `bool` | `false` | F4 (v0.37.0): Enable pgVectorMV — incremental vector aggregate operators. |
| `pg_trickle.enabled` | `bool` | `true` | Master enable/disable switch for the extension. |
| `pg_trickle.enforce_backpressure` | `bool` | `false` | Default: `false` (alerts only, no throttling). |
| `pg_trickle.experimental_graph_v1` | `bool` | `false` | Deprecated compatibility setting. |
| `pg_trickle.explain_annotations` | `bool` | `false` | Add pg_trickle properties to PostgreSQL EXPLAIN output. |
| `pg_trickle.force_full_refresh` | `bool` | `false` | Useful for SRE diagnosis when a cluster-wide `refresh_strategy = 'full'` still has DIFFERENTIAL STs due to explicit per-ST row values. |
| `pg_trickle.foreign_table_polling` | `bool` | `false` | When enabled, foreign tables used in DIFFERENTIAL / IMMEDIATE mode defining queries will be supported via a snapshot-comparison approach: before each refresh cycle the scheduler materializes a snapshot of the foreign table into a local shadow table, then computes EXCEPT ALL deltas against the previous snapshot. |
| `pg_trickle.frontier_holdback_mode` | `text` | `"xmin"` | Select an optional scheduler margin after the mandatory source writer proof. |
| `pg_trickle.frontier_holdback_probe_cache_ms` | `int4` | `250` | Compatibility setting. |
| `pg_trickle.frontier_holdback_warn_seconds` | `int4` | `60` | #536: Emit a WARNING when the frontier holdback has been active for longer than this many seconds. |
| `pg_trickle.full_refresh_strategy` | `text` | `"locked"` | Controls FULL refresh execution strategy: `'locked'` (default), `'shadow_preferred'`, `'shadow_required'`, or `'auto'`. |
| `pg_trickle.fuse_default_ceiling` | `int4` | `0` | Set to 0 to disable the global default ceiling (per-ST ceiling only). |
| `pg_trickle.fused_refresh_max_delta_rows` | `int4` | `500000` | Deprecated compatibility setting; the retired CTE-fusion executor ignores this limit. |
| `pg_trickle.history_prune_interval_seconds` | `int4` | `60` | Default: 60 seconds. |
| `pg_trickle.history_retention_days` | `int4` | `90` | Default: 90 days. |
| `pg_trickle.invalidation_ring_capacity` | `int4` | `1024` | Default: 1024. |
| `pg_trickle.ivm_recursive_max_depth` | `int4` | `100` | Set to 0 to disable the UNION ALL depth guard. |
| `pg_trickle.ivm_topk_max_limit` | `int4` | `1000` | TopK queries with `LIMIT > threshold` are rejected in IMMEDIATE mode because inline recomputation of large result sets adds unacceptable latency to the trigger path. |
| `pg_trickle.ivm_use_enr` | `bool` | `false` | Transition ENRs are not available across the PL/pgSQL-to-Rust SPI boundary, so pg_trickle currently uses the temp-table path regardless of this value. |
| `pg_trickle.l1_cache_max_entries` | `int4` | `256` | Note: `pg_trickle.template_cache_max_entries` caps the L2 (MERGE template) cache; this GUC caps the L0/L1 (delta-template / placeholder-resolver) caches that live in `src/dvm/mod.rs`. |
| `pg_trickle.lag_aware_scheduling` | `bool` | `false` | Off by default — use static quotas. |
| `pg_trickle.load_shed_threshold` | `float8` | `0.80` | v0.87: Pressure threshold for deferring non-urgent scheduled work. |
| `pg_trickle.log_delta_sql` | `bool` | `false` | **Do not enable in production** — every refresh will emit potentially large SQL strings to the server log. |
| `pg_trickle.log_format` | `text` | `"text"` | - `"text"` (default): Standard PostgreSQL log format. |
| `pg_trickle.log_merge_sql` | `bool` | `false` | Intended for debugging MERGE query generation only. |
| `pg_trickle.matview_polling` | `bool` | `false` | When `true`, materialized views referenced in DIFFERENTIAL/IMMEDIATE defining queries will be supported via a snapshot-comparison approach (same mechanism as foreign table polling). |
| `pg_trickle.max_buffer_rows` | `int4` | `1000000` | Set to 0 to disable the limit. |
| `pg_trickle.max_bulk_api_items` | `int4` | `256` | Maximum items accepted by a bulk API call. |
| `pg_trickle.max_change_buffer_alert_rows` | `int4` | `0` | Set to 0 to disable (default). |
| `pg_trickle.max_concurrent_refreshes` | `int4` | `4` | Default: 4. |
| `pg_trickle.max_consecutive_errors` | `int4` | `3` | Default: 3. |
| `pg_trickle.max_control_targets` | `int4` | `64` | Maximum stream-table targets accepted by a pause/resume API call. |
| `pg_trickle.max_delta_estimate_rows` | `int4` | `0` | Set to 0 to disable the estimation check (default). |
| `pg_trickle.max_diff_ctes` | `int4` | `1000` | Complex queries with many operators, joins, and set operations can produce hundreds of CTEs. |
| `pg_trickle.max_dynamic_refresh_workers` | `int4` | `4` | This is distinct from `pg_trickle.max_concurrent_refreshes`, which is the per-database dispatch cap. |
| `pg_trickle.max_fixpoint_iterations` | `int4` | `100` | When stream tables form a cyclic dependency (circular reference), the scheduler iterates to a fixed point. |
| `pg_trickle.max_grouping_set_branches` | `int4` | `64` | Maximum allowed grouping set branches for CUBE/ROLLUP expansion (EC-02). |
| `pg_trickle.max_parallel_workers` | `int4` | `0` | Default 0 = serial mode (existing behavior preserved). |
| `pg_trickle.max_parse_depth` | `int4` | `64` | Prevents stack-overflow crashes on pathological queries with deeply nested subqueries, CTEs, or set operations. |
| `pg_trickle.max_parse_nodes` | `int4` | `100000` | Queries that exceed this limit are rejected with `QueryTooComplex` to prevent unbounded memory allocation in the parse advisory warnings cache and CTE registry. |
| `pg_trickle.memory_budget_mb` | `int4` | `256` | The default value of 256 is an automatic sentinel: it derives a budget from memory visible to PostgreSQL. |
| `pg_trickle.merge_join_strategy` | `text` | `"auto"` | Controls the join strategy hint applied via `SET LOCAL` during MERGE: - `"auto"` (default): delta-size heuristics choose the strategy. |
| `pg_trickle.merge_planner_hints` | `bool` | `true` | Deprecated — use `pg_trickle.planner_aggressive` instead. |
| `pg_trickle.merge_seqscan_threshold` | `float8` | `0.001` | Set to 0.0 to disable this optimization. |
| `pg_trickle.merge_strategy` | `text` | `"auto"` | The former `"delete_insert"` value was removed in v0.19.0 (CORR-1). |
| `pg_trickle.merge_strategy_threshold` | `float8` | `0.01` | Default: 0.01 (1%). |
| `pg_trickle.merge_work_mem_mb` | `int4` | `64` | A higher value lets PostgreSQL use larger hash tables for the MERGE join, avoiding disk-spilling sort/merge strategies on large deltas. |
| `pg_trickle.metrics_bind_address` | `text` | `"127.0.0.1"` | Must be a literal IPv4 or IPv6 address. |
| `pg_trickle.metrics_port` | `int4` | `0` | Set to 0 (default) to disable the exporter. |
| `pg_trickle.metrics_request_timeout_ms` | `int4` | `5000` | Default: 5000 (5 seconds). |
| `pg_trickle.min_schedule_seconds` | `int4` | `1` | Default: 1 s. |
| `pg_trickle.notify_coalesce_ms` | `int4` | `250` | Default: 250 ms. |
| `pg_trickle.online_schema_evolution` | `bool` | `false` | Default: `false` (standard ALTER QUERY reinit behaviour). |
| `pg_trickle.otel_endpoint` | `text` | `None` | Set to `NULL` / empty to disable OTEL export (default). |
| `pg_trickle.parallel_refresh_mode` | `text` | `"on"` | - `"on"` (default as of v0.11.0): Enable true parallel refresh via   dynamic workers. |
| `pg_trickle.part3_max_scan_count` | `int4` | `5` | Maximum number of child scans at which nested-join delta CTEs are forced NOT MATERIALIZED. |
| `pg_trickle.per_database_worker_quota` | `int4` | `0` | Set to 0 (default) to disable per-database quotas — all databases share `max_dynamic_refresh_workers` on a first-come-first-served basis, bounded per coordinator by `max_concurrent_refreshes`. |
| `pg_trickle.pipeline_batch_size` | `int4` | `4096` | Maximum logical rows in one differential pipeline apply batch. |
| `pg_trickle.planner_aggressive` | `bool` | `true` | Replaces the old `merge_planner_hints` and `merge_work_mem_mb` GUCs (both still accepted but emit deprecation warnings). |
| `pg_trickle.prediction_min_samples` | `int4` | `5` | PRED-3: Minimum comparable history samples (zero disables cost fallback). |
| `pg_trickle.prediction_ratio` | `float8` | `1.5` | PRED-2: Minimum measured DIFF/FULL duration ratio for elective FULL. |
| `pg_trickle.prediction_window` | `int4` | `60` | PRED-1: Age limit in minutes for comparable differential observations. |
| `pg_trickle.publication_lag_warn_bytes` | `int4` | `0` | Set to 0 to disable subscriber lag tracking (default). |
| `pg_trickle.refresh_strategy` | `text` | `"auto"` | This GUC is a cluster-wide override. |
| `pg_trickle.reindex_drift_threshold` | `float8` | `0.20` | Default: 0.20. |
| `pg_trickle.schedule_alert_cooldown_seconds` | `int4` | `300` | Prevents alert spam when the cost model consistently predicts SLA breach. |
| `pg_trickle.schedule_recommendation_min_samples` | `int4` | `20` | When fewer samples are available, `confidence` is returned as 0.0 and the recommendation fields are NULL or conservative defaults. |
| `pg_trickle.scheduled_lock_timeout_ms` | `int4` | `30000` | OPS-81-4: Maximum lock wait for scheduler-initiated refresh statements. |
| `pg_trickle.scheduled_statement_timeout_ms` | `int4` | `900000` | OPS-81-4: Maximum execution time for scheduler-initiated refresh statements. |
| `pg_trickle.scheduler_drain_timeout` | `int4` | `30` | Default: 30 seconds. |
| `pg_trickle.scheduler_interval_ms` | `int4` | `1000` | Default: 1,000 ms (1 s). |
| `pg_trickle.scheduler_job_retention_seconds` | `int4` | `3600` | v0.85.0: Age of terminal scheduler jobs before bounded pruning. |
| `pg_trickle.scheduler_maintenance_batch_size` | `int4` | `1000` | v0.85.0: Maximum rows processed by one scheduler maintenance category per tick. |
| `pg_trickle.self_heal_lock_timeout` | `bool` | `true` | When `true`, a refresh error containing "lock timeout" doubles the effective refresh interval for the affected stream table (exponential backoff). |
| `pg_trickle.self_heal_oom` | `bool` | `true` | When `true`, a refresh error containing "out of memory" causes the scheduler to reduce the effective `merge_work_mem_mb` for the affected stream table by 25% on the next tick and retry. |
| `pg_trickle.self_monitoring_auto_apply` | `text` | `"off"` | Non-off values enable anomaly notifications, not automatic cost threshold changes. |
| `pg_trickle.shadow_catchup_cutover_rows` | `int4` | `10000` | Pending CDC row threshold at which Phase 3 transitions to cutover when not held back (default 10,000). |
| `pg_trickle.shadow_cutover_deadline_ms` | `int4` | `10000` | Absolute phase deadline in milliseconds across Phase 4 cutover lock retries (default 10,000 ms). |
| `pg_trickle.shadow_cutover_lock_wait_ms` | `int4` | `25` | Per-lock wait in milliseconds for Phase 4 cutover ACCESS EXCLUSIVE acquisition (0 = NOWAIT, default 25 ms). |
| `pg_trickle.shadow_direct_append_experimental` | `bool` | `false` | Default-off, SIGHUP-reloadable Shadow FULL direct apply for proven append-only keyed plans. |
| `pg_trickle.shadow_direct_append_mixed_experimental` | `bool` | `false` | Default-off partitioning of independent insert identities in mixed Shadow FULL windows. |
| `pg_trickle.shadow_experimental_sparse_catchup` | `bool` | `false` | Experimental sparse keyed Phase 3 dispatch; default off and SIGHUP-reloadable. |
| `pg_trickle.shadow_full_fallback` | `text` | `"defer"` | Availability fallback policy when a shadow FULL refresh is ineligible or aborts: `'defer'` (default) or `'locked'`. |
| `pg_trickle.shadow_full_min_bytes` | `int4` | `67108864` | Minimum live relation size in bytes for `'auto'` full_refresh_strategy to prefer shadow FULL (default 64 MB). |
| `pg_trickle.shadow_max_build_duration_s` | `int4` | `1800` | Hard ceiling in seconds on total shadow FULL build elapsed time (default 1,800 s / 30 min). |
| `pg_trickle.shadow_max_catchup_rounds` | `int4` | `10` | Maximum Phase 3 catch-up rounds before aborting with SHADOW_CATCHUP_NONCONVERGENT (default 10). |
| `pg_trickle.shadow_max_concurrent_builds` | `int4` | `1` | Maximum simultaneous shadow FULL builds per database (default 1). |
| `pg_trickle.shadow_max_diff_rows` | `int4` | `5000000` | Maximum signed row images staged for downstream consumers in Phase 3.5; larger diffs fail closed (default 5,000,000). |
| `pg_trickle.shadow_max_no_progress_rounds` | `int4` | `3` | Maximum consecutive HeldBack or zero-progress Phase 3 rounds before aborting cleanly (default 3). |
| `pg_trickle.shadow_max_pending_retirements` | `int4` | `1` | Maximum un-dropped RETIRED_PENDING_DROP generations per stream table before blocking new builds (default 1). |
| `pg_trickle.shadow_max_pin_buffer_bytes` | `float8` | `2_147_483_648.0` | Hard ceiling in bytes on pinned source change-buffer growth during an active shadow build (default 2 GB). |
| `pg_trickle.shadow_min_disk_headroom_factor` | `float8` | `2.5` | Required free disk space multiplier relative to live relation size before starting a shadow FULL build (default 2.5). |
| `pg_trickle.shadow_snapshot_deadline_ms` | `int4` | `5000` | Absolute phase deadline in milliseconds across Phase 1 snapshot fencing retries (default 5,000 ms). |
| `pg_trickle.shadow_snapshot_lock_wait_ms` | `int4` | `25` | Per-lock wait in milliseconds for Phase 1 source SHARE acquisition (0 = NOWAIT, default 25 ms). |
| `pg_trickle.sla_window_hours` | `int4` | `24` | Default: 24 hours. |
| `pg_trickle.slot_lag_critical_threshold_mb` | `int4` | `1024` | When a WAL-mode source retains more than this amount of WAL, `pgtrickle.check_cdc_health()` reports a `slot_lag_exceeds_threshold` alert for the source. |
| `pg_trickle.slot_lag_warning_threshold_mb` | `int4` | `100` | When a WAL-mode source retains more than this amount of WAL, pg_trickle: - emits a `slot_lag_warning` NOTIFY event from the scheduler, and - reports a WARN row in `pgtrickle.health_check()`. |
| `pg_trickle.spill_consecutive_limit` | `int4` | `3` | When a stream table accumulates this many consecutive differential refreshes where `temp_blks_written > spill_threshold_blocks`, the scheduler marks the ST for reinitialization (FULL refresh) on the next cycle. |
| `pg_trickle.spill_threshold_blocks` | `int4` | `0` | Set to 0 to disable spill detection (default). |
| `pg_trickle.template_cache` | `bool` | `true` | G14-SHC: Enable the cross-backend template cache backed by an UNLOGGED catalog table (`pgtrickle.pgt_template_cache`). |
| `pg_trickle.template_cache_max_age_hours` | `int4` | `168` | Prevents stale entries accumulating after ALTER QUERY without DROP or source-OID renumbering. |
| `pg_trickle.template_cache_max_bytes` | `int4` | `0` | Set to 0 to disable byte-based eviction and rely only on `template_cache_max_entries`. |
| `pg_trickle.template_cache_max_entries` | `int4` | `0` | When the cache reaches this size, the least-recently-used entry is evicted. |
| `pg_trickle.temporal_stream_tables` | `bool` | `false` | Default: `false` (standard non-temporal storage). |
| `pg_trickle.test_chaos_for_table` | `text` | `None` | Activate with: `ALTER SYSTEM SET pg_trickle.test_chaos_for_table = 'name'` followed by `SELECT pg_reload_conf()`. |
| `pg_trickle.test_chaos_phase` | `text` | `None` | TEST-MODE only. |
| `pg_trickle.tick_watermark_enabled` | `bool` | `true` | Disable only if you need stream tables to always advance to the very latest available LSN regardless of cross-source consistency. |
| `pg_trickle.tiered_scheduling` | `bool` | `true` | Default changed to `true` in v0.12.0 (PERF-3) — prevents large deployments from wasting CPU refreshing cold STs at full speed. |
| `pg_trickle.trace_id` | `text` | `None` | Set to `NULL` to disable trace ID injection (default). |
| `pg_trickle.unlogged_buffers` | `bool` | `false` | **Deprecated (COR-003/ARCH-001, v0.68.0):** Use `pg_trickle.change_buffer_durability` instead. |
| `pg_trickle.use_prepared_statements` | `bool` | `true` | Disable if prepared-statement parameter sniffing produces poor plans (e.g., highly skewed LSN distributions). |
| `pg_trickle.use_sqlstate_classification` | `bool` | `true` | The SQLSTATE-based classification is locale-safe: it works correctly regardless of `lc_messages`. |
| `pg_trickle.user_triggers` | `text` | `"auto"` | - `"auto"` (default): Detect user-defined row-level triggers on the   stream table and automatically use explicit DML (DELETE + UPDATE +   INSERT) so triggers fire with correct `TG_OP`, `OLD`, and `NEW`. |
| `pg_trickle.validate_delta_invariants` | `bool` | `false` | Default: `false`. |
| `pg_trickle.volatile_function_policy` | `text` | `"reject"` | Controls how volatile functions in defining queries are handled: - `"reject"` (default): report the unsafe expression. |
| `pg_trickle.wal_max_changes_per_poll` | `int4` | `10000` | Default: 10 000. |
| `pg_trickle.wal_max_lag_bytes` | `int4` | `65536` | Default: 65 536 (64 KiB). |
| `pg_trickle.wal_transition_timeout` | `int4` | `300` | Maximum time (seconds) to wait for the WAL decoder to catch up during transition from triggers to WAL-based CDC before falling back to triggers. |
| `pg_trickle.warn_join_sources` | `int4` | `6` | Maximum number of distinct joined sources before creation warnings fire. |
| `pg_trickle.warn_write_path_overhead_us` | `float8` | `0.0` | Sampled CDC trigger overhead threshold in microseconds; zero disables it. |
| `pg_trickle.watermark_holdback_timeout` | `int4` | `0` | Set to 0 to disable stuck-watermark detection (default). |
| `pg_trickle.worker_pool_size` | `int4` | `0` | Set to 0 (default) to use the existing spawn-per-task model. |
