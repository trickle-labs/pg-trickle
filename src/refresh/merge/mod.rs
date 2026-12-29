// ARCH-1B: MERGE execution sub-module for the refresh pipeline.
//
// Contains: execute_topk_refresh, execute_full_refresh, execute_no_data_refresh,
// execute_differential_refresh, partition helpers, and capture_delta_explain.
//
// Q-1 (v0.79.0): Removed per-import #[allow(unused_imports)] shims. Imports
// are now concrete; `use super::*` is retained for the refresh helpers defined
// directly in refresh/mod.rs.

use crate::catalog::{StDependency, StreamTableMeta};

use crate::dvm;
use crate::error::PgTrickleError;
use crate::version::Frontier;
use pgrx::prelude::*;

use std::time::Instant;

use super::*;

pub mod columns;
pub mod conflict;
pub mod delete;
pub mod insert;
pub mod update;

// Re-export sub-module items into merge namespace so callers don't need
// to know which sub-module a function lives in.
pub(crate) use columns::*;
pub(crate) use conflict::*;
pub(crate) use delete::*;
pub use insert::execute_topk_refresh;
pub(crate) use update::*;

/// A UNION ALL of independent source scans has additive, rather than
/// join-amplified, changes. For this shape the adaptive FULL threshold must
/// use the combined source size: one small, busy branch must not force a
/// recomputation of a much larger, unchanged branch (#1405).
///
/// Be conservative: joins, aggregates and opaque CTEs retain the existing
/// per-source safeguard. The historical cost model can still prefer FULL.
fn is_independent_union_all(tree: &dvm::parser::OpTree) -> bool {
    use dvm::parser::OpTree;

    fn is_scan_branch(tree: &OpTree) -> bool {
        match tree {
            OpTree::Scan { .. } => true,
            OpTree::Project { child, .. }
            | OpTree::Filter { child, .. }
            | OpTree::Subquery { child, .. } => is_scan_branch(child),
            _ => false,
        }
    }

    fn is_branch(tree: &OpTree) -> bool {
        match tree {
            OpTree::UnionAll { children } => children.len() >= 2 && children.iter().all(is_branch),
            _ => is_scan_branch(tree),
        }
    }

    match tree {
        OpTree::UnionAll { children } => children.len() >= 2 && children.iter().all(is_branch),
        OpTree::Project { child, .. }
        | OpTree::Filter { child, .. }
        | OpTree::Subquery { child, .. } => is_independent_union_all(child),
        _ => false,
    }
}

pub fn execute_full_refresh(st: &StreamTableMeta) -> Result<(i64, i64), PgTrickleError> {
    if !crate::config::shadow_full_execution_contained()
        && crate::refresh::should_defer_full_fallback_to_shadow()
        && crate::refresh::current_graph_refresh_id().is_none()
        && !st.needs_reinit
    {
        let reason = crate::refresh::take_pending_elective_full_reason();
        let (trigger_kind, reason_code, reason_detail) = match reason {
            Some(r) => {
                let kind = if matches!(
                    r.code,
                    crate::refresh::FullRefreshReasonCode::DeltaRatioExceeded
                        | crate::refresh::FullRefreshReasonCode::CostModelPreferredFull
                        | crate::refresh::FullRefreshReasonCode::AggregateSaturation
                        | crate::refresh::FullRefreshReasonCode::DeltaEstimateExceeded
                        | crate::refresh::FullRefreshReasonCode::WorkMemCapExceeded
                ) {
                    "ELECTIVE_AUTO"
                } else {
                    "SCHEDULED_FULL"
                };
                (kind, r.code.as_str().to_string(), r.detail)
            }
            None => (
                "SCHEDULED_FULL",
                "CONFIGURED_FULL".to_string(),
                "FULL refresh redirected to shadow executor".to_string(),
            ),
        };
        return Err(PgTrickleError::ShadowFullRedirect {
            trigger_kind,
            reason_code,
            reason_detail,
        });
    }
    crate::refresh::ensure_scoped_full_policy(st, "differential strategy fallback")?;
    let result = execute_full_refresh_target(st)?;
    let _window_plan = crate::window_state::prepare_for_protected_refresh(st)?;
    Ok(result)
}

pub(crate) fn execute_full_refresh_target(
    st: &StreamTableMeta,
) -> Result<(i64, i64), PgTrickleError> {
    if crate::config::shadow_full_execution_contained() {
        crate::refresh::shadow_eligibility::check_shadow_containment_for_full_refresh(
            st,
            &st.pgt_schema,
            &st.pgt_name,
            false,
        )?;
    } else if crate::config::pg_trickle_full_refresh_strategy()
        == crate::config::FullRefreshStrategy::ShadowRequired
        && st.is_populated
        && !st.needs_reinit
    {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_REQUIRED_INELIGIBLE_CONTEXT".to_string(),
            detail: format!(
                "cannot execute blocking FULL refresh on {}.{} while pg_trickle.full_refresh_strategy = 'shadow_required'",
                st.pgt_schema, st.pgt_name
            ),
        });
    }
    crate::dvm::retention::ensure_retention_capture(st.pgt_id)?;
    crate::refresh::ensure_scoped_full_policy(st, "full refresh")?;
    crate::cdc::validate_stream_table_row_identity(st)?;
    let dependencies = StDependency::get_for_st(st.pgt_id)?;
    if !st.refresh_mode.is_immediate() {
        crate::cdc::validate_required_change_buffers_for_full(st, &dependencies)?;
    }
    let source_oids: Vec<pg_sys::Oid> = dependencies
        .iter()
        .filter(|dependency| {
            matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            )
        })
        .map(|dependency| dependency.source_relid)
        .collect();
    crate::cdc::lock_source_relations(&source_oids)?;
    crate::cdc::lock_stream_table_sources(st.pgt_id, &dependencies)?;
    let retained_live = crate::api::retention::retained_live_rebuild(st)?;
    crate::api::prepare_distance_snapshot(st);

    // G12-ERM-1: Record the effective mode for this execution path.
    set_effective_mode("FULL");
    // OBS-4: Increment the FULL refresh mode counter.
    crate::shmem::record_refresh_mode(false);

    // EC-25/EC-26: Ensure the internal_refresh flag is set so DML guard
    // triggers allow the refresh executor to modify the storage table.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let needs_diff_capture = has_downstream_st_consumers_checked(st.pgt_id)?;
    let prepared_user_cols = if needs_diff_capture {
        get_st_user_columns(st)
    } else {
        Vec::new()
    };
    if needs_diff_capture {
        let col_list = prepared_user_cols
            .iter()
            .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        let quoted_table = format!(
            "\"{}\".\"{}\"",
            st.pgt_schema.replace('"', "\"\""),
            st.pgt_name.replace('"', "\"\""),
        );
        let pre_select = format!("SELECT __pgt_row_id, {col_list} FROM {quoted_table}");
        // pre_select only references the ST's own fully-qualified storage
        // relation, and this table must stay readable by the privileged
        // downstream-diff capture call after `with_stream_owner` returns
        // below, so this intentionally runs un-wrapped.
        crate::refresh::prepare_owner_temp_table(
            st,
            &format!("__pgt_pre_{}", st.pgt_id),
            &pre_select,
        )
        .map_err(|e| PgTrickleError::RefreshFinalizationFailed {
            pgt_id: st.pgt_id,
            stage: "full-refresh downstream snapshot".to_string(),
            reason: format!("{}.{}: {e}", st.pgt_schema, st.pgt_name),
        })?;
    }
    let centroid_insert = crate::api::centroid_stage::prepare_for_full_refresh(st)?
        .map(|staged| crate::api::centroid_stage::staged_insert_sql(st, &staged))
        .transpose()?;
    let (rows_inserted, needs_diff_capture, user_cols) = with_stream_owner(st, || {
        let schema = &st.pgt_schema;
        let name = &st.pgt_name;
        let query = &st.defining_query;

        crate::api::helpers::validate_stored_aggregate_admission(st)?;

        // The scheduler and graph paths must repair the same legacy storage
        // contract as manual reinitialization before any FULL materialization.
        if st.refresh_mode == crate::dag::RefreshMode::Differential && st.needs_reinit {
            crate::api::helpers::ensure_differential_storage_auxiliary_columns(
                schema, name, query,
            )?;
        }

        // WP2 bounded subset: incremental INTERSECT/EXCEPT remains guarded, so
        // FULL refreshes use direct defining-query storage rather than exposing
        // branch multiplicity columns left by older versions.
        if crate::dvm::query_needs_dual_count(query) {
            crate::api::helpers::normalize_full_set_operation_storage(
                schema,
                name,
                st.pgt_relid,
                st.pgt_id,
            )?;
        }

        let quoted_table = format!(
            "\"{}\".\"{}\"",
            schema.replace('"', "\"\""),
            name.replace('"', "\"\""),
        );

        // Check for user triggers to suppress during FULL refresh.
        let user_triggers_mode = crate::config::pg_trickle_user_triggers_mode();
        let has_triggers = match user_triggers_mode {
            crate::config::UserTriggersMode::Off => false,
            crate::config::UserTriggersMode::Auto => crate::cdc::has_user_triggers(st.pgt_relid)?,
        };

        // Suppress only application triggers. IVM maintenance triggers must
        // run during the replacement so IMMEDIATE descendants stay in sync.
        let suppressed_triggers = if has_triggers {
            crate::refresh::disable_user_triggers(st)?
        } else {
            Vec::new()
        };

        // For aggregate/distinct STs, inject COUNT(*) AS __pgt_count into the
        // defining query so the auxiliary column is populated correctly.
        let effective_query = if st.refresh_mode == crate::dag::RefreshMode::Differential
            && crate::dvm::query_needs_pgt_count(query)
        {
            let mut eq = crate::api::inject_pgt_count(st.materialization_query());
            // Also inject AVG auxiliary columns (SUM/COUNT of arg) for algebraic
            // AVG maintenance.
            let (avg_aux, nonnull_aux) = crate::dvm::query_aggregate_aux_columns(query)?;
            if !avg_aux.is_empty() {
                eq = crate::api::inject_avg_aux(&eq, &avg_aux);
            }
            // Also inject sum-of-squares columns for STDDEV/VAR maintenance.
            let sum2_aux = crate::dvm::query_sum2_aux_columns(query);
            if !sum2_aux.is_empty() {
                let types = crate::dvm::query_statistical_aux_types(query);
                let typed = crate::api::typed_statistical_aux_columns(&sum2_aux, &types);
                eq = crate::api::inject_sum2_aux_typed(&eq, &typed);
            }
            // Also inject nonnull-count columns for SUM NULL-transition correction (P2-2).
            if !nonnull_aux.is_empty() {
                eq = crate::api::inject_nonnull_aux(&eq, &nonnull_aux);
            }
            eq
        } else {
            st.materialization_query().to_owned()
        };

        // ST-ST-3: Snapshot pre-state for diff capture when this ST has
        // downstream ST consumers. The snapshot is compared against the
        // post-refresh state to produce I/D pairs for the change buffer.
        let user_cols = if needs_diff_capture {
            prepared_user_cols.clone()
        } else {
            Vec::new()
        };

        if needs_diff_capture && !user_cols.is_empty() {
            let col_list = user_cols
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let pre_table = format!(
                "pg_temp.{}",
                crate::sql_builder::ident(&format!("__pgt_pre_{}", st.pgt_id))
            );
            // nosemgrep: rust.spi.run.dynamic-format — identifiers are catalog-derived and quote-escaped.
            Spi::run(&format!(
                "INSERT INTO {pre_table} SELECT __pgt_row_id, {col_list} FROM {quoted_table}"
            ))
            .map_err(|e| PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "full-refresh downstream snapshot".to_string(),
                reason: format!("{}.{}: {e}", st.pgt_schema, st.pgt_name),
            })?;
        }

        // A sealed RETAIN stream cannot be truncated. Delete only its live
        // groups, then repopulate them under the same protected source locks.
        let replacement_sql = if let Some(spec) = &retained_live {
            format!(
                "DELETE FROM {quoted_table} AS pgt_old WHERE {}",
                spec.live_predicate("pgt_old")
            )
        } else {
            format!("TRUNCATE {quoted_table}")
        };
        Spi::run(&replacement_sql) // nosemgrep: rust.spi.run.dynamic-format — TRUNCATE DDL cannot be parameterized; quoted_table is a PostgreSQL-quoted identifier
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        // Compute row_id using the same hash formula as the delta query so
        // the MERGE ON clause matches during subsequent differential refreshes.
        // Guarded INTERSECT/EXCEPT uses the direct defining-query shape. For
        // UNION (dedup), convert to UNION ALL and count.
        // For UNION ALL, decompose into per-branch subqueries with
        // child-prefixed row IDs matching diff_union_all's formula.
        let insert_body = if let Some(insert) = &centroid_insert {
            insert.clone()
        } else if crate::dvm::query_needs_dual_count(query) {
            crate::dvm::direct_full_refresh_insert_body(query, &effective_query)
        } else if crate::dvm::query_needs_union_dedup_count(query) {
            let col_names = crate::dvm::get_defining_query_columns(query)?;
            if let Some(union_sql) = crate::dvm::try_union_dedup_refresh_sql(query, &col_names) {
                union_sql
            } else {
                let row_id_expr = crate::dvm::row_id_expr_for_query(query);
                format!("SELECT {row_id_expr} AS __pgt_row_id, sub.* FROM ({effective_query}) sub",)
            }
        } else if let Some(ua_sql) = crate::dvm::try_union_all_refresh_sql(query) {
            ua_sql
        } else {
            let row_id_expr = crate::dvm::row_id_expr_for_query(query);
            format!("SELECT {row_id_expr} AS __pgt_row_id, sub.* FROM ({effective_query}) sub",)
        };

        let insert_body = if let Some(spec) = &retained_live {
            format!(
                "SELECT * FROM ({insert_body}) AS pgt_new WHERE {}",
                spec.live_predicate("pgt_new")
            )
        } else {
            insert_body
        };
        // Existing storage can have auxiliary columns in an older physical
        // order. Name the targets explicitly instead of relying on SELECT
        // position (the manual FULL path already does this).
        let insert_sql = if st.refresh_mode == crate::dag::RefreshMode::Differential
            && centroid_insert.is_none()
            && !crate::dvm::query_needs_dual_count(query)
        {
            let mut target_columns = vec!["__pgt_row_id".to_string()];
            target_columns.extend(
                crate::cdc::resolve_st_output_columns(st.pgt_relid)?
                    .into_iter()
                    .map(|(name, _)| name),
            );
            target_columns.extend(
                crate::api::helpers::differential_storage_auxiliary_columns(query)?
                    .into_iter()
                    .map(|(name, _)| name),
            );
            let target_columns = target_columns
                .iter()
                .map(|column| crate::api::helpers::quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", ");
            format!("INSERT INTO {quoted_table} ({target_columns}) {insert_body}")
        } else {
            format!("INSERT INTO {quoted_table} {insert_body}")
        };

        let rows_inserted = Spi::connect_mut(|client| {
            let result = client
                .update(&insert_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<usize, PgTrickleError>(result.len())
        })?;

        // Re-enable user triggers and emit NOTIFY so listeners know a FULL
        // refresh occurred.
        if has_triggers {
            crate::refresh::restore_user_triggers(st, &suppressed_triggers)?;

            // PB2/STAB-1: Skip NOTIFY when pooler compatibility mode is enabled.
            if !crate::config::effective_pooler_compat(st.pooler_compatibility_mode) {
                // Escape single quotes in the JSON payload.
                let escaped_name = name.replace('\'', "''");
                let escaped_schema = schema.replace('\'', "''");
                // NOTIFY does not support parameterized payloads; single quotes are escaped above.
                let notify_sql = format!(
                    "NOTIFY pg_trickle_refresh, '{{\"stream_table\": \"{escaped_name}\", \
                 \"schema\": \"{escaped_schema}\", \"mode\": \"FULL\", \"rows\": {rows_inserted}}}'"
                );
                Spi::run(&notify_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            }

            pgrx::info!(
                "pg_trickle: FULL refresh of {}.{} with user triggers suppressed ({} rows). \
             Row-level triggers do NOT fire for FULL refresh; use REFRESH MODE DIFFERENTIAL.",
                schema,
                name,
                rows_inserted,
            );
        }

        Ok((rows_inserted as i64, needs_diff_capture, user_cols))
    })?;

    // The owner phase cannot access private CDC. Capture its committed-in-this-
    // transaction result only after the role and search path are restored.
    if needs_diff_capture && !user_cols.is_empty() {
        capture_full_refresh_diff_to_st_buffer(st, &user_cols).map_err(|e| {
            PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "full-refresh downstream CDC capture".to_string(),
                reason: e.to_string(),
            }
        })?;
    }

    if st.row_identity_version != Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION)
        || st.row_probe_version != Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16)
    {
        crate::catalog::StreamTableMeta::mark_row_identity_reinitialized(st.pgt_id)?;
    }

    // PART-WARN: After a successful FULL refresh, warn if the default
    // partition of a partitioned stream table has accumulated rows.
    if st.st_partition_key.is_some() {
        warn_default_partition_growth(&st.pgt_schema, &st.pgt_name);
    }

    if centroid_insert.is_some() {
        crate::api::centroid_stage::mark_materialized(st.pgt_id)?;
    }

    // Initial CREATE and reinitialization call the target-level FULL refresh
    // directly, so rebuild private set-operation state here as well as in the
    // public FULL-refresh wrapper.
    if crate::refresh::with_stream_owner(st, || {
        Ok(crate::dvm::query_needs_dual_count(&st.defining_query))
    })? {
        crate::setop_state::rebuild_for_full_refresh(st)?;
    }

    Ok((rows_inserted, 0))
}

/// Post-full-refresh cleanup helper (G3 + G4).
///
/// Called by the common refresh finalizer after any effective FULL or
/// REINITIALIZE refresh completes successfully.
///
/// 1. **G4 — Change buffer flush**: Deletes stale change buffer rows up to the
///    minimum stored frontier across all stream tables sharing each source.
///    This prevents the next differential tick from re-examining rows that are
///    already materialized, breaking the "adaptive fallback ping-pong" pattern.
///
/// Multi-ST safety: `cleanup_change_buffers_by_frontier` queries the catalog
/// for the minimum frontier across *all* STs that share each source OID, so
/// rows that another ST still needs are never deleted.
pub fn post_full_refresh_cleanup(st: &StreamTableMeta) {
    let change_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
    let deps = crate::catalog::StDependency::get_for_st(st.pgt_id).unwrap_or_default();
    let source_oids: Vec<u32> = deps
        .iter()
        .filter(|d| {
            d.source_type == "TABLE"
                || d.source_type == "FOREIGN_TABLE"
                || d.source_type == "MATVIEW"
        })
        .map(|d| d.source_relid.to_u32())
        .collect();

    // Flush change buffer rows that are now irrelevant because the full
    // refresh already captured them.  Prevents the next differential cycle
    // from re-examining them and re-triggering another adaptive fallback.
    cleanup_change_buffers_by_frontier(&change_schema, &source_oids);

    // NOTE: ST change buffers (changes_pgt_{id}) are intentionally NOT
    // cleaned here. A FULL refresh reads the source table directly, not
    // the change buffer, so change buffer rows have NOT been consumed.
    // Cleaning them would remove rows that sibling consumers (other STs
    // depending on the same upstream ST) have not yet processed.
    // ST change buffer cleanup happens only in the differential refresh
    // path where the delta SQL actually reads from the change buffer.
}

/// Poll all FOREIGN_TABLE and MATVIEW dependencies before selecting a new
/// differential frontier or establishing a FULL baseline.
///
/// Polling writes synthetic CDC rows into the local change buffers and updates
/// the per-source snapshot tables. Callers must do this before capturing the
/// new upper frontier so the synthetic rows fall within the refresh window.
pub fn poll_foreign_table_sources_for_st(st: &StreamTableMeta) -> Result<(), PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");

    for dep in StDependency::get_for_st(st.pgt_id)?
        .into_iter()
        .filter(|dep| dep.source_type == "FOREIGN_TABLE" || dep.source_type == "MATVIEW")
    {
        if dep.source_type == "FOREIGN_TABLE" {
            crate::cdc::poll_foreign_table_changes(dep.source_relid, &change_schema)?;
        } else {
            crate::cdc::poll_matview_changes(dep.source_relid, &change_schema)?;
        }
    }

    Ok(())
}

/// Execute a NO_DATA refresh: just advance the data timestamp.
pub fn execute_no_data_refresh(st: &StreamTableMeta) -> Result<(), PgTrickleError> {
    crate::dvm::retention::ensure_retention_capture(st.pgt_id)?;
    // G12-ERM-1: Record the effective mode for this execution path.
    set_effective_mode("NO_DATA");

    // Catalog state is finalized by `refresh::finalize_success` after the
    // immutable frontier has been assembled by the caller.
    Ok(())
}

/// Execute an differential refresh using the DVM engine.
///
/// 1. Short-circuits if no source table has changes in the LSN window
/// 2. Uses cached delta + MERGE SQL templates (or generates on first call)
/// 3. Resolves LSN placeholders with actual frontier values
/// 4. Applies the delta to the ST storage table via a single MERGE statement
///
/// ## Caching
///
/// The first refresh for a ST generates a SQL template with placeholder
/// tokens for LSN values. Subsequent refreshes skip parsing, DVM
/// differentiation, and MERGE SQL construction — they only substitute
/// LSN values and execute. This eliminates ~45ms overhead per refresh.
/// EC-16: Check whether any function referenced in `st.functions_used` has
/// changed its source code since the last differential refresh.
///
/// For each function name in `functions_used`, queries `pg_proc` for the
/// concatenated `md5(prosrc || coalesce(probin::text, ''))` of all matching
/// overloads (joined by `,` to handle polymorphic overloads stably).  The
/// resulting `{ "func_name": "md5hex", ... }` JSON map is compared against
/// `st.function_hashes`.
///
/// **On the first call** (`st.function_hashes` is `None`): stores the current
/// hashes and returns `false` (no change — baseline is being established).
///
/// **On subsequent calls**: returns `true` iff any hash differs, in which case
/// the new hashes are persisted before returning.
///
/// Errors during SPI queries are logged and treated as "no change" to avoid
/// cascading failures from a transient catalog problem.
pub fn execute_differential_refresh(
    st: &StreamTableMeta,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
) -> Result<(i64, i64), PgTrickleError> {
    validate_differential_refresh_inputs(st, prev_frontier)?;
    execute_differential_refresh_with_tuning(st, prev_frontier, new_frontier, &st.runtime_tuning())
}

/// A live reconciliation is safe only when every source's current image is
/// exactly its selected cut. Lock producers before checking the durable CDC
/// buffers, then retain those locks through apply and reconciliation.
fn live_sources_at_refresh_cut(
    st: &StreamTableMeta,
    dependencies: &[StDependency],
    frontier: &Frontier,
) -> Result<bool, PgTrickleError> {
    if crate::refresh::current_graph_sources_locked() {
        return Ok(true);
    }
    // Plain views are dependency/DDL metadata, not independent CDC
    // producers. Their expanded relation leaves are registered separately.
    // Fence and check every physical producer, not the view's nonexistent
    // frontier or change buffer.
    let producers = dependencies
        .iter()
        .filter(|dep| dep.source_type != "VIEW")
        .collect::<Vec<_>>();
    if producers.is_empty()
        || producers.iter().any(|dep| {
            dep.source_type != "STREAM_TABLE"
                && (dep.source_type != "TABLE" || dep.cdc_mode != crate::catalog::CdcMode::Trigger)
        })
    {
        return Ok(false);
    }
    crate::cdc::lock_stream_table_source_catalogs(st.pgt_id, dependencies)?;
    let oids = producers
        .iter()
        .map(|dep| dep.source_relid)
        .collect::<Vec<_>>();
    crate::cdc::lock_source_relations(&oids)?;
    let schema = crate::config::pg_trickle_change_buffer_schema();
    for dep in producers {
        let (buffer, key) = if dep.source_type == "STREAM_TABLE" {
            let id = StreamTableMeta::pgt_id_for_relid(dep.source_relid).ok_or_else(|| {
                PgTrickleError::InternalError("missing upstream stream table".into())
            })?;
            (
                crate::sql_builder::qualified(&schema, &format!("changes_pgt_{id}")),
                crate::version::FrontierSourceKey::StreamTable(id),
            )
        } else {
            (
                crate::cdc::buffer_qualified_name_for_oid(&schema, dep.source_relid),
                crate::version::FrontierSourceKey::BaseRelation(dep.source_relid.to_u32()),
            )
        };
        let Some(position) = frontier.source(key) else {
            return Ok(false);
        };
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format -- quoted catalog-controlled CDC buffer.
        let at_cut = Spi::get_one_with_args::<bool>(
            &format!("SELECT NOT EXISTS (SELECT 1 FROM {buffer} WHERE lsn > $1::pg_lsn AND action IN ('I','D','T','U'))"),
            &[position.lsn.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if at_cut != Some(true) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A protected FULL rebuild is the conservative alternative to an unprovable
/// historical source read. Do not attempt it for remote sources, whose live
/// contents cannot be fenced by local relation locks.
fn source_boundary_fallback(
    st: &StreamTableMeta,
    dependencies: &[StDependency],
    reason: &str,
) -> Result<(i64, i64), PgTrickleError> {
    if dependencies
        .iter()
        .any(|dep| dep.source_type == "FOREIGN_TABLE")
    {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: format!("{}.{}", st.pgt_schema, st.pgt_name),
            reason: reason.to_string(),
        });
    }
    crate::refresh::ensure_full_policy(st, reason)?;
    StreamTableMeta::set_refresh_reason(
        st.pgt_id,
        &crate::refresh::FullRefreshReason::new(
            crate::refresh::FullRefreshReasonCode::ForceFullRefresh,
            reason,
        ),
    )?;
    execute_full_refresh(st)
}

// A pre-v5 template could use a projected count as GROUP_KEY if its alias
// matched a source key. Upgrading the binary leaves those physical IDs intact.
fn has_legacy_group_identity(
    st: &StreamTableMeta,
    query: &str,
    tree: &dvm::parser::OpTree,
) -> Result<bool, PgTrickleError> {
    use dvm::parser::OpTree;
    let mut node = tree;
    while let OpTree::Project { child, .. }
    | OpTree::Filter { child, .. }
    | OpTree::Subquery { child, .. } = node
    {
        node = child;
    }
    let OpTree::Aggregate {
        group_by,
        aggregates,
        ..
    } = node
    else {
        return Ok(false);
    };
    if !group_by.iter().any(|key| {
        let name = key.output_name();
        aggregates.iter().any(|agg| agg.alias == name)
    }) {
        return Ok(false);
    }
    with_stream_owner(st, || {
        let identity = dvm::row_id_expr_for_tree(query, Some(tree));
        if !identity.starts_with("pgtrickle.encode_row_id_v3('GROUP_KEY',") {
            return Ok(false);
        }
        let sql = format!(
            "SELECT EXISTS (SELECT FROM {}.{} sub WHERE sub.__pgt_row_id IS DISTINCT FROM {identity})",
            dvm::diff::quote_ident(&st.pgt_schema),
            dvm::diff::quote_ident(&st.pgt_name),
        );
        Spi::get_one::<bool>(&sql)
            .map(|mismatch| mismatch.unwrap_or(true))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "checking group identities for {}.{}: {e}",
                    st.pgt_schema, st.pgt_name
                ))
            })
    })
}

fn validate_differential_refresh_inputs(
    st: &StreamTableMeta,
    prev_frontier: &Frontier,
) -> Result<(), PgTrickleError> {
    if !st.is_populated {
        return Err(PgTrickleError::InvalidArgument(format!(
            "Cannot run DIFFERENTIAL refresh on unpopulated stream table {}.{}; a FULL refresh is required first.",
            st.pgt_schema, st.pgt_name
        )));
    }

    if prev_frontier.is_empty() {
        return Err(PgTrickleError::InvalidArgument(format!(
            "Cannot run DIFFERENTIAL refresh on {}.{}; no previous frontier exists.",
            st.pgt_schema, st.pgt_name
        )));
    }

    Ok(())
}

#[derive(Debug)]
struct DistinctAggBoundCheck {
    alias: String,
    function: &'static str,
    source_oid: u32,
    source_schema: String,
    source_table: String,
    source_alias: String,
    filter_sql: Option<String>,
    group_keys: Vec<(String, String)>,
    argument_sql: String,
}

fn collect_distinct_agg_bound_checks(
    tree: &crate::dvm::parser::OpTree,
    checks: &mut Vec<DistinctAggBoundCheck>,
) -> Result<(), PgTrickleError> {
    use crate::dvm::parser::{Expr, OpTree};

    match tree {
        OpTree::Aggregate {
            child,
            group_by,
            aggregates,
        } => {
            if !aggregates.iter().any(|agg| agg.is_distinct) {
                return collect_distinct_agg_bound_checks(child, checks);
            }

            let (scan, filter_sql) = match child.as_ref() {
                OpTree::Scan { .. } => (child.as_ref(), None),
                OpTree::Filter { predicate, child } => match child.as_ref() {
                    OpTree::Scan { .. } => (child.as_ref(), Some(predicate.to_sql())),
                    _ => {
                        if aggregates.iter().any(|agg| agg.is_distinct) {
                            return Err(distinct_agg_bound_error(
                                "DISTINCT aggregate input is not a single filtered scan",
                            ));
                        }
                        collect_distinct_agg_bound_checks(child, checks)?;
                        return Ok(());
                    }
                },
                _ => {
                    if aggregates.iter().any(|agg| agg.is_distinct) {
                        return Err(distinct_agg_bound_error(
                            "DISTINCT aggregate input is not a single filtered scan",
                        ));
                    }
                    collect_distinct_agg_bound_checks(child, checks)?;
                    return Ok(());
                }
            };

            let OpTree::Scan {
                table_oid,
                schema,
                table_name,
                alias,
                ..
            } = scan
            else {
                return Err(distinct_agg_bound_error(
                    "DISTINCT aggregate input scan could not be resolved",
                ));
            };

            let mut group_keys = Vec::with_capacity(group_by.len());
            for key in group_by {
                let Expr::ColumnRef { column_name, .. } = key else {
                    return Err(distinct_agg_bound_error(
                        "DISTINCT aggregate GROUP BY key is not a simple column",
                    ));
                };
                group_keys.push((key.to_sql(), column_name.clone()));
            }

            for agg in aggregates.iter().filter(|agg| agg.is_distinct) {
                let Some(Expr::ColumnRef { .. }) = agg.argument.as_ref() else {
                    return Err(distinct_agg_bound_error(
                        "DISTINCT aggregate argument is not a simple column",
                    ));
                };
                checks.push(DistinctAggBoundCheck {
                    alias: agg.alias.clone(),
                    function: agg.function.sql_name(),
                    source_oid: *table_oid,
                    source_schema: schema.clone(),
                    source_table: table_name.clone(),
                    source_alias: alias.clone(),
                    filter_sql: filter_sql.clone(),
                    group_keys: group_keys.clone(),
                    argument_sql: agg
                        .argument
                        .as_ref()
                        .map(Expr::to_sql)
                        .unwrap_or_else(|| "NULL".to_string()),
                });
            }

            collect_distinct_agg_bound_checks(child, checks)
        }
        OpTree::Project { child, .. }
        | OpTree::Filter { child, .. }
        | OpTree::Distinct { child }
        | OpTree::Subquery { child, .. }
        | OpTree::Window { child, .. }
        | OpTree::LateralSubquery { child, .. }
        | OpTree::LateralFunction { child, .. } => collect_distinct_agg_bound_checks(child, checks),
        OpTree::InnerJoin { left, right, .. }
        | OpTree::LeftJoin { left, right, .. }
        | OpTree::FullJoin { left, right, .. }
        | OpTree::SemiJoin { left, right, .. }
        | OpTree::AntiJoin { left, right, .. }
        | OpTree::Intersect { left, right, .. }
        | OpTree::Except { left, right, .. } => {
            collect_distinct_agg_bound_checks(left, checks)?;
            collect_distinct_agg_bound_checks(right, checks)
        }
        OpTree::UnionAll { children } => {
            for child in children {
                collect_distinct_agg_bound_checks(child, checks)?;
            }
            Ok(())
        }
        OpTree::ScalarSubquery {
            child, subquery, ..
        } => {
            collect_distinct_agg_bound_checks(child, checks)?;
            collect_distinct_agg_bound_checks(subquery, checks)
        }
        OpTree::RecursiveCte {
            base, recursive, ..
        } => {
            collect_distinct_agg_bound_checks(base, checks)?;
            collect_distinct_agg_bound_checks(recursive, checks)
        }
        OpTree::Scan { .. }
        | OpTree::CteScan { .. }
        | OpTree::RecursiveSelfRef { .. }
        | OpTree::ConstantSelect { .. } => Ok(()),
    }
}

fn distinct_agg_bound_error(reason: &str) -> PgTrickleError {
    PgTrickleError::QueryTooComplex(format!(
        "DISTINCT_AGG_BOUNDED_STATE_FULL_FALLBACK: {reason}; use FULL/AUTO or rewrite to the documented bounded DISTINCT aggregate subset"
    ))
}

fn parse_and_enforce_distinct_aggregate_bounds(
    st: &StreamTableMeta,
    defining_query: &str,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    dependencies: &[StDependency],
) -> Result<
    (
        dvm::ParseResult,
        Option<crate::refresh::delta_stage::DeltaStage>,
    ),
    PgTrickleError,
> {
    let max_values = crate::config::pg_trickle_distinct_agg_max_values_per_group() as i64;
    let result = with_stream_owner(st, || crate::dvm::parse_defining_query_full(defining_query))?;
    let mut checks = Vec::new();
    collect_distinct_agg_bound_checks(&result.tree, &mut checks)?;
    for (_, body) in &result.cte_registry.entries {
        collect_distinct_agg_bound_checks(body, &mut checks)?;
    }
    if checks.is_empty() {
        return Ok((result, None));
    }

    let mut stage = crate::refresh::delta_stage::DeltaStage::prepare(
        st,
        dependencies,
        prev_frontier,
        new_frontier,
    )?;
    let required_oids: std::collections::HashSet<u32> =
        checks.iter().map(|check| check.source_oid).collect();
    stage.ensure_bounded_sources(st, &required_oids)?;
    for check in checks {
        let buffer = stage
            .source_tables()
            .get(&check.source_oid)
            .ok_or_else(|| {
                PgTrickleError::InternalError(format!(
                    "missing staged source {} for DISTINCT aggregate",
                    check.source_oid
                ))
            })?;
        let source = if crate::refresh::current_graph_sources_locked() {
            None
        } else {
            Some(crate::sql_builder::qualified(
                "pg_temp",
                &crate::refresh::delta_stage::DeltaStage::bounded_table_name(
                    st.pgt_id,
                    check.source_oid,
                ),
            ))
        };
        let observed = with_stream_owner(st, || {
            distinct_aggregate_max_values(&check, buffer, source.as_deref(), &stage)
        });
        let observed = match observed {
            Ok(value) => value,
            Err(err) => {
                let _ = stage.cleanup_bounded_views();
                return Err(err);
            }
        };
        if observed > max_values {
            let _ = stage.cleanup_bounded_views();
            return Err(PgTrickleError::QueryTooComplex(format!(
                "DISTINCT_AGG_BOUNDED_STATE_FULL_FALLBACK: {}.{} {}(DISTINCT) '{}' has {observed} distinct non-NULL value(s) in an affected group, exceeding pg_trickle.distinct_agg_max_values_per_group={max_values}; falling back to FULL refresh",
                st.pgt_schema, st.pgt_name, check.function, check.alias,
            )));
        }
    }
    stage.verify_and_cleanup_bounded_views()?;

    Ok((result, Some(stage)))
}

fn distinct_aggregate_max_values(
    check: &DistinctAggBoundCheck,
    buffer: &str,
    bounded_source: Option<&str>,
    delta_stage: &crate::refresh::delta_stage::DeltaStage,
) -> Result<i64, PgTrickleError> {
    let q = crate::api::quote_identifier;
    let relation = bounded_source
        .map(str::to_string)
        .unwrap_or_else(|| format!("{}.{}", q(&check.source_schema), q(&check.source_table)));
    let source = format!("{} AS {}", relation, q(&check.source_alias));
    let changed_predicate = "c.action IN ('I', 'D')";
    let affected = if check.group_keys.is_empty() {
        format!("SELECT 1 WHERE EXISTS (SELECT 1 FROM {buffer} c WHERE {changed_predicate})")
    } else {
        let select = check
            .group_keys
            .iter()
            .enumerate()
            .map(|(idx, (_, column))| format!("c.{} AS {}", q(column), q(&format!("g{idx}"))))
            .collect::<Vec<_>>()
            .join(", ");
        format!("SELECT DISTINCT {select} FROM {buffer} c WHERE {changed_predicate}")
    };

    let affected_filter = if check.group_keys.is_empty() {
        "EXISTS (SELECT 1 FROM __pgt_distinct_affected)".to_string()
    } else {
        let conditions = check
            .group_keys
            .iter()
            .enumerate()
            .map(|(idx, (source_sql, _))| {
                format!(
                    "{source_sql} IS NOT DISTINCT FROM a.{}",
                    q(&format!("g{idx}"))
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        format!("EXISTS (SELECT 1 FROM __pgt_distinct_affected a WHERE {conditions})")
    };

    let where_clause = match &check.filter_sql {
        Some(filter) => format!("WHERE ({filter}) AND {affected_filter}"),
        None => format!("WHERE {affected_filter}"),
    };
    let group_by = if check.group_keys.is_empty() {
        String::new()
    } else {
        format!(
            "\nGROUP BY {}",
            check
                .group_keys
                .iter()
                .map(|(source_sql, _)| source_sql.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let sql = format!(
        "WITH __pgt_distinct_affected AS MATERIALIZED ({affected}) \
         SELECT COALESCE(MAX(__pgt_distinct_n), 0)::bigint \
         FROM (SELECT COUNT(DISTINCT {arg})::bigint AS __pgt_distinct_n \
               FROM {source} {where_clause}{group_by}) __pgt_distinct_bound",
        arg = check.argument_sql,
    );
    let sql = if bounded_source.is_some() {
        delta_stage.rewrite_bounded_sql(&sql)?
    } else {
        sql
    };

    // nosemgrep: rust.spi.query.dynamic-format -- check SQL is generated from validated catalog identifiers and bounded CTEs.
    Spi::get_one::<i64>(&sql)
        .map_err(|e| PgTrickleError::SpiError(format!("DISTINCT aggregate bound check: {e}")))?
        .ok_or_else(|| {
            PgTrickleError::SpiError(
                "DISTINCT aggregate bound check returned no result".to_string(),
            )
        })
}

/// Planner settings for the materialized-delta apply and downstream-capture
/// phases. Restore the caller's join preferences instead of carrying
/// delta-generation heuristics into indexed target probes. Explicit join
/// overrides and retention plans retain their requested strategy.
struct MaterializedApplyPlanner {
    enable_nestloop: bool,
    enable_seqscan: bool,
    work_mem: String,
    join_collapse_limit: String,
    from_collapse_limit: String,
}

impl MaterializedApplyPlanner {
    fn capture() -> Result<Self, PgTrickleError> {
        Spi::connect(|client| {
            let row = client
                .select(
                    "SELECT current_setting('enable_nestloop') = 'on',
                            current_setting('enable_seqscan') = 'on',
                            current_setting('work_mem'),
                            current_setting('join_collapse_limit'),
                            current_setting('from_collapse_limit')",
                    None,
                    &[],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .first();
            Ok(Self {
                enable_nestloop: row
                    .get::<bool>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(true),
                enable_seqscan: row
                    .get::<bool>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(true),
                work_mem: row
                    .get::<String>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| PgTrickleError::InternalError("missing work_mem".into()))?,
                join_collapse_limit: row
                    .get::<String>(4)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| {
                        PgTrickleError::InternalError("missing join_collapse_limit".into())
                    })?,
                from_collapse_limit: row
                    .get::<String>(5)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| {
                        PgTrickleError::InternalError("missing from_collapse_limit".into())
                    })?,
            })
        })
    }

    fn skip_automatic_restore() -> bool {
        crate::refresh::is_retention_catchup()
            || crate::config::pg_trickle_merge_join_strategy()
                != crate::config::MergeJoinStrategy::Auto
    }

    fn apply_gucs(&self, enable_seqscan: bool) -> Result<(), PgTrickleError> {
        // Restore generation-specific memory and join-search preferences.
        // set_config accepts the captured exact textual GUC values, and the
        // enclosing owner/batch/refresh scope restores the settings on exit.
        Spi::run_with_args(
            "SELECT pg_catalog.set_config('work_mem', $1, true),
                    pg_catalog.set_config('join_collapse_limit', $2, true),
                    pg_catalog.set_config('from_collapse_limit', $3, true)",
            &[
                self.work_mem.as_str().into(),
                self.join_collapse_limit.as_str().into(),
                self.from_collapse_limit.as_str().into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        // Do not override explicit caller-level disables.
        Spi::run(if self.enable_nestloop {
            "SET LOCAL enable_nestloop = on"
        } else {
            "SET LOCAL enable_nestloop = off"
        })
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        Spi::run(if enable_seqscan {
            "SET LOCAL enable_seqscan = on"
        } else {
            "SET LOCAL enable_seqscan = off"
        })
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    }

    fn restore_caller_gucs(&self) -> Result<(), PgTrickleError> {
        if Self::skip_automatic_restore() {
            return Ok(());
        }
        self.apply_gucs(self.enable_seqscan)
    }

    fn restore_for_apply(
        &self,
        st: &StreamTableMeta,
        delta_rows: usize,
    ) -> Result<(), PgTrickleError> {
        if Self::skip_automatic_restore() {
            return Ok(());
        }

        let mut enable_seqscan = self.enable_seqscan;
        if crate::config::pg_trickle_merge_planner_hints() && self.enable_nestloop {
            let target_rows = Spi::get_one_with_args::<f64>(
                "SELECT reltuples::float8 FROM pg_catalog.pg_class WHERE oid = $1",
                &[st.pgt_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(0.0);
            if prefer_indexed_materialized_apply(
                delta_rows,
                target_rows,
                crate::config::pg_trickle_merge_seqscan_threshold(),
            ) {
                enable_seqscan = false;
            }
        }
        self.apply_gucs(enable_seqscan)
    }

    fn prepare(
        &self,
        st: &StreamTableMeta,
        delta_table: &str,
        delta_rows: usize,
    ) -> Result<(), PgTrickleError> {
        if crate::config::pg_trickle_analyze_before_delta() {
            // nosemgrep: rust.spi.run.dynamic-format — delta_table is generated from the stream ID.
            Spi::run(&format!("ANALYZE {delta_table}"))
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        self.restore_for_apply(st, delta_rows)
    }
}

/// Never force an index based on missing target statistics. The actual
/// materialized row count, not the (potentially amplified) input count,
/// determines whether target probes are selective.
fn prefer_indexed_materialized_apply(delta_rows: usize, target_rows: f64, threshold: f64) -> bool {
    delta_rows > 0
        && target_rows.is_finite()
        && target_rows > 0.0
        && threshold > 0.0
        && (delta_rows as f64) / target_rows < threshold
}

#[cfg(test)]
mod materialized_apply_tests {
    use super::prefer_indexed_materialized_apply;

    #[test]
    fn test_materialized_apply_prefers_index_for_sparse_large_target() {
        assert!(prefer_indexed_materialized_apply(
            20_000,
            25_000_000.0,
            0.001
        ));
        assert!(!prefer_indexed_materialized_apply(20_000, 100_000.0, 0.001));
        assert!(!prefer_indexed_materialized_apply(20_000, -1.0, 0.001));
        assert!(!prefer_indexed_materialized_apply(
            20_000,
            25_000_000.0,
            0.0
        ));
        assert!(!prefer_indexed_materialized_apply(0, 25_000_000.0, 0.001));
    }
}

pub fn execute_differential_refresh_with_tuning(
    st: &StreamTableMeta,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    tuning: &crate::catalog::RefreshRuntimeTuning,
) -> Result<(i64, i64), PgTrickleError> {
    crate::api::security_context::with_refresh_guc_scope(|| {
        execute_differential_refresh_inner(st, prev_frontier, new_frontier, tuning)
    })
}

/// Whether a change buffer changed enough since its last ANALYZE to repeat it.
/// Sampling a buffer that retains many wide rows, or the pages of consumed ones,
/// can otherwise cost more than a small refresh. Ten percent matches PostgreSQL's
/// autoanalyze scale factor. A column-list ANALYZE does not reset the modification
/// counter, so compare the row estimates, which it does reset.
fn buffer_statistics_are_stale(table: &str) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT (SELECT c.reltuples <= 0 \
                     OR abs(pg_catalog.pg_stat_get_live_tuples(c.oid) - c.reltuples) \
                        > 0.1 * GREATEST(c.reltuples, c.relpages) \
                 FROM pg_catalog.pg_class c WHERE c.oid = pg_catalog.to_regclass($1))",
        &[table.into()],
    )
    .map(|stale| stale.unwrap_or(true))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

fn execute_differential_refresh_inner(
    st: &StreamTableMeta,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    tuning: &crate::catalog::RefreshRuntimeTuning,
) -> Result<(i64, i64), PgTrickleError> {
    crate::dvm::retention::ensure_retention_capture(st.pgt_id)?;
    crate::refresh::clear_last_cost_evidence();
    crate::refresh::set_last_ann_churn_operations(None);
    set_effective_mode("DIFFERENTIAL");
    validate_differential_refresh_inputs(st, prev_frontier)?;
    crate::api::clear_distance_snapshot();

    let uses_intersect_private_state =
        crate::dvm::classify_top_level_set_op(&st.defining_query) == Some(("INTERSECT", false));
    if uses_intersect_private_state && !crate::setop_state::intersect_state_is_valid(st)? {
        pgrx::warning!(
            "[pg_trickle] Falling back to FULL refresh: private INTERSECT state is missing or invalid for {}.{}",
            st.pgt_schema,
            st.pgt_name,
        );
        set_effective_mode("FULL");
        return execute_full_refresh(st);
    }

    // TEST-MODE semantic control: report a pending row without applying its
    // delta so the real finalizer advances progress against unchanged output.
    if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name
        && crate::config::pg_trickle_test_chaos_phase() == "control_early_progress"
    {
        set_merge_strategy("merge");
        return Ok((1, 0));
    }

    // Persist upgraded strategy metadata. Production v0.89 plans retain
    // partition recomputation; tests may explicitly enable the rejected
    // state-backed benchmark candidate.
    let window_plan = crate::window_state::ensure_plan(st)?;
    let window_runtime_enabled = window_plan.as_ref().is_some_and(|plan| {
        plan.nodes.iter().any(|node| {
            node.functions
                .iter()
                .any(|function| function.runtime_enabled)
        })
    });
    let ready_window_state = window_plan
        .as_ref()
        .filter(|_| window_runtime_enabled)
        .map(|plan| crate::window_state::ready_row_number_state(st, plan))
        .transpose()?
        .flatten();

    let schema = &st.pgt_schema;
    let name = &st.pgt_name;
    let user_triggers_mode = crate::config::pg_trickle_user_triggers_mode();
    let has_user_triggers = crate::cdc::has_user_triggers(st.pgt_relid)?;
    let user_triggers_active =
        user_triggers_mode != crate::config::UserTriggersMode::Off && has_user_triggers;
    // F10: record start time for OTLP span (nanoseconds since Unix epoch).
    let start_ns = crate::otel::now_ns();

    let dependencies = StDependency::get_for_st(st.pgt_id)?;
    crate::cdc::validate_stream_table_row_identity(st)?;
    let _validated_buffers = crate::cdc::validate_required_change_buffers(st, &dependencies)?;

    // ── RLS-3: source row-level security or owner privileges may have changed ──
    // since this stream table was created (admission only checks at CREATE/
    // ALTER time). Recheck the current stream owner before applying a delta;
    // a role that is subject to RLS cannot safely reconstruct owner-visible old
    // row images, while superusers and BYPASSRLS roles can.
    let dependency_oids: Vec<u32> = dependencies
        .iter()
        .map(|d| d.source_relid.to_u32())
        .collect();
    let stream_owner_oid = crate::api::security_context::stream_execution_context(st)?.owner_oid;
    if let Some(rls_source) =
        crate::cdc::first_rls_source_for_role(&dependency_oids, stream_owner_oid)?
    {
        pgrx::warning!(
            "[pg_trickle] Falling back to FULL refresh: source \"{}\" has row-level security \
             enabled for the current stream-table owner. Differential maintenance cannot \
             safely reconstruct owner-visible old row images under RLS.",
            rls_source,
        );
        set_effective_mode("FULL");
        return execute_full_refresh(st);
    }

    // ── EC-16: Function-body change detection ────────────────────────
    // Check whether any user-defined function referenced in this ST's
    // defining query has had its source code changed via ALTER FUNCTION
    // or CREATE OR REPLACE FUNCTION.  If so, force a full reinit on the
    // next scheduler cycle and skip the differential refresh this cycle.
    if check_proc_hashes_changed(st) {
        if let Err(e) = crate::catalog::StreamTableMeta::mark_for_reinitialize(st.pgt_id) {
            pgrx::warning!("[pg_trickle] EC-16: failed to mark ST {schema}.{name} for reinit: {e}");
        } else {
            pgrx::notice!(
                "[pg_trickle] EC-16: function body change detected for stream table \
                 {schema}.{name} — marked for full reinitialization on next cycle."
            );
        }
        return Ok((0, 0));
    }

    // ── DVM-1 (v0.78.0): CASE/IN-list aggregate drift — definitive rejection path ──
    // SUM/COUNT(CASE…) + IN-list WHERE predicates can drift when an UPDATE
    // changes the CASE-condition column: the algebraic delta evaluates the CASE
    // with the new value for both the 'D' and 'I' sides, miscounting the old
    // contribution (DI-8).
    //
    // Definitive rejection rule:
    //   • Append-only sources (no UPDATEs): GROUP_RESCAN (EXCEPT ALL) is
    //     correct — INSERT/DELETE never change CASE-condition columns.
    //     Bypass the FULL fallback and let GROUP_RESCAN handle it.
    //   • Mutable sources: the drift CAN occur via UPDATE.  FULL refresh is the
    //     definitive rejection path until DI-2 (UPDATE-split) lands.
    if crate::refresh::classify_case_in_list_aggregate_drift(&st.defining_query)
        && !st.is_append_only
    {
        return Err(PgTrickleError::QueryTooComplex(format!(
            "CASE_IN_LIST_DVM_DRIFT_FULL_FALLBACK: {schema}.{name} uses a CASE \
             aggregate with an IN-list WHERE predicate on a mutable source — \
             UPDATE can cause CASE-condition drift (DI-8). \
             Definitive rejection path: use is_append_only=true or wait for DI-2."
        )));
    }

    // ── DVM-2/P-1 (v0.78.0): Correlated aggregate subquery — attempt CTE rewrite ──
    // Queries with a scalar correlated aggregate subquery in the top-level WHERE
    // (e.g. col > (SELECT SUM(…) FROM t WHERE t.k = outer.k)) produce
    // O(delta × table) DVM delta SQL when evaluated naively.
    //
    // Safe patterns: single-level, bare-column equality correlations.
    //   → Attempt CTE pre-aggregation rewrite (decorrelate_scalar_subquery).
    //   → If successful: the rewritten query is differentially safe.
    // Unsafe patterns: nested IN-sublinks, dot-qualified correlation, etc.
    //   → FULL fallback with CORRELATED_SUBQUERY_DELTA_QUADRATIC reason.
    let effective_defining_query: std::borrow::Cow<str> =
        if crate::refresh::classify_correlated_aggregate_subquery_in_where(&st.defining_query) {
            match crate::dvm::rewrite_scalar_subquery_in_where(&st.defining_query) {
                Ok(rewritten)
                    if !crate::refresh::classify_correlated_aggregate_subquery_in_where(
                        &rewritten,
                    ) =>
                {
                    pgrx::debug1!(
                        "[pg_trickle] DVM-2: successfully rewrote correlated aggregate \
                         subquery for {schema}.{name} — using differential path"
                    );
                    std::borrow::Cow::Owned(rewritten)
                }
                _ => {
                    // Rewrite did not eliminate the correlated aggregate — unsafe pattern.
                    return Err(PgTrickleError::QueryTooComplex(format!(
                        "CORRELATED_SUBQUERY_DELTA_QUADRATIC: {schema}.{name} has a \
                         correlated aggregate subquery in WHERE that cannot be safely \
                         pre-aggregated (nested or dot-qualified correlation). \
                         Definitive rejection path: rewrite manually or use FULL mode."
                    )));
                }
            }
        } else {
            std::borrow::Cow::Borrowed(&st.defining_query)
        };

    // ── O-1 (v0.80.0): CASE aggregate with subquery predicate — classifier uncertain ──
    // When the CASE expression inside an aggregate contains a scalar subquery or
    // EXISTS predicate, neither the DVM-1 nor DVM-2 heuristic covers the pattern
    // but string-based analysis cannot confirm the algebraic delta is correct.
    // Force FULL refresh and emit the REGEX_COMPLEXITY_CLASSIFIER_UNCERTAIN reason
    // code so operators can identify affected stream tables.
    if crate::refresh::classify_case_aggregate_subquery_uncertain(&effective_defining_query) {
        return Err(PgTrickleError::QueryTooComplex(format!(
            "REGEX_COMPLEXITY_CLASSIFIER_UNCERTAIN: {schema}.{name} has a CASE \
             aggregate with a subquery or EXISTS predicate — the string-based \
             classifier cannot confirm DVM algebraic delta safety. \
             Falling back to FULL refresh."
        )));
    }

    // ── P-2 (v0.78.0): Lazy complexity class back-fill ───────────────
    // If the catalog doesn't yet have a complexity class (newly created
    // stream table or upgraded from pre-0.78.0), compute and persist it now.
    // This is a best-effort fire-and-forget — failure is logged but not fatal.
    if st.query_complexity_class.is_none() {
        let class = with_stream_owner(st, || {
            Ok(classify_query_complexity_optree(&effective_defining_query))
        })?;
        if let Err(e) =
            crate::catalog::StreamTableMeta::update_query_complexity_class(st.pgt_id, class)
        {
            pgrx::warning!(
                "[pg_trickle] P-2: failed to persist complexity class for {schema}.{name}: {e}"
            );
        }
    }

    // ── DI-7: Join-count complexity guard ────────────────────────────
    // Parse the defining query (lightweight — no differentiation) to count
    // Scan nodes in the join tree. Used for:
    //   (a) max_differential_joins guard: reject if too complex for DIFF
    //   (b) deep-join planner hints: SET LOCAL for 5+ table joins
    let scan_count = with_stream_owner(st, || {
        Ok(
            dvm::query_total_scan_count(&effective_defining_query).unwrap_or_else(|e| {
                pgrx::warning!(
                    "[pg_trickle] DI-7: failed to count scans for {schema}.{name}: {e}; \
                 assuming scan_count=1"
                );
                1
            }),
        )
    })?;

    if let Some(max_joins) = st.max_differential_joins
        && max_joins > 0
    {
        // DI-7 uses the join-specific scan count (stops at Aggregate etc.)
        let join_sc = with_stream_owner(st, || {
            Ok(dvm::query_join_scan_count(&effective_defining_query).unwrap_or(0))
        })?;
        if join_sc > max_joins as usize {
            return Err(PgTrickleError::QueryTooComplex(format!(
                "join scan count ({join_sc}) exceeds max_differential_joins ({max_joins}) \
                 for {schema}.{name}; falling back to FULL refresh"
            )));
        }
    }

    // ── Short-circuit: skip the entire pipeline if no changes exist ──────
    let change_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
    let catalog_source_oids: Vec<u32> = dependencies
        .iter()
        .filter(|dep| {
            dep.source_type == "TABLE"
                || dep.source_type == "FOREIGN_TABLE"
                || dep.source_type == "MATVIEW"
        })
        .map(|dep| dep.source_relid.to_u32())
        .collect();

    // ── Pre-flight: verify all change buffer tables exist ─────────────
    // PERF-10-01: Single batch query instead of N separate to_regclass()
    // calls — saves one SPI round-trip per source OID.
    //
    // Query pg_class (safe — never errors for catalog tables) to confirm
    // that every source's change buffer table still exists.  If any are
    // missing (e.g. race with a concurrent DROP or stale deps), skip the
    // refresh instead of crashing with a relation-not-found ERROR.
    //
    // IMPORTANT: Change buffer tables are named `changes_{stable_name}` where
    // stable_name is the xxh64 hash of "schema.table" stored in
    // pgtrickle.pgt_change_tracking.  The LEFT JOIN resolves the stable name;
    // the COALESCE falls back to `changes_{oid}` only for untracked sources
    // (mirrors buffer_base_name_for_oid logic exactly).
    if !catalog_source_oids.is_empty() {
        let oids_sql = catalog_source_oids
            .iter()
            .map(|o| format!("{o}::oid"))
            .collect::<Vec<_>>()
            .join(", ");
        // OIDs are numeric system-catalog values; change_schema is a GUC value, not user input.
        let batch_sql = format!(
            "SELECT o.oid::bigint, \
             to_regclass('{change_schema}.' || \
                 COALESCE('changes_' || ct.source_stable_name, 'changes_' || o.oid::text) \
             ) IS NOT NULL AS reg_exists \
             FROM unnest(ARRAY[{oids_sql}]) AS o(oid) \
             LEFT JOIN pgtrickle.pgt_change_tracking ct ON ct.source_relid = o.oid"
        ); // nosemgrep: rust.spi.query.dynamic-format — oids_sql contains only numeric OIDs; change_schema is a GUC value
        let missing_oid: Option<u32> = Spi::connect(|client| {
            let result = client
                .select(&batch_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(format!("batch preflight: {e}")))?;
            for row in result {
                let oid = row.get::<i64>(1).unwrap_or(None).unwrap_or(0) as u32;
                let exists = row.get::<bool>(2).unwrap_or(None).unwrap_or(false);
                if !exists {
                    return Ok::<Option<u32>, PgTrickleError>(Some(oid));
                }
            }
            Ok(None)
        })?;
        if let Some(missing) = missing_oid {
            let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(missing));
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("OID {missing}"),
                buffer: format!("{change_schema}.{buf_name}"),
                reason: "required change buffer relation is missing".to_string(),
            });
        }
    }
    pgrx::debug1!(
        "[pg_trickle] PREFLIGHT OK for ST {}.{} — source OIDs: {:?}",
        schema,
        name,
        catalog_source_oids,
    );

    // max_delta_fraction is a consumer-window ratio override. Do not
    // compare the physical shared buffer (including another consumer's
    // retained history) to this stream's storage cardinality.

    // C-1: Drain any deferred cleanups from the previous refresh cycle.
    // This runs before the decision query so stale rows are removed
    // before we check for new changes.
    drain_pending_cleanups();

    // C-1b: Frontier-based cleanup — always runs regardless of thread-local
    // state.  The deferred cleanup (above) relies on PENDING_CLEANUP in
    // thread-local storage, which is lost when a connection pool dispatches
    // successive refresh calls to different PostgreSQL backend processes.
    // This additional pass uses the catalog frontier (persisted in
    // pgt_stream_tables.frontier) to compute the safe cleanup threshold,
    // ensuring stale change buffer rows are removed even when the
    // thread-local queue is empty.
    cleanup_change_buffers_by_frontier(&change_schema, &catalog_source_oids);

    // C-1c: ST buffer cleanup — delete consumed rows from upstream ST
    // change buffers (changes_pgt_{id}) using frontier thresholds.
    let st_source_pgt_ids: Vec<i64> = StDependency::get_for_st(st.pgt_id)
        .unwrap_or_default()
        .iter()
        .filter(|dep| dep.source_type == "STREAM_TABLE")
        .filter_map(|dep| crate::catalog::StreamTableMeta::pgt_id_for_relid(dep.source_relid))
        .collect();
    // Graph V1 members publish at one shared bound.  A downstream member may
    // still carry a frontier from the previous pass while an upstream member
    // has just published this pass's delta; cleaning here can therefore erase
    // that delta before the downstream scan consumes it.  Graph orchestration
    // performs one cleanup after every member has run.
    if crate::refresh::current_graph_refresh_id().is_none() {
        cleanup_st_change_buffers_by_frontier(&change_schema, &st_source_pgt_ids);
    }

    // C-4: Compact change buffers that exceed the configured threshold.
    // This reduces delta scan overhead by eliminating net-zero changes
    // (INSERT→DELETE pairs) and collapsing multi-change groups.
    for &oid in &catalog_source_oids {
        let prev_lsn = prev_frontier.get_base_lsn(oid);
        let new_lsn = new_frontier.get_base_lsn(oid);
        match crate::cdc::compact_change_buffer(&change_schema, oid, &prev_lsn, &new_lsn) {
            Ok(crate::cdc::CompactionResult::Contended) => {
                // COR-4: Lock was held by concurrent refresh — already counted in shmem.
                pgrx::debug1!(
                    "[pg_trickle] C-4: compaction contended for changes_{} (advisory lock busy)",
                    oid,
                );
            }
            Ok(_) => {}
            Err(e) => {
                pgrx::debug1!(
                    "[pg_trickle] C-4: compaction failed for changes_{}: {}",
                    oid,
                    e,
                );
            }
        }
    }

    // Buffer layout is chosen at creation. Do not replace a live capture
    // relation while source writers and other consumers can still use it.

    // DAG-5: Compact ST change buffers that exceed the threshold.
    // During rapid-fire upstream refreshes, multiple rounds of I/D pairs
    // accumulate in changes_pgt_{id} between downstream reads. Compaction
    // cancels net-zero INSERT/DELETE pairs and removes intermediate rows.
    for &upstream_pgt_id in &st_source_pgt_ids {
        if !crate::cdc::has_st_change_buffer(upstream_pgt_id, &change_schema) {
            continue;
        }
        let frontier_key = crate::version::FrontierSourceKey::StreamTable(upstream_pgt_id);
        let prev_lsn = prev_frontier.get_lsn(frontier_key);
        let new_lsn = new_frontier.get_lsn(frontier_key);
        if let Err(e) = crate::cdc::compact_st_change_buffer(
            &change_schema,
            upstream_pgt_id,
            &prev_lsn,
            &new_lsn,
        ) {
            pgrx::debug1!(
                "[pg_trickle] DAG-5: compaction failed for changes_pgt_{}: {}",
                upstream_pgt_id,
                e,
            );
        }
    }

    let t_decision_start = Instant::now();

    // ── E-1: Ultra-fast EXISTS for no-data short-circuit ─────────────
    // Build a single UNION ALL / EXISTS query that checks ALL source
    // change buffers in one SPI call.  The query short-circuits on the
    // first row found, making the no-data case O(index-probe) per source
    // instead of the heavier LATERAL + pg_class join used for threshold
    // computation.
    let any_changes = if catalog_source_oids.is_empty() {
        false
    } else if catalog_source_oids.len() == 1 {
        // Single source — simple EXISTS, no UNION ALL overhead
        let oid = catalog_source_oids[0];
        let prev_lsn = prev_frontier.get_base_lsn(oid);
        let new_lsn = new_frontier.get_base_lsn(oid);
        let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(oid));
        Spi::get_one::<bool>(&format!(
            "SELECT EXISTS(\
               SELECT 1 FROM \"{change_schema}\".{buf_name} \
               WHERE lsn > '{prev_lsn}'::pg_lsn \
               AND lsn <= '{new_lsn}'::pg_lsn \
               LIMIT 1\
             )",
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false)
    } else {
        // Multiple sources — UNION ALL wrapped in EXISTS.
        let union_parts: Vec<String> = catalog_source_oids
            .iter()
            .map(|oid| {
                let prev_lsn = prev_frontier.get_base_lsn(*oid);
                let new_lsn = new_frontier.get_base_lsn(*oid);
                let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));
                format!(
                    "SELECT 1 FROM \"{change_schema}\".{buf_name} \
                     WHERE lsn > '{prev_lsn}'::pg_lsn \
                     AND lsn <= '{new_lsn}'::pg_lsn",
                )
            })
            .collect();
        let union_sql = union_parts.join(" UNION ALL ");
        Spi::get_one::<bool>(&format!("SELECT EXISTS({union_sql})",))
            .unwrap_or(Some(false))
            .unwrap_or(false)
    };

    // Also check ST (stream table) change buffers for pending changes.
    // Without this, pure ST-on-ST dependencies (catalog_source_oids is
    // empty) would always short-circuit and never run DIFFERENTIAL.
    let any_st_changes = if !any_changes && !st_source_pgt_ids.is_empty() {
        st_source_pgt_ids.iter().any(|&pgt_id| {
            if !crate::cdc::has_st_change_buffer(pgt_id, &change_schema) {
                return false;
            }
            let frontier_key = crate::version::FrontierSourceKey::StreamTable(pgt_id);
            let prev_lsn = prev_frontier.get_lsn(frontier_key);
            let new_lsn = new_frontier.get_lsn(frontier_key);
            Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(\
                   SELECT 1 FROM \"{change_schema}\".changes_pgt_{pgt_id} \
                   WHERE lsn > '{prev_lsn}'::pg_lsn \
                   AND lsn <= '{new_lsn}'::pg_lsn \
                   LIMIT 1\
                 )",
            ))
            .unwrap_or(Some(false))
            .unwrap_or(false)
        })
    } else {
        false
    };

    let user_triggers_mode = crate::config::pg_trickle_user_triggers_mode();
    let has_user_triggers = crate::cdc::has_user_triggers(st.pgt_relid)?;

    if !any_changes && !any_st_changes {
        if crate::refresh::current_graph_sources_locked()
            && st.st_partition_key.is_none()
            && with_stream_owner(st, || {
                Ok(
                    dvm::query_has_join(&effective_defining_query).unwrap_or(true)
                        && !dvm::query_has_recursive_cte(&effective_defining_query)
                            .unwrap_or(false),
                )
            })?
            && !has_user_triggers
        {
            crate::api::prepare_distance_snapshot(st);
            let quoted_table = format!(
                "\"{}\".\"{}\"",
                schema.replace('"', "\"\""),
                name.replace('"', "\"\""),
            );
            let reconciled = with_stream_owner(st, || {
                super::phd1::cleanup_cross_cycle_phantoms(
                    st,
                    &quoted_table,
                    &effective_defining_query,
                )
            })?;
            crate::refresh::drop_owner_temp_table(st, &format!("__pgt_recon_{}", st.pgt_id));
            if reconciled > 0 {
                crate::refresh::set_last_ann_churn_operations(Some(reconciled));
                pgrx::debug1!(
                    "[pg_trickle] graph no-data reconciliation for {}.{}: {} rows",
                    schema,
                    name,
                    reconciled,
                );
                for downstream_id in
                    crate::catalog::StDependency::get_downstream_pgt_ids(st.pgt_relid)?
                {
                    StreamTableMeta::mark_for_reinitialize(downstream_id)?;
                }
                return Ok((0, reconciled));
            }
        }
        if crate::config::pg_trickle_enable_centroid_state()
            && Spi::get_one::<pg_sys::Oid>(
                "SELECT pg_catalog.to_regclass('pgtrickle.pgt_centroid_states')::oid",
            )
            .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
            .is_some()
        {
            crate::api::centroid_stage::advance_empty_frontier(
                st,
                &dependencies,
                prev_frontier,
                new_frontier,
            )?;
        }
        // Empty/deferred standalone cuts are not differential cost observations.
        // A graph node must retain its execution action: the graph contract
        // reports no-op work separately through result_class = NO_DATA.
        if crate::refresh::current_graph_refresh_id().is_none() {
            set_effective_mode("NO_DATA");
        }
        return Ok((0, 0));
    }

    let needs_nested_projection_fallback = with_stream_owner(st, || {
        dvm::query_needs_nested_projection_full_fallback(&effective_defining_query)
    })?;
    if needs_nested_projection_fallback {
        crate::refresh::ensure_full_policy(st, "nested computed projection safety fallback")?;
        pgrx::warning!(
            "Stream table {}.{}: nested join with computed projection can evaluate invalid mixed-snapshot pairs; using FULL refresh",
            st.pgt_schema,
            st.pgt_name
        );
        return execute_full_refresh(st);
    }

    // A WAL decoder may not have emitted all changes already visible in the
    // source. Inverse reconstruction from the live image plus decoded CDC
    // therefore cannot prove an old endpoint. Only row-local plans that read
    // their complete captured images (no CTEs or hidden sublinks) may use
    // that cut. Other plans establish a new protected FULL baseline.
    if dependencies
        .iter()
        .any(|dep| dep.source_type == "TABLE" && dep.cdc_mode != crate::catalog::CdcMode::Trigger)
    {
        let row_local = with_stream_owner(st, || {
            let parsed = dvm::parse_defining_query_full(&effective_defining_query)?;
            Ok(dvm::is_rowwise_scan_tree(&parsed.tree)
                && parsed.cte_registry.entries.is_empty()
                && crate::api::defining_query_is_immutable_without_sublinks(
                    &effective_defining_query,
                )?)
        })?;
        if !row_local {
            return source_boundary_fallback(
                st,
                &dependencies,
                "asynchronous CDC cannot prove the historical source endpoint",
            );
        }
    }

    let (parsed_query, early_stage) = parse_and_enforce_distinct_aggregate_bounds(
        st,
        &effective_defining_query,
        prev_frontier,
        new_frontier,
        &dependencies,
    )?;
    if has_legacy_group_identity(st, &effective_defining_query, &parsed_query.tree)? {
        return source_boundary_fallback(
            st,
            &dependencies,
            "stored row identity does not match the grouping key after an aggregate alias collision",
        );
    }
    // Reuse the owner-resolved shape within this refresh; never cache it across DDL.
    let query_has_join = crate::dvm::operators::join_common::tree_contains_join(&parsed_query.tree);
    let has_distance_subscriptions = crate::api::has_distance_subscriptions(st);
    let bounded_distance_snapshot = has_distance_subscriptions
        && crate::dvm::is_rowwise_scan_tree(&parsed_query.tree)
        && st.st_partition_key.is_none()
        && st.st_placement != "distributed"
        && !has_user_triggers
        && !crate::config::effective_pooler_compat(st.pooler_compatibility_mode)
        && !window_runtime_enabled;
    if has_distance_subscriptions && !bounded_distance_snapshot {
        crate::api::prepare_distance_snapshot(st);
    }

    // ── A-3a: Append-only heuristic fallback ─────────────────────────
    // When the stream table is marked append-only, check whether any
    // DELETE or UPDATE actions appeared in the change buffers. If so,
    // revert the flag and fall through to the normal MERGE path.
    let mut is_append_only = st.is_append_only;
    if is_append_only {
        let has_non_insert = catalog_source_oids.iter().any(|oid| {
            let prev_lsn = prev_frontier.get_base_lsn(*oid);
            let new_lsn = new_frontier.get_base_lsn(*oid);
            let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));
            match Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(\
                   SELECT 1 FROM \"{change_schema}\".{buf_name} \
                   WHERE lsn > '{prev_lsn}'::pg_lsn \
                   AND lsn <= '{new_lsn}'::pg_lsn \
                   AND action IN ('D', 'U') \
                   LIMIT 1\
                 )",
            )) {
                Ok(Some(v)) => v,
                Ok(None) => false,
                Err(e) => {
                    // SPI failure: treat as "found non-insert" (safe default).
                    pgrx::warning!(
                        "[pg_trickle] Append-only DELETE/UPDATE check failed for \
                         {} — falling back to MERGE path: {}",
                        buf_name,
                        e,
                    );
                    true
                }
            }
        })
        // Also check ST (stream table) source change buffers.
        // Without this, ST-on-ST cascades with empty catalog_source_oids
        // would vacuously miss DELETE/UPDATE actions from the upstream ST.
        || st_source_pgt_ids.iter().any(|&pgt_id| {
            if !crate::cdc::has_st_change_buffer(pgt_id, &change_schema) {
                return false;
            }
            let frontier_key = crate::version::FrontierSourceKey::StreamTable(pgt_id);
            let prev_lsn = prev_frontier.get_lsn(frontier_key);
            let new_lsn = new_frontier.get_lsn(frontier_key);
            match Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(\
                   SELECT 1 FROM \"{change_schema}\".changes_pgt_{pgt_id} \
                   WHERE lsn > '{prev_lsn}'::pg_lsn \
                   AND lsn <= '{new_lsn}'::pg_lsn \
                   AND action IN ('D', 'U') \
                   LIMIT 1\
                 )",
            )) {
                Ok(Some(v)) => v,
                Ok(None) => false,
                Err(_) => true, // SPI failure: safe default
            }
        });

        if has_non_insert {
            pgrx::warning!(
                "[pg_trickle] Append-only stream table {}.{} received DELETE/UPDATE — \
                 reverting to MERGE path.",
                schema,
                name,
            );
            is_append_only = false;
            if let Err(e) = StreamTableMeta::update_append_only(st.pgt_id, false) {
                pgrx::warning!(
                    "[pg_trickle] Failed to clear is_append_only for {}.{}: {}",
                    schema,
                    name,
                    e,
                );
            }
            // Flush MERGE template cache so next cycle rebuilds with MERGE path.
            crate::shmem::bump_cache_generation();
            // NS-2: Emit NOTIFY alert so operators are informed of the revert.
            let _ = crate::monitor::emit_alert(
                crate::monitor::AlertEvent::AppendOnlyReverted,
                schema,
                name,
                serde_json::json!({}),
                st.pooler_compatibility_mode,
            );
        }
    }

    // ── A-3-AO: Append-only heuristic auto-promotion ────────────────
    // When the stream table is NOT marked append-only, check whether the
    // current change buffer batch is INSERT-only. If so, opportunistically
    // use the INSERT fast path for this refresh cycle. The flag is set in
    // the catalog so subsequent refreshes also use the fast path until a
    // DELETE/UPDATE is detected (handled by the revert block above).
    //
    // Skip promotion for queries with non-monotonic operators (LEFT JOIN,
    // aggregates, anti-joins, etc.) where source INSERTs can produce delta
    // DELETEs — the append-only fast path would silently drop those DELETEs.
    // PERF-4: Extract both flags in a single `peek()` borrow to avoid
    // two separate cache-lock acquisitions and spurious LRU promotions.
    let (cached_non_monotonic, cached_is_deduplicated) = MERGE_TEMPLATE_CACHE.with(|cache| {
        cache
            .borrow()
            .peek(&st.pgt_id)
            .map(|entry| {
                (
                    has_non_monotonic_cte(&entry.merge_sql_template),
                    entry.is_deduplicated,
                )
            })
            .unwrap_or((true, false)) // A cold cache cannot prove the fast path is safe.
    });
    if !is_append_only
        && !st.has_keyless_source
        && !cached_non_monotonic
        && cached_is_deduplicated
        && !has_downstream_st_consumers_checked(st.pgt_id)?
    {
        let has_non_insert = catalog_source_oids.iter().any(|oid| {
            let prev_lsn = prev_frontier.get_base_lsn(*oid);
            let new_lsn = new_frontier.get_base_lsn(*oid);
            let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));
            match Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(\
                   SELECT 1 FROM \"{change_schema}\".{buf_name} \
                   WHERE lsn > '{prev_lsn}'::pg_lsn \
                   AND lsn <= '{new_lsn}'::pg_lsn \
                   AND action IN ('D', 'U') \
                   LIMIT 1\
                 )",
            )) {
                Ok(Some(v)) => v,
                Ok(None) => false,
                Err(_) => true, // SPI failure: safe default (skip heuristic)
            }
        })
        // Also check ST source change buffers for DELETE/UPDATE actions.
        // Without this, ST-on-ST cascades (catalog_source_oids is empty)
        // would vacuously find no non-INSERT actions and incorrectly
        // promote to append-only, causing duplicate rows.
        || st_source_pgt_ids.iter().any(|&pgt_id| {
            if !crate::cdc::has_st_change_buffer(pgt_id, &change_schema) {
                return false;
            }
            let frontier_key = crate::version::FrontierSourceKey::StreamTable(pgt_id);
            let prev_lsn = prev_frontier.get_lsn(frontier_key);
            let new_lsn = new_frontier.get_lsn(frontier_key);
            match Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(\
                   SELECT 1 FROM \"{change_schema}\".changes_pgt_{pgt_id} \
                   WHERE lsn > '{prev_lsn}'::pg_lsn \
                   AND lsn <= '{new_lsn}'::pg_lsn \
                   AND action IN ('D', 'U') \
                   LIMIT 1\
                 )",
            )) {
                Ok(Some(v)) => v,
                Ok(None) => false,
                Err(_) => true, // SPI failure: safe default
            }
        });

        if !has_non_insert {
            pgrx::debug1!(
                "[pg_trickle] A-3-AO: heuristic append-only promotion for {}.{} — \
                 current batch is INSERT-only",
                schema,
                name,
            );
            is_append_only = true;
            // Persist the flag so subsequent refreshes also use the fast path.
            // If a DELETE/UPDATE appears later, the revert block above will
            // clear it and emit a WARNING + NOTIFY.
            if let Err(e) = StreamTableMeta::update_append_only(st.pgt_id, true) {
                pgrx::debug1!(
                    "[pg_trickle] A-3-AO: failed to set is_append_only for {}.{}: {}",
                    schema,
                    name,
                    e,
                );
                is_append_only = false; // revert on failure
            }
        }
    }

    // ── S2: TRUNCATE detection ───────────────────────────────────────
    // If any source table was TRUNCATEd, the change buffer contains a
    // marker row with action='T'. Differential deltas cannot represent
    // a TRUNCATE — fall back to full refresh.
    let has_truncate = catalog_source_oids.iter().any(|oid| {
        let prev_lsn = prev_frontier.get_base_lsn(*oid);
        let new_lsn = new_frontier.get_base_lsn(*oid);
        let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));
        Spi::get_one::<bool>(&format!(
            "SELECT EXISTS(\
               SELECT 1 FROM \"{change_schema}\".{buf_name} \
               WHERE lsn > '{prev_lsn}'::pg_lsn \
               AND lsn <= '{new_lsn}'::pg_lsn \
               AND action = 'T' \
               LIMIT 1\
             )",
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false)
    });

    if has_truncate {
        // A reset cannot be represented as a blind target DELETE. Scalar
        // aggregates can produce rows on empty input, other dependencies can
        // still contribute, and downstream consumers need effective output
        // changes. Rebuild through the protected FULL protocol instead.
        pgrx::info!(
            "[pg_trickle] Source table TRUNCATE detected — falling back to FULL refresh for {}.{}",
            schema,
            name,
        );
        let reason = crate::refresh::FullRefreshReason::new(
            crate::refresh::FullRefreshReasonCode::SourceTruncated,
            "A source TRUNCATE cannot be represented as a differential delta.",
        );
        crate::refresh::set_pending_elective_full_reason(Some(reason.clone()));
        StreamTableMeta::set_refresh_reason(st.pgt_id, &reason)?;
        return execute_full_refresh(st);
    }

    // ── P2: Capped-count threshold check (only when changes exist) ───────
    // Now that we know changes exist, check whether the change volume
    // exceeds the adaptive fallback threshold.  This heavier query is
    // skipped entirely for the no-data case (handled above).
    //
    // B-4: Check the refresh_strategy GUC first. If it's 'full', force
    // fallback unconditionally. If it's 'differential', skip the adaptive
    // threshold check entirely (never fall back). 'auto' uses the existing
    // adaptive heuristic.
    let strategy = crate::config::pg_trickle_refresh_strategy();
    let global_ratio = crate::config::pg_trickle_differential_max_change_ratio();
    let max_ratio = st
        .max_delta_fraction
        .or(st.auto_threshold)
        .unwrap_or(global_ratio);
    let mut fallback_reason = if crate::config::pg_trickle_force_full_refresh() {
        Some(crate::refresh::FullRefreshReason::new(
            crate::refresh::FullRefreshReasonCode::ForceFullRefresh,
            "pg_trickle.force_full_refresh is enabled.",
        ))
    } else if strategy == crate::config::RefreshStrategy::Full {
        Some(crate::refresh::FullRefreshReason::new(
            crate::refresh::FullRefreshReasonCode::ConfiguredFull,
            "pg_trickle.refresh_strategy is set to full.",
        ))
    } else {
        None
    };
    // Cost heuristics must not select a rebuild when historical rows are gone.
    let unreconstructible_history =
        crate::dvm::retention::has_unreconstructible_history(st.pgt_id)?;
    // AUTO can resolve to DIFFERENTIAL but still permits elective FULL.
    let requested_mode = Spi::get_one_with_args::<String>(
        "SELECT requested_refresh_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[st.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let skip_ratio_check = strategy == crate::config::RefreshStrategy::Differential
        || requested_mode.as_deref() != Some("AUTO")
        || crate::refresh::current_full_policy() == crate::refresh::FullPolicy::Error
        || crate::refresh::is_retention_catchup()
        || crate::refresh::should_skip_elective_full_fallback()
        || unreconstructible_history;
    // Only additive UNION ALL scans can safely use one combined denominator.
    // In a join, a tiny changed dimension could affect most of the output,
    // so its independent per-source threshold must remain in force.
    let union_total_source_rows = if catalog_source_oids.len() >= 2
        && with_stream_owner(st, || {
            Ok(dvm::parse_defining_query(&effective_defining_query)
                .is_ok_and(|tree| is_independent_union_all(&tree)))
        })? {
        let oids = catalog_source_oids
            .iter()
            .map(|oid| format!("{oid}::oid"))
            .collect::<Vec<_>>()
            .join(", ");
        // OIDs are catalog-derived u32 values, rendered as numeric literals;
        // there are no user-controlled strings or identifiers in this SQL.
        // nosemgrep: rust.spi.query.dynamic-format
        Spi::get_one::<i64>(&format!(
            "SELECT SUM(GREATEST(reltuples::bigint, 1000))::bigint \
             FROM pg_class WHERE oid IN ({oids})"
        ))
        .ok()
        .flatten()
        .filter(|rows| *rows > 0)
    } else {
        None
    };
    let mut total_change_count: i64 = 0;
    let mut _total_table_size: i64 = 0;
    let mut input_delta_rows_may_be_incomplete = false;
    // DI-2: Collect per-source (change_count, table_size) for the per-leaf
    // fallback decision after the P2 loop completes.
    let mut per_source_stats: Vec<(u32, i64, i64)> = Vec::new();
    // B3-1: Track source OIDs with zero changes for delta-branch pruning.
    let mut zero_change_oids: std::collections::HashSet<u32> = std::collections::HashSet::new();

    for oid in &catalog_source_oids {
        let prev_lsn = prev_frontier.get_base_lsn(*oid);
        let new_lsn = new_frontier.get_base_lsn(*oid);
        let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));

        // Only cap the threshold probe if reaching the cap will select FULL.
        // Forced differential and protected retention paths require the actual
        // cardinality for planner hints, resource guards, and cost evidence.
        let max_ratio_lit = if !skip_ratio_check && max_ratio > 0.0 {
            format!("{max_ratio}")
        } else {
            "0".to_string()
        };
        // Cap counts at the combined UNION threshold, not at each small
        // source's individual threshold. Capping earlier would undercount
        // changes and could make the combined-ratio decision incorrect.
        let ratio_base = union_total_source_rows
            .map(|rows| rows.to_string())
            .unwrap_or_else(|| "sz.table_size".to_string());

        let sql = format!(
            "SELECT sz.table_size, cnt.change_count, \
                    ({max_ratio_lit} > 0 AND cnt.change_count >= \
                       CEIL({ratio_base}::double precision * {max_ratio_lit})::bigint + 1) \
             FROM (SELECT GREATEST(reltuples::bigint, 1000) AS table_size \
                   FROM pg_class WHERE oid = {oid}::oid) sz, \
             LATERAL (SELECT count(*)::bigint AS change_count FROM (\
                SELECT 1 FROM \"{change_schema}\".{buf_name} \
                WHERE lsn > '{prev_lsn}'::pg_lsn \
                AND lsn <= '{new_lsn}'::pg_lsn \
                LIMIT CASE WHEN {max_ratio_lit} > 0 \
                      THEN CEIL({ratio_base}::double precision * {max_ratio_lit})::bigint + 1 \
                      ELSE 9223372036854775807 END\
             ) __pgt_capped) cnt",
        );

        // Missing/unreadable input is not an empty window. Do not prune the
        // source branch or publish progress on a failed count.
        let (table_size, change_count, may_be_capped) = Spi::connect(|client| {
            let row = client
                .select(&sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .first();
            let ts: i64 = row
                .get::<i64>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::InternalError("missing source size".into()))?;
            let cc: i64 = row
                .get::<i64>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::InternalError("missing CDC count".into()))?;
            let capped: bool = row
                .get::<bool>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::InternalError("missing CDC count bound".into()))?;
            Ok::<_, PgTrickleError>((ts, cc, capped))
        })?;
        input_delta_rows_may_be_incomplete |= may_be_capped;

        let threshold_rows = if max_ratio > 0.0 {
            ((table_size as f64) * max_ratio).ceil() as i64
        } else {
            i64::MAX / 2
        };

        total_change_count = total_change_count
            .checked_add(change_count)
            .ok_or_else(|| PgTrickleError::InternalError("CDC input count overflow".into()))?;
        _total_table_size = _total_table_size.saturating_add(table_size);

        // DI-2: Save per-source stats for per-leaf fallback decision.
        per_source_stats.push((*oid, change_count, table_size));

        // B3-1: Record sources with zero changes for delta-branch pruning.
        if change_count == 0 {
            zero_change_oids.insert(*oid);
        }

        if union_total_source_rows.is_none()
            && fallback_reason.is_none()
            && change_count > threshold_rows
        {
            // B-4: When refresh_strategy = 'differential', skip the ratio
            // check — the user explicitly wants DIFFERENTIAL regardless of
            // change volume. The BUF-LIMIT safety check still applies below.
            if !skip_ratio_check {
                fallback_reason = Some(crate::refresh::FullRefreshReason::new(
                    crate::refresh::FullRefreshReasonCode::DeltaRatioExceeded,
                    format!(
                        "{change_count} changes exceed the {threshold_rows}-row threshold for source OID {oid}."
                    ),
                ));
                break; // No need to check remaining sources
            }
        }
    }

    // For independent UNION ALL branches, compare the combined (capped)
    // change volume to the combined input size. A busy 683-row branch alone
    // must not trigger FULL of an otherwise unchanged 11.6M-row branch.
    if let Some(total_rows) = union_total_source_rows {
        let threshold_rows = (total_rows as f64 * max_ratio).ceil() as i64;
        if fallback_reason.is_none()
            && !skip_ratio_check
            && max_ratio > 0.0
            && total_change_count > threshold_rows
        {
            fallback_reason = Some(crate::refresh::FullRefreshReason::new(
                crate::refresh::FullRefreshReasonCode::DeltaRatioExceeded,
                format!(
                    "{total_change_count} changes exceed the {threshold_rows}-row combined \
                     UNION ALL source threshold."
                ),
            ));
        }
    }

    // A capped count is only valid as proof that an automatic ratio
    // threshold was crossed. It must never reach the execution planner.
    if fallback_reason.is_none() && input_delta_rows_may_be_incomplete {
        return Err(PgTrickleError::InternalError(
            "capped CDC count without a FULL decision".into(),
        ));
    }

    // Keep upstream-derived estimates ineligible for learning until the
    // staged source provenance is guaranteed (including the DAG-4 removal
    // in #1489). Their eligible durable count is still useful for planning.
    input_delta_rows_may_be_incomplete = !st_source_pgt_ids.is_empty();

    // Upstream stream tables have their own durable CDC windows. Count the
    // eligible events, not the physical size of the shared retained buffer.
    // Keep this out of the independent base-source UNION ratio calculation.
    if fallback_reason.is_none() {
        for &upstream_pgt_id in &st_source_pgt_ids {
            let frontier_key = crate::version::FrontierSourceKey::StreamTable(upstream_pgt_id);
            let prev_lsn = prev_frontier.get_lsn(frontier_key);
            let new_lsn = new_frontier.get_lsn(frontier_key);
            let buffer = format!(
                "{}.{}",
                crate::sql_builder::ident(&change_schema),
                crate::sql_builder::ident(&format!("changes_pgt_{upstream_pgt_id}")),
            );
            // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer identifiers are quoted; LSNs are bound parameters.
            let count = Spi::get_one_with_args::<i64>(
                &format!(
                    "SELECT count(*)::bigint FROM {buffer}
                      WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn"
                ),
                &[prev_lsn.as_str().into(), new_lsn.as_str().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("missing upstream CDC count".into()))?;
            total_change_count = total_change_count
                .checked_add(count)
                .ok_or_else(|| PgTrickleError::InternalError("CDC input count overflow".into()))?;
        }
    }

    // ── BUF-LIMIT: Hard buffer growth limit ─────────────────────────
    // If any source's change buffer exceeds max_buffer_rows, force FULL
    // refresh to prevent unbounded disk growth from repeated failures.
    let max_buffer_rows = crate::config::pg_trickle_max_buffer_rows();
    if fallback_reason.is_none() && max_buffer_rows > 0 {
        for &(oid, change_count, _table_size) in &per_source_stats {
            if change_count > max_buffer_rows {
                pgrx::warning!(
                    "[pg_trickle] Change buffer for source OID {} of {}.{} has {} rows, \
                     exceeding max_buffer_rows limit ({}). Forcing FULL refresh and \
                     truncating buffer to prevent unbounded growth.",
                    oid,
                    st.pgt_schema,
                    st.pgt_name,
                    change_count,
                    max_buffer_rows,
                );
                fallback_reason = Some(crate::refresh::FullRefreshReason::new(
                    crate::refresh::FullRefreshReasonCode::BufferRowLimitExceeded,
                    format!(
                        "Change buffer for source OID {oid} contains {change_count} rows, exceeding the {max_buffer_rows}-row limit."
                    ),
                ));
                break;
            }
        }
    }

    // ── B-4: Pre-refresh cost-model prediction ──────────────────────
    // When strategy = 'auto' and the ratio check didn't trigger, query
    // historical refresh timings and use the cost model to predict
    // whether DIFFERENTIAL or FULL is cheaper for the *current* delta.
    if fallback_reason.is_none()
        && !skip_ratio_check
        && !input_delta_rows_may_be_incomplete
        && total_change_count > 0
    {
        let margin = crate::config::pg_trickle_prediction_ratio()
            .max(crate::config::pg_trickle_cost_model_safety_margin());
        if let Some(hist) = query_refresh_history_stats(st.pgt_id, total_change_count)
            && cost_model_prefers_full(hist.diff_ms, hist.full_ms, margin)
        {
            let estimated_diff = hist.diff_ms;
            let estimated_full = hist.full_ms * margin.max(1.0);
            pgrx::debug1!(
                "[pg_trickle] B-4 cost model: FULL preferred for {}.{} \
                 (est_diff={:.1}ms > est_full×margin={:.1}ms, Δ={})",
                st.pgt_schema,
                st.pgt_name,
                estimated_diff,
                estimated_full,
                total_change_count,
            );
            fallback_reason = Some(crate::refresh::FullRefreshReason::new(
                crate::refresh::FullRefreshReasonCode::CostModelPreferredFull,
                format!(
                    "Predicted differential cost {estimated_diff:.1} ms exceeds the {estimated_full:.1} ms full-refresh threshold for {total_change_count} changes."
                ),
            ));
        }
    }

    if let Some(fallback_reason) = fallback_reason {
        // A22 (v0.35.0): Emit NOTICE on every FULL fallback so operators
        // see the reason in client log output.
        pgrx::notice!(
            "stream table \"{}\".\"{}\" using FULL refresh: {}",
            st.pgt_schema,
            st.pgt_name,
            fallback_reason.detail,
        );
        pgrx::warning!(
            "[pg_trickle] Falling back to FULL refresh for {}.{}: {} ({})",
            st.pgt_schema,
            st.pgt_name,
            fallback_reason.code.as_str(),
            fallback_reason.detail,
        );
        StreamTableMeta::set_refresh_reason(st.pgt_id, &fallback_reason)?;
        crate::refresh::set_pending_elective_full_reason(Some(fallback_reason.clone()));
        let t_full_start = Instant::now();
        let result = execute_full_refresh(st);
        let full_ms = t_full_start.elapsed().as_secs_f64() * 1000.0;
        // Record FULL timing for future threshold auto-tuning.
        if let Err(e) = StreamTableMeta::update_adaptive_threshold(
            st.pgt_id,
            st.auto_threshold, // keep current threshold
            Some(full_ms),
        ) {
            pgrx::debug1!("[pg_trickle] Failed to update last_full_ms: {}", e);
        }
        return result;
    }

    // ── D-2: Aggregate saturation check ─────────────────────────────
    // For aggregate stream tables (GROUP BY queries), if the number of
    // changes exceeds the number of groups (= rows in the materialized
    // stream table), all groups are likely affected.  In that case FULL
    // refresh is cheaper than MERGE because it avoids per-row IS DISTINCT
    // FROM checks.  This catches the common "few groups, many changes"
    // pattern that falls below the global ratio threshold.
    //
    // Skip when:
    // - `skip_ratio_check` is true (user explicitly forces DIFFERENTIAL
    //   via the `pg_trickle.refresh_strategy` GUC)
    // - group count is very small (< 10): the comparison is unreliable
    //   because a handful of INSERTs for new groups easily triggers the
    //   threshold without actually saturating existing groups
    if !skip_ratio_check
        && total_change_count > 0
        && effective_defining_query
            .to_ascii_uppercase()
            .contains("GROUP BY")
    {
        // Try pg_class.reltuples first (cheap); fall back to COUNT(*) if
        // the stream table has never been analyzed (reltuples = -1 or 0).
        let st_group_count: i64 = Spi::get_one::<i64>(&format!(
            "SELECT CASE WHEN reltuples >= 1 THEN reltuples::bigint \
                    ELSE (SELECT COUNT(*) FROM \"{}\".\"{}\" ) END \
             FROM pg_class WHERE oid = {}::oid",
            schema.replace('"', "\"\""),
            name.replace('"', "\"\""),
            st.pgt_relid.to_u32(),
        ))
        .unwrap_or(Some(0))
        .unwrap_or(0);

        if st_group_count >= 10 && total_change_count >= st_group_count {
            pgrx::warning!(
                "[pg_trickle] Falling back to FULL refresh for {}.{}: aggregate saturation \
                 — {} changes >= {} groups.\n\
                 When the number of source changes meets or exceeds the number of aggregate \
                 groups, FULL recomputation is faster than per-group differential MERGE. \n\
                 Suggestion: if this happens regularly, the workload may suit FULL refresh \
                 mode. Otherwise, refresh more frequently to keep the per-cycle change count \
                 below the group count.",
                schema,
                name,
                total_change_count,
                st_group_count,
            );
            let reason = crate::refresh::FullRefreshReason::new(
                crate::refresh::FullRefreshReasonCode::AggregateSaturation,
                format!(
                    "{} changes affected at least {} aggregate groups.",
                    total_change_count, st_group_count
                ),
            );
            crate::refresh::set_pending_elective_full_reason(Some(reason.clone()));
            StreamTableMeta::set_refresh_reason(st.pgt_id, &reason)?;
            let t_full_start = Instant::now();
            let result = execute_full_refresh(st);
            let full_ms = t_full_start.elapsed().as_secs_f64() * 1000.0;
            if let Err(e) = StreamTableMeta::update_adaptive_threshold(
                st.pgt_id,
                st.auto_threshold,
                Some(full_ms),
            ) {
                pgrx::debug1!("[pg_trickle] Failed to update last_full_ms: {}", e);
            }
            return result;
        }
    }

    // Per-leaf snapshot strategy is not a second interpretation of the
    // user-configured FULL ratio. Keep the ordinary proven snapshot path.

    // Production plans keep runtime window state disabled because the v0.89
    // benchmark rejected the candidate. A manually enabled plan is used only
    // by lifecycle and benchmark tests and executes the candidate directly.
    let incremental_window_state = ready_window_state;
    let mut centroid_rebase_reason = None;
    let mut centroid_missing_state = false;
    let mut centroid_fallback = None;
    let mut centroid_decision_timings: Option<serde_json::Value> = None;

    if crate::config::pg_trickle_enable_centroid_state()
        && st.st_partition_key.is_none()
        && st.st_placement == "local"
        && !has_user_triggers
        && total_change_count > 0
        && Spi::get_one::<pg_sys::Oid>(
            "SELECT pg_catalog.to_regclass('pgtrickle.pgt_centroid_states')::oid",
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .is_some()
        && crate::api::outbox::get_outbox_table_name(st.pgt_id)?.is_none()
    {
        let t_admission_start = Instant::now();
        // Batch eligibility, isolation, and bound-state checks into a single SPI lookup.
        let gate = Spi::connect(|client| {
            let rows = client.select(
                "SELECT (current_setting('transaction_isolation') = 'read committed' \
                   AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_dependencies WHERE source_relid = $1) \
                   AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_output_delta_consumers WHERE pgt_id = $2 AND state <> 'DROPPED') \
                   AND NOT EXISTS (SELECT 1 FROM pgtrickle.pgt_distance_subscriptions WHERE pgt_id = $2)) AS eligible, \
                 c.pgt_id IS NOT NULL AS has_row, \
                 COALESCE(c.baseline_frontier = t.frontier AND c.materialized_xid IS NULL \
                   AND NOT c.cost_rescan_active AND c.cost_rescan_xid IS NULL \
                   AND c.stream_relid = t.pgt_relid AND c.defining_query = t.defining_query \
                   AND c.contract_generation = t.contract_generation AND c.schema_version = 1 AND c.status = 'BUILDING', false), \
                 COALESCE(c.cost_rescan_active AND c.cost_rescan_xid IS NULL AND c.baseline_frontier IS NULL \
                   AND c.materialized_xid IS NULL AND c.stream_relid = t.pgt_relid \
                   AND c.defining_query = t.defining_query AND c.contract_generation = t.contract_generation \
                   AND c.schema_version = 1 AND c.status = 'BUILDING', false) \
                 FROM pgtrickle.pgt_stream_tables t \
                 LEFT JOIN pgtrickle.pgt_centroid_states c USING (pgt_id) \
                 WHERE t.pgt_id = $2",
                None,
                &[st.pgt_relid.into(), st.pgt_id.into()],
            )?;
            match rows.into_iter().next() {
                Some(row) => Ok(Some((
                    row.get::<bool>(1)?.unwrap_or(false),
                    row.get::<bool>(2)?.unwrap_or(false),
                    row.get::<bool>(3)?.unwrap_or(false),
                    row.get::<bool>(4)?.unwrap_or(false),
                ))),
                None => Ok(None),
            }
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;

        if let Some((true, has_row, bound, cost_rescan_active)) = gate {
            let state_bound = has_row.then_some(bound);
            if state_bound.is_none()
                && with_stream_owner(st, || {
                    Ok(
                        crate::dvm::centroid_numerics::centroid_staging_sql(&st.defining_query)?
                            .is_some(),
                    )
                })?
            {
                centroid_missing_state = true;
                centroid_rebase_reason = Some("centroid private state is missing".into());
                centroid_fallback = Some("STATE_MISSING");
            } else if state_bound == Some(false) {
                centroid_fallback = Some("STATE_UNBOUND");
            }
            let comparable = total_change_count >= 3 && !input_delta_rows_may_be_incomplete;
            let t_cost_history_start = Instant::now();
            let history = if comparable && (state_bound == Some(true) || cost_rescan_active) {
                crate::refresh::centroid_cost::read_history(st.pgt_id)
            } else {
                None
            };
            let cost_history_ms = t_cost_history_start.elapsed().as_secs_f64() * 1000.0;
            let preference = history.as_ref().map(|history| {
                if comparable {
                    history.preference(
                        st.defining_query_hash,
                        st.contract_generation,
                        total_change_count,
                        _total_table_size,
                    )
                } else {
                    crate::refresh::centroid_cost::Preference::Unknown
                }
            });
            let sample_rescan = strategy == crate::config::RefreshStrategy::Auto
                && preference == Some(crate::refresh::centroid_cost::Preference::SampleRescan);
            let cost_rescan = state_bound == Some(true)
                && (preference == Some(crate::refresh::centroid_cost::Preference::Rescan)
                    || sample_rescan)
                && history.as_ref().is_some_and(|history| {
                    !history.in_cooldown(st.defining_query_hash, st.contract_generation)
                });
            if cost_rescan {
                centroid_fallback = Some(if sample_rescan {
                    crate::refresh::centroid_cost::SAMPLE
                } else {
                    crate::refresh::centroid_cost::RESCAN
                });
            } else if state_bound == Some(false) && cost_rescan_active {
                let small_change = !input_delta_rows_may_be_incomplete && total_change_count <= 2;
                let inconclusive_history = preference
                    == Some(crate::refresh::centroid_cost::Preference::Unknown)
                    && history.as_ref().is_some_and(|history| {
                        history.window_full()
                            && !history.in_cooldown(st.defining_query_hash, st.contract_generation)
                    });
                if small_change
                    || (preference == Some(crate::refresh::centroid_cost::Preference::Algebraic)
                        && history.as_ref().is_some_and(|history| {
                            !history.in_cooldown(st.defining_query_hash, st.contract_generation)
                        }))
                    || inconclusive_history
                {
                    centroid_fallback = Some(crate::refresh::centroid_cost::REBIND);
                    centroid_rebase_reason = Some(if small_change {
                        "centroid state rebind for a small change".into()
                    } else if inconclusive_history {
                        "centroid cost history is inconclusive".into()
                    } else {
                        "centroid cost model prefers algebraic maintenance".into()
                    });
                } else {
                    centroid_fallback = Some(crate::refresh::centroid_cost::RESCAN_ACTIVE);
                }
            }
            let admission_ms = t_admission_start.elapsed().as_secs_f64() * 1000.0 - cost_history_ms;
            if state_bound == Some(true) && !cost_rescan {
                let t_attempt_start = Instant::now();
                let mut stage_timings = crate::api::centroid_stage::CentroidStageTimings::default();
                let mut lock_and_frontier_ms = 0.0_f64;
                let subtxn = crate::scheduler::SubTransaction::begin();
                let attempt = pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
                    let t_lf = Instant::now();
                    let source_oids = dependencies
                        .iter()
                        .map(|dependency| dependency.source_relid)
                        .collect::<Vec<_>>();
                    crate::cdc::lock_source_relations(&source_oids)?;
                    if !crate::api::centroid_stage::sources_at_frontier(
                        &dependencies,
                        new_frontier,
                    )? {
                        lock_and_frontier_ms = t_lf.elapsed().as_secs_f64() * 1000.0;
                        return Err(PgTrickleError::InvalidArgument(
                            "centroid source snapshot is ahead of the frontier".into(),
                        ));
                    }
                    lock_and_frontier_ms = t_lf.elapsed().as_secs_f64() * 1000.0;
                    let staged = crate::api::centroid_stage::stage_centroid_candidates(
                        st,
                        prev_frontier,
                        new_frontier,
                        false,
                        &mut stage_timings,
                    )?;
                    let _apply =
                        crate::api::centroid_stage::StageTimer::start(&mut stage_timings.apply_ms);
                    crate::api::centroid_stage::apply_centroid_candidates(st, &staged, new_frontier)
                }))
                .catch_when(pgrx::PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, |error| {
                    use pgrx::pg_sys::panic::CaughtError;
                    let message = match &error {
                        CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => {
                            report.message()
                        }
                        CaughtError::RustPanic { ereport, .. } => ereport.message(),
                    };
                    if !message.starts_with("centroid ")
                        && !message.starts_with("invalid argument: centroid ")
                    {
                        error.rethrow();
                    }
                    Err(PgTrickleError::InvalidArgument(format!(
                        "centroid candidate rejected: {message}"
                    )))
                })
                .execute();
                match attempt {
                    Ok(applied) => {
                        subtxn.commit();
                        PENDING_CLEANUP.with(|queue| {
                            queue.borrow_mut().push(PendingCleanup {
                                change_schema: change_schema.clone(),
                                source_oids: catalog_source_oids.clone(),
                            })
                        });
                        set_merge_strategy("centroid_algebraic");
                        let mut cost_evidence = crate::refresh::build_differential_cost_evidence(
                            total_change_count,
                            applied,
                        );
                        if let Some(fields) = cost_evidence.as_object_mut() {
                            fields.insert(
                                "input_delta_rows_may_be_incomplete".into(),
                                serde_json::json!(input_delta_rows_may_be_incomplete),
                            );
                            fields.insert(
                                "source_rows_estimate".into(),
                                serde_json::json!(_total_table_size.max(0)),
                            );
                            fields.insert(
                                "plan_identity".into(),
                                serde_json::json!(st.defining_query_hash),
                            );
                            fields.insert(
                                "contract_generation".into(),
                                serde_json::json!(st.contract_generation),
                            );
                            fields.insert(
                                "merge_strategy".into(),
                                serde_json::json!("centroid_algebraic"),
                            );
                            fields.insert(
                                "centroid_decision_timings_ms".into(),
                                serde_json::json!({
                                    "admission": admission_ms,
                                    "cost_history": cost_history_ms,
                                    "lock_and_frontier": lock_and_frontier_ms,
                                    "lock_and_bind": stage_timings.lock_and_bind_ms,
                                    "cdc_stage": stage_timings.cdc_stage_ms,
                                    "delta_codegen": stage_timings.delta_codegen_ms,
                                    "limit_probe": stage_timings.limit_probe_ms,
                                    "delta_exec": stage_timings.delta_exec_ms,
                                    "candidate_stage": stage_timings.candidate_stage_ms,
                                    "apply": stage_timings.apply_ms,
                                    "discarded": 0.0,
                                }),
                            );
                        }
                        crate::refresh::set_last_cost_evidence(
                            serde_json::to_string(&cost_evidence).map_err(|e| {
                                PgTrickleError::InternalError(format!(
                                    "serialize cost evidence: {e}"
                                ))
                            })?,
                        );
                        crate::refresh::set_last_ann_churn_operations(Some(applied));
                        crate::shmem::record_diff_refresh(true);
                        crate::shmem::record_refresh_mode(true);
                        return Ok((applied.max(1), 0));
                    }
                    Err(reason) => {
                        subtxn.rollback();
                        let discarded_ms = t_attempt_start.elapsed().as_secs_f64() * 1000.0;
                        centroid_decision_timings = Some(serde_json::json!({
                            "admission": admission_ms,
                            "cost_history": cost_history_ms,
                            "lock_and_frontier": lock_and_frontier_ms,
                            "lock_and_bind": stage_timings.lock_and_bind_ms,
                            "cdc_stage": stage_timings.cdc_stage_ms,
                            "delta_codegen": stage_timings.delta_codegen_ms,
                            "limit_probe": stage_timings.limit_probe_ms,
                            "delta_exec": stage_timings.delta_exec_ms,
                            "candidate_stage": stage_timings.candidate_stage_ms,
                            "apply": stage_timings.apply_ms,
                            "discarded": discarded_ms,
                        }));
                        centroid_fallback = Some(match &reason {
                            PgTrickleError::InvalidArgument(detail)
                                if detail
                                    == "centroid source snapshot is ahead of the frontier" =>
                            {
                                "SOURCE_AHEAD_OF_FRONTIER"
                            }
                            PgTrickleError::InvalidArgument(detail)
                                if detail.starts_with("centroid candidate rejected:") =>
                            {
                                "STATE_REJECTED"
                            }
                            _ => "STAGING_FAILED",
                        });
                        if let PgTrickleError::InvalidArgument(detail) = &reason
                            && (detail.starts_with("centroid candidate rejected: centroid ")
                                || detail.starts_with(
                                    "centroid candidate rejected: invalid argument: centroid ",
                                ))
                        {
                            centroid_rebase_reason = Some(detail.clone());
                        }
                        pgrx::info!(
                            "[pg_trickle] centroid state unavailable for {}.{}: {}; using group rescan",
                            schema,
                            name,
                            reason
                        );
                    }
                }
            } else {
                centroid_decision_timings = Some(serde_json::json!({
                    "admission": admission_ms,
                    "cost_history": cost_history_ms,
                    "discarded": 0.0,
                }));
            }
        }
    }

    // A source-ahead centroid candidate cannot be repaired by reading live
    // rows under the old cut. Retry when the complete window is available.
    if centroid_fallback == Some("SOURCE_AHEAD_OF_FRONTIER") {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: format!("{schema}.{name}"),
            reason: "SOURCE_AHEAD_OF_FRONTIER: centroid requires a complete source endpoint".into(),
        });
    }

    let t_decision = t_decision_start.elapsed();
    // CDC staging precedes t0, so it was absent from the existing per-node
    // timing report even though it can issue several SQL statements per source.
    let staging_start = Instant::now();
    let mut delta_stage = match early_stage {
        Some(stage) => stage,
        None => crate::refresh::delta_stage::DeltaStage::prepare(
            st,
            &dependencies,
            prev_frontier,
            new_frontier,
        )?,
    };
    let t_staging = staging_start.elapsed();
    let t0 = Instant::now();

    // ── G8.1: Cross-session cache invalidation ──────────────────────
    // Without shared_preload_libraries, process-local L1 caches cannot observe
    // cross-session cache_generation bumps; flush them so concurrent/pooled
    // sessions always read shared PostgreSQL catalog state and L2 cache.
    if !crate::shmem::is_shmem_available() {
        crate::refresh::flush_local_template_cache();
    } else {
        let shared_gen = crate::shmem::current_cache_generation();
        LOCAL_MERGE_CACHE_GEN.with(|local| {
            if local.get() < shared_gen {
                MERGE_TEMPLATE_CACHE.with(|cache| cache.borrow_mut().clear());
                clear_prepared_merge_statements();
                local.set(shared_gen);
            }
        });
    }

    // ── Try the MERGE template cache first ──────────────────────────
    // PERF-2: Use hash pre-computed at CREATE/ALTER time; fall back only for
    // pre-v0.59.0 rows where the stored hash is still 0.
    // DVM-2: If the effective query was rewritten, hash the rewritten version
    // to avoid serving a cached template built from the original query.
    let query_hash: u64 = {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        "v0.108.3-deferred-history:nonfinite-state:raw-aggregate-columns-v1:join-endpoints-v2:partitioned-insert-v2:storage-type-align-v1"
            .hash(&mut hasher);
        if std::ptr::eq(
            effective_defining_query.as_ref() as *const str,
            st.defining_query.as_ref() as *const str,
        ) {
            // No rewrite: use pre-computed catalog hash when available.
            if st.defining_query_hash != 0 {
                st.defining_query_hash.hash(&mut hasher);
                hasher.finish()
            } else {
                st.defining_query.hash(&mut hasher);
                hasher.finish()
            }
        } else {
            // DVM-2 rewrite happened: hash the effective (rewritten) query.
            effective_defining_query.hash(&mut hasher);
            hasher.finish()
        }
    };

    let has_recursive_cte = with_stream_owner(st, || {
        dvm::query_has_recursive_cte(&effective_defining_query)
    })?;
    // Graph members execute sequentially in one transaction.  A downstream
    // member's LATERAL aggregate rescan must be compiled against the
    // upstream staged D/I rows, so graph-specific SQL must not come from or
    // enter the ordinary cross-refresh template cache.
    let graph_same_pass = crate::refresh::current_safe_bound().is_some();
    // Concrete SQL embeds this window's cuts and staged-source decisions.
    let endpoint_join = dvm::operators::join::parse_result_needs_endpoints(&parsed_query);
    let needs_builtin_eq = dvm::operators::join::parse_result_needs_builtin_equality(&parsed_query);
    let concrete_delta = has_recursive_cte
        || endpoint_join
        || needs_builtin_eq
        || incremental_window_state.is_some()
        || graph_same_pass
        || crate::config::pg_trickle_dvm_decision_trace()
        || !get_fallback_leaf_oids().is_empty();
    // Non-recursive CTEs (WITH … AS (…)) are fully supported by the DVM
    // engine: parse_defining_query_full() builds CteScan nodes and the
    // diff engine processes them via diff_cte_scan().  There is no need for
    // a FULL fallback here.  Recursive CTEs (WITH RECURSIVE) use a
    // semi-naive / DRed strategy and bypass the MERGE template cache (they
    // generate their delta SQL on every refresh instead of caching a
    // template with LSN placeholders).

    let cached = if concrete_delta {
        None
    } else {
        MERGE_TEMPLATE_CACHE
            .with(|cache| {
                let map = cache.borrow();
                map.peek(&st.pgt_id)
                    .filter(|entry| {
                        entry.defining_query_hash == query_hash
                            && entry.planning_version
                                == crate::dvm::planner::TEMPLATE_FORMAT_VERSION
                    })
                    .cloned()
            })
            .filter(|entry| {
                entry.statistics_epoch
                    == crate::dvm::planner::statistics_epoch_for_sources(&entry.source_oids)
            })
    };

    let was_cache_hit = cached.is_some();

    /// Resolved SQL pair: MERGE template, plus D-2 prepared-statement materials
    /// and user-trigger DML.
    struct ResolvedSql {
        merge_sql: String,
        /// Source OIDs (needed for D-2 EXECUTE parameter building).
        source_oids: Vec<u32>,
        /// Source OIDs whose bounded historical stage (`__pgt_bound_*`) is
        /// actually referenced by the generated SQL.
        required_bounded_sources: std::collections::HashSet<u32>,
        /// Delta-template path, or the MERGE-template cache path when DVM
        /// generation was bypassed.
        delta_cache_path: &'static str,
        /// Parameterized MERGE SQL with `$N` params (for PREPARE).
        parameterized_merge_sql: String,
        /// DELETE template for user-trigger path (no LSN placeholders).
        trigger_delete_sql: String,
        /// UPDATE template for user-trigger path (no LSN placeholders).
        trigger_update_sql: String,
        /// INSERT template for user-trigger path (no LSN placeholders).
        trigger_insert_sql: String,
        /// USING clause with resolved LSN values (for materializing delta
        /// into a temp table in the user-trigger path).
        trigger_using_sql: String,
        /// A1-2: Resolved delta SQL (LSN placeholders replaced with actual
        /// LSN values). Used to compute partition key range for A1-3 predicate
        /// injection on partitioned stream tables.
        resolved_delta_sql: String,
        /// B-1: Whether all aggregates are algebraically invertible.
        is_all_algebraic: bool,
        /// Whether the delta is deduplicated (at most one row per __pgt_row_id).
        is_deduplicated: bool,
    }

    let mut resolved = if let Some(entry) = cached {
        // ── Cache hit: resolve LSN placeholders ──────────────────────
        pgrx::debug1!("[pg_trickle] cache HIT for pgt_id={}", st.pgt_id);
        // Substitute __PGS_PREV/NEW_LSN_{oid}__ tokens with actual values.
        // Each execution gets a fresh plan with accurate LSN selectivity
        // estimates, avoiding the PREPARE/EXECUTE custom-plan penalty.
        let merge_sql = resolve_lsn_placeholders(
            &entry.merge_sql_template,
            &entry.source_oids,
            prev_frontier,
            new_frontier,
            &zero_change_oids,
        )?;
        let trigger_using_sql = resolve_lsn_placeholders(
            &entry.trigger_using_template,
            &entry.source_oids,
            prev_frontier,
            new_frontier,
            &zero_change_oids,
        )?;
        let resolved_delta_sql = resolve_lsn_placeholders(
            &entry.delta_sql_template,
            &entry.source_oids,
            prev_frontier,
            new_frontier,
            &zero_change_oids,
        )?;
        ResolvedSql {
            merge_sql,
            source_oids: entry.source_oids.clone(),
            required_bounded_sources: entry.required_bounded_sources.clone(),
            delta_cache_path: "merge_l1_hit",
            parameterized_merge_sql: entry.parameterized_merge_sql.as_ref().to_owned(),
            trigger_delete_sql: entry.trigger_delete_template.as_ref().to_owned(),
            trigger_update_sql: entry.trigger_update_template.as_ref().to_owned(),
            trigger_insert_sql: entry.trigger_insert_template.as_ref().to_owned(),
            trigger_using_sql,
            resolved_delta_sql,
            is_all_algebraic: entry.is_all_algebraic,
            is_deduplicated: entry.is_deduplicated,
        }
    } else {
        // ── Cache miss: full pipeline + PREPARE + cache ──────────────
        pgrx::debug1!("[pg_trickle] cache MISS for pgt_id={}", st.pgt_id);
        let delta_result = if let Some(state) = incremental_window_state.as_ref() {
            dvm::generate_delta_query_staged_with_window_state(
                st.pgt_id,
                &state.row_relation,
                &effective_defining_query,
                prev_frontier,
                new_frontier,
                schema,
                name,
                Some(st),
            )?
        } else if concrete_delta {
            dvm::generate_delta_query_staged(
                st.pgt_id,
                &effective_defining_query,
                prev_frontier,
                new_frontier,
                schema,
                name,
                Some(st),
            )?
        } else {
            dvm::generate_delta_query_cached(
                st.pgt_id,
                &effective_defining_query,
                prev_frontier,
                new_frontier,
                schema,
                name,
                Some(st),
            )?
        };

        // DI-2: Clear per-leaf fallback OIDs after delta SQL generation.
        clear_fallback_leaf_oids();

        let delta_sql = delta_result.delta_sql;
        let user_cols = if uses_intersect_private_state {
            crate::refresh::get_st_user_columns(st)
        } else {
            delta_result.output_columns
        };
        let source_oids = delta_result.source_oids;
        let is_dedup = delta_result.is_deduplicated;
        let has_key_changed = delta_result.has_key_changed;

        let quoted_table = format!(
            "\"{}\".\"{}\"",
            schema.replace('"', "\"\""),
            name.replace('"', "\"\""),
        );

        let user_col_list = format_col_list(&user_cols);

        // Build cleanup SQL templates — plain DELETE statements (no DO block).
        let cleanup_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
        let cleanup_stmts: Vec<String> = source_oids
            .iter()
            .map(|oid| {
                // CITUS-4: Use stable buffer name for DELETE; keep OID-keyed LSN tokens.
                let buf_name = crate::cdc::buffer_base_name_for_oid(pg_sys::Oid::from(*oid));
                format!(
                    "DELETE FROM \"{cleanup_schema}\".{buf_name} \
                     WHERE lsn > '__PGS_PREV_LSN_{oid}__'::pg_lsn \
                     AND lsn <= '__PGS_NEW_LSN_{oid}__'::pg_lsn",
                )
            })
            .collect();
        let cleanup_template = cleanup_stmts.join(";");

        // Build the MERGE template using the raw delta SQL template
        // (with __PGS_PREV_LSN_* / __PGS_NEW_LSN_* placeholder tokens).
        let delta_sql_template = if concrete_delta {
            delta_sql.clone()
        } else {
            dvm::get_delta_sql_template(st.pgt_id).unwrap_or(delta_sql.clone())
        };

        // Build template USING clause — skip deduplication when deduplicated (G-M1)
        // EC-06a: For keyless sources, weight-aggregate to cancel within-delta
        // I/D pairs that would otherwise cause phantom rows.
        // B3-2: Use weight aggregation instead of DISTINCT ON for correctness
        // on diamond-flow queries.
        // A-2: Filter D-side value-only UPDATE rows when __pgt_key_changed is available.
        let template_using = if is_dedup && has_key_changed {
            format!(
                "(SELECT * FROM ({delta_sql_template}) __d \
                 WHERE NOT (__d.__pgt_action = 'D' AND __d.__pgt_key_changed = FALSE))"
            )
        } else if is_dedup {
            format!("({delta_sql_template})")
        } else if st.has_keyless_source {
            build_keyless_weight_agg(&delta_sql_template, &user_col_list)
        } else {
            build_weight_agg_using(&delta_sql_template, &user_col_list)
        };

        let merge_template = build_merge_sql(
            &quoted_table,
            &template_using,
            &user_cols,
            st.st_partition_key.is_some(),
        );
        // QF-1: Log at LOG level only when pg_trickle.log_merge_sql = on.
        if crate::config::pg_trickle_log_merge_sql() {
            pgrx::log!("[pg_trickle] MERGE SQL TEMPLATE:\n{}", merge_template);
        }

        // ── B-3: DELETE + INSERT template removed (always use MERGE) ─

        // ── D-2: Build parameterized MERGE SQL for PREPARE ─────────
        let parameterized_merge_sql = parameterize_lsn_template(&merge_template, &source_oids);

        // ── User-trigger explicit DML templates ──────────────────────
        //
        // EC-06: Keyless storage uses counted DELETE + plain INSERT.
        // Delta deduplication does not make the target row-id index unique.
        let use_keyless = st.has_keyless_source;
        let scoped_retention = crate::refresh::is_retention_catchup();
        let retention_key = crate::refresh::retention_partition_key(st.pgt_id)
            .filter(|key| user_cols.contains(key));
        // shortcut: row-level DML pruning only works when output partitions use the validated retention key.
        let retention_output_key = retention_key.as_deref().filter(|key| {
            st.st_partition_key.as_deref().is_some_and(|partition_by| {
                crate::api::helpers::parse_partition_key_columns(partition_by) == [key.to_string()]
            })
        });
        let signed_multiset = uses_signed_multiset_apply(use_keyless, is_dedup, &user_cols);
        let trigger_delete_template = if signed_multiset {
            build_keyless_image_delete_template(&quoted_table, st.pgt_id, &user_cols)
        } else if scoped_retention {
            build_retention_trigger_delete_sql(&quoted_table, st.pgt_id, retention_output_key)
        } else {
            build_trigger_delete_sql(&quoted_table, st.pgt_id, use_keyless)
        };

        // EC-06: Use normal UPDATE template for keyless sources — see
        // prewarm_merge_cache comment for full rationale.
        let mut trigger_update_template = if scoped_retention {
            build_retention_trigger_update_sql(
                &quoted_table,
                st.pgt_id,
                &user_cols,
                retention_output_key,
            )
        } else {
            build_trigger_update_sql(&quoted_table, st.pgt_id, &user_cols)
        };

        if signed_multiset {
            trigger_update_template.push_str(" AND FALSE");
        }

        let trigger_insert_template = if scoped_retention
            && ((use_keyless && (is_dedup || user_cols.iter().any(|c| c == "__pgt_count")))
                || (st.st_partition_key.is_some() && !use_keyless))
        {
            build_retention_trigger_insert_sql(
                &quoted_table,
                st.pgt_id,
                &user_cols,
                retention_output_key,
            )
        } else {
            build_trigger_insert_for_storage(
                &quoted_table,
                st.pgt_id,
                &user_cols,
                use_keyless,
                is_dedup,
                st.st_partition_key.is_some(),
            )
        };

        // Store templates in the cache for subsequent refreshes.
        if !concrete_delta {
            // P-8: Resize LRU cache if needed, then put() (automatically evicts LRU at capacity).
            maybe_evict_lru_cache_entry();
            MERGE_TEMPLATE_CACHE.with(|cache| {
                cache.borrow_mut().put(
                    st.pgt_id,
                    CachedMergeTemplate {
                        defining_query_hash: query_hash,
                        statistics_epoch: crate::dvm::planner::statistics_epoch_for_sources(
                            &source_oids,
                        ),
                        planning_version: crate::dvm::planner::TEMPLATE_FORMAT_VERSION,
                        // PERF-3: convert to Arc<str> for O(1) cache-hit clones.
                        merge_sql_template: merge_template.clone().into(),
                        source_oids: source_oids.clone(),
                        required_bounded_sources: delta_result.required_bounded_sources.clone(),
                        cleanup_sql_template: cleanup_template.into(),
                        parameterized_merge_sql: parameterized_merge_sql.clone().into(),
                        trigger_delete_template: trigger_delete_template.clone().into(),
                        trigger_update_template: trigger_update_template.clone().into(),
                        trigger_insert_template: trigger_insert_template.clone().into(),
                        trigger_using_template: template_using.clone().into(),
                        delta_sql_template: delta_sql_template.clone().into(),
                        is_all_algebraic: delta_result.is_all_algebraic,
                        is_deduplicated: delta_result.is_deduplicated,
                    },
                );
            });
        }

        // Resolve LSN placeholders for this execution.
        let merge_sql = resolve_lsn_placeholders(
            &merge_template,
            &source_oids,
            prev_frontier,
            new_frontier,
            &zero_change_oids,
        )?;
        let trigger_using_sql = resolve_lsn_placeholders(
            &template_using,
            &source_oids,
            prev_frontier,
            new_frontier,
            &zero_change_oids,
        )?;
        let resolved_delta_sql = resolve_lsn_placeholders(
            &delta_sql_template,
            &source_oids,
            prev_frontier,
            new_frontier,
            &zero_change_oids,
        )?;
        ResolvedSql {
            merge_sql,
            source_oids: source_oids.clone(),
            required_bounded_sources: delta_result.required_bounded_sources,
            delta_cache_path: delta_result.cache_path.as_str(),
            parameterized_merge_sql,
            trigger_delete_sql: trigger_delete_template,
            trigger_update_sql: trigger_update_template,
            trigger_insert_sql: trigger_insert_template,
            trigger_using_sql,
            resolved_delta_sql,
            is_all_algebraic: delta_result.is_all_algebraic,
            is_deduplicated: delta_result.is_deduplicated,
        }
    };

    let t1 = Instant::now();

    // ── Diagnostic: detect OID mismatch between catalog and delta ────
    // If the delta template references source OIDs that are not in the
    // catalog deps, the MERGE will fail referencing nonexistent change
    // buffer tables.
    //
    // For ST-on-ST dependencies, the delta template references the
    // upstream ST's pgt_relid (the storage table OID).  These must be
    // included in the validation set alongside TABLE/FT/MV OIDs.
    let all_dep_oids: Vec<u32> = StDependency::get_for_st(st.pgt_id)
        .unwrap_or_default()
        .into_iter()
        .map(|dep| dep.source_relid.to_u32())
        .collect();
    let delta_oids = &resolved.source_oids;
    let missing_in_delta: Vec<&u32> = delta_oids
        .iter()
        .filter(|oid| !all_dep_oids.contains(oid))
        .collect();
    if !missing_in_delta.is_empty() {
        return Err(PgTrickleError::InternalError(format!(
            "OID MISMATCH (source_oids): delta template references \
             OIDs {missing_in_delta:?} not in catalog deps \
             {all_dep_oids:?}. Delta source_oids={delta_oids:?}, \
             ST={schema}.{name} pgt_id={}",
            st.pgt_id,
        )));
    }

    // ── Diagnostic: scan merge SQL for change buffer table references ─
    // Extract all `changes_NNNNN` references from the SQL to detect
    // references to OIDs not in catalog_source_oids.
    // Note: ST-on-ST queries use `changes_pgt_*` buffers (handled by
    // resolve_delta_template), so `changes_NNNNN` patterns should only
    // reference TABLE/FT/MV sources.
    // CITUS-4: v0.32.0+ stable names look like `changes_7ccce342f79debe9`
    // (16 hex chars). We must skip these — only extract purely decimal tokens
    // as OID references; any token that contains a hex letter (a-f) is a
    // stable hash name, not an OID.
    {
        let mut sql_oids: Vec<u32> = Vec::new();
        let merge_sql_ref = &resolved.merge_sql;
        let mut search_from = 0usize;
        while let Some(pos) = merge_sql_ref[search_from..].find("changes_") {
            let start = search_from + pos + 8; // skip "changes_"
            // Scan the full token (alphanumeric after "changes_")
            let token_end = merge_sql_ref[start..]
                .find(|c: char| !c.is_ascii_alphanumeric())
                .map(|p| start + p)
                .unwrap_or(merge_sql_ref.len());
            let token = &merge_sql_ref[start..token_end];
            // Only treat as an OID reference if the token is purely decimal.
            // Tokens containing hex letters (a-f) are stable hash names.
            if token.chars().all(|c| c.is_ascii_digit())
                && let Ok(oid) = token.parse::<u32>()
                && !sql_oids.contains(&oid)
            {
                sql_oids.push(oid);
            }
            search_from = token_end;
        }
        let missing_in_sql: Vec<&u32> = sql_oids
            .iter()
            .filter(|oid| !all_dep_oids.contains(oid))
            .collect();
        if !missing_in_sql.is_empty() {
            // Dump first 500 chars of merge SQL for diagnosis
            let sql_prefix: String = resolved.merge_sql.chars().take(500).collect();
            return Err(PgTrickleError::InternalError(format!(
                "OID MISMATCH (SQL text): merge SQL references changes_* \
                 for OIDs {missing_in_sql:?} not in catalog deps \
                 {all_dep_oids:?}. SQL OIDs found={sql_oids:?}, \
                 delta source_oids={delta_oids:?}, \
                 ST={schema}.{name} pgt_id={}. \
                 SQL prefix: {sql_prefix}",
                st.pgt_id,
            )));
        }
    }

    // ── P1-2: Log delta SQL when GUC enabled ────────────────────────
    if crate::config::pg_trickle_log_delta_sql() {
        pgrx::debug1!(
            "[pg_trickle] DELTA SQL for {}.{} (pgt_id={}):\n{}",
            schema,
            name,
            st.pgt_id,
            resolved.resolved_delta_sql,
        );
    }

    // Lazily prepare bounded historical CTEs ONLY for sources actually
    // referenced by the generated delta/MERGE SQL, and inline them directly
    // into the query without creating temporary catalog views.
    let bounded_stage_start = Instant::now();
    delta_stage.ensure_bounded_sources(st, &resolved.required_bounded_sources)?;
    if !resolved.required_bounded_sources.is_empty()
        && !crate::refresh::current_graph_sources_locked()
    {
        let old_delta = resolved.resolved_delta_sql.clone();
        let new_delta = delta_stage.rewrite_bounded_sql(&old_delta)?;
        resolved.trigger_using_sql = resolved
            .trigger_using_sql
            .replacen(&old_delta, &new_delta, 1);
        resolved.merge_sql = resolved.merge_sql.replacen(&old_delta, &new_delta, 1);
        resolved.resolved_delta_sql = new_delta;
    }
    let mut t_bounded_stage = bounded_stage_start.elapsed();

    // ── PERF-5: Analyze the relations actually used by delta execution ──
    // Both ordinary and graph delta SQL read the staged CDC window copies.
    // Ordinary refreshes additionally use persistent TABLE/FT/MV buffers.
    if crate::config::pg_trickle_analyze_before_delta() {
        let mut tables = delta_stage
            .source_tables()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        if !graph_same_pass {
            let cb_schema = crate::config::pg_trickle_change_buffer_schema();
            for &oid in &catalog_source_oids {
                let table = format!(
                    "{}.{}",
                    crate::sql_builder::ident(&cb_schema),
                    crate::sql_builder::ident(&crate::cdc::buffer_base_name_for_oid(
                        pg_sys::Oid::from(oid)
                    )),
                );
                if !delta_stage.source_tables().contains_key(&oid) {
                    tables.push(table);
                } else if buffer_statistics_are_stale(&table)? {
                    // Once the window is staged, the persistent buffer is only
                    // range-scanned by LSN and action. Statistics on its payload
                    // and on the row-id expression index cost far more than the
                    // refresh itself while older rows are retained (#1671).
                    tables.push(format!("{table} (lsn, action)"));
                }
            }
        }
        for table in tables {
            let analyze_sql = format!("ANALYZE {table}");
            if let Err(e) = Spi::run(&analyze_sql) {
                pgrx::debug1!("[pg_trickle] PERF-5: failed to ANALYZE {}: {}", table, e);
            }
        }
    }

    // ── SCAL-2: Change buffer overflow alert ────────────────────────
    let alert_threshold = crate::config::pg_trickle_max_change_buffer_alert_rows();
    if alert_threshold > 0 && total_change_count > alert_threshold {
        pgrx::warning!(
            "[pg_trickle] SCAL-2: change buffer for {}.{} contains {} rows \
             (threshold: {}). Consider increasing refresh frequency or \
             investigating upstream write rate.",
            schema,
            name,
            total_change_count,
            alert_threshold,
        );
    }

    // Materialized delta generation and target application have different
    // access patterns. Save the caller's join/scan preferences before
    // enabling generation-specific hints.
    let apply_planner = MaterializedApplyPlanner::capture()?;

    // ── P5-1 / P5-2: Delta-specific planner hints from GUCs ────────
    {
        let delta_wm = tuning.delta_work_mem_mb;
        if delta_wm > 0 {
            let work_mem_sql = format!("SET LOCAL work_mem = '{delta_wm}MB'");
            if let Err(e) = Spi::run(&work_mem_sql) {
                pgrx::warning!(
                    "[pg_trickle] P5-1: failed to SET LOCAL work_mem = '{delta_wm}MB': {}. \
                     Falling back to session work_mem.",
                    e
                );
            }
        }
        if !crate::config::pg_trickle_delta_enable_nestloop()
            && let Err(e) = Spi::run("SET LOCAL enable_nestloop = off")
        {
            pgrx::debug1!(
                "[pg_trickle] P5-2: failed to SET LOCAL enable_nestloop = off: {}",
                e
            );
        }
    }

    // ── D-1: Conditional planner hints based on delta size ───────────
    // Large deltas benefit from hash joins over nested loops. Apply
    // SET LOCAL hints that are automatically reset at transaction end.
    // Deep joins (5+ tables) get aggressive hints to avoid pathological
    // plans that spill excessive temp files.
    if crate::refresh::is_retention_catchup() {
        for sql in [
            "SET LOCAL enable_hashjoin = on",
            "SET LOCAL enable_mergejoin = on",
            "SET LOCAL enable_seqscan = on",
            "SET LOCAL enable_nestloop = on",
            "SET LOCAL jit = off",
        ] {
            Spi::run(sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
    }
    // An incomplete change count cannot bound the cost of a nested loop.
    let bounded_source_rows = if input_delta_rows_may_be_incomplete {
        0
    } else {
        _total_table_size
    };
    let work_mem_cap_exceeded = apply_planner_hints(
        total_change_count,
        bounded_source_rows,
        st.pgt_relid,
        scan_count,
        tuning,
        skip_ratio_check,
    );

    // ── SCAL-3: Work-mem cap exceeded — fall back to FULL ───────────
    if work_mem_cap_exceeded && !crate::refresh::should_skip_elective_full_fallback() {
        let reason = crate::refresh::FullRefreshReason::new(
            crate::refresh::FullRefreshReasonCode::WorkMemCapExceeded,
            "The differential plan exceeded the configured work-memory cap.",
        );
        crate::refresh::set_pending_elective_full_reason(Some(reason.clone()));
        StreamTableMeta::set_refresh_reason(st.pgt_id, &reason)?;
        delta_stage.cleanup_bounded_views()?;
        let t_full_start = Instant::now();
        let result = execute_full_refresh(st);
        let full_ms = t_full_start.elapsed().as_secs_f64() * 1000.0;
        if let Err(e) =
            StreamTableMeta::update_adaptive_threshold(st.pgt_id, st.auto_threshold, Some(full_ms))
        {
            pgrx::debug1!(
                "[pg_trickle] SCAL-3: failed to update adaptive threshold: {}",
                e,
            );
        }
        return result;
    }

    let nestloop_rescan = !work_mem_cap_exceeded
        && with_stream_owner(st, || {
            delta_plan_repeats_source_scans(
                &resolved.resolved_delta_sql,
                total_change_count,
                bounded_source_rows,
            )
        })?;
    if nestloop_rescan {
        Spi::run("SET LOCAL enable_nestloop = off")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    // ── PH-E1: Delta output cardinality estimation ──────────────────
    // Before executing expensive MERGE, run a capped COUNT on the delta
    // subquery. If the output exceeds the budget, fall back to FULL
    // refresh to prevent OOM or excessive temp-file spills.
    // Capture the estimated delta plan only after statistics and generation
    // hints are installed. EXPLAIN without ANALYZE does not execute a second
    // delta or pollute the recorded refresh duration with extra query work.
    if std::env::var("PGS_PROFILE_DELTA").as_deref() == Ok("1") {
        with_stream_owner(st, || {
            capture_delta_explain(schema, name, &resolved.resolved_delta_sql);
            Ok(())
        })?;
    }

    let max_estimate = crate::config::pg_trickle_max_delta_estimate_rows();
    let delta_estimate = if max_estimate > 0 {
        with_stream_owner(st, || {
            Ok(estimate_delta_output_rows(
                &resolved.merge_sql,
                max_estimate,
            ))
        })?
    } else {
        None
    };
    if let Some(estimate) = delta_estimate
        && estimate > max_estimate as i64
        && !crate::refresh::should_skip_elective_full_fallback()
    {
        pgrx::notice!(
            "[pg_trickle] PH-E1: Delta output estimate ({} rows) exceeds \
             max_delta_estimate_rows ({}). Falling back to FULL refresh for {}.{}.",
            estimate,
            max_estimate,
            st.pgt_schema,
            st.pgt_name,
        );
        let reason = crate::refresh::FullRefreshReason::new(
            crate::refresh::FullRefreshReasonCode::DeltaEstimateExceeded,
            format!(
                "The estimated differential output ({estimate}) exceeded the configured limit ({max_estimate})."
            ),
        );
        crate::refresh::set_pending_elective_full_reason(Some(reason.clone()));
        StreamTableMeta::set_refresh_reason(st.pgt_id, &reason)?;
        delta_stage.cleanup_bounded_views()?;
        let t_full_start = Instant::now();
        let result = execute_full_refresh(st);
        let full_ms = t_full_start.elapsed().as_secs_f64() * 1000.0;
        if let Err(e) =
            StreamTableMeta::update_adaptive_threshold(st.pgt_id, st.auto_threshold, Some(full_ms))
        {
            pgrx::debug1!(
                "[pg_trickle] PH-E1: failed to update adaptive threshold: {}",
                e,
            );
        }
        return result;
    }

    // CIT-1: Pre-compute whether this ST lives on a Citus distributed table.
    // Used below to override the MERGE strategy — cross-shard MERGE is blocked.
    let is_distributed_st = st.st_placement == "distributed" && crate::citus::is_citus_loaded();

    let exact_pointwise_scans = super::phd1::exact_rowwise_join_scan_count(&parsed_query.tree);
    // Generalized exact signed-multiset rowwise inner-join fast path (#1671):
    // When every leaf is a keyed TABLE/STREAM_TABLE bounded by DeltaStage, the
    // query is a pure immutable InnerJoin/Filter/Project with <= 3 scans (using
    // exact DBSP L0 pre-change snapshots), FULL and DIFF share the identical
    // deterministic JOIN_KEY row_id, and explicit_dml applies exact image-matched
    // counted DELETE + plain INSERT, skip the O(N) full-table phantom scan iff
    // runtime verification proves every 'D' and 'I' row in __pgt_delta applied
    // with exact multiplicity (`del_count + ins_count == delta_rows`). This
    // checks the applied delta, not the correctness of untouched baseline rows.
    let exact_signed_multiset_join = query_has_join
        && !resolved.is_deduplicated
        && st.has_keyless_source
        && !parsed_query.tree.needs_pgt_count()
        && !user_triggers_active
        && !is_distributed_st
        && st.st_partition_key.is_none()
        && !has_recursive_cte
        && dependencies
            .iter()
            .all(|dep| matches!(dep.source_type.as_str(), "TABLE" | "STREAM_TABLE" | "VIEW"))
        && exact_pointwise_scans.is_some_and(|count| {
            count <= 3
                && count <= crate::config::pg_trickle_deep_join_l0_scan_threshold()
                && count <= crate::config::pg_trickle_part3_max_scan_count()
        })
        && super::phd1::exact_rowwise_join_has_keyed_leaves(&parsed_query.tree)
        && super::phd1::supports_reconciliation_replace(st)?
        && with_stream_owner(st, || {
            Ok(super::phd1::exact_rowwise_join_has_deterministic_row_id(
                &effective_defining_query,
                &parsed_query.tree,
            ) && crate::api::defining_query_is_immutable_without_sublinks(
                &effective_defining_query,
            )?)
        })?
        && super::phd1::has_exact_join_baseline(st.pgt_id, st.contract_generation)?;

    // Reconciliation evaluates the original defining query. Before any
    // target DML, prove its live reads are at the selected source boundary.
    // If a writer advanced a source, recompute under a new protected cut
    // rather than overwrite a correctly bounded result with future rows.
    // An exact signed-multiset join normally skips reconciliation, so its
    // proof waits until row verification fails: a concurrent writer must not
    // turn a verified small delta into a FULL rebuild.
    if query_has_join
        && !exact_signed_multiset_join
        && !has_recursive_cte
        && !resolved.is_deduplicated
        && st.st_partition_key.is_none()
        && !user_triggers_active
        && !live_sources_at_refresh_cut(st, &dependencies, new_frontier)?
    {
        delta_stage.cleanup_bounded_views()?;
        return source_boundary_fallback(
            st,
            &dependencies,
            "phantom reconciliation requires a protected source endpoint",
        );
    }

    // ── A-3a: Append-only INSERT fast path ───────────────────────────
    // When the stream table is marked append-only (and hasn't been
    // reverted by the heuristic check above), skip MERGE entirely and
    // use a simple INSERT … SELECT from the delta. This avoids the
    // DELETE, UPDATE, and IS DISTINCT FROM overhead of the MERGE path.
    //
    // Non-monotonic queries are excluded: for operators like LEFT JOIN,
    // anti-join (ALL subqueries), aggregates, etc., source INSERTs can
    // produce delta DELETEs or UPDATEs that the bare INSERT path cannot
    // handle. When detected, clear the incorrectly set catalog flag so
    // subsequent refreshes skip the heuristic check overhead.
    //
    // STs with downstream ST consumers must skip this path: the fast
    // path returns early before capture_delta_to_st_buffer() runs,
    // so downstream STs would never see change buffer rows and their
    // data_timestamp would never advance — breaking ST-on-ST cascades.
    // Partitioned storage may lack a parent-level unique row-id constraint.
    if is_append_only
        && st.st_partition_key.is_none()
        && !has_downstream_st_consumers_checked(st.pgt_id)?
        && !bounded_distance_snapshot
    {
        let non_monotonic = has_non_monotonic_cte(&resolved.merge_sql);
        let keep_append_only_hint =
            crate::refresh::classify_case_in_list_aggregate_drift(&st.defining_query);
        // Non-deduplicated deltas (joins, aggregates) must NOT use the
        // append-only fast path: even with ON CONFLICT DO NOTHING, the
        // delta can produce rows that collide with existing ST rows from
        // prior cycles. Revert the catalog flag and fall through to the
        // normal PH-D1/MERGE path.
        if !resolved.is_deduplicated {
            pgrx::debug1!(
                "[pg_trickle] A-3a: skipping append-only for {}.{} — \
                 non-deduplicated delta (join/aggregate)",
                schema,
                name,
            );
            // DVM-1: CASE/IN-list aggregates are safely maintained by the
            // GROUP_RESCAN path for append-only sources. Keep the hint so a
            // later refresh does not misclassify the source as mutable and
            // re-enter the defensive FULL fallback.
            if !keep_append_only_hint {
                let _ = StreamTableMeta::update_append_only(st.pgt_id, false);
            }
        } else if non_monotonic {
            pgrx::debug1!(
                "[pg_trickle] A-3a: skipping append-only for {}.{} — \
                 non-monotonic query operators detected",
                schema,
                name,
            );
            if !keep_append_only_hint {
                let _ = StreamTableMeta::update_append_only(st.pgt_id, false);
            }
        } else {
            let t_insert_start = Instant::now();

            // Build INSERT SQL from the resolved MERGE SQL's USING clause.
            // The MERGE SQL has the form:
            //   MERGE INTO "schema"."table" AS st USING (...delta...) AS d ON ...
            // We extract the delta subquery and wrap it in INSERT INTO.
            // Streams with `has_keyless_source` (including unbounded primary
            // keys using `row_probe_v1`) lack a unique index on `__pgt_row_id`
            // and must use the probe-guarded NOT EXISTS path instead of
            // `ON CONFLICT (__pgt_row_id)`.
            let has_unique_row_id_index = !st.has_keyless_source && st.st_partition_key.is_none();
            let insert_sql = build_append_only_insert_sql(
                schema,
                name,
                &resolved.merge_sql,
                has_unique_row_id_index,
            );

            // A-3a: If user_triggers = 'off' and the ST has user triggers,
            // suppress them around the INSERT (same as the normal MERGE path).
            // The trigger-suppression block runs AFTER the append-only early
            // return in the normal flow, so we must handle it here.
            let ao_triggers_mode = crate::config::pg_trickle_user_triggers_mode();
            let ao_suppress = ao_triggers_mode == crate::config::UserTriggersMode::Off
                && crate::cdc::has_user_triggers(st.pgt_relid)?;
            let suppressed_triggers = if ao_suppress {
                crate::refresh::disable_user_triggers(st)?
            } else {
                Vec::new()
            };
            let rows_inserted = with_stream_owner(st, || {
                Spi::connect_mut(|client| {
                    let result = client
                        .update(&insert_sql, None, &[])
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                    Ok::<i64, PgTrickleError>(result.len() as i64)
                })
            })?;
            if ao_suppress {
                crate::refresh::restore_user_triggers(st, &suppressed_triggers)?;
            }

            let t_insert = t_insert_start.elapsed();
            pgrx::debug1!(
                "[pg_trickle] append-only INSERT for {}.{}: {} rows in {:.1}ms",
                schema,
                name,
                rows_inserted,
                t_insert.as_secs_f64() * 1000.0,
            );

            // C-1: Defer cleanup of consumed change buffer rows.
            let cleanup_source_oids = resolved.source_oids.clone();
            if !cleanup_source_oids.is_empty() {
                PENDING_CLEANUP.with(|q| {
                    q.borrow_mut().push(PendingCleanup {
                        change_schema: change_schema.clone(),
                        source_oids: cleanup_source_oids,
                    });
                });
            }

            pgrx::info!(
                "[PGS_PROFILE] decision={:.2}ms insert_exec={:.2}ms total={:.2}ms affected={} mode=APPEND_ONLY",
                t_decision.as_secs_f64() * 1000.0,
                t_insert.as_secs_f64() * 1000.0,
                (t_decision + t_insert).as_secs_f64() * 1000.0,
                rows_inserted,
            );

            // G12-ERM-1: Record the effective mode for this execution path.
            set_effective_mode("APPEND_ONLY");
            let mut cost_evidence =
                crate::refresh::build_differential_cost_evidence(total_change_count, rows_inserted);
            if let Some(fields) = cost_evidence.as_object_mut() {
                fields.insert(
                    "input_delta_rows_may_be_incomplete".into(),
                    serde_json::json!(input_delta_rows_may_be_incomplete),
                );
                fields.insert(
                    "plan_identity".into(),
                    serde_json::json!(st.defining_query_hash),
                );
                fields.insert(
                    "contract_generation".into(),
                    serde_json::json!(st.contract_generation),
                );
                fields.insert("merge_strategy".into(), serde_json::json!("append_only"));
                fields.insert(
                    "source_rows_estimate".into(),
                    serde_json::json!(_total_table_size.max(0)),
                );
            }
            crate::refresh::set_last_cost_evidence(serde_json::to_string(&cost_evidence).map_err(
                |e| PgTrickleError::InternalError(format!("serialize cost evidence: {e}")),
            )?);
            crate::refresh::set_last_ann_churn_operations(
                (!user_triggers_active).then_some(rows_inserted),
            );

            // G14-MDED: Count this as a differential refresh. The normal
            // record_diff_refresh() call is below the append-only early return,
            // so we must record it here before returning.
            crate::shmem::record_diff_refresh(crate::dvm::is_delta_deduplicated(st.pgt_id));

            delta_stage.verify_and_cleanup_bounded_views()?;
            return Ok((rows_inserted, 0));
        }
    }

    // ── User-trigger detection ───────────────────────────────────────
    // Determine whether to use the explicit DML path based on the GUC
    // and the presence of user-defined row-level triggers on the ST.
    let use_explicit_dml = match user_triggers_mode {
        crate::config::UserTriggersMode::Off => false,
        crate::config::UserTriggersMode::Auto => has_user_triggers,
    };

    // EC-06: Keyless sources must use explicit DML because MERGE fails
    // when multiple target rows match a single source row (non-unique
    // __pgt_row_id). Force explicit DML path for counted deletion.
    let is_dedup_flag = crate::dvm::is_delta_deduplicated(st.pgt_id);
    let use_explicit_dml =
        use_explicit_dml || (st.has_keyless_source && !is_dedup_flag) || window_runtime_enabled;

    // G14-MDED: Record this differential refresh execution in the shared-memory
    // profiling counters.  Called here (after the no-data short-circuit) so we
    // only count refreshes that actually process delta rows.
    crate::shmem::record_diff_refresh(is_dedup_flag);

    // ST-ST-2: Force explicit DML when this ST has downstream ST consumers.
    // The explicit DML path materializes the delta into __pgt_delta_{pgt_id},
    // which we then capture into the ST's change buffer for downstream use.
    let needs_downstream_capture = has_downstream_st_consumers_checked(st.pgt_id)?;
    let use_explicit_dml = use_explicit_dml
        || needs_downstream_capture
        || bounded_distance_snapshot
        || crate::refresh::is_retention_catchup();

    // When user_triggers = 'off' but there ARE user triggers on the ST,
    // suppress them during the MERGE to prevent spurious firing.
    let suppress_triggers =
        user_triggers_mode == crate::config::UserTriggersMode::Off && has_user_triggers;
    let suppressed_triggers = if suppress_triggers {
        crate::refresh::disable_user_triggers(st)?
    } else {
        Vec::new()
    };

    // ── B-3: Strategy selection ──────────────────────────────────────
    // PH-D1: Choose between MERGE and DELETE+INSERT based on the
    // merge_strategy GUC and the delta-to-target ratio heuristic.
    let merge_strategy = if crate::refresh::is_retention_catchup() {
        crate::config::MergeStrategy::Merge
    } else {
        crate::config::pg_trickle_merge_strategy()
    };
    let use_delete_insert = match merge_strategy {
        crate::config::MergeStrategy::Merge => false,
        crate::config::MergeStrategy::Auto => {
            // Heuristic: use DELETE+INSERT when delta is a small fraction
            // of the target table. If statistics are missing, prefer MERGE
            // over counting the stream table during refresh.
            let threshold = crate::config::pg_trickle_merge_strategy_threshold();
            if total_change_count > 0 && threshold > 0.0 {
                let target_rows: i64 = Spi::get_one::<i64>(&format!(
                    "SELECT reltuples::bigint FROM pg_class WHERE oid = {}::oid",
                    st.pgt_relid.to_u32(),
                ))
                .unwrap_or(Some(0))
                .unwrap_or(0);
                if target_rows > 0 {
                    let ratio = total_change_count as f64 / target_rows as f64;
                    let chosen = ratio < threshold;
                    if chosen {
                        pgrx::debug1!(
                            "[pg_trickle] PH-D1: auto chose DELETE+INSERT for {}.{}: \
                             ratio={:.4} < threshold={:.4} ({} changes / {} target rows)",
                            schema,
                            name,
                            ratio,
                            threshold,
                            total_change_count,
                            target_rows,
                        );
                    }
                    chosen
                } else {
                    false
                }
            } else {
                false
            }
        }
    };
    // DELETE+INSERT is incompatible with the explicit DML path (user triggers,
    // keyless sources, downstream ST consumers) — those already use their own
    // decomposed DML.  Also skip for partitioned STs (hash-merge path).
    let use_delete_insert = use_delete_insert && !use_explicit_dml && st.st_partition_key.is_none();

    // PH-D1-JOIN: For non-deduplicated deltas (joins), always use PH-D1
    // with ON CONFLICT instead of MERGE.  Join deltas can produce phantom
    // rows (Part 1 and Part 2 compute different __pgt_row_id hashes for
    // the same logical row) that accumulate in the stream table.  While
    // weight aggregation + DISTINCT ON deduplicates per-refresh, phantom
    // rows from prior refreshes can still trigger UNIQUE_VIOLATION in the
    // MERGE INSERT clause (which lacks ON CONFLICT protection).  PH-D1's
    // INSERT uses ON CONFLICT (__pgt_row_id) DO UPDATE SET which safely
    // handles these collisions.
    let use_delete_insert = if !resolved.is_deduplicated
        && !resolved.is_all_algebraic
        && query_has_join
        && !st.has_keyless_source
        && !use_explicit_dml
        && st.st_partition_key.is_none()
    {
        true
    } else {
        use_delete_insert
    };

    // CIT-1: Citus distributed stream tables cannot use cross-shard MERGE.
    // A coordinator-local delta temp table is not co-located with the
    // distributed target table, so Citus rejects the MERGE statement.
    // Force the PH-D1 DELETE+INSERT path: Citus routes each INSERT row to
    // the correct shard, and DELETE … WHERE row_id IN (…) is pushed down
    // to the relevant workers.  This override runs AFTER PH-D1-JOIN so
    // that is_dedup / append-only guards are already resolved.
    let use_delete_insert =
        if is_distributed_st && !use_explicit_dml && st.st_partition_key.is_none() {
            pgrx::debug1!(
                "[pg_trickle] CIT-1: forcing PH-D1 DELETE+INSERT for distributed ST {}.{} \
             (Citus blocks cross-shard MERGE)",
                schema,
                name,
            );
            true
        } else {
            use_delete_insert
        };

    // v0.87: one pure decision replaces QW-9's full-delta materialization.
    // Proven incompatible shapes retain their existing strategy; ordinary
    // large MERGE deltas use the bounded portal pipeline.
    let pipeline_decision = crate::refresh::pipeline::decide_pipeline(
        total_change_count,
        crate::config::pg_trickle_pipeline_batch_size(),
        resolved.is_deduplicated,
        use_explicit_dml || is_distributed_st || st.st_partition_key.is_some() || has_recursive_cte,
    );
    let use_pipeline = pipeline_decision.mode == crate::refresh::pipeline::PipelineMode::Pipelined
        && !use_delete_insert
        && !resolved.is_all_algebraic;
    let pipeline_metric_reason = if pipeline_decision.mode
        == crate::refresh::pipeline::PipelineMode::Pipelined
        && !use_pipeline
    {
        "compatibility_fallback"
    } else {
        pipeline_decision.reason.as_str()
    };
    crate::shmem::record_pipeline_metrics(pipeline_metric_reason, None);

    // When the GUC is on and ALL aggregates are algebraically invertible
    // (COUNT, SUM, AVG, etc.), use explicit DML (DELETE+UPDATE+INSERT)
    // instead of MERGE. The explicit DML path does targeted row-level
    // operations via a materialized temp table, avoiding the hash-join
    // cost of MERGE which dominates for aggregate queries with many groups.
    let use_agg_fast_path = resolved.is_all_algebraic
        && !resolved.is_deduplicated
        && crate::config::pg_trickle_aggregate_fast_path()
        && !st.has_keyless_source
        && !use_explicit_dml
        && !use_delete_insert
        && st.st_partition_key.is_none();
    if use_agg_fast_path {
        pgrx::debug1!(
            "[pg_trickle] B-1: aggregate fast-path enabled for {}.{} \
             (all aggregates algebraically invertible)",
            schema,
            name,
        );
    }

    // MT-8: only the proven single-scan COUNT/SUM/AVG shape replaces the
    // SQL delta producer. Existing target/apply constraints fail closed.
    let vector_plan = {
        let tree = &parsed_query.tree;
        let admission = crate::dvm::operators::vectorized_agg::VectorAggregateAdmission {
            immediate_mode: false,
            constrained_apply: use_explicit_dml
                || use_delete_insert
                || is_distributed_st
                || st.st_partition_key.is_some()
                || st.has_keyless_source
                || schema.contains('.')
                || schema.contains('"')
                || name.contains('.')
                || name.contains('"')
                || !crate::config::pg_trickle_aggregate_fast_path(),
        };
        match crate::dvm::operators::vectorized_agg::VectorizedAggregateOperator::plan(
            tree,
            Some("pending"),
            Some(("pending", "pending")),
            admission,
        ) {
            Ok(mut plan) if plan.output_projection.is_none() => {
                plan.change_buffer = format!(
                    "pg_temp.{}",
                    crate::refresh::delta_stage::DeltaStage::table_name(st.pgt_id, plan.source_oid)
                );
                plan.frontier_placeholders = (
                    prev_frontier.get_base_lsn(plan.source_oid),
                    new_frontier.get_base_lsn(plan.source_oid),
                );
                if let Some(staged_source) = delta_stage.source_tables().get(&plan.source_oid) {
                    let has_minmax = plan.aggregates.iter().any(|aggregate| {
                            matches!(
                                aggregate.function,
                                crate::dvm::operators::vectorized_agg::VectorAggregateFunction::Min
                                    | crate::dvm::operators::vectorized_agg::VectorAggregateFunction::Max
                            )
                        });
                    let has_deletes = has_minmax
                            // nosemgrep: rust.spi.query.dynamic-format -- staged_source is an internally generated, quote-escaped temporary relation.
                            && Spi::get_one::<bool>(&format!(
                                "SELECT EXISTS (SELECT 1 FROM {staged_source} WHERE action = 'D')"
                            ))
                            .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
                            .unwrap_or(false);
                    Some((plan, !has_deletes))
                } else {
                    pgrx::debug1!(
                            "[pg_trickle] MT-8 fallback={} for {}.{}",
                            crate::dvm::operators::vectorized_agg::VectorAggregateFallback::StatisticsOrTypeMetadataUnavailable.as_str(),
                            schema,
                            name,
                        );
                    None
                }
            }
            Ok(_) => {
                pgrx::debug1!(
                        "[pg_trickle] MT-8 fallback={} for {}.{}",
                        crate::dvm::operators::vectorized_agg::VectorAggregateFallback::UnsupportedProjection.as_str(),
                        schema,
                        name,
                    );
                None
            }
            Err(reason) => {
                pgrx::debug1!(
                    "[pg_trickle] MT-8 fallback={} for {}.{}",
                    reason.as_str(),
                    schema,
                    name,
                );
                None
            }
        }
    };
    let use_vector_agg = vector_plan.is_some();
    let reconciled_baseline = crate::refresh::current_graph_sources_locked()
        && query_has_join
        && super::phd1::has_reconciled_baseline(st.pgt_id, st.contract_generation)?;
    let exact_pointwise = crate::refresh::current_graph_sources_locked()
        && (query_has_join || !resolved.is_deduplicated)
        && use_explicit_dml
        && !user_triggers_active
        && !is_distributed_st
        && st.st_partition_key.is_none()
        && dependencies
            .iter()
            .all(|dep| matches!(dep.source_type.as_str(), "TABLE" | "STREAM_TABLE" | "VIEW"))
        && exact_pointwise_scans.is_some_and(|count| {
            // shortcut: retain reconciliation above three scans until deeper-join conformance is complete.
            count <= 3
                && count <= crate::config::pg_trickle_deep_join_l0_scan_threshold()
                && count <= crate::config::pg_trickle_part3_max_scan_count()
        })
        && super::phd1::supports_reconciliation_replace(st)?
        && with_stream_owner(st, || {
            let complete =
                dvm::row_id_covers_output(&parsed_query.tree, &parsed_query.tree.output_columns());
            Ok(complete
                && crate::api::defining_query_is_immutable_without_sublinks(
                    &effective_defining_query,
                )?)
        })?;
    let exact_rowwise_join = reconciled_baseline && exact_pointwise;
    // Reuse the mandatory comparison instead of paying for a large join delta too.
    // Upstream stream tables are fixed by this graph pass's shared safe boundary.
    let reconciliation_delta = if crate::refresh::current_graph_sources_locked()
        && query_has_join
        && (resolved.is_deduplicated || reconciled_baseline)
        && use_explicit_dml
        && !user_triggers_active
        && !has_recursive_cte
        && window_plan
            .as_ref()
            .is_none_or(|plan| plan.nodes.is_empty())
        && !is_distributed_st
        && st.st_partition_key.is_none()
        && parsed_query.tree.avg_aux_columns().is_empty()
        && parsed_query.tree.sum2_aux_columns().is_empty()
        && parsed_query.tree.nonnull_aux_columns().is_empty()
        && !parsed_query.tree.needs_dual_count()
        && !parsed_query.tree.needs_union_dedup_count()
        && (resolved.trigger_using_sql.len() >= 32 * 1024
            || (reconciled_baseline && !exact_rowwise_join))
        && dependencies
            .iter()
            .all(|dep| dep.source_type == "STREAM_TABLE")
        && super::phd1::supports_reconciliation_replace(st)?
        && with_stream_owner(st, || {
            crate::api::defining_query_is_immutable_without_sublinks(&effective_defining_query)
        })? {
        with_stream_owner(st, || {
            super::phd1::reconciliation_delta_sql(
                st,
                &effective_defining_query,
                &parsed_query.tree,
                parsed_query.tree.needs_pgt_count(),
                super::phd1::is_scalar_aggregate(&parsed_query.tree),
            )
        })?
    } else {
        None
    };
    if let Some(delta) = &reconciliation_delta {
        resolved.trigger_using_sql = format!("({})", delta.sql);
    }
    let uses_reconciliation_delta = reconciliation_delta.is_some();
    // The non-deduplicated pointwise path already normalizes net I/D multiplicities.
    let capture_exact_delta = (uses_reconciliation_delta
        || (exact_pointwise
            && (!query_has_join || reconciled_baseline)
            && !resolved.is_deduplicated))
        && !parsed_query.tree.needs_pgt_count()
        && crate::config::pg_trickle_diff_output_format() == crate::config::DiffOutputFormat::Split;
    drop(parsed_query);

    // A delta's partition keys are not a proof of where the old target
    // identity resides (NULL/default partitions and partition-key moves).
    // Never infer an empty delta from NULL extrema, or restrict target
    // matching to the new key range. PostgreSQL routes parent-level DML.
    // Retain the HASH-specific apply path, but remove speculative RANGE/LIST
    // pruning until both old and new target locations can be proved.
    // Retention's explicit DML still uses its independently proved group key.
    let hash_merge_result: Option<(usize, &str)> = if let Some(ref pk) = st.st_partition_key {
        resolved.merge_sql = resolved.merge_sql.replace("__PGT_PART_PRED__", "");
        if crate::api::parse_partition_method(pk) == crate::api::PartitionMethod::Hash
            && !use_explicit_dml
        {
            let count = with_stream_owner(st, || {
                execute_hash_partitioned_merge(
                    &resolved.merge_sql,
                    &resolved.resolved_delta_sql,
                    schema,
                    name,
                    st.pgt_relid,
                    pk,
                    st.pgt_id,
                )
            })?;
            Some((count, "hash_merge"))
        } else {
            None
        }
    } else {
        None
    };

    // ── D-2: Prepared-statement flag ─────────────────────────────────
    // PB2: Disable prepared statements when pooler_compatibility_mode is on.
    // A1-3: Disable for partitioned STs — the partition predicate is a
    // literal range that changes every refresh; a generic plan cannot prune
    // partitions from parameter values.
    // ST-ST-5: Disable prepared statements when the parameterized SQL
    // contains pgt_-prefixed LSN placeholders (ST sources). The
    // parameterize function only handles numeric OID placeholders; pgt_
    // placeholders remain as literals and fail to parse as pg_lsn.
    let has_pgt_placeholders = resolved
        .parameterized_merge_sql
        .contains("__PGS_PREV_LSN_pgt_")
        || resolved
            .parameterized_merge_sql
            .contains("__PGS_NEW_LSN_pgt_");
    // PB2/STAB-1: Disable prepared statements when pooler compat mode is on.
    //
    // SEC-4: `PREPARE ... AS <definition-derived MERGE SQL>` below runs
    // while privileged (PostgreSQL forbids `PREPARE` under the
    // `SECURITY_RESTRICTED_OPERATION` flag `with_stream_owner` sets), so its
    // parse/analyze/rewrite resolves unqualified owner-schema names against
    // the privileged caller's search_path, not the stream owner's stored
    // one. Disabled unconditionally until this path can parse under the
    // owner's identity; the un-prepared MERGE path below still runs
    // correctly (just without the generic-plan caching benefit).
    let use_prepared = false
        && crate::config::pg_trickle_use_prepared_statements()
        && was_cache_hit
        && !crate::config::effective_pooler_compat(st.pooler_compatibility_mode)
        && st.st_partition_key.is_none()
        && !has_pgt_placeholders;

    // Direct MERGE also needs separate generation/apply when automatic
    // generation hints discourage nested loops. Preserve the cheap direct
    // path for tiny deltas and the special partition/distributed paths.
    let use_materialized_merge = !uses_intersect_private_state
        && !use_delete_insert
        && !use_agg_fast_path
        && !use_explicit_dml
        && !use_vector_agg
        && !use_pipeline
        && !use_prepared
        && !is_distributed_st
        && !has_recursive_cte
        && st.st_partition_key.is_none()
        && crate::config::pg_trickle_merge_join_strategy()
            == crate::config::MergeJoinStrategy::Auto
        && ((crate::config::pg_trickle_merge_planner_hints()
            && total_change_count >= PLANNER_HINT_NESTLOOP_THRESHOLD)
            || !crate::config::pg_trickle_delta_enable_nestloop());

    let materializes_delta = use_materialized_merge
        || uses_intersect_private_state
        || use_delete_insert
        || use_agg_fast_path
        || use_explicit_dml
        || use_vector_agg;
    let delta_table_basename = format!("__pgt_delta_{}", st.pgt_id);
    let delta_select = format!("SELECT * FROM {} AS d", resolved.trigger_using_sql);
    let delta_schema_select = reconciliation_delta.as_ref().map(|delta| {
        format!(
            "SELECT __pgt_row_id, ''::pg_catalog.text AS __pgt_action, {columns}, \
                    NULL::pg_catalog.tid AS {delete_column} FROM {schema}.{name}",
            columns = delta.columns,
            delete_column = crate::sql_builder::ident(&delta.delete_column),
            schema = crate::sql_builder::ident(schema),
            name = crate::sql_builder::ident(name),
        )
    });
    let delta_table = if materializes_delta {
        // resolved.trigger_using_sql is definition-derived: parse/analyze it
        // under the owner's identity and stored search_path, not this
        // privileged caller's.
        crate::refresh::with_stream_owner(st, || {
            // The comparison has the storage columns plus fixed action/ctid metadata.
            crate::refresh::prepare_owner_temp_table(
                st,
                &delta_table_basename,
                delta_schema_select.as_ref().unwrap_or(&delta_select),
            )
        })?
    } else {
        format!(
            "pg_temp.{}",
            crate::sql_builder::ident(&delta_table_basename)
        )
    };
    let vector_runtime = if let Some((plan, insert_only_minmax)) = vector_plan {
        let accumulator_basename = format!("__pgt_vector_agg_{}", st.pgt_id);
        let accumulator_select = crate::refresh::vectorized_agg::accumulator_empty_select(&plan);
        crate::refresh::with_stream_owner(st, || {
            crate::refresh::prepare_owner_temp_table(st, &accumulator_basename, &accumulator_select)
                .map(|_| ())
        })?;
        let accumulator = format!("pg_temp.{accumulator_basename}");
        let raw_delta = format!("pg_temp.{delta_table_basename}");
        let target = format!("{schema}.{name}");
        // Graph sources are locked at the shared cut, so their live relation
        // already has the same contents as the bounded stage.
        let bounded_source = (!crate::refresh::current_graph_sources_locked()).then(|| {
            format!(
                "pg_temp.{}",
                crate::refresh::delta_stage::DeltaStage::bounded_table_name(
                    st.pgt_id,
                    plan.source_oid,
                )
            )
        });
        let mut finalize = crate::refresh::vectorized_agg::algebraic_finalize_sql(
            &plan,
            &target,
            &accumulator,
            &raw_delta,
            insert_only_minmax,
            bounded_source.as_deref(),
        )?;
        if bounded_source.is_some()
            && !insert_only_minmax
            && plan.aggregates.iter().any(|aggregate| {
                matches!(
                    aggregate.function,
                    crate::dvm::operators::vectorized_agg::VectorAggregateFunction::Min
                        | crate::dvm::operators::vectorized_agg::VectorAggregateFunction::Max
                )
            })
        {
            let vec_bound_start = Instant::now();
            delta_stage
                .ensure_bounded_sources(st, &std::collections::HashSet::from([plan.source_oid]))?;
            finalize = delta_stage.rewrite_bounded_sql(&finalize)?;
            t_bounded_stage += vec_bound_start.elapsed();
        }
        Some((plan, accumulator, raw_delta, finalize, insert_only_minmax))
    } else {
        None
    };
    let prepared_diff_capture_cols = if use_explicit_dml
        && needs_downstream_capture
        && !capture_exact_delta
    {
        let cols = get_st_user_columns(st);
        if !cols.is_empty() {
            let col_list = cols
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let quoted_table = format!(
                "\"{}\".\"{}\"",
                schema.replace('"', "\"\""),
                name.replace('"', "\"\""),
            );
            let pre_table_basename = format!("__pgt_pre_{}", st.pgt_id);
            let pre_select = format!(
                "SELECT st.__pgt_row_id, {col_list} FROM {quoted_table} st \
                 WHERE EXISTS (SELECT 1 FROM {delta_table} d \
                               WHERE pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id) \
                                 AND st.__pgt_row_id = d.__pgt_row_id)"
            );
            // pre_select only references the ST's own fully-qualified
            // storage relation — no owner-schema name resolution risk —
            // and this table must stay readable by the privileged
            // downstream-diff capture call after `with_stream_owner`
            // returns below, so this intentionally runs un-wrapped.
            crate::refresh::prepare_owner_temp_table(st, &pre_table_basename, &pre_select)?;
        }
        Some(cols)
    } else {
        None
    };
    if use_pipeline {
        crate::refresh::pipeline::prepare_merge_pipeline(
            st,
            st.pgt_id,
            &resolved.trigger_using_sql,
        )?;
    }

    // PREPARE is forbidden while a temporary owner role is active inside a
    // security-restricted operation. Prepare the generated statement while
    // privileged; EXECUTE still runs below as the stream-table owner.
    if use_prepared {
        let stmt_name = format!("__pgt_merge_{}", st.pgt_id);
        let already_prepared = PREPARED_MERGE_STMTS.with(|s| s.borrow().contains(&st.pgt_id));

        if !already_prepared {
            let type_list = build_prepare_type_list(resolved.source_oids.len());
            // DEALLOCATE does not support IF EXISTS. Check the catalog first
            // in case a stale statement remains in this backend.
            // nosemgrep: rust.spi.query.dynamic-format — stmt_name is derived from numeric pgt_id
            let stale_exists = Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(SELECT 1 FROM pg_prepared_statements WHERE name = '{stmt_name}')"
            ))
            .unwrap_or(Some(false))
            .unwrap_or(false);
            if stale_exists {
                let _ = Spi::run(&format!("DEALLOCATE {stmt_name}")); // nosemgrep: rust.spi.run.dynamic-format — stmt_name is derived from numeric pgt_id, not user input
            }
            // nosemgrep: rust.spi.run.dynamic-format — stmt_name and type_list are derived from numeric IDs; parameterized_merge_sql is an internal template
            Spi::run(&format!(
                "PREPARE {stmt_name} ({type_list}) AS {}",
                resolved.parameterized_merge_sql
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            PREPARED_MERGE_STMTS.with(|s| {
                s.borrow_mut().insert(st.pgt_id);
            });
        }
    }

    // An exact join that skipped the source proof above may still need it when
    // row verification fails. Apply it in a subtransaction, so the protected
    // FULL rebuild, and any error on the way there, starts from the target and
    // subscriptions as they were before this delta.
    let mut vector_stats = None;
    let exact_apply = exact_signed_multiset_join.then(crate::scheduler::SubTransaction::begin);
    let (
        (merge_count, strategy_label),
        downstream_capture,
        materialized_delta_rows,
        exact_signed_multiset_verified,
    ) = with_stream_owner(st, || {
        // Tiny graph deltas otherwise compile thousands of JIT functions on every apply.
        if crate::refresh::current_graph_refresh_id().is_some()
            && crate::config::pg_trickle_merge_planner_hints()
            && total_change_count < PLANNER_HINT_NESTLOOP_THRESHOLD
        {
            Spi::run("SET LOCAL jit = off").map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "disable small graph delta JIT for {schema}.{name}: {e}"
                ))
            })?;
        }
        if uses_reconciliation_delta
            && crate::config::pg_trickle_merge_planner_hints()
            && crate::config::pg_trickle_delta_enable_nestloop()
            && crate::config::pg_trickle_merge_join_strategy()
                == crate::config::MergeJoinStrategy::Auto
        {
            // The comparison no longer executes the deep-join delta that needed this hint.
            Spi::run("SET LOCAL enable_nestloop = on").map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "reconciliation planner hint for {schema}.{name}: {e}"
                ))
            })?;
        }
        let mut downstream_capture = None;
        let mut materialized_delta_rows: Option<usize> = None;
        let mut exact_signed_multiset_verified = false;
        let result = if let Some((plan, accumulator, raw_delta, finalize, insert_only_minmax)) =
            &vector_runtime
        {
            let apply = [
                resolved.trigger_delete_sql.as_str(),
                resolved.trigger_update_sql.as_str(),
                resolved.trigger_insert_sql.as_str(),
            ];
            let execution = crate::refresh::vectorized_agg::VectorAggregateExecution {
                accumulator_relation: accumulator,
                delta_relation: raw_delta,
                insert_only_minmax: *insert_only_minmax,
                finalize_page_sql: finalize,
                apply_page_sql: &apply,
                page_byte_limit: crate::config::pg_trickle_memory_budget().delta_pipeline_bytes,
            };
            let stats = crate::refresh::vectorized_agg::execute_vectorized_aggregate(
                plan,
                &execution,
                |relation, rows| apply_planner.prepare(st, relation, rows),
            )?;
            pgrx::debug1!(
                "[pg_trickle] MT-8 vector aggregate {}.{} pages={} rows={} groups={} bytes={}",
                schema,
                name,
                stats.pages_completed,
                stats.rows_read,
                stats.groups_emitted,
                stats.bytes_copied,
            );
            vector_stats = Some(stats);
            let repair = stats.rescan_groups_requested.is_some();
            pgrx::info!(
                "[PGS_VECTOR_AGG] rows={} pages={} groups={} rescans={} bytes={} max_page_bytes={} read_ms={:.3} reduce_ms={:.3} rescan_ms={} apply_ms={:.3} rescan_selected={} finalize_ms={:.3}",
                stats.rows_read,
                stats.pages_completed,
                stats.groups_emitted,
                stats.rescan_groups_requested.unwrap_or(0),
                stats.bytes_copied,
                stats.largest_page_bytes,
                stats.read_time.as_secs_f64() * 1000.0,
                stats.reduce_time.as_secs_f64() * 1000.0,
                if repair { "unavailable" } else { "0.000" },
                stats.apply_time.as_secs_f64() * 1000.0,
                repair,
                stats.finalize_time.as_secs_f64() * 1000.0,
            );
            (
                usize::try_from(stats.applied_rows).map_err(|_| {
                    PgTrickleError::InternalError(
                        "vector aggregate applied row count exceeds usize".to_string(),
                    )
                })?,
                "vector_agg",
            )
        } else if let Some(result) = hash_merge_result {
            // A1-3b: HASH parent-level MERGE already executed above.
            result
        } else if uses_intersect_private_state {
            // Stage the complete private count delta before changing either
            // the state relation or the public result. Both writes stay in
            // this refresh transaction and therefore roll back together.
            // nosemgrep: rust.spi.run.dynamic-format — the temp-table name and generated delta query come from the extension's validated DVM plan.
            Spi::run(&format!("INSERT INTO {delta_table} {delta_select}"))
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            crate::setop_state::apply_intersect_delta(st)?;
            // nosemgrep: rust.spi.run.dynamic-format -- delta_table is a numeric-ID-derived temp table name.
            Spi::run(&format!(
                "DELETE FROM {delta_table} WHERE __pgt_action NOT IN ('I', 'D')"
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            // nosemgrep: rust.spi.run.dynamic-format -- delta_table is a numeric-ID-derived temp table name.
            Spi::run(&format!(
                "ALTER TABLE {delta_table} DROP COLUMN __pgt_count_l, \
                 DROP COLUMN __pgt_count_r"
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

            let quoted_table = format!(
                "\"{}\".\"{}\"",
                schema.replace('"', "\"\""),
                name.replace('"', "\"\""),
            );
            // The private state has produced a complete public delta.
            // Count and analyze it before the separate target MERGE.
            let delta_rows =
                    // nosemgrep: rust.spi.query.dynamic-format — delta_table is a generated temp relation name.
                    Spi::get_one::<i64>(&format!("SELECT count(*) FROM {delta_table}"))
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError("missing INTERSECT delta count".into())
                        })?;
            let delta_rows = usize::try_from(delta_rows).map_err(|_| {
                PgTrickleError::InternalError("invalid INTERSECT delta count".into())
            })?;
            apply_planner.prepare(st, &delta_table, delta_rows)?;
            materialized_delta_rows = Some(delta_rows);
            let public_delta =
                format!("(SELECT * FROM {delta_table} WHERE __pgt_action IN ('I', 'D'))");
            let merge_sql = build_merge_sql(
                &quoted_table,
                &public_delta,
                &crate::refresh::get_st_user_columns(st),
                st.st_partition_key.is_some(),
            );
            let applied = Spi::connect_mut(|client| {
                let result = client
                    .update(&merge_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            (applied, "intersect_private_state")
        } else if use_pipeline {
            let (count, stats) = crate::refresh::pipeline::execute_merge_pipeline(
                st.pgt_id,
                &resolved.trigger_using_sql,
                &resolved.merge_sql,
                crate::config::pg_trickle_pipeline_batch_size(),
                crate::config::pg_trickle_memory_budget().delta_pipeline_bytes,
                |relation, rows| apply_planner.prepare(st, relation, rows),
            )?;
            pgrx::debug1!(
                "[pg_trickle] v0.87 pipeline {}.{} reason={} batches={} rows={} bytes={}",
                schema,
                name,
                pipeline_decision.reason.as_str(),
                stats.batches_completed,
                stats.rows_staged,
                stats.bytes_staged,
            );
            crate::shmem::record_pipeline_metrics(
                pipeline_decision.reason.as_str(),
                Some((
                    stats.batches_completed,
                    stats.rows_staged,
                    stats.bytes_staged,
                    stats.largest_batch_rows,
                    stats.largest_batch_bytes,
                    stats.oversize_batches,
                )),
            );
            (count, "pipeline")
        } else if use_delete_insert {
            // ── PH-D1: DELETE+INSERT path ───────────────────────────────
            // For small deltas against large tables, separate DELETE + INSERT
            // avoids the MERGE join cost. The delta is materialized into a
            // temp table, then applied as two targeted statements.
            let t_mat_start = Instant::now();

            let delta_rows = Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — delta_table is a quoted extension temp name; delta_select is the owner-validated DVM plan.
                let result = client
                    .update(
                        &format!("INSERT INTO {delta_table} {delta_select}"),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            apply_planner.prepare(st, &delta_table, delta_rows)?;
            materialized_delta_rows = Some(delta_rows);
            let t_mat = t_mat_start.elapsed();

            // Step 1: DELETE rows touched by the delta.
            //
            // For keyed sources, delete ALL rows whose __pgt_row_id appears
            // anywhere in the delta (both 'D' and 'I' actions).  This is
            // critical for join deltas: an UPDATE on a source row produces
            // both a 'D' (old values) and an 'I' (new values) with the same
            // __pgt_row_id. Deleting all matching row_ids up-front guarantees
            // the subsequent INSERT never hits a UNIQUE_VIOLATION, eliminating
            // the fragile ON CONFLICT + pre-delete approach.
            //
            // For keyless sources, only delete rows matching 'D' actions
            // (the __pgt_row_id index is non-unique, so no conflict risk).
            let t_del_start = Instant::now();
            let del_count = if !st.has_keyless_source {
                let quoted_table = format!(
                    "\"{}\".\"{}\"",
                    schema.replace('"', "\"\""),
                    name.replace('"', "\"\""),
                );
                let unified_del_sql = format!(
                    "DELETE FROM {quoted_table} AS st \
                     USING (SELECT DISTINCT __pgt_row_id FROM __pgt_delta_{pgt_id}) AS d \
                     WHERE pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id) \
                       AND st.__pgt_row_id = d.__pgt_row_id",
                    pgt_id = st.pgt_id,
                );
                Spi::connect_mut(|client| {
                    let result = client
                        .update(&unified_del_sql, None, &[])
                        .map_err(|e| PgTrickleError::SpiError(format!("[PH-D1-DELETE] {}", e)))?;
                    Ok::<usize, PgTrickleError>(result.len())
                })?
            } else {
                Spi::connect_mut(|client| {
                    let result = client
                        .update(&resolved.trigger_delete_sql, None, &[])
                        .map_err(|e| PgTrickleError::SpiError(format!("[PH-D1-DELETE] {}", e)))?;
                    Ok::<usize, PgTrickleError>(result.len())
                })?
            };
            let t_del = t_del_start.elapsed();

            // Step 2: UPDATE existing rows where values changed.
            // For keyed sources, the unified DELETE in step 1 already removed
            // all rows matching delta row_ids (both 'D' and 'I'), so the
            // UPDATE step is unnecessary — the INSERT will re-create them
            // with updated values.
            let t_upd_start = Instant::now();
            let upd_count = if st.has_keyless_source {
                // Keyless sources still need the UPDATE step
                Spi::connect_mut(|client| {
                    let result = client
                        .update(&resolved.trigger_update_sql, None, &[])
                        .map_err(|e| PgTrickleError::SpiError(format!("[PH-D1-UPDATE] {}", e)))?;
                    Ok::<usize, PgTrickleError>(result.len())
                })?
            } else {
                // Keyed sources: skip UPDATE, unified DELETE + INSERT handles it
                0
            };
            let t_upd = t_upd_start.elapsed();

            // Step 3: INSERT genuinely new rows.
            // For keyed sources, all conflicting row_ids were removed in step 1,
            // so no ON CONFLICT clause is needed. DISTINCT ON in the INSERT SQL
            // (from build_trigger_insert_sql) handles within-delta duplicates.
            let t_ins_start = Instant::now();
            let ins_count = Spi::connect_mut(|client| {
                let result = client
                    .update(&resolved.trigger_insert_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(format!("[PH-D1-INSERT] {}", e)))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            let t_ins = t_ins_start.elapsed();

            pgrx::info!(
                "[PGS_PROFILE] delete_insert: materialize={:.2}ms delete={:.2}ms({}) \
             update={:.2}ms({}) insert={:.2}ms({}) for {}.{}",
                t_mat.as_secs_f64() * 1000.0,
                t_del.as_secs_f64() * 1000.0,
                del_count,
                t_upd.as_secs_f64() * 1000.0,
                upd_count,
                t_ins.as_secs_f64() * 1000.0,
                ins_count,
                schema,
                name,
            );

            (del_count + upd_count + ins_count, "delete_insert")
        } else if use_agg_fast_path {
            // ── B-1: Aggregate fast-path ────────────────────────────────
            // For all-algebraic aggregate queries, use explicit DML
            // (DELETE+UPDATE+INSERT) to avoid the MERGE hash-join cost.
            let t_mat_start = Instant::now();

            let delta_rows = Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — delta_table is a quoted extension temp name; delta_select is the owner-validated DVM plan.
                let result = client
                    .update(
                        &format!("INSERT INTO {delta_table} {delta_select}"),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            apply_planner.prepare(st, &delta_table, delta_rows)?;
            materialized_delta_rows = Some(delta_rows);
            let t_mat = t_mat_start.elapsed();

            // Step 1: DELETE rows marked for removal
            let t_del_start = Instant::now();
            let del_count = Spi::connect_mut(|client| {
                let result = client
                    .update(&resolved.trigger_delete_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            let t_del = t_del_start.elapsed();

            // Step 2: UPDATE existing rows where values changed
            let t_upd_start = Instant::now();
            let upd_count = Spi::connect_mut(|client| {
                let result = client
                    .update(&resolved.trigger_update_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            let t_upd = t_upd_start.elapsed();

            // Step 3: INSERT genuinely new rows
            let t_ins_start = Instant::now();
            let ins_count = Spi::connect_mut(|client| {
                let result = client
                    .update(&resolved.trigger_insert_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            let t_ins = t_ins_start.elapsed();

            pgrx::info!(
                "[PGS_PROFILE] agg_fast_path: materialize={:.2}ms delete={:.2}ms({}) \
             update={:.2}ms({}) insert={:.2}ms({}) for {}.{}",
                t_mat.as_secs_f64() * 1000.0,
                t_del.as_secs_f64() * 1000.0,
                del_count,
                t_upd.as_secs_f64() * 1000.0,
                upd_count,
                t_ins.as_secs_f64() * 1000.0,
                ins_count,
                schema,
                name,
            );

            (del_count + upd_count + ins_count, "agg_fast_path")
        } else if use_explicit_dml {
            // ── User-trigger path: explicit DML ─────────────────────────
            // Decompose the MERGE into DELETE + UPDATE + INSERT so that
            // user-defined triggers fire with correct TG_OP / OLD / NEW.

            // Step 1: Materialize delta into a temp table (ON COMMIT DROP).
            // This avoids evaluating the delta query three times.
            let t_mat_start = Instant::now();

            let delta_rows = Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — delta_table is a quoted extension temp name; delta_select is the owner-validated DVM plan.
                let result = client
                    .update(
                        &format!("INSERT INTO {delta_table} {delta_select}"),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            apply_planner.prepare(st, &delta_table, delta_rows)?;
            materialized_delta_rows = Some(delta_rows);
            if bounded_distance_snapshot {
                crate::api::prepare_distance_delta_snapshot(st, &delta_table);
            }
            let t_mat = t_mat_start.elapsed();
            if crate::refresh::is_retention_catchup() {
                crate::dvm::retention::set_retention_apply_planner()?;
            }
            // ST-ST-10: When this ST has downstream ST consumers, snapshot
            // the affected rows BEFORE applying DML.  The weight-aggregation
            // wrapper collapses D+I pairs for the same __pgt_row_id into a
            // single I action, which is correct for the MERGE but loses the
            // DELETE for old column values.  The pre-snapshot lets us compute
            // the true effective delta (including value-change DELETEs) after
            // the DML completes.
            let needs_diff_capture = needs_downstream_capture;
            // These exact normalized deltas already describe the committed visible multiset.
            let diff_capture_cols = if needs_diff_capture && !capture_exact_delta {
                let cols = prepared_diff_capture_cols.clone().unwrap_or_default();
                let col_list = cols
                    .iter()
                    .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(", ");
                let qt = format!(
                    "\"{}\".\"{}\"",
                    schema.replace('"', "\"\""),
                    name.replace('"', "\"\""),
                );
                let pre_table = format!("__pgt_pre_{}", st.pgt_id);
                let snapshot_sql = if crate::refresh::is_retention_catchup() {
                    format!(
                        "INSERT INTO {pre_table} {}",
                        retention_scoped_rows_sql(
                            &qt,
                            &delta_table,
                            &cols,
                            false,
                            crate::refresh::retention_partition_key(st.pgt_id).as_deref(),
                        )
                    )
                } else {
                    format!(
                        "INSERT INTO {pre_table} \
                         SELECT st.__pgt_row_id, {col_list} FROM {qt} st \
                         WHERE EXISTS (SELECT 1 FROM {delta_table} d \
                           WHERE pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_row_id) \
                             AND st.__pgt_row_id = d.__pgt_row_id)"
                    )
                };
                if cols.is_empty() {
                    Vec::new()
                } else if let Err(e) = Spi::run(&snapshot_sql) {
                    return Err(PgTrickleError::RefreshFinalizationFailed {
                        pgt_id: st.pgt_id,
                        stage: "downstream pre-snapshot".to_string(),
                        reason: format!(
                            "cannot capture an exact downstream delta for {}.{}: {e}",
                            schema, name
                        ),
                    });
                } else {
                    cols
                }
            } else {
                Vec::new()
            };

            // Step 2: DELETE removed rows (AFTER DELETE triggers fire)
            let t_del_start = Instant::now();
            let delete_sql = reconciliation_delta.as_ref().map(|delta| {
                format!(
                    "DELETE FROM {}.{} WHERE ctid IN (\
                       SELECT {column} FROM {delta_table} WHERE __pgt_action = 'D')",
                    crate::sql_builder::ident(schema),
                    crate::sql_builder::ident(name),
                    column = delta.delete_column,
                )
            });
            let del_count = Spi::connect_mut(|client| {
                let result = client
                    .update(
                        delete_sql.as_ref().unwrap_or(&resolved.trigger_delete_sql),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            let t_del = t_del_start.elapsed();

            // Step 3: UPDATE changed existing rows (AFTER UPDATE triggers fire)
            // The IS DISTINCT FROM guard (B-1) prevents no-op UPDATE triggers.
            let t_upd_start = Instant::now();
            let upd_count = if uses_reconciliation_delta {
                0
            } else {
                Spi::connect_mut(|client| {
                    let result = client
                        .update(&resolved.trigger_update_sql, None, &[])
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                    Ok::<usize, PgTrickleError>(result.len())
                })?
            };
            let t_upd = t_upd_start.elapsed();

            // Step 4: INSERT genuinely new rows (AFTER INSERT triggers fire)
            let t_ins_start = Instant::now();
            let insert_sql = reconciliation_delta.as_ref().map(|delta| {
                format!(
                    "INSERT INTO {}.{} (__pgt_row_id, {columns}) \
                     SELECT __pgt_row_id, {columns} FROM {delta_table} WHERE __pgt_action = 'I'",
                    crate::sql_builder::ident(schema),
                    crate::sql_builder::ident(name),
                    columns = delta.columns,
                )
            });
            let ins_count = Spi::connect_mut(|client| {
                let result = client
                    .update(
                        insert_sql.as_ref().unwrap_or(&resolved.trigger_insert_sql),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            let t_ins = t_ins_start.elapsed();

            pgrx::info!(
                "[PGS_PROFILE] explicit_dml: materialize={:.2}ms delete={:.2}ms({}) update={:.2}ms({}) insert={:.2}ms({}) for {}.{}",
                t_mat.as_secs_f64() * 1000.0,
                t_del.as_secs_f64() * 1000.0,
                del_count,
                t_upd.as_secs_f64() * 1000.0,
                upd_count,
                t_ins.as_secs_f64() * 1000.0,
                ins_count,
                schema,
                name,
            );

            if exact_signed_multiset_join
                && !uses_reconciliation_delta
                && upd_count == 0
                && del_count.checked_add(ins_count) == Some(delta_rows)
            {
                // Every 'D' row in the exact signed-multiset delta matched
                // its full binary image in `st` and every 'I' row inserted.
                // Any missing target row or mismatch yields del_count < expected
                // and fails closed into `cleanup_cross_cycle_phantoms`.
                exact_signed_multiset_verified = true;
            }

            if needs_diff_capture {
                downstream_capture = Some(diff_capture_cols);
            }

            (
                del_count + upd_count + ins_count,
                if uses_reconciliation_delta {
                    "reconciliation_delta"
                } else {
                    "explicit_dml"
                },
            )
        } else if use_materialized_merge {
            // nosemgrep: rust.spi.connect_mut.dynamic-format — generated temp table and validated delta SQL.
            let delta_rows = Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — delta_table is a quoted extension temp name; delta_select is the owner-validated DVM plan.
                let result = client
                    .update(
                        &format!("INSERT INTO {delta_table} {delta_select}"),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            apply_planner.prepare(st, &delta_table, delta_rows)?;
            materialized_delta_rows = Some(delta_rows);
            let merge_sql = crate::refresh::pipeline::replace_merge_source(
                &resolved.merge_sql,
                &resolved.trigger_using_sql,
                &delta_table,
            )?;
            let count = Spi::connect_mut(|client| {
                let result = client
                    .update(&merge_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(format!("[MATERIALIZED-MERGE] {e}")))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            (count, "merge")
        } else if use_prepared {
            // ── D-2: MERGE via prepared statement ────────────────────────
            // After ~5 executions PostgreSQL switches from custom to generic
            // plan, saving ~1-2ms of parse/plan overhead per refresh cycle.
            let stmt_name = format!("__pgt_merge_{}", st.pgt_id);

            let params = build_execute_params(&resolved.source_oids, prev_frontier, new_frontier);
            let execute_sql = format!("EXECUTE {stmt_name}({params})");

            let n = Spi::connect_mut(|client| {
                let result = client
                    .update(&execute_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(format!("[MERGE-PREPARED] {}", e)))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            (n, "merge_prepared")
        } else {
            // ── MERGE path (default for small deltas) ───────────────────
            let n = Spi::connect_mut(|client| {
                let result = client
                    .update(&resolved.merge_sql, None, &[])
                    .map_err(|e| PgTrickleError::SpiError(format!("[MERGE] {}", e)))?;
                Ok::<usize, PgTrickleError>(result.len())
            })?;
            (n, "merge")
        };
        Ok((
            result,
            downstream_capture,
            materialized_delta_rows,
            exact_signed_multiset_verified,
        ))
    })?;
    if let Some(exact_apply) = exact_apply {
        // Also reject a TRUNCATE that committed after the bounded stage was
        // probed: the delta then read an emptied source, not the cut.
        let at_cut = if exact_signed_multiset_verified || uses_reconciliation_delta {
            match delta_stage.verify_and_cleanup_bounded_views() {
                Err(PgTrickleError::UnsupportedOperator(_)) => Ok(false),
                result => result.map(|()| true),
            }
        } else {
            live_sources_at_refresh_cut(st, &dependencies, new_frontier)
        };
        if matches!(at_cut, Ok(true)) {
            exact_apply.commit();
        } else {
            exact_apply.rollback();
            if suppress_triggers {
                crate::refresh::restore_user_triggers(st, &suppressed_triggers)?;
            }
            delta_stage.cleanup_bounded_views()?;
            at_cut?;
            if !exact_signed_multiset_verified {
                // The stored rows had already drifted from what was published,
                // so FULL's own diff cannot repair downstream STs either.
                for downstream_id in
                    crate::catalog::StDependency::get_downstream_pgt_ids(st.pgt_relid)?
                {
                    StreamTableMeta::mark_for_reinitialize(downstream_id)?;
                }
            }
            return source_boundary_fallback(
                st,
                &dependencies,
                "phantom reconciliation requires a protected source endpoint",
            );
        }
    }
    crate::refresh::set_merge_strategy(strategy_label);

    // `with_stream_owner` unwinds `SET LOCAL` changes made inside its GUC nest
    // level, exposing the outer delta-generation hints again. Restore caller
    // planner settings before post-apply work and downstream CDC capture run.
    if crate::refresh::is_retention_catchup() {
        crate::dvm::retention::set_retention_apply_planner()?;
    } else {
        apply_planner.restore_caller_gucs()?;
    }

    if let Some(plan) = window_plan.as_ref().filter(|_| window_runtime_enabled) {
        crate::window_state::sync_after_differential(st, plan, &delta_table)?;
    }

    // Private CDC finalization resumes only after owner SQL has completed.
    // EC-01 / v0.38.0: non-deduplicated join deltas can leave stale row_ids
    // from earlier refresh cycles that are not present in the current delta.
    // Reconcile only those proven affected shapes; ordinary projections and
    // keyed scans keep their differential cost.
    //
    // EC-01b: reuse the owner-parsed OpTree validated before applying the delta.
    // A BEFORE trigger may deliberately change the materialized row after
    // the defining query has produced it. Reconciliation against that query
    // would erase the trigger's result, so only reconcile when triggers are
    // disabled or absent.
    let exact_join_verified = exact_rowwise_join || exact_signed_multiset_verified;
    let phantom_cleanup_count = if query_has_join
        && !uses_reconciliation_delta
        && !exact_join_verified
        && !has_recursive_cte
        && !resolved.is_deduplicated
        && st.st_partition_key.is_none()
        && !user_triggers_active
    {
        let quoted_table = format!(
            "\"{}\".\"{}\"",
            schema.replace('"', "\"\""),
            name.replace('"', "\"\""),
        );
        let cleanup_result = with_stream_owner(st, || {
            super::phd1::cleanup_cross_cycle_phantoms(st, &quoted_table, &effective_defining_query)
        });
        crate::refresh::drop_owner_temp_table(st, &format!("__pgt_recon_{}", st.pgt_id));
        cleanup_result?
    } else {
        0
    };

    let mut strategy_label = if uses_reconciliation_delta {
        strategy_label
    } else if exact_join_verified {
        "explicit_dml_exact_join"
    } else if strategy_label == "explicit_dml"
        && query_has_join
        && !has_recursive_cte
        && !resolved.is_deduplicated
        && st.st_partition_key.is_none()
        && !user_triggers_active
    {
        "explicit_dml_reconciled"
    } else {
        strategy_label
    };
    crate::refresh::set_merge_strategy(strategy_label);

    if phantom_cleanup_count > 0 {
        // The repair can touch identities outside the original delta. The
        // bounded ST buffer cannot describe those rows, so downstream STs
        // must rebuild from a consistent snapshot instead of consuming a
        // falsely exact partial delta.
        for downstream_id in crate::catalog::StDependency::get_downstream_pgt_ids(st.pgt_relid)? {
            StreamTableMeta::mark_for_reinitialize(downstream_id)?;
        }
    }

    // Capture only after cross-cycle phantom reconciliation.  Join deltas may
    // transiently materialize duplicate rows during explicit DML; recording
    // that transient state would publish rows that are immediately removed by
    // the reconciliation pass.  The post-cleanup snapshot is the committed
    // stream-table state downstream consumers must observe.
    if let Some(diff_capture_cols) = downstream_capture {
        if !diff_capture_cols.is_empty() {
            if !crate::refresh::is_retention_catchup()
                && let Some(delta_rows) = materialized_delta_rows
            {
                apply_planner.restore_for_apply(st, delta_rows)?;
            }
            if crate::config::pg_trickle_analyze_before_delta() {
                let pre_table = format!(
                    "pg_temp.{}",
                    crate::sql_builder::ident(&format!("__pgt_pre_{}", st.pgt_id))
                );
                // nosemgrep: rust.spi.run.dynamic-format — pre_table is pg_temp-qualified and derived from numeric pgt_id.
                Spi::run(&format!("ANALYZE {pre_table}"))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            }
        }
        let capture_result = if let Some(message) = crate::refresh::test_atomicity_barrier(
            st,
            "before_downstream_capture",
            merge_count as i64,
        ) {
            Err(PgTrickleError::TestAtomicityFailpoint(message))
        } else if diff_capture_cols.is_empty() {
            capture_delta_to_st_buffer(st, &get_st_user_columns(st))
        } else {
            capture_incremental_diff_to_st_buffer(st, &diff_capture_cols)
        };
        // A successful frontier must never acknowledge storage changes that
        // were not published. Roll back the refresh instead of attempting a
        // best-effort repair after publication has already failed.
        capture_result.map_err(|e| match e {
            // Preserve the scheduler's dedicated atomicity-failure path.
            // Real publication failures still fail closed as finalization errors.
            PgTrickleError::TestAtomicityFailpoint(_) => e,
            _ => PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "downstream CDC capture".to_string(),
                reason: e.to_string(),
            },
        })?;
    }

    // Restore user-trigger modes if application triggers were suppressed.
    if suppress_triggers {
        crate::refresh::restore_user_triggers(st, &suppressed_triggers)?;
    }

    let t2 = Instant::now();

    // ── C-1: Defer cleanup to next refresh cycle ────────────────────
    // Instead of deleting consumed change-buffer rows synchronously
    // (which costs 0.5–7ms), we enqueue the cleanup work and execute it
    // at the start of the NEXT refresh.  The cleanup uses the min-frontier
    // approach to safely handle shared change buffers across multiple STs.
    let cleanup_source_oids = MERGE_TEMPLATE_CACHE.with(|cache| {
        let map = cache.borrow();
        map.peek(&st.pgt_id)
            .map(|entry| entry.source_oids.clone())
            .unwrap_or_default()
    });

    if !cleanup_source_oids.is_empty() {
        PENDING_CLEANUP.with(|q| {
            q.borrow_mut().push(PendingCleanup {
                change_schema: change_schema.clone(),
                source_oids: cleanup_source_oids,
            });
        });
    }

    let t3 = Instant::now();

    // PH-E2: Query pg_stat_statements for temp file spill metrics.
    // Store in thread-local for the scheduler to read after this function returns.
    let spill_threshold = crate::config::pg_trickle_spill_threshold_blocks();
    let temp_blks_written = if spill_threshold > 0 {
        let temp_blks = crate::monitor::query_temp_file_usage(name)
            .map(|(_read, written)| written)
            .unwrap_or(0);
        set_last_temp_blks_written(temp_blks);
        temp_blks
    } else {
        set_last_temp_blks_written(-1);
        -1
    };

    // Determine cache path and hint tier for profiling
    let cache_path = if was_cache_hit {
        "cache_hit"
    } else {
        "cache_miss"
    };

    let hint_tier = if !crate::config::pg_trickle_merge_planner_hints() {
        "off"
    } else if total_change_count >= PLANNER_HINT_WORKMEM_THRESHOLD {
        "nestloop+workmem"
    } else if nestloop_rescan
        || (total_change_count >= PLANNER_HINT_NESTLOOP_THRESHOLD
            && !nested_loops_bounded_by_source_scan(total_change_count, bounded_source_rows))
    {
        "nestloop"
    } else {
        "none"
    };

    // Emit timing breakdown for profiling
    pgrx::info!(
        "[PGS_PROFILE] decision={:.2}ms generate+build={:.2}ms merge_exec={:.2}ms cleanup_enqueue={:.2}ms total={:.2}ms affected={} phantom_cleanup={} delta_est={} mode=INCR path={} hints={} strategy={}",
        t_decision.as_secs_f64() * 1000.0,
        t1.duration_since(t0).as_secs_f64() * 1000.0,
        t2.duration_since(t1).as_secs_f64() * 1000.0,
        t3.duration_since(t2).as_secs_f64() * 1000.0,
        (t_decision.as_secs_f64() + t3.duration_since(t0).as_secs_f64()) * 1000.0,
        merge_count,
        phantom_cleanup_count,
        total_change_count,
        cache_path,
        hint_tier,
        strategy_label,
    );

    // PERF-2 (v0.31.0): Plan-aware delta routing log.
    // When adaptive_merge_strategy = true, log a recommendation if the
    // alternative strategy would have been a better fit based on the
    // current delta/target ratio.
    if crate::config::pg_trickle_adaptive_merge_strategy() {
        let threshold = crate::config::pg_trickle_merge_strategy_threshold();
        let target_rows: i64 = Spi::get_one::<i64>(&format!(
            "SELECT reltuples::bigint FROM pg_class WHERE oid = {}::oid",
            st.pgt_relid.to_u32(),
        ))
        .unwrap_or(Some(0))
        .unwrap_or(0);
        if target_rows > 0 && total_change_count > 0 {
            let ratio = total_change_count as f64 / target_rows as f64;
            let suggested = if ratio < threshold {
                "delete_insert"
            } else {
                "merge"
            };
            if suggested != strategy_label {
                pgrx::debug1!(
                    "[pg_trickle] PERF-2: {}.{} used strategy='{}' but ratio={:.4} suggests \
                     '{}' ({} changes / {} target rows, threshold={:.4}) — consider \
                     setting pg_trickle.merge_strategy='{}' for this table",
                    schema,
                    name,
                    strategy_label,
                    ratio,
                    suggested,
                    total_change_count,
                    target_rows,
                    threshold,
                    suggested,
                );
            }
        }
    }

    // Report observed duration without training a competing global threshold.
    let incr_total_ms = (t_decision.as_secs_f64() + t3.duration_since(t0).as_secs_f64()) * 1000.0;

    // ── UX-1: DIFF-slower-than-FULL per-query log warning ───────────
    if crate::config::pg_trickle_log_delta_sql()
        && let Some(last_full) = st.last_full_ms
        && last_full > 0.0
        && incr_total_ms > last_full
    {
        let ratio = incr_total_ms / last_full;
        pgrx::warning!(
            "[pg_trickle] DIFF refresh for {}.{} took {:.1}ms vs last FULL {:.1}ms \
             — DIFF is {:.1}x slower",
            schema,
            name,
            incr_total_ms,
            last_full,
            ratio,
        );
    }

    // Do not train a second, global ratio threshold from one observed
    // runtime. The size-aware history decision is the cost authority.

    if materializes_delta && merge_count == 0 && phantom_cleanup_count == 0 {
        crate::api::output_delta::record_empty_apply(st.pgt_id);
    }
    // Preserve the legacy work counter independently of proven empty output capture.
    let effective_count = (merge_count as i64).max(1);
    crate::refresh::set_last_ann_churn_operations(if user_triggers_active {
        None
    } else {
        i64::try_from(merge_count)
            .ok()
            .and_then(|count| count.checked_add(phantom_cleanup_count))
    });

    let mut centroid_rebase = None;
    if let Some(reason) = centroid_rebase_reason {
        let rebase_start = Instant::now();
        let change_limit = reason.contains("centroid state requires rebase: ChangeLimit");
        let consecutive_change_limit = if change_limit {
            Spi::get_one_with_args::<bool>(
                    "SELECT last_change_limit_rebase FROM pgtrickle.pgt_centroid_states WHERE pgt_id = $1",
                    &[st.pgt_id.into()],
                )
                .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
                .unwrap_or(false)
        } else {
            false
        };
        if consecutive_change_limit {
            pgrx::info!(
                "[pg_trickle] centroid state for {}.{} remains unbound after consecutive change-limit rebases",
                schema,
                name
            );
            centroid_rebase = Some(serde_json::json!({
                "reason": reason, "outcome": "unbound", "scope": "none",
                "rebuild": "suppressed_consecutive_change_limit"
            }));
        } else {
            let subtxn = crate::scheduler::SubTransaction::begin();
            let result = pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
                crate::api::centroid_stage::rebase_after_rescan(
                    st,
                    &dependencies,
                    new_frontier,
                    change_limit,
                )
            }))
            .catch_when(pgrx::PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, |error| {
                use pgrx::pg_sys::panic::CaughtError;
                let message = match &error {
                    CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => {
                        report.message()
                    }
                    CaughtError::RustPanic { ereport, .. } => ereport.message(),
                };
                if !message.starts_with("centroid ")
                    && !message.starts_with("invalid argument: centroid ")
                {
                    error.rethrow();
                }
                Err(PgTrickleError::InvalidArgument(format!(
                    "centroid rebase rejected: {message}"
                )))
            })
            .execute();
            match result {
                Ok(true) => {
                    subtxn.commit();
                    strategy_label = "centroid_rebase_group_rescan";
                    crate::refresh::set_merge_strategy(strategy_label);
                    pgrx::info!(
                        "[pg_trickle] rebuilt centroid private state for {}.{} after group rescan: {}",
                        schema,
                        name,
                        reason
                    );
                    centroid_rebase = Some(serde_json::json!({
                        "reason": reason, "outcome": "bound", "scope": "all_private_groups"
                    }));
                }
                Ok(false) => {
                    subtxn.rollback();
                    if centroid_missing_state {
                        crate::api::centroid_stage::mark_missing_state_unbound(st)?;
                    }
                    pgrx::info!(
                        "[pg_trickle] centroid state for {}.{} remains unbound: source snapshot, numerical guard, or visible rows did not qualify",
                        schema,
                        name
                    );
                    centroid_rebase = Some(serde_json::json!({
                        "reason": reason, "outcome": "unbound", "scope": "up_to_all_private_groups"
                    }));
                }
                Err(error) => {
                    subtxn.rollback();
                    if centroid_missing_state {
                        crate::api::centroid_stage::mark_missing_state_unbound(st)?;
                    }
                    pgrx::info!(
                        "[pg_trickle] centroid state for {}.{} remains unbound: {}",
                        schema,
                        name,
                        error
                    );
                    centroid_rebase = Some(serde_json::json!({
                        "reason": reason, "outcome": "unbound", "scope": "up_to_all_private_groups",
                        "error": error.to_string()
                    }));
                }
            }
        }
        if let Some(timings) = &mut centroid_decision_timings {
            timings["rebase"] = serde_json::json!(rebase_start.elapsed().as_secs_f64() * 1000.0);
        }
    }
    if centroid_fallback == Some(crate::refresh::centroid_cost::RESCAN)
        || centroid_fallback == Some(crate::refresh::centroid_cost::SAMPLE)
        || centroid_fallback == Some(crate::refresh::centroid_cost::RESCAN_ACTIVE)
    {
        crate::api::centroid_stage::mark_cost_rescan(st)?;
    }
    let mut cost_evidence =
        crate::refresh::build_differential_cost_evidence(total_change_count, merge_count as i64);
    if let Some(fields) = cost_evidence.as_object_mut() {
        fields.insert(
            "input_delta_rows_may_be_incomplete".into(),
            serde_json::json!(input_delta_rows_may_be_incomplete),
        );
        fields.insert(
            "source_rows_estimate".into(),
            serde_json::json!(_total_table_size.max(0)),
        );
        fields.insert(
            "estimated_output_rows".into(),
            serde_json::json!(delta_estimate),
        );
        fields.insert("operator_scan_count".into(), serde_json::json!(scan_count));
        fields.insert(
            "plan_identity".into(),
            serde_json::json!(st.defining_query_hash),
        );
        fields.insert(
            "contract_generation".into(),
            serde_json::json!(st.contract_generation),
        );
        fields.insert("merge_strategy".into(), serde_json::json!(strategy_label));
        if let Some(stats) = vector_stats {
            let repair = stats.rescan_groups_requested.is_some();
            fields.insert(
                "vector_agg".into(),
                serde_json::json!({
                    "rescan_selected": repair,
                    "rescan_groups_requested": stats.rescan_groups_requested.unwrap_or(0),
                    "rescan_rows_read": (!repair).then_some(0),
                    "rescan_ms": (!repair).then_some(0.0),
                    "finalize_ms": stats.finalize_time.as_secs_f64() * 1000.0,
                    "apply_ms": stats.apply_time.as_secs_f64() * 1000.0,
                }),
            );
        }
        if let Some(rebase) = centroid_rebase {
            fields.insert("centroid_rebase".into(), rebase);
        }
        if let Some(reason) = centroid_fallback {
            fields.insert(
                "centroid_fallback".into(),
                serde_json::json!({"reason": reason}),
            );
        }
        if let Some(timings) = centroid_decision_timings {
            fields.insert("centroid_decision_timings_ms".into(), timings);
        }
        fields.insert("cache_path".into(), serde_json::json!(cache_path));
        fields.insert(
            "delta_cache_path".into(),
            serde_json::json!(resolved.delta_cache_path),
        );
        fields.insert("planner_hint_tier".into(), serde_json::json!(hint_tier));
        fields.insert(
            "temp_blocks_written".into(),
            serde_json::json!(temp_blks_written),
        );
        fields.insert(
            "bounded_sources_staged".into(),
            serde_json::json!(delta_stage.staged_bounded_source_count()),
        );
        fields.insert(
            "timings_ms".into(),
            serde_json::json!({
                "decision": t_decision.as_secs_f64() * 1000.0,
                "cdc_stage": t_staging.as_secs_f64() * 1000.0,
                "bounded_stage": t_bounded_stage.as_secs_f64() * 1000.0,
                "generate_and_build": t1.duration_since(t0).as_secs_f64() * 1000.0,
                "apply": t2.duration_since(t1).as_secs_f64() * 1000.0,
                "apply_excluding_bounded_stage": t2
                    .duration_since(t1)
                    .saturating_sub(t_bounded_stage)
                    .as_secs_f64() * 1000.0,
                "cleanup_enqueue": t3.duration_since(t2).as_secs_f64() * 1000.0,
                // Retain the historical total meaning for existing consumers.
                // The new total covers every measured phase, including CDC
                // staging; earlier setup and outer graph time are separate.
                "total": (t_decision.as_secs_f64() + t3.duration_since(t0).as_secs_f64()) * 1000.0,
                "measured_total_with_staging": (t_decision.as_secs_f64()
                    + t_staging.as_secs_f64()
                    + t3.duration_since(t0).as_secs_f64()) * 1000.0,
            }),
        );
    }
    let cost_evidence = serde_json::to_string(&cost_evidence)
        .map_err(|e| PgTrickleError::InternalError(format!("serialize cost evidence: {e}")))?;
    crate::refresh::set_last_cost_evidence(cost_evidence);
    pgrx::debug1!(
        "[pg_trickle] S1 merge timing pgt_id={} decision_ms={:.3} cdc_stage_ms={:.3} generate_ms={:.3} apply_ms={:.3} cleanup_enqueue_ms={:.3} measured_total_ms={:.3}",
        st.pgt_id,
        t_decision.as_secs_f64() * 1000.0,
        t_staging.as_secs_f64() * 1000.0,
        t1.duration_since(t0).as_secs_f64() * 1000.0,
        t2.duration_since(t1).as_secs_f64() * 1000.0,
        t3.duration_since(t2).as_secs_f64() * 1000.0,
        (t_decision.as_secs_f64() + t_staging.as_secs_f64() + t3.duration_since(t0).as_secs_f64())
            * 1000.0,
    );

    // ── DAG-3: Delta amplification detection ────────────────────────
    // After the MERGE completes, check whether the output delta is
    // disproportionately larger than the input delta (common with
    // many-to-many joins or high fan-out).  Emit a WARNING so operators
    // can identify and tune the problematic hop.
    let amplification_threshold = crate::config::pg_trickle_delta_amplification_threshold();
    if should_warn_amplification(total_change_count, effective_count, amplification_threshold) {
        let ratio = compute_amplification_ratio(total_change_count, effective_count);
        pgrx::warning!(
            "[pg_trickle] DAG-3: Delta amplification detected for {}.{}: \
             {} input rows → {} output rows ({:.1}× amplification, \
             threshold is {:.0}×). Consider restructuring the query to \
             reduce join fan-out, or raise pg_trickle.delta_amplification_threshold.",
            schema,
            name,
            total_change_count,
            effective_count,
            ratio,
            amplification_threshold,
        );
    }

    // G12-ERM-1: Record the effective mode for this execution path.
    set_effective_mode("DIFFERENTIAL");
    // OBS-4: Increment the DIFFERENTIAL refresh mode counter.
    crate::shmem::record_refresh_mode(true);

    // PART-WARN: After a successful refresh, warn if the default partition
    // of a partitioned stream table has accumulated rows.  This prompts the
    // user to create explicit named partitions.
    if st.st_partition_key.is_some() {
        warn_default_partition_growth(schema, name);
    }

    // F10 (v0.37.0): Emit OTLP trace span when trace propagation is enabled.
    // The trace context was stored in __pgt_trace_context at CDC capture time.
    // We read it from the change buffer's earliest recent row and emit a child span.
    emit_trace_span_if_enabled(st, "DIFFERENTIAL", start_ns);

    // DVM-3: Delta invariant validation (enabled by GUC; off by default).
    // Compare exact bags, not only row counts: equal counts can still hide a
    // deleted row paired with an incorrect insert.
    if crate::config::pg_trickle_validate_delta_invariants() {
        let user_columns = get_st_user_columns(st);
        let validation_sql =
            build_exact_invariant_sql(schema, name, &user_columns, &effective_defining_query);
        match with_stream_owner(st, || {
            Spi::get_one::<bool>(&validation_sql)
                .map_err(|error| PgTrickleError::SpiError(error.to_string()))
        }) {
            Ok(Some(true)) => pgrx::warning!(
                "[pg_trickle] DVM-3: exact multiset invariant violation for \
                 {schema}.{name} after applying {effective_count} effective rows",
            ),
            Ok(_) => {}
            Err(error) => pgrx::warning!(
                "[pg_trickle] DVM-3: exact multiset validation failed for \
                 {schema}.{name}: {error}",
            ),
        }
    }

    // CREATE TEMP VIEW has no ON COMMIT DROP. Verify no post-bound TRUNCATE
    // invalidated the lock-free inverse views, then clean them up after the
    // final DVM read so they cannot pin source table DDL across transactions.
    delta_stage.verify_and_cleanup_bounded_views()?;
    for table in delta_stage.source_tables().values() {
        super::forget_scratch_cache_entries(table);
    }
    if materializes_delta {
        super::forget_scratch_cache_entries(&delta_table);
    }
    if let Some((_, accumulator, ..)) = &vector_runtime {
        super::forget_scratch_cache_entries(accumulator);
    }
    Ok((effective_count, 0))
}

/// F10 (v0.37.0): Emit an OTLP child span for the refresh cycle when
/// `pg_trickle.enable_trace_propagation = on`.
///
/// Reads the trace context from `__pgt_trace_context` in the change buffer
/// (earliest row in the most recent batch), then either:
/// - Exports via OTLP HTTP if `pg_trickle.otel_endpoint` is configured, or
/// - Logs the trace context at INFO if only propagation is enabled (no endpoint).
///
/// This function is non-fatal — any error is logged at DEBUG level.
fn emit_trace_span_if_enabled(st: &StreamTableMeta, refresh_mode: &str, start_ns: u64) {
    if !crate::config::pg_trickle_enable_trace_propagation() {
        return;
    }

    let end_ns = crate::otel::now_ns();

    // Attempt to read trace context from the change buffer.
    let trace_ctx =
        read_trace_context_from_change_buffer(st).or_else(crate::otel::read_session_trace_context);

    let Some(ctx) = trace_ctx else {
        return;
    };

    let span_name = match refresh_mode {
        "DIFFERENTIAL" => crate::otel::SPAN_DELTA_EXECUTE,
        "FULL" => crate::otel::SPAN_MERGE_APPLY,
        _ => crate::otel::SPAN_REFRESH_CYCLE,
    };

    let span = crate::otel::OtelSpan::new(ctx.clone(), span_name, start_ns, end_ns)
        .attr("refresh.mode", refresh_mode)
        .attr("st.name", format!("{}.{}", st.pgt_schema, st.pgt_name));

    let endpoint = crate::config::pg_trickle_otel_endpoint().unwrap_or_default();

    if endpoint.is_empty() {
        crate::otel::log_trace_context(
            &ctx,
            &format!("merge_apply/{refresh_mode}"),
            &format!("{}.{}", st.pgt_schema, st.pgt_name),
        );
    } else {
        crate::otel::export_span_background(endpoint, span);
    }
}

/// Read `__pgt_trace_context` from the most recent row in the change buffer for this ST.
///
/// Returns the first non-null trace context found, if any.
fn read_trace_context_from_change_buffer(
    st: &StreamTableMeta,
) -> Option<crate::otel::TraceContext> {
    use pgrx::prelude::*;

    let change_schema = crate::config::pg_trickle_change_buffer_schema().replace('"', "\"\"");
    let pgt_id = st.pgt_id;

    // Query the most recent non-null trace context from any change buffer
    // associated with the source tables of this stream table.
    let result: String = Spi::connect(|client| {
        // First try: source buffer via dependency lookup.
        if let Ok(rows) = client.select(
            &format!(
                "SELECT cb.__pgt_trace_context \
                 FROM pgtrickle.pgt_dependencies d \
                 JOIN LATERAL ( \
                     SELECT cb.__pgt_trace_context FROM {change_schema}.changes_pgt_{pgt_id} cb \
                     WHERE cb.__pgt_trace_context IS NOT NULL \
                     ORDER BY cb.change_id DESC LIMIT 1 \
                 ) cb ON TRUE \
                 WHERE d.pgt_id = {pgt_id} \
                 LIMIT 1",
                change_schema = change_schema,
                pgt_id = pgt_id,
            ),
            None,
            &[],
        ) {
            for row in rows {
                if let Ok(Some(tc)) = row.get::<String>(1) {
                    return tc;
                }
            }
        }

        // Second try: any source-table change buffer (query pgt_dependencies for relids).
        let dep_sql = format!(
            "SELECT d.source_stable_name \
             FROM pgtrickle.pgt_dependencies d \
             WHERE d.pgt_id = {pgt_id} \
               AND d.source_stable_name IS NOT NULL \
             LIMIT 3",
            pgt_id = pgt_id,
        );
        if let Ok(dep_rows) = client.select(&dep_sql, None, &[]) {
            for dep_row in dep_rows {
                if let Ok(Some(stable_name)) = dep_row.get::<String>(1) {
                    let buf_sql = format!(
                        "SELECT __pgt_trace_context FROM {change_schema}.changes_{stable_name} \
                         WHERE __pgt_trace_context IS NOT NULL \
                         ORDER BY change_id DESC LIMIT 1",
                        change_schema = change_schema,
                        stable_name = stable_name,
                    );
                    if let Ok(buf_rows) = client.select(&buf_sql, Some(1), &[]) {
                        for row in buf_rows {
                            if let Ok(Some(tc)) = row.get::<String>(1) {
                                return tc;
                            }
                        }
                    }
                }
            }
        }

        String::new()
    });

    if !result.is_empty() {
        crate::otel::TraceContext::parse(&result)
    } else {
        None
    }
}

// CODE-002: Pure helper — delta fraction threshold check.
//
// Returns `true` when `total_changes / estimated_rows > max_frac`.
// Extracted so the threshold logic can be unit-tested without a PostgreSQL backend.
//
// Precondition: caller must ensure `estimated_rows > 0.0` to avoid division
// by zero (the condition in execute_differential_refresh guards this).
#[cfg(test)]
pub(crate) fn delta_fraction_exceeds_threshold(
    total_changes: i64,
    estimated_rows: f64,
    max_frac: f64,
) -> bool {
    if total_changes <= 0 || estimated_rows <= 0.0 {
        return false;
    }
    let fraction = total_changes as f64 / estimated_rows;
    fraction > max_frac
}

fn build_exact_invariant_sql(
    schema: &str,
    name: &str,
    user_columns: &[String],
    defining_query: &str,
) -> String {
    let columns = user_columns
        .iter()
        .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT EXISTS (\
           (SELECT {columns} FROM \"{schema}\".\"{name}\" \
            EXCEPT ALL SELECT * FROM ({defining_query}) AS __pgt_expected) \
           UNION ALL \
           (SELECT * FROM ({defining_query}) AS __pgt_expected \
            EXCEPT ALL SELECT {columns} FROM \"{schema}\".\"{name}\") \
           LIMIT 1\
         )",
        schema = schema.replace('"', "\"\""),
        name = name.replace('"', "\"\""),
    )
}

// CODE-002: Unit tests for pure helpers in merge module.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_independent_union_all_changes_use_combined_denominator() {
        use crate::dvm::operators::test_helpers::{
            colref, filter, inner_join, project, scan, union_all,
        };

        let large = scan(1, "large_source", "public", "a", &["id", "value"]);
        let small = scan(2, "small_source", "public", "b", &["id", "value"]);
        let union = union_all(vec![
            project(
                vec![colref("id"), colref("value")],
                vec!["id", "value"],
                large.clone(),
            ),
            filter(colref("value"), small.clone()),
        ]);
        assert!(is_independent_union_all(&union));
        assert!(is_independent_union_all(&project(
            vec![colref("id")],
            vec!["id"],
            union.clone(),
        )));

        // At 15%, 400 changes exceed the 1000-row small-source floor
        // (150 changes), but are below the 11k combined-source threshold.
        assert!(400 > (1000.0_f64 * 0.15).ceil() as i64);
        assert!(400 <= (11_000.0_f64 * 0.15).ceil() as i64);

        // A UNION branch containing a join is not additive; keep the
        // per-source safeguard rather than hiding its amplification.
        let joined = inner_join(colref("id"), large, small);
        assert!(!is_independent_union_all(&union_all(vec![
            joined,
            scan(3, "other", "public", "c", &["id", "value"]),
        ])));
    }

    // ── delta_fraction_exceeds_threshold ────────────────────────────

    #[test]
    fn test_delta_fraction_zero_changes_is_false() {
        assert!(!delta_fraction_exceeds_threshold(0, 1000.0, 0.1));
    }

    #[test]
    fn test_delta_fraction_zero_estimated_rows_is_false() {
        assert!(!delta_fraction_exceeds_threshold(100, 0.0, 0.1));
    }

    #[test]
    fn test_delta_fraction_exactly_at_threshold_is_false() {
        // 100 changes / 1000 rows = 0.10 — exactly at threshold, not exceeding.
        assert!(!delta_fraction_exceeds_threshold(100, 1000.0, 0.10));
    }

    #[test]
    fn test_delta_fraction_above_threshold_is_true() {
        // 101 changes / 1000 rows = 0.101 > 0.10
        assert!(delta_fraction_exceeds_threshold(101, 1000.0, 0.10));
    }

    #[test]
    fn test_delta_fraction_well_below_threshold_is_false() {
        // 10 changes / 10000 rows = 0.001 (0.1%) — well below 10% threshold
        assert!(!delta_fraction_exceeds_threshold(10, 10_000.0, 0.10));
    }

    #[test]
    fn test_delta_fraction_all_rows_changed_is_true() {
        // 1000/1000 = 1.0 > any reasonable threshold
        assert!(delta_fraction_exceeds_threshold(1000, 1000.0, 0.10));
    }

    #[test]
    fn test_delta_fraction_threshold_of_one_means_more_than_100_percent() {
        // max_frac = 1.0 means > 100% — impossible with natural data, so always false
        assert!(!delta_fraction_exceeds_threshold(1000, 1000.0, 1.0));
    }

    #[test]
    fn exact_invariant_uses_symmetric_except_all() {
        let sql = build_exact_invariant_sql(
            "weird\"schema",
            "result",
            &["group_id".into(), "total".into()],
            "SELECT group_id, SUM(value) AS total FROM source GROUP BY group_id",
        );
        assert_eq!(sql.matches("EXCEPT ALL").count(), 2);
        assert!(sql.contains("\"weird\"\"schema\".\"result\""));
        assert!(sql.contains("SELECT \"group_id\", \"total\""));
    }
}
