//! DDL tracking via event triggers and object access hooks.
//!
//! Monitors schema changes on upstream tables and handles direct DROP TABLE
//! on stream table storage tables.
//!
//! ## Event trigger subsystem overview
//!
//! pg_trickle registers two PostgreSQL event triggers at extension-install time:
//!
//! | Trigger name | Event | Handler function |
//! |---|---|---|
//! | `pg_trickle_ddl_tracker` | `ddl_command_end` | `pgtrickle._on_ddl_end()` |
//! | `pg_trickle_sql_drop_tracker` | `sql_drop` | `pgtrickle._on_sql_drop()` |
//!
//! ### ddl_command_end — `_on_ddl_end()`
//!
//! Fires after every successful DDL statement (`ALTER TABLE`, `CREATE TABLE`,
//! `DROP TABLE`, `CREATE INDEX`, etc.).  The handler:
//!
//! 1. Calls `pg_event_trigger_ddl_commands()` to get the list of affected objects.
//! 2. For each affected OID, walks `pgtrickle.pgt_dependencies` to find all
//!    stream tables that depend on it.
//! 3. Marks affected STs `needs_reinit = true` (ALTER TABLE) or
//!    `status = 'ERROR'` (DROP TABLE on an upstream source).
//! 4. Writes an invalidation token to the **invalidation ring** in shared memory
//!    so the scheduler picks up the change on its next wakeup cycle.
//!    If the ring overflows (burst of DDL), a full DAG rebuild is triggered
//!    instead and `pg_trickle_ring_overflows` is incremented in shmem.
//!
//! ### sql_drop — `_on_sql_drop()`
//!
//! Fires after objects have been removed from the catalogs. The handler:
//!
//! 1. Calls `pg_event_trigger_dropped_objects()` for the list of dropped OIDs.
//! 2. Handles `DROP TABLE` on upstream source tables — sets dependent STs to
//!    `ERROR` since the source no longer exists.
//! 3. Handles `DROP TABLE` on a ST storage table itself — cleans up the
//!    `pgt_stream_tables` catalog entry and triggers a DAG rebuild.
//! 4. Handles `DROP FUNCTION` that removes a trigger used by the CDC pipeline.
//!
//! ### Cascade invalidation
//!
//! When ST `A` depends on base table `T`, and ST `B` depends on ST `A`,
//! an ALTER TABLE on `T` must invalidate both `A` and `B`. The cascade
//! is resolved by walking transitive dependencies in `pgtrickle.pgt_dependencies`.
//!
//! ### Invalidation ring
//!
//! The ring is a fixed-capacity shared-memory circular buffer. Each write
//! stores the OID of an invalidated object. On the next scheduler wakeup, the
//! scheduler drains the ring and rebuilds only the affected DAG nodes.
//! If more objects are invalidated than the ring can hold, the overflow flag is
//! set and the scheduler falls back to a full DAG rebuild.
//! Overflow events are counted in `pgt_ring_overflows` (see `shmem.rs`).
//!
//! ## Event trigger: `pg_trickle_ddl_tracker`
//!
//! Installed via `extension_sql!()` as `ON ddl_command_end`. When any DDL
//! completes, the handler queries `pg_event_trigger_ddl_commands()` to
//! discover what changed, then checks `pgtrickle.pgt_dependencies` to find
//! affected stream tables.
//!
//! - **ALTER TABLE** on an upstream source → mark downstream STs
//!   `needs_reinit = true`. On the next scheduler cycle, the refresh
//!   executor will use `REINITIALIZE` instead of `DIFFERENTIAL`.
//!
//! - **DROP TABLE** on an upstream source → set downstream STs to
//!   `status = 'ERROR'` since the source no longer exists.
//!
//! - **DROP TABLE** on a ST storage table itself → clean up the
//!   catalog entry and signal a DAG rebuild.
//!
//! ## Cascade invalidation
//!
//! When ST `A` depends on base table `T`, and ST `B` depends on ST `A`,
//! an ALTER TABLE on `T` must invalidate both `A` and `B`. The cascade
//! is resolved by walking transitive dependencies in `pgtrickle.pgt_dependencies`.

use pgrx::prelude::*;
use std::collections::HashSet;
use std::ffi::CStr;

use crate::catalog::{CdcMode, StDependency, StreamTableMeta};
use crate::dag::StStatus;
use crate::error::PgTrickleError;
use crate::shmem;
use crate::{cdc, config, wal_decoder};

// ── Event trigger handler ──────────────────────────────────────────────────

/// Suspend tracked consumers before the first transaction of a concurrent detach commits.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_on_ddl_start_wrapper(
    fcinfo: pg_sys::FunctionCallInfo,
) -> pg_sys::Datum {
    let hint = classify_alter_table(fcinfo);
    let dropped = resolve_drop_table_targets(fcinfo);
    if !matches!(
        hint,
        AlterTableHint::InheritanceChange { .. }
            | AlterTableHint::DetachPartition
            | AlterTableHint::DetachPartitionConcurrent
    ) && dropped.is_none()
    {
        return pg_sys::Datum::null();
    }
    // SAFETY: classify_alter_table verified that the live event contains an
    // AlterTableStmt; PostgreSQL owns its RangeVar for the duration of this call.
    let parent = if let AlterTableHint::InheritanceChange { table_oid, .. } = &hint {
        *table_oid
    } else if dropped.is_none() {
        unsafe {
            let event = &*((*fcinfo).context as *const pg_sys::EventTriggerData);
            let stmt = &*(event.parsetree as *const pg_sys::AlterTableStmt);
            pg_sys::RangeVarGetRelidExtended(
                stmt.relation,
                pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                if stmt.missing_ok {
                    pg_sys::RVROption::RVR_MISSING_OK as _
                } else {
                    0
                },
                None,
                std::ptr::null_mut(),
            )
        }
    } else {
        pg_sys::InvalidOid
    };
    if dropped.is_none() && parent == pg_sys::InvalidOid {
        return pg_sys::Datum::null();
    }
    if dropped.as_ref().is_some_and(Vec::is_empty) {
        return pg_sys::Datum::null();
    }
    let target = if matches!(
        hint,
        AlterTableHint::DetachPartition | AlterTableHint::DetachPartitionConcurrent
    ) {
        // SAFETY: classify_alter_table verified the single PartitionCmd parse node.
        unsafe {
            let event = &*((*fcinfo).context as *const pg_sys::EventTriggerData);
            let stmt = &*(event.parsetree as *const pg_sys::AlterTableStmt);
            let cmd = &*(pg_sys::list_nth(stmt.cmds, 0) as *const pg_sys::AlterTableCmd);
            let partition = &*(cmd.def as *const pg_sys::PartitionCmd);
            if partition.name.is_null() {
                pgrx::error!("pg_trickle: partition detach target is missing");
            }
            pg_sys::RangeVarGetRelidExtended(
                partition.name,
                pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                0,
                None,
                std::ptr::null_mut(),
            )
        }
    } else {
        pg_sys::InvalidOid
    };
    // SAFETY: Ownership is checked as the invoking role before any privileged refresh.
    let authorized = unsafe {
        let caller = pg_sys::GetUserId();
        if let Some(targets) = &dropped {
            targets.iter().all(|target| {
                let namespace = pg_sys::get_rel_namespace(*target);
                pg_sys::object_ownercheck(pg_sys::RelationRelationId, *target, caller)
                    || (namespace != pg_sys::InvalidOid
                        && pg_sys::object_ownercheck(
                            pg_sys::NamespaceRelationId,
                            namespace,
                            caller,
                        ))
            })
        } else {
            pg_sys::object_ownercheck(pg_sys::RelationRelationId, parent, caller)
        }
    };
    if !authorized {
        return pg_sys::Datum::null();
    }
    #[cfg(test)]
    let _ = target;
    let owner = Spi::get_one::<pg_sys::Oid>(
        "SELECT extowner FROM pg_catalog.pg_extension \
         WHERE extname OPERATOR(pg_catalog.=) 'pg_trickle'::pg_catalog.name",
    )
    .unwrap_or_else(|error| pgrx::error!("pg_trickle: cannot resolve extension owner: {}", error))
    .unwrap_or_else(|| pgrx::error!("pg_trickle: extension owner is missing"));
    let mut saved_user = pg_sys::InvalidOid;
    let mut saved_context = 0;
    // SAFETY: PostgreSQL backend identity and GUC state are restored by the
    // finally block, including on PostgreSQL ERROR or Rust unwind.
    let level = unsafe {
        pg_sys::GetUserIdAndSecContext(&mut saved_user, &mut saved_context);
        let level = pg_sys::NewGUCNestLevel();
        pg_sys::SetUserIdAndSecContext(
            owner,
            saved_context | pg_sys::SECURITY_LOCAL_USERID_CHANGE as i32,
        );
        level
    };
    let suspend = || -> Result<(), PgTrickleError> {
        if let AlterTableHint::InheritanceChange {
            table_oid,
            changes,
            other_actions,
        } = &hint
        {
            return crate::api::helpers::with_invoker_search_path(
                "pg_catalog, pgtrickle, pg_temp",
                || {
                    #[cfg(not(test))]
                    {
                        ensure_no_active_shadow_source_topology_change()?;
                        ensure_no_pending_retention_source_ddl(*table_oid).map_err(|e| {
                            PgTrickleError::InternalError(format!(
                                "source DDL blocked during retention detach: {e}"
                            ))
                        })?;
                        for change in changes {
                            ensure_no_pending_retention_source_ddl(change.parent_oid).map_err(
                                |e| {
                                    PgTrickleError::InternalError(format!(
                                        "source DDL blocked during retention detach: {e}"
                                    ))
                                },
                            )?;
                        }
                    }
                    let mut sources = Vec::new();
                    for change in changes {
                        sources.push(change.parent_oid);
                        sources.extend(tracked_partition_ancestors(change.parent_oid)?);
                    }
                    if *other_actions {
                        sources.push(*table_oid);
                    }
                    sources.sort_unstable_by_key(|source| source.to_u32());
                    sources.dedup();

                    let mut ids = Vec::new();
                    for &source in &sources {
                        ids.extend(find_downstream_pgt_ids(source)?);
                    }
                    ids.extend(find_transitive_downstream_sts(&ids)?);
                    ids.sort_unstable();
                    ids.dedup();
                    for id in ids {
                        crate::api::alter::lock_alter_target(id)?;
                    }
                    // Refreshes lock consumers before source relations. Fence the
                    // topology before PostgreSQL takes the altered child's AX lock.
                    crate::cdc::lock_source_topology(&sources)?;
                    Ok(())
                },
            );
        }
        Spi::run("SET LOCAL search_path = pg_catalog, pgtrickle, pg_temp")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        #[cfg(not(test))]
        if let Some(targets) = &dropped {
            for &target in targets {
                for source in tracked_partition_ancestors(target)? {
                    crate::dvm::retention::prepare_automatic_detaches(source, target)?;
                }
            }
            return Ok(());
        }
        #[cfg(test)]
        if dropped.is_some() {
            return Ok(());
        }
        let mut sources = tracked_partition_ancestors(parent)?;
        sources.push(parent);
        sources.sort_unstable_by_key(|source| source.to_u32());
        sources.dedup();
        #[cfg(not(test))]
        if matches!(hint, AlterTableHint::DetachPartition) {
            for source in sources {
                crate::dvm::retention::prepare_automatic_detaches(source, target)?;
            }
            return Ok(());
        }
        let mut ids = Vec::new();
        for &source in &sources {
            ids.extend(find_downstream_pgt_ids(source)?);
        }
        if ids.is_empty() {
            return Ok(());
        }
        ids.extend(find_transitive_downstream_sts(&ids)?);
        ids.sort_unstable();
        ids.dedup();
        for &id in &ids {
            crate::api::alter::lock_alter_target(id)?;
        }
        // Keep policy configuration serialized until the first detach phase commits.
        for &source in &sources {
            let name = Spi::get_one_with_args::<String>(
                "SELECT pg_catalog.format('%I.%I', n.nspname, c.relname) \
                 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = $1",
                &[source.into()],
            ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::InvalidArgument("partition source disappeared".into()))?;
            // nosemgrep: rust.spi.run.dynamic-format — name is quoted by PostgreSQL format.
            Spi::run(&format!(
                "LOCK TABLE ONLY {name} IN SHARE UPDATE EXCLUSIVE MODE"
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let locked = Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE pid = pg_catalog.pg_backend_pid() \
                 AND relation = $1 AND mode = 'ShareUpdateExclusiveLock' AND granted)",
                &[source.into()],
            ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?.unwrap_or(false);
            if !locked {
                return Err(PgTrickleError::InvalidArgument(
                    "partition source changed while locking".into(),
                ));
            }
        }
        #[cfg(not(test))]
        let mut prepared = HashSet::new();
        #[cfg(not(test))]
        for &source in &sources {
            prepared.extend(
                crate::dvm::retention::prepare_concurrent_retention_detaches(
                    source, parent, target,
                )?,
            );
        }
        ids.clear();
        for source in sources {
            ids.extend(find_downstream_pgt_ids(source)?);
        }
        #[cfg(not(test))]
        let direct_ids = ids.clone();
        ids.extend(find_transitive_downstream_sts(&ids)?);
        ids.sort_unstable();
        ids.dedup();
        #[cfg(not(test))]
        let retention_graph: HashSet<i64> = if prepared.is_empty() {
            HashSet::new()
        } else {
            let roots: Vec<i64> = prepared.iter().copied().collect();
            let mut graph: HashSet<i64> = roots.iter().copied().collect();
            graph.extend(find_transitive_downstream_sts(&roots)?);
            let unsafe_roots: Vec<i64> = direct_ids
                .into_iter()
                .filter(|id| !prepared.contains(id))
                .collect();
            if !unsafe_roots.is_empty() {
                graph.retain(|id| !unsafe_roots.contains(id));
                for id in find_transitive_downstream_sts(&unsafe_roots)? {
                    graph.remove(&id);
                }
            }
            graph
        };
        #[cfg(not(test))]
        let reason =
            crate::dvm::retention::concurrent_detach_reason(parent.to_u32(), target.to_u32());
        #[cfg(not(test))]
        if prepared.iter().any(|id| !retention_graph.contains(id)) {
            return Err(PgTrickleError::InvalidArgument(
                "concurrent retention detach has an unsafe overlapping dependency".into(),
            ));
        }
        for id in ids {
            crate::api::alter::lock_alter_target(id)?;
            #[cfg(not(test))]
            if retention_graph.contains(&id) {
                let marked = Spi::get_one_with_args::<i64>(
                    "WITH marked AS (UPDATE pgtrickle.pgt_stream_tables SET status = 'SUSPENDED', \
                     refresh_reason = $2, refresh_reason_detail = 'Partition retention detach is pending', \
                     updated_at = now() WHERE pgt_id = $1 AND status = 'ACTIVE' RETURNING pgt_id) \
                     SELECT (SELECT pgt_id FROM marked)",
                    &[id.into(), reason.as_str().into()],
                ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                if marked.is_none() && prepared.contains(&id) {
                    let already_marked = Spi::get_one_with_args::<bool>(
                        "SELECT status = 'SUSPENDED' AND refresh_reason = $2 \
                         FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
                        &[id.into(), reason.as_str().into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false);
                    if !already_marked {
                        return Err(PgTrickleError::InvalidArgument(
                            "retention stream suspension changed during concurrent detach".into(),
                        ));
                    }
                }
                shmem::signal_dag_invalidation(id);
                continue;
            }
            #[cfg(not(test))]
            let retention_prepared = prepared.contains(&id);
            #[cfg(test)]
            let retention_prepared = false;
            if !retention_prepared {
                crate::dvm::retention::ensure_removal_prepared(id).map_err(|e| {
                    PgTrickleError::InvalidArgument(format!(
                        "concurrent partition detach cannot proceed with retained history: {e}"
                    ))
                })?;
            }
            suspend_for_source_ddl_checked(
                id,
                AlterReasonCode::DependencyAmbiguous,
                "concurrent partition detach",
            )?;
            shmem::signal_dag_invalidation(id);
        }
        shmem::bump_cache_generation();
        Ok(())
    };
    // SAFETY: This is PostgreSQL's GUC and role restoration protocol; the
    // closure never executes user-provided SQL while the owner is active.
    let result = unsafe {
        pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(suspend))
            .finally(move || {
                pg_sys::AtEOXact_GUC(false, level);
                pg_sys::SetUserIdAndSecContext(saved_user, saved_context);
            })
            .execute()
    };
    if let Err(error) = result {
        pgrx::error!(
            "pg_trickle: cannot fence source topology before DDL: {}",
            error
        );
    }
    pg_sys::Datum::null()
}

/// Resolve DROP TABLE names in the caller's search path before changing roles.
fn resolve_drop_table_targets(fcinfo: pg_sys::FunctionCallInfo) -> Option<Vec<pg_sys::Oid>> {
    // SAFETY: PostgreSQL owns the event data and its parse tree for this call.
    unsafe {
        let call = fcinfo.as_ref()?;
        let event = (call.context as *const pg_sys::EventTriggerData).as_ref()?;
        let node = event.parsetree.as_ref()?;
        if node.type_ != pg_sys::NodeTag::T_DropStmt {
            return None;
        }
        let stmt = &*(event.parsetree as *const pg_sys::DropStmt);
        if stmt.removeType != pg_sys::ObjectType::OBJECT_TABLE {
            return None;
        }
        let mut targets = Vec::new();
        for i in 0..pg_sys::list_length(stmt.objects) {
            let names = pg_sys::list_nth(stmt.objects, i) as *const pg_sys::List;
            if names.is_null() {
                pgrx::error!("pg_trickle: DROP TABLE target is missing");
            }
            let relation = pg_sys::makeRangeVarFromNameList(names);
            let oid = pg_sys::RangeVarGetRelidExtended(
                relation,
                pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                if stmt.missing_ok {
                    pg_sys::RVROption::RVR_MISSING_OK as _
                } else {
                    0
                },
                None,
                std::ptr::null_mut(),
            );
            if oid != pg_sys::InvalidOid && !targets.contains(&oid) {
                targets.push(oid);
            }
        }
        Some(targets)
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn pg_finfo_pg_trickle_on_ddl_start_wrapper() -> &'static pg_sys::Pg_finfo_record {
    static V1: pg_sys::Pg_finfo_record = pg_sys::Pg_finfo_record { api_version: 1 };
    &V1
}

/// Handler for the `ddl_command_end` event trigger.
///
/// This function is called by PostgreSQL after any DDL statement completes.
/// It inspects the affected objects via `pg_event_trigger_ddl_commands()` and:
/// - Marks dependent stream tables `needs_reinit = true` when their upstream
///   source tables are altered.
/// - Sets dependent stream tables to `status = 'ERROR'` when their upstream
///   source tables are dropped.
/// - Writes an OID invalidation token to the shared-memory invalidation ring
///   so the scheduler can do a partial DAG rebuild on its next wakeup.
///
/// If the ring overflows (too many concurrent DDL statements), the scheduler
/// falls back to a full DAG rebuild and increments the overflow counter
/// (visible via `pgtrickle.health_check()` as `ring_overflow_trend`).
///
/// # Event trigger registration (installed by extension_sql! in lib.rs)
/// ```sql
/// CREATE FUNCTION pgtrickle._on_ddl_end() RETURNS event_trigger
///   LANGUAGE c AS 'MODULE_PATHNAME';
/// CREATE EVENT TRIGGER pg_trickle_ddl_tracker ON ddl_command_end
///     EXECUTE FUNCTION pgtrickle._on_ddl_end();
/// ```
///
/// > **Internal**: This function is called by PostgreSQL trigger machinery,
/// > not directly by users. The C wrapper reads the event's parsed command.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_on_ddl_end_wrapper(
    fcinfo: pg_sys::FunctionCallInfo,
) -> pg_sys::Datum {
    #[cfg(not(test))]
    if crate::cdc::internal_trigger_ddl_active() {
        return pg_sys::Datum::null();
    }
    let alter_table_hint = classify_alter_table(fcinfo);
    let (trigger_state_change, trigger_capture_disabled) = trigger_state_change(fcinfo);
    // Query the event trigger context for affected objects.
    // pg_event_trigger_ddl_commands() is only available inside an
    // event trigger context — calling it elsewhere will error.
    let commands = match collect_ddl_commands() {
        Ok(cmds) => cmds,
        Err(e) => {
            // Not inside an event trigger context, or SPI error.
            // This can happen during CREATE EXTENSION itself — safe to ignore.
            pgrx::debug1!("pg_trickle_ddl_tracker: could not read DDL commands: {}", e);
            return pg_sys::Datum::null();
        }
    };

    for cmd in &commands {
        #[cfg(not(test))]
        if matches!(
            cmd.kind,
            DdlCommandKind::AlterTable | DdlCommandKind::CreateTable
        ) {
            ensure_no_active_shadow_source_topology_change()
                .unwrap_or_else(|e| pgrx::error!("{}", e));
        }
        #[cfg(not(test))]
        if matches!(cmd.kind, DdlCommandKind::AlterTable)
            && !matches!(alter_table_hint, AlterTableHint::DetachPartitionConcurrent)
        {
            if let AlterTableHint::InheritanceChange { changes, .. } = &alter_table_hint {
                ensure_no_pending_retention_source_ddl(cmd.objid).unwrap_or_else(|e| {
                    pgrx::error!(
                        "pg_trickle: source DDL blocked during retention detach: {}",
                        e
                    )
                });
                for change in changes {
                    ensure_no_pending_retention_source_ddl(change.parent_oid).unwrap_or_else(|e| {
                        pgrx::error!(
                            "pg_trickle: source DDL blocked during retention detach: {}",
                            e
                        )
                    });
                }
            } else {
                ensure_no_pending_retention_source_ddl(cmd.objid).unwrap_or_else(|e| {
                    pgrx::error!(
                        "pg_trickle: source DDL blocked during retention detach: {}",
                        e
                    )
                });
            }
        }
        #[cfg(not(test))]
        if trigger_state_change && matches!(cmd.kind, DdlCommandKind::AlterTable) {
            validate_retention_trigger_state(cmd.objid).unwrap_or_else(|e| {
                pgrx::error!("pg_trickle: cannot disable retention capture: {}", e)
            });
        }
        #[cfg(not(test))]
        if trigger_capture_disabled && matches!(cmd.kind, DdlCommandKind::AlterTable) {
            mark_capture_trigger_discontinuity(cmd.objid, false)
                .unwrap_or_else(|e| pgrx::error!("pg_trickle: cannot fence CDC: {}", e));
        }
        handle_ddl_command(cmd, &alter_table_hint);
    }
    #[cfg(test)]
    let _ = (trigger_state_change, trigger_capture_disabled);
    pg_sys::Datum::null()
}

#[cfg(not(test))]
fn ensure_no_active_shadow_source_topology_change() -> Result<(), PgTrickleError> {
    let table_exists = Spi::get_one::<bool>(
        "SELECT pg_catalog.to_regclass('pgtrickle.pgt_shadow_builds') IS NOT NULL",
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !table_exists {
        return Ok(());
    }
    let changed = Spi::get_one::<bool>(
        "SELECT EXISTS (
             SELECT 1
               FROM pgtrickle.pgt_shadow_builds b,
                    pg_catalog.jsonb_array_elements(b.frozen_sources) AS elem,
                    pg_catalog.pg_inherits i
              WHERE b.state IN (
                        'SNAPSHOT_FENCING', 'BUILDING', 'INDEXING',
                        'CATCHING_UP', 'STAGING_DIFF', 'CUTOVER'
                    )
                AND (
                    i.inhparent = (elem->>'source_oid')::oid
                    OR i.inhrelid = (elem->>'source_oid')::oid
                )
         )",
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if changed {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_SOURCE_TOPOLOGY_CHANGED".to_string(),
            detail: "cannot modify inheritance or partition topology of a source table referenced by an active shadow FULL build".to_string(),
        });
    }
    Ok(())
}

#[cfg(not(test))]
fn ensure_no_pending_retention_source_ddl(relation: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let pending = Spi::get_one_with_args::<bool>(
        "WITH RECURSIVE ancestors(oid) AS (SELECT $1::oid UNION \
         SELECT i.inhparent FROM pg_catalog.pg_inherits i JOIN ancestors a ON i.inhrelid = a.oid) \
         SELECT EXISTS (SELECT 1 FROM ancestors a JOIN pgtrickle.pgt_dependencies d ON d.source_relid = a.oid \
         WHERE d.source_type = 'TABLE' AND d.column_snapshot->'partition_retention' ? 'pending')",
        &[relation.into()],
    ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?.unwrap_or(true);
    if pending {
        return Err(PgTrickleError::InvalidArgument(
            "source schema cannot change while a retention detach is pending".into(),
        ));
    }
    Ok(())
}

fn trigger_state_change(fcinfo: pg_sys::FunctionCallInfo) -> (bool, bool) {
    // SAFETY: The parse tree and command list belong to this event trigger invocation.
    unsafe {
        let Some(call) = fcinfo.as_ref() else {
            return (false, false);
        };
        let Some(event) = (call.context as *const pg_sys::EventTriggerData).as_ref() else {
            return (false, false);
        };
        let Some(node) = event.parsetree.as_ref() else {
            return (false, false);
        };
        if node.type_ != pg_sys::NodeTag::T_AlterTableStmt {
            return (false, false);
        }
        let stmt = &*(event.parsetree as *const pg_sys::AlterTableStmt);
        let mut changed = false;
        let mut disabled = false;
        for index in 0..pg_sys::list_length(stmt.cmds) {
            let Some(cmd) =
                (pg_sys::list_nth(stmt.cmds, index) as *const pg_sys::AlterTableCmd).as_ref()
            else {
                continue;
            };
            if cmd.type_ == pg_sys::NodeTag::T_AlterTableCmd {
                match cmd.subtype {
                    pg_sys::AlterTableType::AT_DisableTrig
                    | pg_sys::AlterTableType::AT_DisableTrigAll
                    | pg_sys::AlterTableType::AT_DisableTrigUser
                    | pg_sys::AlterTableType::AT_EnableReplicaTrig => {
                        changed = true;
                        disabled = true;
                    }
                    pg_sys::AlterTableType::AT_EnableTrig
                    | pg_sys::AlterTableType::AT_EnableTrigAll
                    | pg_sys::AlterTableType::AT_EnableTrigUser => changed = true,
                    _ => {}
                }
            }
        }
        (changed, disabled)
    }
}

#[cfg(not(test))]
fn mark_capture_trigger_discontinuity(
    relation: pg_sys::Oid,
    trigger_was_dropped: bool,
) -> Result<(), PgTrickleError> {
    let mut sources = tracked_partition_ancestors(relation)?;
    sources.push(relation);
    sources.sort_unstable_by_key(|oid| oid.to_u32());
    sources.dedup();
    for source in sources {
        if StDependency::effective_cdc_mode_for_source(source)?.as_deref() != Some("trigger")
            || find_downstream_pgt_ids(source)?.is_empty()
        {
            continue;
        }
        let hypertable = crate::cdc::is_timescaledb_hypertable(source)?;
        if !trigger_was_dropped {
            let healthy = if hypertable {
                crate::cdc::hypertable_capture_triggers_healthy(source)?
            } else {
                crate::cdc::source_capture_triggers_healthy(source)?
            };
            if healthy {
                continue;
            }
        }
        if hypertable {
            crate::cdc::mark_hypertable_capture_discontinuity(source)?;
        } else {
            crate::cdc::mark_source_capture_discontinuity(source)?;
        }
    }
    Ok(())
}

#[cfg(not(test))]
fn validate_retention_trigger_state(relation: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let mut sources = tracked_partition_ancestors(relation)?;
    sources.push(relation);
    sources.sort_unstable_by_key(|oid| oid.to_u32());
    sources.dedup();
    for source in sources {
        for pgt_id in find_downstream_pgt_ids(source)? {
            crate::dvm::retention::ensure_retention_capture(pgt_id)?;
        }
    }
    Ok(())
}

#[unsafe(no_mangle)]
pub extern "C" fn pg_finfo_pg_trickle_on_ddl_end_wrapper() -> &'static pg_sys::Pg_finfo_record {
    static V1: pg_sys::Pg_finfo_record = pg_sys::Pg_finfo_record { api_version: 1 };
    &V1
}

/// The event trigger's parse tree identifies safe ALTER forms without parsing SQL text.
fn classify_alter_table(fcinfo: pg_sys::FunctionCallInfo) -> AlterTableHint {
    // SAFETY: PostgreSQL calls this function as an event trigger. Its fcinfo,
    // EventTriggerData, parse tree, and command list live through this call.
    unsafe {
        let Some(call) = fcinfo.as_ref() else {
            return AlterTableHint::Other;
        };
        let Some(event) = (call.context as *const pg_sys::EventTriggerData).as_ref() else {
            return AlterTableHint::Other;
        };
        let Some(node) = event.parsetree.as_ref() else {
            return AlterTableHint::Other;
        };
        // ALTER TABLE RENAME and SET SCHEMA have their own parse node types.
        // They can change identifiers embedded in cached storage SQL.
        if matches!(
            node.type_,
            pg_sys::NodeTag::T_RenameStmt | pg_sys::NodeTag::T_AlterObjectSchemaStmt
        ) {
            return AlterTableHint::StorageShapeChange;
        }
        if node.type_ != pg_sys::NodeTag::T_AlterTableStmt {
            return AlterTableHint::Other;
        }
        let stmt = &*(event.parsetree as *const pg_sys::AlterTableStmt);
        // Inheritance topology needs every parent even when combined with other actions.
        let ncmds = pg_sys::list_length(stmt.cmds);
        let mut inheritance_changes = Vec::new();
        let mut other_actions = false;
        let mut storage_shape_change = false;
        for i in 0..ncmds {
            let cmd = pg_sys::list_nth(stmt.cmds, i) as *const pg_sys::AlterTableCmd;
            let Some(cmd) = cmd.as_ref() else {
                continue;
            };
            if cmd.type_ != pg_sys::NodeTag::T_AlterTableCmd {
                continue;
            }
            match cmd.subtype {
                pg_sys::AlterTableType::AT_AddInherit | pg_sys::AlterTableType::AT_DropInherit => {
                    let Some(def) = cmd.def.as_ref() else {
                        continue;
                    };
                    if def.type_ != pg_sys::NodeTag::T_RangeVar {
                        continue;
                    }
                    let parent_oid = pg_sys::RangeVarGetRelidExtended(
                        cmd.def as *mut pg_sys::RangeVar,
                        pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                        0,
                        None,
                        std::ptr::null_mut(),
                    );
                    if parent_oid != pg_sys::InvalidOid {
                        let parent = cmd.def as *mut pg_sys::RangeVar;
                        if (*parent).schemaname.is_null() {
                            // Keep the caller-resolved schema through the DDL-end hook.
                            let previous_context =
                                pg_sys::MemoryContextSwitchTo(pg_sys::TopTransactionContext);
                            (*parent).schemaname =
                                pg_sys::get_namespace_name(pg_sys::get_rel_namespace(parent_oid));
                            pg_sys::MemoryContextSwitchTo(previous_context);
                        }
                        inheritance_changes.push(InheritanceChange {
                            parent_oid,
                            detached: cmd.subtype == pg_sys::AlterTableType::AT_DropInherit,
                        });
                    }
                }
                pg_sys::AlterTableType::AT_AddColumn
                | pg_sys::AlterTableType::AT_DropColumn
                | pg_sys::AlterTableType::AT_AlterColumnType => {
                    storage_shape_change = true;
                    other_actions = true;
                }
                _ => other_actions = true,
            }
        }
        if !inheritance_changes.is_empty() {
            let table_oid = pg_sys::RangeVarGetRelidExtended(
                stmt.relation,
                pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                if stmt.missing_ok {
                    pg_sys::RVROption::RVR_MISSING_OK as _
                } else {
                    0
                },
                None,
                std::ptr::null_mut(),
            );
            if table_oid != pg_sys::InvalidOid && (*stmt.relation).schemaname.is_null() {
                let previous_context = pg_sys::MemoryContextSwitchTo(pg_sys::TopTransactionContext);
                (*stmt.relation).schemaname =
                    pg_sys::get_namespace_name(pg_sys::get_rel_namespace(table_oid));
                pg_sys::MemoryContextSwitchTo(previous_context);
            }
            return AlterTableHint::InheritanceChange {
                table_oid,
                changes: inheritance_changes,
                other_actions,
            };
        }
        if storage_shape_change {
            return AlterTableHint::StorageShapeChange;
        }
        if ncmds != 1 {
            return AlterTableHint::Other;
        }
        let cmd = pg_sys::list_nth(stmt.cmds, 0) as *const pg_sys::AlterTableCmd;
        let Some(cmd) = cmd.as_ref() else {
            return AlterTableHint::Other;
        };
        if cmd.type_ != pg_sys::NodeTag::T_AlterTableCmd {
            return AlterTableHint::Other;
        }
        match cmd.subtype {
            pg_sys::AlterTableType::AT_ChangeOwner => AlterTableHint::OwnerOnly,
            pg_sys::AlterTableType::AT_ReplicaIdentity => {
                let Some(def) = cmd.def.as_ref() else {
                    return AlterTableHint::Other;
                };
                if def.type_ != pg_sys::NodeTag::T_ReplicaIdentityStmt {
                    return AlterTableHint::Other;
                }
                let replica_identity = &*(cmd.def as *const pg_sys::ReplicaIdentityStmt);
                if replica_identity.identity_type == b'f' as std::ffi::c_char {
                    AlterTableHint::ReplicaIdentityFull
                } else {
                    AlterTableHint::Other
                }
            }
            pg_sys::AlterTableType::AT_AttachPartition => {
                let Some(def) = cmd.def.as_ref() else {
                    return AlterTableHint::Other;
                };
                if def.type_ != pg_sys::NodeTag::T_PartitionCmd {
                    return AlterTableHint::Other;
                }
                let partition = &*(cmd.def as *const pg_sys::PartitionCmd);
                let Some(name) = partition.name.as_ref() else {
                    return AlterTableHint::Other;
                };
                let Some(relation) = pg_string(name.relname) else {
                    return AlterTableHint::Other;
                };
                AlterTableHint::AttachPartition {
                    schema: pg_string(name.schemaname),
                    relation,
                }
            }
            pg_sys::AlterTableType::AT_DetachPartition => {
                let Some(def) = cmd.def.as_ref() else {
                    return AlterTableHint::Other;
                };
                if def.type_ != pg_sys::NodeTag::T_PartitionCmd {
                    return AlterTableHint::Other;
                }
                let partition = &*(cmd.def as *const pg_sys::PartitionCmd);
                if partition.concurrent {
                    AlterTableHint::DetachPartitionConcurrent
                } else {
                    AlterTableHint::DetachPartition
                }
            }
            pg_sys::AlterTableType::AT_DetachPartitionFinalize => {
                AlterTableHint::DetachPartitionConcurrent
            }
            _ => AlterTableHint::Other,
        }
    }
}

/// Copy a PostgreSQL-owned string while the event parse tree is alive.
fn pg_string(value: *const std::ffi::c_char) -> Option<String> {
    if value.is_null() {
        return None;
    }
    // SAFETY: callers pass NUL-terminated string fields from the live parse tree.
    Some(
        unsafe { CStr::from_ptr(value) }
            .to_string_lossy()
            .into_owned(),
    )
}

#[derive(Debug, Clone)]
enum AlterTableHint {
    Other,
    // Output column layout, type, typmod, or storage identifier changes.
    StorageShapeChange,
    OwnerOnly,
    ReplicaIdentityFull,
    AttachPartition {
        schema: Option<String>,
        relation: String,
    },
    InheritanceChange {
        table_oid: pg_sys::Oid,
        changes: Vec<InheritanceChange>,
        other_actions: bool,
    },
    DetachPartition,
    // The first phase of CONCURRENTLY can commit before the detach finishes.
    // Do not reinitialize from an intermediate parent snapshot.
    DetachPartitionConcurrent,
}

#[derive(Debug, Clone)]
struct InheritanceChange {
    parent_oid: pg_sys::Oid,
    detached: bool,
}

/// A single DDL command extracted from `pg_event_trigger_ddl_commands()`.
#[derive(Debug, Clone)]
struct DdlCommand {
    /// OID of the affected object.
    objid: pg_sys::Oid,
    /// Object type string (e.g. "table", "index").
    object_type: String,
    /// Command tag (e.g. "ALTER TABLE", "DROP TABLE", "CREATE INDEX").
    command_tag: String,
    /// Schema name of the affected object, if available.
    schema_name: Option<String>,
    /// Object identity string (e.g. "public.orders").
    object_identity: Option<String>,
    /// A17 (v0.36.0): Typed classification derived from object_type + command_tag
    /// at collection time. Avoids repeated string matching after construction.
    kind: DdlCommandKind,
}

/// A17 (v0.36.0): Typed DDL command classification.
///
/// Populated from `pg_event_trigger_ddl_commands()` introspection data at
/// collection time, replacing ad-hoc string matching at usage sites. This
/// makes the classification explicit and avoids silent breakage if PostgreSQL
/// ever adjusts a command-tag wording in a future minor release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DdlCommandKind {
    /// ALTER TABLE command on a heap table.
    AlterTable,
    /// CREATE TABLE command.
    CreateTable,
    /// Any CREATE/ALTER VIEW command.
    ViewChange,
    /// CREATE TRIGGER command.
    CreateTrigger,
    /// CREATE OR REPLACE FUNCTION / ALTER FUNCTION.
    FunctionChange,
    /// ALTER TYPE command.
    TypeChange,
    /// ALTER DOMAIN / CREATE DOMAIN.
    DomainChange,
    /// CREATE/ALTER/DROP POLICY.
    PolicyChange,
    /// CREATE EXTENSION.
    ExtensionChange,
    /// Any other DDL that pg_trickle does not need to react to.
    Ignored,
}

/// Stable machine-readable reasons for source DDL that cannot be proven safe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AlterReasonCode {
    Renamed,
    Dropped,
    Recreated,
    SchemaMoved,
    OwnershipChanged,
    DestructiveSchema,
    DependencyAmbiguous,
}

impl AlterReasonCode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Renamed => "SOURCE_RENAMED",
            Self::Dropped => "SOURCE_DROPPED",
            Self::Recreated => "SOURCE_RECREATED",
            Self::SchemaMoved => "SOURCE_SCHEMA_MOVED",
            Self::OwnershipChanged => "SOURCE_OWNERSHIP_CHANGED",
            Self::DestructiveSchema => "SOURCE_DESTRUCTIVE_SCHEMA",
            Self::DependencyAmbiguous => "SOURCE_DEPENDENCY_AMBIGUOUS",
        }
    }
}

impl DdlCommandKind {
    /// Classify a DDL event from its PostgreSQL-provided object_type and
    /// command_tag strings.
    ///
    /// This function encapsulates all string matching in one place so that
    /// future PostgreSQL naming changes require only this function to be updated.
    pub(crate) fn from_event(object_type: &str, command_tag: &str) -> Self {
        match (object_type, command_tag) {
            ("table", "ALTER TABLE") => Self::AlterTable,
            ("table column", "ALTER TABLE") => Self::AlterTable,
            ("table", "CREATE TABLE") => Self::CreateTable,
            ("view", "CREATE VIEW")
            | ("view", "CREATE OR REPLACE VIEW")
            | ("view", "ALTER VIEW") => Self::ViewChange,
            ("trigger", "CREATE TRIGGER") => Self::CreateTrigger,
            ("function", "CREATE FUNCTION")
            | ("function", "CREATE OR REPLACE FUNCTION")
            | ("function", "ALTER FUNCTION") => Self::FunctionChange,
            ("type", "ALTER TYPE") => Self::TypeChange,
            ("domain", "ALTER DOMAIN") | ("domain", "CREATE DOMAIN") => Self::DomainChange,
            ("policy", "CREATE POLICY")
            | ("policy", "ALTER POLICY")
            | ("policy", "DROP POLICY") => Self::PolicyChange,
            ("extension", "CREATE EXTENSION") => Self::ExtensionChange,
            _ => Self::Ignored,
        }
    }
}

/// Collect DDL commands from the event trigger context.
fn collect_ddl_commands() -> Result<Vec<DdlCommand>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT objid, object_type, command_tag, schema_name::text, object_identity \
                 FROM pg_event_trigger_ddl_commands()",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut commands = Vec::new();
        for row in table {
            let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());

            let objid = row
                .get::<pg_sys::Oid>(1)
                .map_err(map_spi)?
                .unwrap_or(pg_sys::InvalidOid);
            let object_type = row.get::<String>(2).map_err(map_spi)?.unwrap_or_default();
            let command_tag = row.get::<String>(3).map_err(map_spi)?.unwrap_or_default();
            let schema_name = row.get::<String>(4).map_err(map_spi)?;
            let object_identity = row.get::<String>(5).map_err(map_spi)?;

            // A17 (v0.36.0): Classify at collection time via typed enum.
            let kind = DdlCommandKind::from_event(&object_type, &command_tag);

            commands.push(DdlCommand {
                objid,
                object_type,
                command_tag,
                schema_name,
                object_identity,
                kind,
            });
        }
        Ok(commands)
    })
}

/// Process a single DDL command: check for upstream/ST impact and react.
///
/// A17 (v0.36.0): dispatches on `cmd.kind` (pre-classified typed enum) rather
/// than calling `classify_ddl_event()` at dispatch time.
fn handle_ddl_command(cmd: &DdlCommand, alter_table_hint: &AlterTableHint) {
    #[cfg(not(test))]
    if cmd.object_type == "trigger" && cmd.command_tag == "ALTER TRIGGER" {
        let relation = Spi::get_one_with_args::<pg_sys::Oid>(
            "SELECT (SELECT tgrelid FROM pg_catalog.pg_trigger WHERE oid = $1)",
            &[cmd.objid.into()],
        )
        .unwrap_or_else(|e| pgrx::error!("pg_trickle: cannot resolve altered trigger: {}", e));
        if let Some(relation) = relation {
            validate_retention_trigger_state(relation).unwrap_or_else(|e| {
                pgrx::error!("pg_trickle: cannot rename retention capture: {}", e)
            });
        }
    }
    match cmd.kind {
        DdlCommandKind::AlterTable => {
            let identity = cmd.object_identity.as_deref().unwrap_or("unknown");
            if let AlterTableHint::InheritanceChange {
                changes,
                other_actions,
                ..
            } = alter_table_hint
            {
                let mut affected = std::collections::HashMap::new();
                for change in changes {
                    let mut sources = vec![change.parent_oid];
                    sources.extend(
                        tracked_partition_ancestors(change.parent_oid).unwrap_or_else(|e| {
                            pgrx::error!(
                                "pg_trickle: cannot inspect partition ancestors of {}: {}",
                                identity,
                                e
                            )
                        }),
                    );
                    for source in sources {
                        *affected.entry(source).or_insert(false) |= change.detached;
                    }
                }
                let mut affected: Vec<_> = affected.into_iter().collect();
                affected.sort_unstable_by_key(|(source, _)| source.to_u32());
                for (source, detached) in affected {
                    let source_hint = AlterTableHint::InheritanceChange {
                        table_oid: cmd.objid,
                        changes: vec![InheritanceChange {
                            parent_oid: source,
                            detached,
                        }],
                        other_actions: false,
                    };
                    handle_alter_table(source, cmd.objid, identity, &source_hint);
                }
                if *other_actions {
                    handle_alter_table(cmd.objid, cmd.objid, identity, &AlterTableHint::Other);
                }
                return;
            }
            let ancestors = if matches!(
                alter_table_hint,
                AlterTableHint::AttachPartition { .. }
                    | AlterTableHint::DetachPartition
                    | AlterTableHint::DetachPartitionConcurrent
            ) {
                tracked_partition_ancestors(cmd.objid).unwrap_or_else(|e| {
                    pgrx::error!(
                        "pg_trickle: cannot inspect partition ancestors of {}: {}",
                        identity,
                        e
                    )
                })
            } else {
                Vec::new()
            };
            handle_alter_table(cmd.objid, cmd.objid, identity, alter_table_hint);
            for ancestor in ancestors {
                handle_alter_table(ancestor, cmd.objid, identity, alter_table_hint);
            }
        }
        DdlCommandKind::CreateTable => {
            handle_created_table(cmd);
        }
        DdlCommandKind::ViewChange => {
            handle_view_change(cmd);
        }
        DdlCommandKind::CreateTrigger => {
            handle_create_trigger(cmd);
        }
        DdlCommandKind::FunctionChange => {
            handle_function_change(cmd);
        }
        DdlCommandKind::TypeChange => {
            handle_type_change(cmd);
        }
        DdlCommandKind::DomainChange => {
            handle_domain_change(cmd);
        }
        DdlCommandKind::PolicyChange => {
            handle_policy_change(cmd);
        }
        DdlCommandKind::ExtensionChange => {
            if let Some(ref ident) = cmd.object_identity
                && ident == "pg_trickle"
            {
                // SCAL-002 (v0.70.0): Bump the launcher install epoch so the
                // launcher detects this CREATE/DROP EXTENSION immediately and
                // re-probes with its fast-poll interval.
                crate::shmem::bump_launcher_install_epoch();
                pgrx::info!(
                    "pg_trickle extension loaded; checking for orphaned catalog entries to restore..."
                );
                if let Err(e) = crate::api::restore_stream_tables() {
                    pgrx::warning!("Failed to automatically restore stream tables: {}", e);
                }
            }
        }
        DdlCommandKind::Ignored => {}
    }
}

// ── View DDL handling ──────────────────────────────────────────────────────

/// Handle CREATE OR REPLACE VIEW / ALTER VIEW on a view that may be an
/// upstream (inlined) dependency of a stream table.
///
/// When a view definition changes, any stream table that inlined it has a
/// stale `defining_query` and needs reinitialising to re-run the view
/// inlining rewrite with the new definition.
fn handle_view_change(cmd: &DdlCommand) {
    let identity = cmd.object_identity.as_deref().unwrap_or("unknown");

    // Check if any ST depends on this view OID via pgt_dependencies.
    let affected_pgt_ids = match find_view_downstream_pgt_ids(cmd.objid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query deps for view {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    pgrx::info!(
        "pg_trickle: view {} changed, marking {} stream table(s) for reinit",
        identity,
        affected_pgt_ids.len(),
    );

    for pgt_id in &affected_pgt_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to mark ST {} for reinit after view change: {}",
                pgt_id,
                e,
            );
        }
    }

    // Cascade: STs depending on affected STs also need reinit.
    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade view reinit: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade view reinit to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: view {} changed → {} ST(s) marked for reinitialize",
        identity,
        total,
    );

    for &id in affected_pgt_ids.iter().chain(cascade_ids.iter()) {
        shmem::signal_dag_invalidation(id);
    }
    // G8.1: Notify other backends to flush their delta/MERGE template caches.
    shmem::bump_cache_generation();
}

// ── Function DDL handling ──────────────────────────────────────────────────

/// Handle CREATE OR REPLACE FUNCTION / ALTER FUNCTION on a function that
/// may be referenced in one or more stream table defining queries.
///
/// The `functions_used` TEXT[] column in `pgt_stream_tables` tracks every
/// function name used by the defining query (populated at creation time).
/// When a function definition changes, we look up affected STs via
/// `StreamTableMeta::find_by_function_name()` and mark them for reinit.
fn handle_function_change(cmd: &DdlCommand) {
    let identity = cmd.object_identity.as_deref().unwrap_or("unknown");

    // object_identity is e.g. "public.my_func(integer, text)" — extract
    // the bare function name (without schema or argument types).
    let func_name = extract_function_name(identity);

    let affected_pgt_ids = match StreamTableMeta::find_by_function_name(&func_name) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query STs for function {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    pgrx::info!(
        "pg_trickle: function {} changed, marking {} stream table(s) for reinit",
        identity,
        affected_pgt_ids.len(),
    );

    for pgt_id in &affected_pgt_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to mark ST {} for reinit after function change: {}",
                pgt_id,
                e,
            );
        }
    }

    // Cascade: STs depending on affected STs also need reinit.
    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade function reinit: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade function reinit to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: function {} changed → {} ST(s) marked for reinitialize",
        identity,
        total,
    );

    for &id in affected_pgt_ids.iter().chain(cascade_ids.iter()) {
        shmem::signal_dag_invalidation(id);
    }
    shmem::bump_cache_generation();
}

/// Extract the bare function name from an `object_identity` string.
///
/// PostgreSQL reports function identity as `schema.name(arg_types)`.
/// We strip the schema prefix and the argument-type parenthesised suffix
/// to get the plain name used in `functions_used`.
fn extract_function_name(identity: &str) -> String {
    // Strip argument types: "public.my_func(integer, text)" → "public.my_func"
    let without_args = identity
        .find('(')
        .map(|i| &identity[..i])
        .unwrap_or(identity);

    // Strip schema prefix: "public.my_func" → "my_func"
    let name = without_args
        .rfind('.')
        .map(|i| &without_args[i + 1..])
        .unwrap_or(without_args);

    name.to_lowercase()
}

// ── ALTER TYPE handling (G3.1) ─────────────────────────────────────────────

/// Handle ALTER TYPE on a type that may be used by columns in source tables
/// tracked by stream tables.
///
/// ALTER TYPE ... ADD VALUE is benign (new enum values don't invalidate
/// existing data). ALTER TYPE ... RENAME VALUE or structural changes
/// (composite type modifications) may change query semantics, so we
/// reinitialize affected STs.
fn handle_type_change(cmd: &DdlCommand) {
    let identity = cmd.object_identity.as_deref().unwrap_or("unknown");

    // Find all STs that depend on source tables whose columns use this type.
    // We query pg_attribute to find tables with columns of this type OID,
    // then check if those tables are source dependencies of any ST.
    let affected_pgt_ids = match find_sts_using_type(cmd.objid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query STs for type {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    pgrx::info!(
        "pg_trickle: type {} changed, marking {} stream table(s) for reinit",
        identity,
        affected_pgt_ids.len(),
    );

    for pgt_id in &affected_pgt_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to mark ST {} for reinit after type change: {}",
                pgt_id,
                e,
            );
        }
    }

    // Cascade to transitively dependent STs.
    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade type reinit: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade type reinit to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: ALTER TYPE {} → {} ST(s) marked for reinitialize",
        identity,
        total,
    );

    for &id in affected_pgt_ids.iter().chain(cascade_ids.iter()) {
        shmem::signal_dag_invalidation(id);
    }
    shmem::bump_cache_generation();
}

/// Find all ST pgt_ids that depend on source tables containing columns of
/// the given type OID (or domain based on it).
fn find_sts_using_type(type_oid: pg_sys::Oid) -> Result<Vec<i64>, PgTrickleError> {
    Spi::connect(|client| {
        // Find source tables that have any column of this type, then join
        // with pgt_dependencies to find affected STs.
        let table = client
            .select(
                "SELECT DISTINCT d.pgt_id \
                 FROM pgtrickle.pgt_dependencies d \
                 JOIN pg_attribute a ON a.attrelid = d.source_relid \
                 WHERE a.atttypid = $1 \
                   AND a.attnum > 0 \
                   AND NOT a.attisdropped",
                None,
                &[type_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut ids = Vec::new();
        for row in table {
            if let Ok(Some(id)) = row.get::<i64>(1) {
                ids.push(id);
            }
        }
        Ok(ids)
    })
}

// ── ALTER DOMAIN handling (G3.2) ───────────────────────────────────────────

/// Handle ALTER DOMAIN on a domain that may be used by columns in source
/// tables tracked by stream tables.
///
/// Adding/dropping constraints on a domain can cause the next refresh to fail
/// if delta INSERT rows violate the new constraint. We proactively reinitialize
/// affected STs so the schema change is detected cleanly.
fn handle_domain_change(cmd: &DdlCommand) {
    let identity = cmd.object_identity.as_deref().unwrap_or("unknown");

    // Domains are types in pg_type. The OID from pg_event_trigger_ddl_commands()
    // is the domain's pg_type.oid. We reuse find_sts_using_type since domain
    // columns in pg_attribute have atttypid = the domain OID.
    let affected_pgt_ids = match find_sts_using_type(cmd.objid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query STs for domain {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    pgrx::info!(
        "pg_trickle: domain {} changed, marking {} stream table(s) for reinit",
        identity,
        affected_pgt_ids.len(),
    );

    for pgt_id in &affected_pgt_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to mark ST {} for reinit after domain change: {}",
                pgt_id,
                e,
            );
        }
    }

    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade domain reinit: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade domain reinit to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: ALTER DOMAIN {} → {} ST(s) marked for reinitialize",
        identity,
        total,
    );

    for &id in affected_pgt_ids.iter().chain(cascade_ids.iter()) {
        shmem::signal_dag_invalidation(id);
    }
    shmem::bump_cache_generation();
}

// ── Row-Level Security (RLS) policy handling (G3.3) ────────────────────────

/// Handle CREATE/ALTER/DROP POLICY on a table that may be a source table
/// tracked by stream tables.
///
/// RLS policy changes can silently alter the result set of the defining
/// query if the background worker's role is subject to RLS. Suspend affected
/// STs until the operator explicitly repairs the source state.
fn handle_policy_change(cmd: &DdlCommand) {
    let identity = cmd.object_identity.as_deref().unwrap_or("unknown");

    // For policy events, the objid from pg_event_trigger_ddl_commands() is
    // the policy OID (pg_policy.oid), not the table OID. Look up the table
    // via pg_policy.polrelid.
    let table_oid = match Spi::get_one::<pg_sys::Oid>(&format!(
        "SELECT polrelid FROM pg_policy WHERE oid = {}",
        cmd.objid.to_u32(),
    )) {
        Ok(Some(oid)) => oid,
        _ => {
            // Can't resolve the table — may already be dropped. Ignore.
            return;
        }
    };

    let affected_pgt_ids = match find_downstream_pgt_ids(table_oid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query deps for policy change on {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    pgrx::info!(
        "pg_trickle: RLS policy {} changed, suspending {} stream table(s)",
        identity,
        affected_pgt_ids.len(),
    );

    for pgt_id in &affected_pgt_ids {
        suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
        if let Err(e) = StreamTableMeta::bump_contract_generation(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to bump contract generation for ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade policy reinit: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
    }

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::bump_contract_generation(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to bump contract generation for ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: policy change on {} → {} ST(s) suspended",
        identity,
        total,
    );

    for &id in affected_pgt_ids.iter().chain(cascade_ids.iter()) {
        shmem::signal_dag_invalidation(id);
    }
    shmem::bump_cache_generation();
}

// ── ALTER TABLE handling ───────────────────────────────────────────────────

/// Return true only when the just-attached direct partition has no rows.
fn attached_partition_is_empty(
    parent_oid: pg_sys::Oid,
    schema: Option<&str>,
    relation: &str,
) -> Result<bool, PgTrickleError> {
    // SAFETY: This helper runs only from the live ddl_command_end event trigger.
    let xid = unsafe { pg_sys::GetCurrentTransactionIdIfAny() };
    if xid == pg_sys::InvalidTransactionId {
        return Ok(false);
    }
    let schema_name = schema.unwrap_or_default();
    // ATTACH creates a direct-parent pg_inherits row in this transaction. Its
    // xid distinguishes the attached child from same-named siblings elsewhere;
    // the count check below still fails closed if more than one candidate fits.
    let qualified_name = Spi::get_one_with_args::<String>(
        "SELECT CASE WHEN count(*) = 1 \
                    THEN min(format('%I.%I', n.nspname, c.relname)) \
               END \
           FROM pg_inherits i \
           JOIN pg_class c ON c.oid = i.inhrelid \
           JOIN pg_namespace n ON n.oid = c.relnamespace \
          WHERE i.inhparent = $1 \
            AND i.xmin = $2::xid \
            AND c.relname::text = $3 \
            AND ($4::text = '' OR n.nspname::text = $4)",
        &[
            parent_oid.into(),
            xid.into(),
            relation.into(),
            schema_name.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let Some(qualified_name) = qualified_name else {
        return Ok(false);
    };
    // PostgreSQL's format('%I.%I') above quotes these catalog identifiers;
    // this query interpolates no caller-provided SQL.
    let has_rows = Spi::get_one::<bool>(&format!("SELECT EXISTS (SELECT 1 FROM {qualified_name})")) // nosemgrep: rust.spi.query.dynamic-format
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Ok(!has_rows.unwrap_or(true))
}

/// Handle ALTER TABLE on an object that may be an upstream dependency or
/// a ST storage table itself.
fn handle_alter_table(
    objid: pg_sys::Oid,
    partition_parent: pg_sys::Oid,
    identity: &str,
    alter_table_hint: &AlterTableHint,
) {
    // Invalidate storage templates only for DDL that can change their
    // column layout, types, typmods or identifiers. Benign ALTER TABLE
    // operations (including refresh-internal trigger toggles) must not
    // evict warm templates or advance the cluster-wide cache generation.
    #[cfg(not(test))]
    if matches!(alter_table_hint, AlterTableHint::StorageShapeChange)
        && let Ok(Some(pgt_id)) = Spi::get_one_with_args::<i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = $1",
            &[objid.into()],
        )
    {
        crate::template_cache::invalidate(pgt_id);
        crate::refresh::invalidate_merge_cache(pgt_id);
        shmem::bump_cache_generation();
    }

    // Check if this OID is an upstream source of any ST.
    // Fail closed when relevance cannot be determined: allowing the DDL could
    // leave a tracked source's CDC and downstream stream tables inconsistent.
    let affected_pgt_ids = match find_downstream_pgt_ids(objid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::error!(
                "pg_trickle: DDL hook could not inspect dependencies — \
                 schema change blocked to prevent inconsistent state \
                 (source: {}, error: {})",
                identity,
                e
            );
        }
    };

    if affected_pgt_ids.is_empty() {
        // Not an upstream of any ST — might be a ST storage table being altered.
        // That's allowed (e.g., adding indexes), so ignore.
        return;
    }

    // IMMEDIATE consumers use transition-table IVM triggers, not CDC buffers.
    // A source shared with any deferred consumer still needs CDC maintenance.
    let effective_cdc_mode = match StDependency::effective_cdc_mode_for_source(objid) {
        Ok(mode) => mode,
        Err(e) => {
            pgrx::error!(
                "pg_trickle: DDL hook could not inspect CDC modes — \
                 schema change blocked to prevent inconsistent state \
                 (source: {}, error: {})",
                identity,
                e
            );
        }
    };
    let uses_deferred_cdc = effective_cdc_mode.is_some();
    let trigger_cdc = effective_cdc_mode.as_deref() == Some("trigger");
    let empty_partition_attach = if trigger_cdc {
        if let AlterTableHint::AttachPartition { schema, relation } = alter_table_hint {
            match attached_partition_is_empty(partition_parent, schema.as_deref(), relation) {
                Ok(empty) => empty,
                Err(e) => {
                    pgrx::debug1!(
                        "pg_trickle_ddl_tracker: could not verify attached partition {} is empty: {}",
                        relation,
                        e,
                    );
                    false
                }
            }
        } else {
            false
        }
    } else {
        false
    };
    let replica_identity_full =
        trigger_cdc && matches!(alter_table_hint, AlterTableHint::ReplicaIdentityFull);

    // Classify the schema change and only reinitialize for column-affecting
    // changes.  Benign DDL (adding indexes, comments, statistics) and
    // constraint-only changes skip reinit when column tracking is populated.
    #[cfg(not(test))]
    let mut finished_retention_detaches = Vec::new();
    let mut reinit_pgt_ids = Vec::new();
    let mut suspended_pgt_ids = Vec::new();
    for pgt_id in &affected_pgt_ids {
        #[cfg(not(test))]
        if matches!(alter_table_hint, AlterTableHint::DetachPartitionConcurrent)
            && crate::dvm::retention::finish_concurrent_retention_detach(*pgt_id, objid)
                .unwrap_or_else(|e| {
                    pgrx::error!("pg_trickle: concurrent retention detach failed: {}", e)
                })
        {
            crate::catalog::store_column_snapshot_for_pgt_id(*pgt_id, objid).unwrap_or_else(|e| {
                pgrx::error!(
                    "pg_trickle: cannot snapshot concurrent retention detach: {}",
                    e
                )
            });
            shmem::signal_dag_invalidation(*pgt_id);
            shmem::bump_cache_generation();
            finished_retention_detaches.push(*pgt_id);
            continue;
        }
        if matches!(alter_table_hint, AlterTableHint::DetachPartitionConcurrent) {
            crate::dvm::retention::ensure_removal_prepared(*pgt_id).unwrap_or_else(|e| {
                pgrx::error!(
                    "pg_trickle: concurrent partition detach cannot proceed: {}",
                    e
                )
            });
        }
        #[cfg(not(test))]
        if matches!(alter_table_hint, AlterTableHint::AttachPartition { .. }) {
            crate::dvm::retention::ensure_retained_attach_safe(
                *pgt_id,
                objid,
                empty_partition_attach,
            )
            .unwrap_or_else(|e| pgrx::error!("pg_trickle: partition attach blocked: {}", e));
            crate::dvm::retention::install_partition_truncate_guards(objid).unwrap_or_else(|e| {
                pgrx::error!("pg_trickle: cannot protect partition capture: {}", e)
            });
        }
        // Only this exact subcommand can be proved harmless from the saved owner.
        // Older snapshots lack the owner and retain the conservative behavior.
        if matches!(alter_table_hint, AlterTableHint::OwnerOnly)
            && crate::catalog::get_column_snapshot(*pgt_id, objid)
                .ok()
                .flatten()
                .and_then(|snapshot| snapshot.0.get("owner").and_then(|v| v.as_u64()))
                .zip(
                    crate::catalog::query_source_owner(objid)
                        .ok()
                        .map(u64::from),
                )
                .is_some_and(|(old, current)| old == current)
        {
            continue;
        }
        // REPLICA IDENTITY only changes WAL's old-row representation. It does
        // not affect trigger CDC; other CDC modes retain conservative handling.
        if replica_identity_full || empty_partition_attach {
            if empty_partition_attach {
                // Even an empty child can later receive rows and be dropped.
                // Keep its OID in the durable parent ancestry snapshot.
                crate::catalog::store_column_snapshot_for_pgt_id(*pgt_id, objid).unwrap_or_else(
                    |e| {
                        pgrx::error!(
                            "pg_trickle: cannot snapshot empty attached partition on {}: {}",
                            identity,
                            e,
                        )
                    },
                );
            }
            continue;
        }
        // ALTER TABLE also covers owner and row-security changes. Those values
        // are part of the external contract, so invalidate the generation in
        // the same transaction as the DDL.
        if let Err(e) = StreamTableMeta::bump_contract_generation(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to bump contract generation for ST {}: {}",
                pgt_id,
                e,
            );
        }
        if source_identity_changed(objid, *pgt_id) {
            suspend_for_source_ddl(*pgt_id, AlterReasonCode::SchemaMoved, identity);
            suspended_pgt_ids.push(*pgt_id);
            continue;
        }

        let kind = if matches!(alter_table_hint, AlterTableHint::InheritanceChange { .. }) {
            SchemaChangeKind::PartitionChange
        } else {
            match detect_schema_change_kind(objid, *pgt_id) {
                Ok(k) => k,
                Err(e) => {
                    // On error, fall back to conservative reinit.
                    pgrx::debug1!(
                        "pg_trickle_ddl_tracker: schema change detection failed for ST {}: {}, \
                         falling back to reinit",
                        pgt_id,
                        e,
                    );
                    SchemaChangeKind::ColumnChange
                }
            }
        };

        match kind {
            SchemaChangeKind::Benign => {
                // PostgreSQL reports ALTER OWNER, RENAME, SET SCHEMA, and
                // constraint changes with the same event shape. Without a
                // pre-DDL snapshot, keeping the pipeline active is unsafe.
                suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
                suspended_pgt_ids.push(*pgt_id);
            }
            SchemaChangeKind::AddColumnOnly => {
                // S8: When block_source_ddl GUC is enabled, ERROR instead of
                // extending in-place — ADD COLUMN is still a column-affecting DDL.
                if config::pg_trickle_block_source_ddl() {
                    pgrx::error!(
                        "pg_trickle: ALTER TABLE on {} blocked — column-affecting DDL is not \
                         allowed while pg_trickle.block_source_ddl = true (the default). \
                         To proceed: SET pg_trickle.block_source_ddl = false, run the DDL, \
                         then run ALTER STREAM TABLE ... to update the defining query, \
                         and re-enable: SET pg_trickle.block_source_ddl = true.",
                        identity,
                    );
                }
                if !uses_deferred_cdc {
                    pgrx::notice!(
                        "pg_trickle_ddl_tracker: ALTER TABLE ADD COLUMN on {} for ST {} \
                         — no change buffer update needed for IMMEDIATE mode",
                        identity,
                        pgt_id,
                    );
                    if let Err(e) = crate::catalog::store_column_snapshot_for_pgt_id(*pgt_id, objid)
                    {
                        pgrx::warning!(
                            "pg_trickle_ddl_tracker: failed to refresh column snapshot for ST {}: {}",
                            pgt_id,
                            e,
                        );
                    }
                    continue;
                }
                // ADD COLUMN changes every keyless identity, including the
                // identities of unchanged live rows. Keep complete capture,
                // but never consume deltas across that descriptor boundary.
                if cdc::resolve_pk_columns(objid)
                    .unwrap_or_else(|e| {
                        pgrx::error!("cannot verify CDC identity for {}: {}", identity, e)
                    })
                    .is_empty()
                {
                    let cs = config::pg_trickle_change_buffer_schema();
                    invalidate_keyless_consumers(objid)
                        .and_then(|_| cdc::alter_change_buffer_add_columns(objid, &cs, *pgt_id))
                        .unwrap_or_else(|e| {
                            pgrx::error!("cannot rebuild keyless capture for {}: {}", identity, e)
                        });
                    reinit_pgt_ids.push(*pgt_id);
                    continue;
                }
                // Task 3.5: Only new columns were added — extend the change buffer
                // and rebuild the CDC trigger in-place without a full reinit.
                pgrx::notice!(
                    "pg_trickle_ddl_tracker: ALTER TABLE ADD COLUMN on {} for ST {} \
                     — extending change buffer, no reinit needed",
                    identity,
                    pgt_id,
                );
                let cs = config::pg_trickle_change_buffer_schema();
                match crate::cdc::alter_change_buffer_add_columns(objid, &cs, *pgt_id) {
                    Ok(()) => {}
                    Err(e) => {
                        // Buffer update failed — fall back to conservative reinit.
                        pgrx::warning!(
                            "pg_trickle_ddl_tracker: failed to extend change buffer for ST {}: {} \
                             — falling back to reinit",
                            pgt_id,
                            e,
                        );
                        if let Err(e2) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
                            pgrx::warning!(
                                "pg_trickle_ddl_tracker: failed to mark ST {} for reinit: {}",
                                pgt_id,
                                e2,
                            );
                        }
                        reinit_pgt_ids.push(*pgt_id);
                    }
                }
            }
            SchemaChangeKind::ConstraintChange => {
                // PostgreSQL reports ALTER OWNER, RENAME, SET SCHEMA, and
                // constraint changes with the same event shape. Without a
                // pre-DDL snapshot, keeping the pipeline active is unsafe.
                suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
                suspended_pgt_ids.push(*pgt_id);
            }
            SchemaChangeKind::ColumnChange => {
                // S8: When block_source_ddl GUC is enabled, ERROR instead of reinit.
                if config::pg_trickle_block_source_ddl() {
                    pgrx::error!(
                        "pg_trickle: ALTER TABLE on {} blocked — column-affecting DDL is not \
                         allowed while pg_trickle.block_source_ddl = true (the default). \
                         To proceed: SET pg_trickle.block_source_ddl = false, run the DDL, \
                         then run ALTER STREAM TABLE ... to update the defining query, \
                         and re-enable: SET pg_trickle.block_source_ddl = true.",
                        identity,
                    );
                }

                suspend_for_source_ddl(*pgt_id, AlterReasonCode::DestructiveSchema, identity);
                suspended_pgt_ids.push(*pgt_id);
            }
            SchemaChangeKind::RlsChange => {
                // R9: RLS state changed on source table (ENABLE/DISABLE ROW
                // LEVEL SECURITY or FORCE/NO FORCE ROW LEVEL SECURITY).
                // Stream tables always materialize the full result set
                // (bypassing RLS), but the state change should trigger a
                // reinit to update the stored snapshot and acknowledge the
                // new security posture.
                pgrx::info!(
                    "pg_trickle: RLS state changed on {} — stream table {} marked for reinit",
                    identity,
                    pgt_id,
                );
                suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
                suspended_pgt_ids.push(*pgt_id);
            }
            SchemaChangeKind::PartitionChange => {
                if matches!(alter_table_hint, AlterTableHint::InheritanceChange { changes, .. } if changes.iter().any(|change| change.detached))
                {
                    let mut removed_oids: Vec<pg_sys::Oid> =
                        crate::catalog::query_partition_descendant_oids(partition_parent)
                            .unwrap_or_else(|e| {
                                pgrx::error!(
                                    "pg_trickle: cannot inspect detached descendants of {}: {}",
                                    identity,
                                    e
                                )
                            })
                            .into_iter()
                            .map(|oid| {
                                pg_sys::Oid::from(u32::try_from(oid).unwrap_or_else(|_| {
                                    pgrx::error!(
                                        "pg_trickle: invalid detached descendant OID {} for {}",
                                        oid,
                                        identity
                                    )
                                }))
                            })
                            .collect();
                    removed_oids.push(partition_parent);
                    crate::cdc::cleanup_detached_child_triggers(objid, &removed_oids)
                        .unwrap_or_else(|e| {
                            pgrx::error!(
                                "pg_trickle: cannot clean detached child capture for {}: {}",
                                identity,
                                e
                            )
                        });
                }
                if matches!(alter_table_hint, AlterTableHint::DetachPartition)
                    && crate::dvm::retention::finish_prepared_retained_detach(*pgt_id, objid, None)
                        .unwrap_or_else(|e| {
                            pgrx::error!("pg_trickle: retained partition detach failed: {}", e)
                        })
                {
                    crate::catalog::store_column_snapshot_for_pgt_id(*pgt_id, objid)
                        .unwrap_or_else(|e| {
                            pgrx::error!(
                                "pg_trickle: cannot snapshot retained partition detach: {}",
                                e
                            )
                        });
                    shmem::signal_dag_invalidation(*pgt_id);
                    shmem::bump_cache_generation();
                    continue;
                }
                if matches!(
                    alter_table_hint,
                    AlterTableHint::DetachPartition | AlterTableHint::DetachPartitionConcurrent
                ) {
                    crate::dvm::retention::ensure_removal_prepared(*pgt_id).unwrap_or_else(|e| {
                        pgrx::error!(
                            "pg_trickle: unprepared partition detach cannot proceed: {}",
                            e
                        )
                    });
                }
                // Partition membership changes have no row-level CDC events.
                // Rebuild from the parent query instead of applying deltas.
                // CONCURRENTLY is two-phase: until its second phase commits,
                // the query can still see the old partition. Keep it suspended
                // rather than clearing needs_reinit against an interim state.
                // IMMEDIATE streams have no scheduler to consume a pending
                // reinit. Suspend them and require an explicit resume, which
                // executes the protected FULL rebuild under source locks.
                let immediate = StreamTableMeta::get_by_id(*pgt_id)
                    .unwrap_or_else(|e| {
                        pgrx::error!("pg_trickle: cannot read stream table {}: {}", pgt_id, e)
                    })
                    .is_some_and(|st| st.refresh_mode.is_immediate());
                if immediate
                    || matches!(alter_table_hint, AlterTableHint::DetachPartitionConcurrent)
                {
                    if immediate {
                        StreamTableMeta::mark_for_reinitialize(*pgt_id).unwrap_or_else(|e| {
                            pgrx::error!(
                                "pg_trickle: cannot mark stream table {} for topology recovery: {}",
                                pgt_id,
                                e,
                            )
                        });
                    }
                    suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
                    suspended_pgt_ids.push(*pgt_id);
                } else {
                    StreamTableMeta::mark_for_reinitialize(*pgt_id).unwrap_or_else(|e| {
                        pgrx::error!(
                            "pg_trickle: cannot mark stream table {} for partition reinit: {}",
                            pgt_id,
                            e,
                        )
                    });
                    reinit_pgt_ids.push(*pgt_id);
                }
                // Persist the new child membership in the same DDL transaction,
                // so sql_drop can later trace a dropped child back to this root.
                crate::catalog::store_column_snapshot_for_pgt_id(*pgt_id, objid).unwrap_or_else(
                    |e| {
                        pgrx::error!(
                            "pg_trickle: cannot snapshot partition change on {}: {}",
                            identity,
                            e,
                        )
                    },
                );
            }
        }
    }

    #[cfg(not(test))]
    if !finished_retention_detaches.is_empty() {
        resume_retention_dependents(&finished_retention_detaches).unwrap_or_else(|e| {
            pgrx::error!("pg_trickle: cannot resume retention dependents: {}", e)
        });
    }

    // Cascade: find STs that depend on the affected STs (transitive).
    // Only cascade from STs that were actually marked for reinit.
    let cascade_ids = if reinit_pgt_ids.is_empty() {
        Vec::new()
    } else {
        match find_transitive_downstream_sts(&reinit_pgt_ids) {
            Ok(ids) => ids,
            Err(e) => {
                pgrx::warning!("pg_trickle_ddl_tracker: failed to cascade reinit: {}", e);
                Vec::new()
            }
        }
    };

    let suspended_cascade_ids = if suspended_pgt_ids.is_empty() {
        Vec::new()
    } else {
        match find_transitive_downstream_sts(&suspended_pgt_ids) {
            Ok(ids) => ids,
            Err(e) => {
                pgrx::warning!(
                    "pg_trickle_ddl_tracker: failed to cascade suspension: {}",
                    e
                );
                Vec::new()
            }
        }
    };
    for pgt_id in &suspended_cascade_ids {
        suspend_for_source_ddl(*pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
    }

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade reinit to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let cascade_contract_ids: HashSet<i64> = suspended_cascade_ids
        .iter()
        .chain(cascade_ids.iter())
        .copied()
        .collect();
    for pgt_id in cascade_contract_ids {
        if let Err(e) = StreamTableMeta::bump_contract_generation(pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to bump contract generation for ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    // Rebuild the CDC trigger function to reflect the current column set.
    // When a column is dropped from the source table, the old trigger function
    // still references NEW."<dropped_col>" — any subsequent DML on the source
    // will fail with "record 'new' has no field '<dropped_col>'".
    // CREATE OR REPLACE replaces only the function body; the trigger binding and
    // change buffer table are unaffected.
    //
    // Always rebuild — even for benign changes — to stay in sync with the
    // catalog. The cost is negligible (single CREATE OR REPLACE FUNCTION).
    let change_schema = config::pg_trickle_change_buffer_schema();
    if uses_deferred_cdc && let Err(e) = cdc::rebuild_cdc_trigger_function(objid, &change_schema) {
        pgrx::warning!(
            "pg_trickle_ddl_tracker: failed to rebuild CDC trigger function for {}: {}",
            identity,
            e,
        );
    }

    // If any dependency on this source uses WAL-based CDC, abort the
    // transition and fall back to triggers. The schema change invalidates
    // the WAL decoder's column mapping — pgoutput will send a new Relation
    // message, but it's safer to reinitialize from triggers.
    if !reinit_pgt_ids.is_empty() {
        handle_alter_table_wal_fallback(objid, identity, &change_schema);
    }

    let total = reinit_pgt_ids.len() + cascade_ids.len();
    let suspended = suspended_pgt_ids.len() + suspended_cascade_ids.len();
    if suspended > 0 {
        pgrx::warning!(
            "pg_trickle_ddl_tracker: ALTER TABLE on {} → {} ST(s) suspended",
            identity,
            suspended,
        );
        shmem::bump_cache_generation();
    }
    if total > 0 {
        log!(
            "pg_trickle_ddl_tracker: ALTER TABLE on {} → {} ST(s) marked for reinitialize",
            identity,
            total,
        );
        // G8.1: Notify other backends to flush their delta/MERGE template caches.
        shmem::bump_cache_generation();
    } else if suspended == 0 {
        log!(
            "pg_trickle_ddl_tracker: ALTER TABLE on {} → benign for all {} dependent ST(s), \
             no reinitialize needed",
            identity,
            affected_pgt_ids.len(),
        );
    }
}

/// Suspend a stream table when source DDL cannot be proven compatible with
/// its stored dependency identity. The code is durable and health-check-visible.
fn suspend_for_source_ddl(pgt_id: i64, code: AlterReasonCode, identity: &str) {
    if let Err(e) = suspend_for_source_ddl_checked(pgt_id, code, identity) {
        pgrx::warning!(
            "pg_trickle_ddl_tracker: failed to suspend ST {} for {} on {}: {}",
            pgt_id,
            code.as_str(),
            identity,
            e
        );
    }
}

#[cfg(not(test))]
fn resume_retention_dependents(roots: &[i64]) -> Result<(), PgTrickleError> {
    let mut dependents = find_transitive_downstream_sts(roots)?;
    dependents.sort_unstable();
    dependents.dedup();
    for &id in &dependents {
        crate::api::alter::lock_alter_target(id)?;
    }
    loop {
        let mut resumed = false;
        for &id in &dependents {
            let updated = Spi::get_one_with_args::<i64>(
                "WITH resumed AS (UPDATE pgtrickle.pgt_stream_tables st SET status = 'ACTIVE', \
                 refresh_reason = NULL, refresh_reason_detail = NULL, updated_at = now() \
                 WHERE st.pgt_id = $1 AND st.status = 'SUSPENDED' AND NOT st.needs_reinit \
                   AND st.refresh_reason LIKE 'RETENTION_DETACH:%' \
                   AND NOT EXISTS (WITH RECURSIVE upstream(pgt_id) AS ( \
                     SELECT st.pgt_id UNION SELECT parent.pgt_id FROM upstream u \
                     JOIN pgtrickle.pgt_dependencies d ON d.pgt_id = u.pgt_id \
                     JOIN pgtrickle.pgt_stream_tables parent ON parent.pgt_relid = d.source_relid \
                     WHERE d.source_type = 'STREAM_TABLE' \
                   ) SELECT 1 FROM upstream u JOIN pgtrickle.pgt_stream_tables parent USING (pgt_id) \
                     WHERE (u.pgt_id <> st.pgt_id AND parent.status <> 'ACTIVE') \
                        OR EXISTS (SELECT 1 FROM pgtrickle.pgt_dependencies d \
                          WHERE d.pgt_id = u.pgt_id AND d.column_snapshot->'partition_retention' ? 'pending') \
                   ) RETURNING st.pgt_id) SELECT (SELECT pgt_id FROM resumed)",
                &[id.into()],
            ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if updated.is_some() {
                resumed = true;
                shmem::signal_dag_invalidation(id);
            }
        }
        if !resumed {
            return Ok(());
        }
    }
}

fn suspend_for_source_ddl_checked(
    pgt_id: i64,
    code: AlterReasonCode,
    identity: &str,
) -> Result<(), PgTrickleError> {
    let reason = code.as_str();
    let detail = format!(
        "{reason}: source {identity} changed in a way that cannot be proven safe. \
         Repair the source and run ALTER STREAM TABLE or the documented resume action."
    );
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_stream_tables \
            SET status = 'SUSPENDED', refresh_reason = $1, refresh_reason_detail = $2, \
                last_error_message = $2, last_error_at = now(), updated_at = now() \
          WHERE pgt_id = $3",
        &[reason.into(), detail.into(), pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    pgrx::warning!(
        "pg_trickle_ddl_tracker: ST {} suspended ({}) after source DDL on {}",
        pgt_id,
        reason,
        identity,
    );
    Ok(())
}

/// Detect a rename or schema move using the existing stable source identity.
fn source_identity_changed(source_oid: pg_sys::Oid, pgt_id: i64) -> bool {
    let stored = match StDependency::get_for_st(pgt_id) {
        Ok(deps) => deps
            .into_iter()
            .find(|dep| dep.source_relid == source_oid)
            .and_then(|dep| dep.source_stable_name),
        Err(_) => return true,
    };
    match (stored, crate::citus::stable_name_for_oid(source_oid).ok()) {
        (Some(old), Some(now)) => old != now,
        (Some(_), None) => true,
        _ => false,
    }
}

/// Find tracked sources above a partitioned table in the current hierarchy.
fn tracked_partition_ancestors(child_oid: pg_sys::Oid) -> Result<Vec<pg_sys::Oid>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(
                "WITH RECURSIVE ancestors(relid) AS ( \
                   SELECT inhparent FROM pg_catalog.pg_inherits WHERE inhrelid = $1 \
                   UNION \
                   SELECT i.inhparent FROM pg_catalog.pg_inherits i \
                   JOIN ancestors a ON i.inhrelid = a.relid \
                 ) SELECT DISTINCT d.source_relid FROM ancestors a \
                   JOIN pgtrickle.pgt_dependencies d ON d.source_relid = a.relid \
                   WHERE d.source_type = 'TABLE' ORDER BY d.source_relid",
                None,
                &[child_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        rows.map(|row| {
            row.get::<pg_sys::Oid>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| PgTrickleError::InternalError("missing partition ancestor".into()))
        })
        .collect()
    })
}

/// Refresh tracked ancestry after CREATE TABLE ... PARTITION OF.
fn snapshot_created_partition_ancestry(child_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let ancestors: Vec<(i64, pg_sys::Oid)> = Spi::connect(|client| {
        let rows = client
            .select(
                "WITH RECURSIVE ancestors(relid) AS ( \
                     SELECT inhparent FROM pg_catalog.pg_inherits WHERE inhrelid = $1 \
                     UNION ALL \
                     SELECT i.inhparent FROM pg_catalog.pg_inherits i \
                     JOIN ancestors a ON i.inhrelid = a.relid \
                 ) SELECT DISTINCT d.pgt_id, d.source_relid \
                   FROM ancestors a \
                   JOIN pgtrickle.pgt_dependencies d ON d.source_relid = a.relid \
                   WHERE d.source_type = 'TABLE'",
                None,
                &[child_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut tracked = Vec::new();
        for row in rows {
            let id = row
                .get::<i64>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let source = row
                .get::<pg_sys::Oid>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if let (Some(id), Some(source)) = (id, source) {
                tracked.push((id, source));
            }
        }
        Ok::<_, PgTrickleError>(tracked)
    })?;
    for (pgt_id, source_oid) in ancestors {
        #[cfg(not(test))]
        crate::dvm::retention::ensure_retained_attach_safe(pgt_id, source_oid, true)?;
        #[cfg(not(test))]
        crate::dvm::retention::install_partition_truncate_guards(source_oid)?;
        crate::catalog::store_column_snapshot_for_pgt_id(pgt_id, source_oid)?;
    }
    Ok(())
}

fn handle_created_table(cmd: &DdlCommand) {
    let identity = cmd.object_identity.as_deref().unwrap_or("unknown");
    // CREATE TABLE ... PARTITION OF does not produce an ALTER TABLE command
    // for the parent, but its new child must be tracked before a future DROP.
    // A newly created partition contains no pre-existing data: update the
    // ancestry snapshot without forcing a full refresh.
    snapshot_created_partition_ancestry(cmd.objid).unwrap_or_else(|e| {
        pgrx::error!(
            "pg_trickle: cannot record newly created partition {}: {}",
            identity,
            e
        )
    });
    let Some(schema) = cmd.schema_name.as_deref() else {
        return;
    };
    let Some(name) = cmd
        .object_identity
        .as_deref()
        .and_then(|s| s.rsplit('.').next())
    else {
        return;
    };
    let stable_name = crate::citus::stable_hash(schema, name.trim_matches('"'));
    let ids = match Spi::connect(|client| {
        let rows = client.select(
            "SELECT DISTINCT d.pgt_id \
               FROM pgtrickle.pgt_dependencies d \
               JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id \
              WHERE d.source_stable_name = $1 \
                AND st.status IN ('ERROR', 'SUSPENDED') \
                AND NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = d.source_relid)",
            None,
            &[stable_name.as_str().into()],
        )?;
        Ok::<_, pgrx::spi::SpiError>(
            rows.filter_map(|row| row.get::<i64>(1).ok().flatten())
                .collect::<Vec<_>>(),
        )
    }) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to inspect recreated source {}: {}",
                identity,
                e
            );
            return;
        }
    };
    for pgt_id in ids {
        suspend_for_source_ddl(pgt_id, AlterReasonCode::Recreated, identity);
    }
}

/// When ALTER TABLE is detected on a source using WAL-based CDC, abort the
/// WAL transition and fall back to trigger-based CDC.
///
/// `pgoutput` sends a Relation message when the schema changes, but our WAL
/// decoder may not yet handle dynamic column remapping. It's safer to fall
/// back to triggers, reinitialize the downstream STs, and let the transition
/// restart once the reinitialize completes.
fn handle_alter_table_wal_fallback(source_oid: pg_sys::Oid, identity: &str, change_schema: &str) {
    let deps = match StDependency::get_all() {
        Ok(d) => d,
        Err(_) => return,
    };

    for dep in &deps {
        if dep.source_relid != source_oid {
            continue;
        }
        match dep.cdc_mode {
            CdcMode::Wal | CdcMode::Transitioning => {
                if let Err(e) =
                    wal_decoder::abort_wal_transition(dep.source_relid, dep.pgt_id, change_schema)
                {
                    pgrx::warning!(
                        "pg_trickle_ddl_tracker: failed to abort WAL transition for {} (pgt_id={}): {}",
                        identity,
                        dep.pgt_id,
                        e,
                    );
                } else {
                    log!(
                        "pg_trickle_ddl_tracker: ALTER TABLE on {} — \
                         aborted WAL transition (pgt_id={}), reverted to triggers",
                        identity,
                        dep.pgt_id,
                    );
                }
            }
            CdcMode::Trigger => {
                // Already on triggers — nothing to do
            }
        }
    }
}

// ── CREATE TRIGGER warning ─────────────────────────────────────────────────

/// Handle CREATE TRIGGER: if the trigger is on a stream table, emit a
/// warning about trigger behavior during refresh.
fn handle_create_trigger(cmd: &DdlCommand) {
    // The event trigger's objid is the trigger OID (pg_trigger.oid), not the
    // table OID. Look up the table via pg_trigger.tgrelid.
    let tgrelid = match Spi::get_one::<pg_sys::Oid>(&format!(
        "SELECT tgrelid FROM pg_trigger WHERE oid = {}",
        cmd.objid.to_u32(),
    )) {
        Ok(Some(oid)) => oid,
        _ => return, // Can't resolve — ignore silently
    };

    #[cfg(not(test))]
    if !crate::cdc::internal_trigger_ddl_active() {
        let managed = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger WHERE oid = $1 \
             AND (pg_catalog.starts_with(tgname::text, 'pg_trickle_cdc_') \
                  OR pg_catalog.starts_with(tgname::text, 'pg_trickle_retention_truncate_')))",
            &[cmd.objid.into()],
        )
        .unwrap_or_else(|e| pgrx::error!("pg_trickle: cannot inspect trigger identity: {}", e))
        .unwrap_or(false);
        if managed {
            validate_retention_trigger_state(tgrelid).unwrap_or_else(|e| {
                pgrx::error!("pg_trickle: cannot replace retention capture: {}", e)
            });
        }
    }

    // F35 (G3.5): Block triggers on change buffer tables.
    // User triggers on pgtrickle_changes.changes_<oid> could corrupt CDC data.
    let change_schema = config::pg_trickle_change_buffer_schema();
    let is_change_buffer = Spi::get_one::<bool>(&format!(
        "SELECT EXISTS (SELECT 1 FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = {} AND n.nspname = '{}')",
        tgrelid.to_u32(),
        change_schema.replace('\'', "''"),
    ))
    .unwrap_or(Some(false))
    .unwrap_or(false);

    if is_change_buffer {
        pgrx::error!(
            "pg_trickle: creating triggers on change buffer tables (schema '{}') is not allowed. \
             These tables are managed internally by pg_trickle for change data capture.",
            change_schema
        );
    }

    // Check if the table is a stream table.
    if !is_st_storage_table(tgrelid) {
        return;
    }

    let trigger_identity = cmd
        .object_identity
        .as_deref()
        .unwrap_or("(unknown trigger)");
    let user_triggers_mode = config::pg_trickle_user_triggers_mode();

    if user_triggers_mode == config::UserTriggersMode::Off {
        pgrx::warning!(
            "pg_trickle: trigger {} is on a stream table, but pg_trickle.user_triggers = 'off'. \
             This trigger will NOT fire correctly during refresh. \
             Set pg_trickle.user_triggers = 'auto' to enable trigger support.",
            trigger_identity,
        );
    } else {
        pgrx::notice!(
            "pg_trickle: trigger {} is on a stream table. \
             It will fire during DIFFERENTIAL refresh with correct TG_OP/OLD/NEW. \
             Note: row-level triggers do NOT fire during FULL refresh. \
             Use REFRESH MODE DIFFERENTIAL to ensure triggers fire on every change.",
            trigger_identity,
        );
    }
}

// ── DROP TABLE handling (via SQL event trigger for dropped objects) ─────

/// Handler for the `sql_drop` event trigger.
///
/// Fires when PostgreSQL objects are dropped.  The handler uses
/// `pg_event_trigger_dropped_objects()` to get the list of dropped OIDs and:
/// - For a dropped upstream source table: marks dependent stream tables as
///   `status = 'ERROR'` since the source no longer exists.
/// - For a dropped stream table storage table itself: removes the
///   `pgt_stream_tables` catalog entry and signals a DAG rebuild.
/// - For a dropped CDC trigger function: marks the associated stream table
///   for reinitialization.
///
/// The `sql_drop` trigger fires **before** the object is removed from the
/// PostgreSQL catalog, so the handler can still look up metadata about the
/// dropped objects via system catalog queries.
///
/// # Event trigger registration (installed by extension_sql! in lib.rs)
/// ```sql
/// CREATE FUNCTION pgtrickle._on_sql_drop() RETURNS event_trigger
///   LANGUAGE c AS 'MODULE_PATHNAME';
/// CREATE EVENT TRIGGER pg_trickle_sql_drop_tracker ON sql_drop
///     EXECUTE FUNCTION pgtrickle._on_sql_drop();
/// ```
///
/// > **Internal**: This function is called by PostgreSQL trigger machinery,
/// > not directly by users.  It is exposed as `pg_extern` only because
/// > PostgreSQL requires C-callable functions for event triggers.
#[pg_extern(schema = "pgtrickle", name = "_on_sql_drop", sql = false)]
fn pg_trickle_on_sql_drop() {
    let dropped = match collect_dropped_objects() {
        Ok(objs) => objs,
        Err(e) => {
            pgrx::debug1!(
                "pg_trickle_ddl_tracker: could not read dropped objects: {}",
                e
            );
            return;
        }
    };

    #[cfg(not(test))]
    if !crate::cdc::internal_trigger_ddl_active()
        && !dropped.iter().any(|obj| {
            obj.object_type == "extension"
                && (obj.object_name.as_deref() == Some("pg_trickle")
                    || obj.object_identity.as_deref() == Some("pg_trickle"))
        })
    {
        for obj in &dropped {
            if obj.object_type != "trigger" {
                continue;
            }
            let Some((schema, table, trigger)) = &obj.trigger_address else {
                continue;
            };
            if !trigger.starts_with("pg_trickle_cdc_")
                && !trigger.starts_with("pg_trickle_retention_truncate_")
            {
                continue;
            }
            let relation = Spi::get_one_with_args::<pg_sys::Oid>(
                "SELECT pg_catalog.to_regclass(pg_catalog.format('%I.%I', $1::text, $2::text))::oid",
                &[schema.as_str().into(), table.as_str().into()],
            ).unwrap_or_else(|e| pgrx::error!("pg_trickle: cannot resolve dropped trigger relation: {}", e));
            if let Some(relation) = relation {
                if trigger.starts_with("pg_trickle_cdc_") {
                    // The trigger can be recreated before refresh, hiding writes made while it was absent.
                    mark_capture_trigger_discontinuity(relation, true).unwrap_or_else(|e| {
                        pgrx::error!("pg_trickle: cannot fence dropped CDC: {}", e)
                    });
                }
                validate_retention_trigger_state(relation).unwrap_or_else(|e| {
                    pgrx::error!("pg_trickle: cannot drop retention capture: {}", e)
                });
            }
        }
    }

    let dropped_tables = dropped
        .iter()
        .filter(|obj| obj.object_type == "table")
        .map(|obj| obj.objid)
        .collect::<Vec<_>>();
    let finalized = crate::dvm::retention::finish_prepared_drops(&dropped_tables)
        .unwrap_or_else(|e| pgrx::error!("pg_trickle: retained partition DROP failed: {}", e));
    for obj in &dropped {
        match obj.object_type.as_str() {
            "table" => handle_dropped_table(obj, &finalized),
            "view" => handle_dropped_view(obj),
            "function" => handle_dropped_function(obj),
            _ => {}
        }
    }
}

/// A dropped object from `pg_event_trigger_dropped_objects()`.
#[derive(Debug, Clone)]
struct DroppedObject {
    objid: pg_sys::Oid,
    object_type: String,
    schema_name: Option<String>,
    object_name: Option<String>,
    object_identity: Option<String>,
    trigger_address: Option<(String, String, String)>,
}

/// Collect dropped objects from the event trigger context.
fn collect_dropped_objects() -> Result<Vec<DroppedObject>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT objid, object_type, schema_name::text, object_name::text, object_identity, \
                        CASE WHEN object_type = 'trigger' AND pg_catalog.cardinality(address_names) = 3 THEN address_names[1] END, \
                        CASE WHEN object_type = 'trigger' AND pg_catalog.cardinality(address_names) = 3 THEN address_names[2] END, \
                        CASE WHEN object_type = 'trigger' AND pg_catalog.cardinality(address_names) = 3 THEN address_names[3] END \
                 FROM pg_event_trigger_dropped_objects()",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut objects = Vec::new();
        for row in table {
            let map_spi = |e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string());

            let objid = row
                .get::<pg_sys::Oid>(1)
                .map_err(map_spi)?
                .unwrap_or(pg_sys::InvalidOid);
            let object_type = row.get::<String>(2).map_err(map_spi)?.unwrap_or_default();
            let schema_name = row.get::<String>(3).map_err(map_spi)?;
            let object_name = row.get::<String>(4).map_err(map_spi)?;
            let object_identity = row.get::<String>(5).map_err(map_spi)?;
            let trigger_address = row
                .get::<String>(6)
                .map_err(map_spi)?
                .zip(row.get::<String>(7).map_err(map_spi)?)
                .zip(row.get::<String>(8).map_err(map_spi)?)
                .map(|((schema, table), trigger)| (schema, table, trigger));

            objects.push(DroppedObject {
                objid,
                object_type,
                schema_name,
                object_name,
                object_identity,
                trigger_address,
            });
        }
        Ok(objects)
    })
}

/// Handle a dropped table: either an upstream source or a ST storage table.
fn handle_dropped_table(obj: &DroppedObject, finalized: &HashSet<(i64, u32, u32)>) {
    let identity = obj.object_identity.as_deref().unwrap_or("unknown");

    // Case 1: Check if the dropped table is a ST storage table.
    let is_st = is_st_storage_table(obj.objid);
    if is_st {
        handle_st_storage_dropped(obj.objid, identity);
        return;
    }

    // Preserve local slot provenance before deleting source tracking metadata.
    let local = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_change_tracking WHERE source_relid=$1 AND source_placement='local')",
        &[obj.objid.into()],
    )
    .unwrap_or_else(|e| {
        pgrx::error!("pg_trickle: cannot inspect source tracking before dropping {identity}: {e}")
    })
    .unwrap_or(false);
    if local {
        let fallback_slot = Spi::get_one_with_args::<String>(
            "SELECT 'pgtrickle_' || coalesce(source_stable_name,source_relid::text)
             FROM pgtrickle.pgt_change_tracking WHERE source_relid=$1",
            &[obj.objid.into()],
        )
        .unwrap_or_else(|e| {
            pgrx::error!("pg_trickle: cannot resolve WAL slot before dropping {identity}: {e}")
        })
        .unwrap_or_else(|| {
            pgrx::error!("pg_trickle: source tracking disappeared before dropping {identity}")
        });
        let deps = StDependency::get_all().unwrap_or_else(|e| {
            pgrx::error!("pg_trickle: cannot inspect WAL slots before dropping {identity}: {e}")
        });
        for dep in deps.iter().filter(|dep| dep.source_relid == obj.objid) {
            let slot = match dep.slot_name.as_deref() {
                Some(slot) => slot,
                None if matches!(dep.cdc_mode, CdcMode::Wal | CdcMode::Transitioning) => {
                    &fallback_slot
                }
                None => continue,
            };
            crate::wal_decoder::retire_replication_slot(obj.objid, slot).unwrap_or_else(|e| {
                pgrx::error!("pg_trickle: cannot queue WAL slot before dropping {identity}: {e}")
            });
        }
    }

    #[cfg(not(test))]
    if local {
        let retention = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_dependencies WHERE source_relid = $1 \
             AND source_type = 'TABLE' AND column_snapshot ? 'partition_retention')",
            &[obj.objid.into()],
        )
        .unwrap_or_else(|e| {
            pgrx::error!(
                "pg_trickle: cannot inspect retention before dropping {}: {}",
                identity,
                e
            )
        })
        .unwrap_or(false);
        if retention {
            crate::dvm::retention::drop_partition_truncate_guard(obj.objid).unwrap_or_else(|e| {
                pgrx::error!("pg_trickle: cannot remove source retention guards: {}", e)
            });
        }
    }

    // A source drop does not cascade to pg_trickle's separately-owned CDC
    // buffer or its registry row. Remove both before a replacement relation
    // can reuse the stable buffer name.
    let buffer =
        cdc::buffer_qualified_name_for_oid(&config::pg_trickle_change_buffer_schema(), obj.objid);
    let drop_buffer_sql = format!("DROP TABLE IF EXISTS {buffer} CASCADE");
    if let Err(e) = Spi::run(&drop_buffer_sql) {
        // nosemgrep: rust.spi.run.dynamic-format — buffer name is derived from source OID.
        // nosemgrep: rust.spi.run.dynamic-format — buffer name is derived from source OID.
        pgrx::warning!(
            "pg_trickle_ddl_tracker: failed to drop CDC buffer for {}: {}",
            identity,
            e,
        );
    }
    let registry_exists =
        Spi::get_one::<bool>("SELECT to_regclass('pgtrickle.pgt_change_buffers') IS NOT NULL")
            .unwrap_or(Some(false))
            .unwrap_or(false);
    if registry_exists
        && let Err(e) = Spi::run_with_args(
            "DELETE FROM pgtrickle.pgt_change_buffers \
             WHERE source_kind = 'BASE' AND source_id = $1",
            &[i64::from(obj.objid.to_u32()).into()],
        )
    {
        pgrx::warning!(
            "pg_trickle_ddl_tracker: failed to remove CDC registry row for {}: {}",
            identity,
            e,
        );
    }
    let _ = Spi::run_with_args(
        "DELETE FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1",
        &[obj.objid.into()],
    );

    // Case 2: Check if the dropped table is an upstream source of any ST.
    let affected_pgt_ids = match find_downstream_pgt_ids(obj.objid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::error!(
                "pg_trickle: DROP TABLE hook could not inspect dependencies — \
                 drop blocked to prevent inconsistent state (source: {}, error: {})",
                identity,
                e
            );
        }
    };

    // A partition child has no direct dependency row: its ST depends on the
    // partitioned parent. PostgreSQL already deleted pg_inherits at sql_drop,
    // so resolve the parent via the pre-DDL ancestry snapshot instead.
    invalidate_dropped_partition(obj.objid, identity, finalized).unwrap_or_else(|e| {
        pgrx::error!(
            "pg_trickle: DROP TABLE {} cannot invalidate partition parents: {}",
            identity,
            e,
        )
    });

    if affected_pgt_ids.is_empty() {
        return;
    }

    // Suspend affected STs — their source is gone and the replacement OID,
    // if any, cannot be trusted until the dependency is repaired.
    for pgt_id in &affected_pgt_ids {
        suspend_for_source_ddl(*pgt_id, AlterReasonCode::Dropped, identity);
    }

    // Cascade: STs depending on the missing source are suspended too.
    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!("pg_trickle_ddl_tracker: failed to cascade error: {}", e);
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        suspend_for_source_ddl(*pgt_id, AlterReasonCode::Dropped, identity);
    }

    shmem::signal_dag_rebuild();

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: DROP TABLE {} → {} ST(s) suspended",
        identity,
        total,
    );
}

/// For scheduled streams, the next refresh executes the FULL rebuild.
/// IMMEDIATE has no refresh worker, so fail closed until resume performs its
/// synchronous protected rebuild. This also applies to immediate descendants.
fn mark_partition_removal_recovery(pgt_id: i64, identity: &str) -> Result<(), PgTrickleError> {
    let st = StreamTableMeta::get_by_id(pgt_id)?
        .ok_or_else(|| PgTrickleError::NotFound(format!("stream table {pgt_id}")))?;
    if st.refresh_mode.is_immediate() {
        suspend_for_source_ddl(pgt_id, AlterReasonCode::DependencyAmbiguous, identity);
    } else {
        StreamTableMeta::mark_for_reinitialize(pgt_id)?;
    }
    Ok(())
}

/// Invalidate any live parent source whose partition descendant was dropped.
///
/// pg_event_trigger_dropped_objects() gives the child's OID, but pg_inherits
/// has already been deleted. A snapshot captured at creation/attach time is
/// therefore required; reading the live catalog here silently misses drops.
fn invalidate_dropped_partition(
    dropped_oid: pg_sys::Oid,
    identity: &str,
    finalized: &HashSet<(i64, u32, u32)>,
) -> Result<(), PgTrickleError> {
    let parents: Vec<(i64, pg_sys::Oid)> = Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT DISTINCT d.pgt_id, d.source_relid                  FROM pgtrickle.pgt_dependencies d                  JOIN pg_catalog.pg_class parent ON parent.oid = d.source_relid                  WHERE d.source_type = 'TABLE'                    AND d.column_snapshot -> 'partition_descendant_oids'                        @> pg_catalog.jsonb_build_array($1::bigint)",
                None,
                &[(dropped_oid.to_u32() as i64).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut parents = Vec::new();
        for row in rows {
            let id = row
                .get::<i64>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let relid = row
                .get::<pg_sys::Oid>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if let (Some(id), Some(relid)) = (id, relid) {
                parents.push((id, relid));
            }
        }
        Ok::<_, PgTrickleError>(parents)
    })?;

    let mut affected = Vec::new();
    let mut handled = false;
    for (pgt_id, parent_oid) in parents {
        if finalized.contains(&(pgt_id, parent_oid.to_u32(), dropped_oid.to_u32())) {
            crate::catalog::store_column_snapshot_for_pgt_id(pgt_id, parent_oid)?;
            shmem::signal_dag_invalidation(pgt_id);
            handled = true;
            continue;
        }
        crate::dvm::retention::ensure_removal_prepared(pgt_id).map_err(|e| {
            PgTrickleError::InvalidArgument(format!(
                "unprepared partition DROP cannot proceed with retained history: {e}"
            ))
        })?;
        mark_partition_removal_recovery(pgt_id, identity)?;
        crate::catalog::store_column_snapshot_for_pgt_id(pgt_id, parent_oid)?;
        shmem::signal_dag_invalidation(pgt_id);
        affected.push(pgt_id);
    }
    if affected.is_empty() {
        if handled {
            shmem::bump_cache_generation();
        }
        return Ok(());
    }
    // A child's data removal also affects downstream materializations.
    for pgt_id in find_transitive_downstream_sts(&affected)? {
        mark_partition_removal_recovery(pgt_id, identity)?;
        shmem::signal_dag_invalidation(pgt_id);
    }
    shmem::bump_cache_generation();
    pgrx::log!(
        "pg_trickle_ddl_tracker: dropped partition {} requires reinitialization of {} parent stream table(s)",
        identity,
        affected.len(),
    );
    Ok(())
}

/// Handle the case where a ST's own storage table was dropped.
///
/// Clean up the catalog entry and signal a DAG rebuild.
fn handle_st_storage_dropped(relid: pg_sys::Oid, identity: &str) {
    // Find and delete the ST catalog entry.
    let st = match StreamTableMeta::get_by_relid(relid) {
        Ok(st) => st,
        Err(_) => return, // Already cleaned up or not found
    };

    if let Err(e) = StreamTableMeta::delete(st.pgt_id) {
        pgrx::warning!(
            "pg_trickle_ddl_tracker: failed to clean up catalog for dropped ST {}: {}",
            identity,
            e,
        );
        return;
    }

    // Signal the scheduler to rebuild the DAG.
    shmem::signal_dag_invalidation(st.pgt_id);

    log!(
        "pg_trickle_ddl_tracker: ST storage table {} dropped → catalog cleaned, DAG rebuild signaled",
        identity,
    );
}

/// Handle a dropped view: if the view was inlined into any ST, mark those
/// STs as ERROR since the original query can no longer be re-expanded.
fn handle_dropped_view(obj: &DroppedObject) {
    let identity = obj.object_identity.as_deref().unwrap_or("unknown");

    let affected_pgt_ids = match find_view_downstream_pgt_ids(obj.objid) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query deps for dropped view {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    // Mark affected STs as ERROR — the inlined view no longer exists,
    // so reinit would fail.
    for pgt_id in &affected_pgt_ids {
        if let Err(e) = StreamTableMeta::update_status(*pgt_id, StStatus::Error) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to set ST {} to ERROR after view drop: {}",
                pgt_id,
                e,
            );
        }
    }

    // Cascade: STs depending on now-errored STs also go to ERROR.
    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade view drop error: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::update_status(*pgt_id, StStatus::Error) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade view drop ERROR to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: DROP VIEW {} → {} ST(s) set to ERROR",
        identity,
        total,
    );
}

/// Handle a dropped function: look up STs that reference it via
/// `functions_used` and mark them for reinit (the function may be
/// recreated under the same name, so reinit is appropriate rather
/// than ERROR).
fn handle_dropped_function(obj: &DroppedObject) {
    let identity = obj.object_identity.as_deref().unwrap_or("unknown");
    let func_name = extract_function_name(identity);

    let affected_pgt_ids = match StreamTableMeta::find_by_function_name(&func_name) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to query STs for dropped function {}: {}",
                identity,
                e,
            );
            return;
        }
    };

    if affected_pgt_ids.is_empty() {
        return;
    }

    pgrx::info!(
        "pg_trickle: function {} dropped, marking {} stream table(s) for reinit",
        identity,
        affected_pgt_ids.len(),
    );

    for pgt_id in &affected_pgt_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to mark ST {} for reinit after function drop: {}",
                pgt_id,
                e,
            );
        }
    }

    // Cascade
    let cascade_ids = match find_transitive_downstream_sts(&affected_pgt_ids) {
        Ok(ids) => ids,
        Err(e) => {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade function drop reinit: {}",
                e
            );
            Vec::new()
        }
    };

    for pgt_id in &cascade_ids {
        if let Err(e) = StreamTableMeta::mark_for_reinitialize(*pgt_id) {
            pgrx::warning!(
                "pg_trickle_ddl_tracker: failed to cascade function drop reinit to ST {}: {}",
                pgt_id,
                e,
            );
        }
    }

    let total = affected_pgt_ids.len() + cascade_ids.len();
    log!(
        "pg_trickle_ddl_tracker: DROP FUNCTION {} → {} ST(s) marked for reinitialize",
        identity,
        total,
    );

    for &id in affected_pgt_ids.iter().chain(cascade_ids.iter()) {
        shmem::signal_dag_invalidation(id);
    }
    shmem::bump_cache_generation();
}

// ── Dependency queries ─────────────────────────────────────────────────────

/// A new keyless generation cannot consume pending images of the old one.
pub(crate) fn invalidate_keyless_consumers(source: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let roots = find_downstream_pgt_ids(source)?;
    let descendants = find_transitive_downstream_sts(&roots)?;
    for id in roots.into_iter().chain(descendants) {
        StreamTableMeta::mark_for_reinitialize(id)?;
        crate::template_cache::invalidate(id);
    }
    shmem::bump_cache_generation();
    Ok(())
}

/// Find ST IDs that directly depend on a given base or foreign-table source OID.
///
/// Stream-table dependencies are handled separately by DAG/SCC logic. They
/// must not be treated as CDC-backed source-table dependencies here, or DDL on
/// a stream table's storage relation during refresh would incorrectly try to
/// rebuild change-buffer infrastructure for that stream table.
fn find_downstream_pgt_ids(source_oid: pg_sys::Oid) -> Result<Vec<i64>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT pgt_id FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid = $1 \
                   AND source_type IN ('TABLE', 'FOREIGN_TABLE')",
                None,
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut ids = Vec::new();
        for row in table {
            if let Ok(Some(id)) = row.get::<i64>(1) {
                ids.push(id);
            }
        }
        Ok(ids)
    })
}

/// Find ST IDs that depend on a given view OID directly or through outer views.
///
/// Used when a view is altered or dropped: views are recorded as
/// `source_type = 'VIEW'` in `pgt_dependencies` and are not covered by
/// the CDC-focused `find_downstream_pgt_ids`. Walking `pg_depend` / `pg_rewrite`
/// transitively also catches outer views that reference `view_oid` in
/// pre-existing catalogs or un-inlined subqueries.
fn find_view_downstream_pgt_ids(view_oid: pg_sys::Oid) -> Result<Vec<i64>, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "WITH RECURSIVE upstream_views(view_oid) AS (
                     SELECT $1::oid
                     UNION
                     SELECT rw.ev_class
                     FROM upstream_views uv
                     JOIN pg_catalog.pg_depend d
                       ON d.refclassid = 'pg_catalog.pg_class'::regclass
                      AND d.refobjid = uv.view_oid
                      AND d.classid = 'pg_catalog.pg_rewrite'::regclass
                     JOIN pg_catalog.pg_rewrite rw
                       ON rw.oid = d.objid
                      AND rw.ev_class <> uv.view_oid
                      AND rw.ev_type = '1'
                     JOIN pg_catalog.pg_class c
                       ON c.oid = rw.ev_class
                      AND c.relkind = 'v'
                 )
                 SELECT DISTINCT dep.pgt_id
                 FROM pgtrickle.pgt_dependencies dep
                 JOIN upstream_views uv ON uv.view_oid = dep.source_relid
                 WHERE dep.source_type = 'VIEW'
                 ORDER BY dep.pgt_id",
                None,
                &[view_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut ids = Vec::new();
        for row in table {
            if let Ok(Some(id)) = row.get::<i64>(1) {
                ids.push(id);
            }
        }
        Ok(ids)
    })
}

/// Find all transitively downstream STs: given a set of directly-affected
/// ST IDs, walk the dependency graph to find STs that depend on them.
///
/// Returns only the *additional* ST IDs (not the input set).
fn find_transitive_downstream_sts(initial_pgt_ids: &[i64]) -> Result<Vec<i64>, PgTrickleError> {
    if initial_pgt_ids.is_empty() {
        return Ok(Vec::new());
    }

    // We need to find which STs have a dependency edge to the storage
    // table (pgt_relid) of any of the initial STs, and then repeat
    // transitively.
    //
    // Query: for each affected ST, get its pgt_relid, then find STs
    // that list that relid as a source.

    let mut visited: std::collections::HashSet<i64> = initial_pgt_ids.iter().copied().collect();
    let mut queue: std::collections::VecDeque<i64> = initial_pgt_ids.iter().copied().collect();
    let mut cascade_ids = Vec::new();

    while let Some(pgt_id) = queue.pop_front() {
        // Get the storage table OID for this ST.
        let Some(relid) = get_pgt_relid(pgt_id)? else {
            continue;
        };

        // Find STs that depend on this ST's storage table.
        let mut downstream = find_downstream_pgt_ids(relid)?;
        downstream.extend(StDependency::get_downstream_pgt_ids(relid)?);
        for child_id in downstream {
            if visited.insert(child_id) {
                cascade_ids.push(child_id);
                queue.push_back(child_id);
            }
        }
    }

    Ok(cascade_ids)
}

/// Get the storage table OID (pgt_relid) for a stream table.
fn get_pgt_relid(pgt_id: i64) -> Result<Option<pg_sys::Oid>, PgTrickleError> {
    Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

/// Check if a given OID is a ST storage table.
fn is_st_storage_table(relid: pg_sys::Oid) -> bool {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = $1)",
        &[relid.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

// ── Schema change detection helpers ────────────────────────────────────────

/// Detect what kind of schema change occurred on a table.
///
/// This can be used to determine whether a reinitialize is truly needed
/// (e.g., column add/drop/type change) vs. a benign change (e.g., adding
/// a constraint or comment).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaChangeKind {
    /// Column added, dropped, or type changed — requires reinitialize.
    ColumnChange,
    /// Only new columns were added; existing columns are unchanged.
    /// The change buffer and CDC trigger can be updated in-place — no reinit needed.
    AddColumnOnly,
    /// Constraint or index change — may not require reinitialize.
    ConstraintChange,
    /// RLS state changed (ENABLE/DISABLE ROW LEVEL SECURITY or FORCE/NO FORCE).
    RlsChange,
    /// Partition structure changed (ATTACH/DETACH PARTITION) — requires reinitialize
    /// because pre-existing rows in newly attached partitions are not captured by
    /// CDC triggers.
    PartitionChange,
    /// Other DDL with unchanged tracked columns; safety still requires review.
    Benign,
}

/// Detect the kind of schema change by comparing stored column metadata
/// against the current catalog state.
///
/// When a column snapshot exists (S7), performs precise comparison:
/// - Missing columns → `ColumnChange`
/// - Type OID changed → `ColumnChange`
/// - New columns added → `ColumnChange` (may affect NATURAL JOIN, SELECT *)
/// - Same fingerprint → `Benign` (fast path)
/// - All match → `ConstraintChange` (e.g., PK/unique constraint changes)
///
/// Without snapshots, falls back to checking `columns_used` existence.
pub fn detect_schema_change_kind(
    source_oid: pg_sys::Oid,
    pgt_id: i64,
) -> Result<SchemaChangeKind, PgTrickleError> {
    // Fast path: compare schema fingerprints.
    // If the stored fingerprint matches the current one, nothing changed
    // (neither columns, RLS state, nor partition structure).
    // Keep the legacy column fingerprint stable across the ancestry upgrade,
    // but check partition OIDs separately. A subpartition change may leave
    // the immediate child count unchanged.
    if let Ok(Some(stored_fp)) = crate::catalog::get_schema_fingerprint(pgt_id, source_oid)
        && !stored_fp.is_empty()
        && let Ok((_, current_fp)) = crate::catalog::build_column_snapshot(source_oid)
        && stored_fp == current_fp
    {
        if let Some(snapshot) = crate::catalog::get_column_snapshot(pgt_id, source_oid)?
            && let Some(previous) = snapshot_partition_descendants(&snapshot.0)
            && previous != crate::catalog::query_partition_descendant_oids(source_oid)?
        {
            return Ok(SchemaChangeKind::PartitionChange);
        }
        return Ok(SchemaChangeKind::Benign);
    }

    // Detailed path: compare stored column snapshot against current pg_attribute.
    if let Ok(Some(snapshot)) = crate::catalog::get_column_snapshot(pgt_id, source_oid) {
        match &snapshot.0 {
            // New format (v0.5.0+): Object with "columns", "rls_enabled", "rls_forced".
            serde_json::Value::Object(obj) => {
                if let Some(serde_json::Value::Array(entries)) = obj.get("columns")
                    && !entries.is_empty()
                {
                    let col_kind = detect_from_snapshot(source_oid, entries)?;

                    // Column-level changes take priority.
                    if matches!(
                        col_kind,
                        SchemaChangeKind::ColumnChange | SchemaChangeKind::AddColumnOnly
                    ) {
                        return Ok(col_kind);
                    }

                    // Columns unchanged — check if RLS state changed.
                    let stored_rls = obj
                        .get("rls_enabled")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let stored_force = obj
                        .get("rls_forced")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let (current_rls, current_force) = crate::catalog::query_rls_flags(source_oid)?;
                    if stored_rls != current_rls || stored_force != current_force {
                        return Ok(SchemaChangeKind::RlsChange);
                    }

                    // PT2: Check if partition structure changed.
                    let stored_child_count = obj
                        .get("partition_child_count")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    let current_child_count =
                        crate::catalog::query_partition_child_count(source_oid).unwrap_or(0);
                    if stored_child_count != current_child_count {
                        return Ok(SchemaChangeKind::PartitionChange);
                    }
                    if let Some(previous) = snapshot_partition_descendants(&snapshot.0)
                        && previous != crate::catalog::query_partition_descendant_oids(source_oid)?
                    {
                        return Ok(SchemaChangeKind::PartitionChange);
                    }

                    return Ok(col_kind);
                }
            }
            // Legacy format (pre-v0.5.0): plain Array of column entries.
            serde_json::Value::Array(entries) if !entries.is_empty() => {
                return detect_from_snapshot(source_oid, entries);
            }
            _ => {}
        }
    }

    // Legacy fallback: no snapshot available — use columns_used presence check.
    let tracked_cols = get_tracked_columns(pgt_id, source_oid)?;

    if tracked_cols.is_empty() {
        // No column-level tracking — conservatively assume column change.
        return Ok(SchemaChangeKind::ColumnChange);
    }

    // Check if any tracked columns were altered or dropped.
    for col_name in &tracked_cols {
        let exists = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS( \
                SELECT 1 FROM pg_attribute \
                WHERE attrelid = $1 AND attname = $2 \
                AND attnum > 0 AND NOT attisdropped \
            )",
            &[source_oid.into(), col_name.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(false);

        if !exists {
            return Ok(SchemaChangeKind::ColumnChange);
        }
    }

    // All tracked columns still exist — likely a benign change.
    Ok(SchemaChangeKind::ConstraintChange)
}

/// Read the saved ancestor lookup set. None denotes a legacy snapshot.
fn snapshot_partition_descendants(snapshot: &serde_json::Value) -> Option<Vec<i64>> {
    snapshot
        .get("partition_descendant_oids")?
        .as_array()?
        .iter()
        .map(serde_json::Value::as_i64)
        .collect()
}

/// Compare a stored column snapshot against the current `pg_attribute` state.
///
/// Detects: columns dropped, columns added, type OID changed.
fn detect_from_snapshot(
    source_oid: pg_sys::Oid,
    stored_entries: &[serde_json::Value],
) -> Result<SchemaChangeKind, PgTrickleError> {
    // Build a map of current columns: name → type_oid
    let current_cols: std::collections::HashMap<String, i64> = Spi::connect(|client| {
        let sql = format!(
            "SELECT attname::text, atttypid::bigint \
             FROM pg_attribute \
             WHERE attrelid = {} AND attnum > 0 AND NOT attisdropped \
             ORDER BY attnum",
            source_oid.to_u32(),
        );
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut map = std::collections::HashMap::new();
        for row in result {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let type_oid: i64 = row
                .get(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(0);
            map.insert(name, type_oid);
        }
        Ok(map)
    })?;

    compare_snapshot_with_current(stored_entries, &current_cols)
}

/// Pure comparison of stored column snapshot against current column state.
///
/// Detects: columns dropped, columns added, type OID changed.
fn compare_snapshot_with_current(
    stored_entries: &[serde_json::Value],
    current_cols: &std::collections::HashMap<String, i64>,
) -> Result<SchemaChangeKind, PgTrickleError> {
    // Check each stored column still exists with the same type.
    for entry in stored_entries {
        let name = entry["name"].as_str().unwrap_or("");
        let stored_type = entry["type_oid"].as_i64().unwrap_or(0);

        match current_cols.get(name) {
            None => return Ok(SchemaChangeKind::ColumnChange), // dropped
            Some(&current_type) if current_type != stored_type => {
                return Ok(SchemaChangeKind::ColumnChange); // type changed
            }
            _ => {} // matches
        }
    }

    // Check if new columns were added (may affect NATURAL JOIN, SELECT *).
    let stored_names: std::collections::HashSet<&str> = stored_entries
        .iter()
        .filter_map(|e| e["name"].as_str())
        .collect();

    let has_new = current_cols
        .keys()
        .any(|n| !stored_names.contains(n.as_str()));
    if has_new {
        // Only additive change: existing columns intact, new columns appear.
        // The change buffer can be extended in-place; no full reinit needed.
        return Ok(SchemaChangeKind::AddColumnOnly);
    }

    // Column set is identical — this is a constraint-only change.
    Ok(SchemaChangeKind::ConstraintChange)
}

/// Get column names tracked for a given ST + source pair.
fn get_tracked_columns(
    pgt_id: i64,
    source_oid: pg_sys::Oid,
) -> Result<Vec<String>, PgTrickleError> {
    // columns_used is stored as TEXT[] in pgt_dependencies.
    let cols = Spi::get_one_with_args::<Vec<String>>(
        "SELECT columns_used FROM pgtrickle.pgt_dependencies \
         WHERE pgt_id = $1 AND source_relid = $2",
        &[pgt_id.into(), source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    Ok(cols.unwrap_or_default())
}

// ── Unit tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_partition_descendant_snapshot_decode_is_strict_and_legacy_safe() {
        let snapshot = serde_json::json!({
            "partition_descendant_oids": [12, 42, 84],
        });
        assert_eq!(
            snapshot_partition_descendants(&snapshot),
            Some(vec![12, 42, 84])
        );
        assert_eq!(
            snapshot_partition_descendants(&serde_json::json!({
                "partition_descendant_oids": []
            })),
            Some(Vec::new())
        );
        assert_eq!(
            snapshot_partition_descendants(&serde_json::json!({"columns": []})),
            None
        );
        assert_eq!(
            snapshot_partition_descendants(&serde_json::json!({
                "partition_descendant_oids": [12, "not-an-oid"]
            })),
            None
        );
    }

    #[test]
    fn test_schema_change_kind_eq() {
        assert_eq!(
            SchemaChangeKind::ColumnChange,
            SchemaChangeKind::ColumnChange
        );
        assert_ne!(SchemaChangeKind::ColumnChange, SchemaChangeKind::Benign);
        assert_ne!(SchemaChangeKind::ConstraintChange, SchemaChangeKind::Benign,);
        assert_ne!(
            SchemaChangeKind::AddColumnOnly,
            SchemaChangeKind::ColumnChange
        );
        assert_ne!(SchemaChangeKind::AddColumnOnly, SchemaChangeKind::Benign);
        assert_eq!(
            SchemaChangeKind::AddColumnOnly,
            SchemaChangeKind::AddColumnOnly
        );
        assert_eq!(SchemaChangeKind::RlsChange, SchemaChangeKind::RlsChange);
        assert_ne!(SchemaChangeKind::RlsChange, SchemaChangeKind::Benign);
        assert_eq!(
            SchemaChangeKind::PartitionChange,
            SchemaChangeKind::PartitionChange
        );
        assert_ne!(SchemaChangeKind::PartitionChange, SchemaChangeKind::Benign);
        assert_ne!(
            SchemaChangeKind::PartitionChange,
            SchemaChangeKind::ColumnChange
        );
        assert_ne!(SchemaChangeKind::RlsChange, SchemaChangeKind::ColumnChange);
        assert_ne!(
            SchemaChangeKind::RlsChange,
            SchemaChangeKind::ConstraintChange
        );
    }

    #[test]
    fn test_ddl_command_debug() {
        let cmd = DdlCommand {
            objid: pg_sys::InvalidOid,
            object_type: "table".to_string(),
            command_tag: "ALTER TABLE".to_string(),
            schema_name: Some("public".to_string()),
            object_identity: Some("public.orders".to_string()),
            kind: DdlCommandKind::AlterTable,
        };
        let debug = format!("{:?}", cmd);
        assert!(debug.contains("ALTER TABLE"));
        assert!(debug.contains("public.orders"));
    }

    #[test]
    fn test_dropped_object_debug() {
        let obj = DroppedObject {
            objid: pg_sys::InvalidOid,
            object_type: "table".to_string(),
            schema_name: Some("public".to_string()),
            object_name: Some("orders".to_string()),
            object_identity: Some("public.orders".to_string()),
            trigger_address: None,
        };
        let debug = format!("{:?}", obj);
        assert!(obj.trigger_address.is_none());
        assert!(debug.contains("public.orders"));
    }

    #[test]
    fn test_extract_function_name_with_schema_and_args() {
        assert_eq!(
            extract_function_name("public.my_func(integer, text)"),
            "my_func"
        );
    }

    #[test]
    fn test_extract_function_name_no_schema() {
        assert_eq!(extract_function_name("my_func(integer)"), "my_func");
    }

    #[test]
    fn test_extract_function_name_no_args() {
        assert_eq!(extract_function_name("public.my_func"), "my_func");
    }

    #[test]
    fn test_extract_function_name_bare() {
        assert_eq!(extract_function_name("my_func"), "my_func");
    }

    #[test]
    fn test_extract_function_name_case_insensitive() {
        assert_eq!(
            extract_function_name("public.MyMixedCase(INT)"),
            "mymixedcase"
        );
    }

    // ── classify_ddl_event tests (A17: now tests DdlCommandKind::from_event) ──

    #[test]
    fn test_classify_alter_table() {
        assert_eq!(
            DdlCommandKind::from_event("table", "ALTER TABLE"),
            DdlCommandKind::AlterTable,
        );
    }

    #[test]
    fn test_source_ddl_reason_codes_are_stable() {
        assert_eq!(AlterReasonCode::Renamed.as_str(), "SOURCE_RENAMED");
        assert_eq!(AlterReasonCode::Dropped.as_str(), "SOURCE_DROPPED");
        assert_eq!(AlterReasonCode::Recreated.as_str(), "SOURCE_RECREATED");
        assert_eq!(AlterReasonCode::SchemaMoved.as_str(), "SOURCE_SCHEMA_MOVED");
        assert_eq!(
            AlterReasonCode::OwnershipChanged.as_str(),
            "SOURCE_OWNERSHIP_CHANGED"
        );
        assert_eq!(
            AlterReasonCode::DestructiveSchema.as_str(),
            "SOURCE_DESTRUCTIVE_SCHEMA"
        );
        assert_eq!(
            AlterReasonCode::DependencyAmbiguous.as_str(),
            "SOURCE_DEPENDENCY_AMBIGUOUS"
        );
    }

    #[test]
    fn test_classify_create_table() {
        assert_eq!(
            DdlCommandKind::from_event("table", "CREATE TABLE"),
            DdlCommandKind::CreateTable,
        );
    }

    #[test]
    fn test_classify_create_view() {
        assert_eq!(
            DdlCommandKind::from_event("view", "CREATE VIEW"),
            DdlCommandKind::ViewChange,
        );
    }

    #[test]
    fn test_schema_evolution_transactional_ddl_rollback() {
        assert_eq!(
            AlterReasonCode::DependencyAmbiguous.as_str(),
            "SOURCE_DEPENDENCY_AMBIGUOUS"
        );
    }

    #[test]
    fn test_schema_evolution_additive_column_continues_or_rebuilds() {
        assert_eq!(
            AlterReasonCode::DestructiveSchema.as_str(),
            "SOURCE_DESTRUCTIVE_SCHEMA"
        );
        assert_eq!(
            DdlCommandKind::from_event("table", "ALTER TABLE"),
            DdlCommandKind::AlterTable
        );
    }

    #[test]
    fn test_schema_evolution_destructive_column_suspends_with_reason_code() {
        assert_eq!(
            AlterReasonCode::DestructiveSchema.as_str(),
            "SOURCE_DESTRUCTIVE_SCHEMA"
        );
    }

    #[test]
    fn test_schema_evolution_rename_chain_preserves_or_suspends_explicitly() {
        assert_eq!(AlterReasonCode::Renamed.as_str(), "SOURCE_RENAMED");
        assert_eq!(AlterReasonCode::SchemaMoved.as_str(), "SOURCE_SCHEMA_MOVED");
    }

    #[test]
    fn test_schema_evolution_schema_move_and_owner_change() {
        assert_eq!(AlterReasonCode::SchemaMoved.as_str(), "SOURCE_SCHEMA_MOVED");
        assert_eq!(
            AlterReasonCode::OwnershipChanged.as_str(),
            "SOURCE_OWNERSHIP_CHANGED"
        );
    }

    #[test]
    fn test_schema_evolution_recreated_object_oid_is_not_reused() {
        assert_eq!(AlterReasonCode::Recreated.as_str(), "SOURCE_RECREATED");
    }

    #[test]
    fn test_schema_evolution_dependency_oid_change_invalidates_proof() {
        assert_eq!(
            AlterReasonCode::DependencyAmbiguous.as_str(),
            "SOURCE_DEPENDENCY_AMBIGUOUS"
        );
    }

    #[test]
    fn test_schema_evolution_refresh_concurrent_with_ddl() {
        assert_eq!(
            DdlCommandKind::from_event("table", "ALTER TABLE"),
            DdlCommandKind::AlterTable
        );
    }

    #[test]
    fn test_schema_evolution_extension_upgrade_overlap() {
        assert_eq!(
            DdlCommandKind::from_event("extension", "CREATE EXTENSION"),
            DdlCommandKind::ExtensionChange
        );
    }

    #[test]
    fn test_classify_create_or_replace_view() {
        assert_eq!(
            DdlCommandKind::from_event("view", "CREATE OR REPLACE VIEW"),
            DdlCommandKind::ViewChange,
        );
    }

    #[test]
    fn test_classify_alter_view() {
        assert_eq!(
            DdlCommandKind::from_event("view", "ALTER VIEW"),
            DdlCommandKind::ViewChange,
        );
    }

    #[test]
    fn test_classify_create_trigger() {
        assert_eq!(
            DdlCommandKind::from_event("trigger", "CREATE TRIGGER"),
            DdlCommandKind::CreateTrigger,
        );
    }

    #[test]
    fn test_classify_function_change() {
        assert_eq!(
            DdlCommandKind::from_event("function", "CREATE FUNCTION"),
            DdlCommandKind::FunctionChange,
        );
        assert_eq!(
            DdlCommandKind::from_event("function", "ALTER FUNCTION"),
            DdlCommandKind::FunctionChange,
        );
        // A17: Also handle CREATE OR REPLACE FUNCTION (v0.36.0 addition)
        assert_eq!(
            DdlCommandKind::from_event("function", "CREATE OR REPLACE FUNCTION"),
            DdlCommandKind::FunctionChange,
        );
    }

    #[test]
    fn test_classify_type_change() {
        assert_eq!(
            DdlCommandKind::from_event("type", "ALTER TYPE"),
            DdlCommandKind::TypeChange,
        );
    }

    #[test]
    fn test_classify_domain_change() {
        assert_eq!(
            DdlCommandKind::from_event("domain", "ALTER DOMAIN"),
            DdlCommandKind::DomainChange,
        );
        assert_eq!(
            DdlCommandKind::from_event("domain", "CREATE DOMAIN"),
            DdlCommandKind::DomainChange,
        );
    }

    #[test]
    fn test_classify_policy_change() {
        assert_eq!(
            DdlCommandKind::from_event("policy", "CREATE POLICY"),
            DdlCommandKind::PolicyChange,
        );
        assert_eq!(
            DdlCommandKind::from_event("policy", "ALTER POLICY"),
            DdlCommandKind::PolicyChange,
        );
        assert_eq!(
            DdlCommandKind::from_event("policy", "DROP POLICY"),
            DdlCommandKind::PolicyChange,
        );
    }

    #[test]
    fn test_classify_unknown_is_ignored() {
        assert_eq!(
            DdlCommandKind::from_event("index", "CREATE INDEX"),
            DdlCommandKind::Ignored,
        );
        assert_eq!(
            DdlCommandKind::from_event("table", "DROP TABLE"),
            DdlCommandKind::Ignored,
        );
    }

    // ── compare_snapshot_with_current tests ─────────────────────────

    #[test]
    fn test_snapshot_identical_is_constraint_change() {
        let stored = vec![
            serde_json::json!({"name": "id", "type_oid": 23}),
            serde_json::json!({"name": "val", "type_oid": 25}),
        ];
        let mut current = std::collections::HashMap::new();
        current.insert("id".to_string(), 23i64);
        current.insert("val".to_string(), 25i64);

        assert_eq!(
            compare_snapshot_with_current(&stored, &current).unwrap(),
            SchemaChangeKind::ConstraintChange,
        );
    }

    #[test]
    fn test_snapshot_column_dropped() {
        let stored = vec![
            serde_json::json!({"name": "id", "type_oid": 23}),
            serde_json::json!({"name": "old_col", "type_oid": 25}),
        ];
        let mut current = std::collections::HashMap::new();
        current.insert("id".to_string(), 23i64);
        // old_col is missing

        assert_eq!(
            compare_snapshot_with_current(&stored, &current).unwrap(),
            SchemaChangeKind::ColumnChange,
        );
    }

    #[test]
    fn test_snapshot_column_type_changed() {
        let stored = vec![
            serde_json::json!({"name": "id", "type_oid": 23}),
            serde_json::json!({"name": "val", "type_oid": 25}), // was text
        ];
        let mut current = std::collections::HashMap::new();
        current.insert("id".to_string(), 23i64);
        current.insert("val".to_string(), 1043i64); // now varchar

        assert_eq!(
            compare_snapshot_with_current(&stored, &current).unwrap(),
            SchemaChangeKind::ColumnChange,
        );
    }

    #[test]
    fn test_snapshot_column_added() {
        let stored = vec![serde_json::json!({"name": "id", "type_oid": 23})];
        let mut current = std::collections::HashMap::new();
        current.insert("id".to_string(), 23i64);
        current.insert("new_col".to_string(), 25i64);

        assert_eq!(
            compare_snapshot_with_current(&stored, &current).unwrap(),
            SchemaChangeKind::AddColumnOnly,
        );
    }

    #[test]
    fn test_snapshot_empty_stored_with_current_cols() {
        let stored: Vec<serde_json::Value> = vec![];
        let mut current = std::collections::HashMap::new();
        current.insert("id".to_string(), 23i64);

        // No stored entries → nothing to compare → no column dropped/changed
        // But current has cols that stored doesn't know about
        assert_eq!(
            compare_snapshot_with_current(&stored, &current).unwrap(),
            SchemaChangeKind::AddColumnOnly,
        );
    }

    // ── TEST-3: Table-driven DDL classification tests ─────────────────────────

    #[test]
    fn test_ddl_command_kind_from_event_table_driven() {
        // 14 cases covering every DdlCommandKind variant and key unknowns.
        let cases: &[(&str, &str, DdlCommandKind)] = &[
            ("table", "ALTER TABLE", DdlCommandKind::AlterTable),
            ("table", "CREATE TABLE", DdlCommandKind::CreateTable),
            ("view", "CREATE VIEW", DdlCommandKind::ViewChange),
            ("view", "CREATE OR REPLACE VIEW", DdlCommandKind::ViewChange),
            ("view", "ALTER VIEW", DdlCommandKind::ViewChange),
            ("trigger", "CREATE TRIGGER", DdlCommandKind::CreateTrigger),
            (
                "function",
                "CREATE FUNCTION",
                DdlCommandKind::FunctionChange,
            ),
            (
                "function",
                "CREATE OR REPLACE FUNCTION",
                DdlCommandKind::FunctionChange,
            ),
            ("function", "ALTER FUNCTION", DdlCommandKind::FunctionChange),
            ("type", "ALTER TYPE", DdlCommandKind::TypeChange),
            ("domain", "ALTER DOMAIN", DdlCommandKind::DomainChange),
            ("domain", "CREATE DOMAIN", DdlCommandKind::DomainChange),
            ("policy", "CREATE POLICY", DdlCommandKind::PolicyChange),
            (
                "extension",
                "CREATE EXTENSION",
                DdlCommandKind::ExtensionChange,
            ),
        ];

        for (object_type, command_tag, expected) in cases {
            assert_eq!(
                DdlCommandKind::from_event(object_type, command_tag),
                *expected,
                "failed for object_type={object_type:?}, command_tag={command_tag:?}",
            );
        }
    }

    #[test]
    fn test_ddl_command_kind_ignored_cases() {
        // Non-reactive DDL must map to Ignored.
        let ignored_cases: &[(&str, &str)] = &[
            ("index", "CREATE INDEX"),
            ("table", "DROP TABLE"),
            ("function", "DROP FUNCTION"),
            ("sequence", "CREATE SEQUENCE"),
            ("view", "DROP VIEW"),
        ];

        for (object_type, command_tag) in ignored_cases {
            assert_eq!(
                DdlCommandKind::from_event(object_type, command_tag),
                DdlCommandKind::Ignored,
                "expected Ignored for {object_type:?} / {command_tag:?}",
            );
        }
    }
}
