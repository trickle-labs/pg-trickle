//! Change Data Capture via triggers.
//!
//! Tracks DML changes to base tables referenced by stream tables using
//! AFTER INSERT/UPDATE/DELETE triggers that write directly into change
//! buffer tables.
//!
//! # Trigger modes
//!
//! Two trigger granularities are supported, controlled by the
//! `pg_trickle.cdc_trigger_mode` GUC:
//!
//! - **`statement`** (default, v0.4.0+): One `FOR EACH STATEMENT` trigger
//!   invocation per DML statement.  All affected rows are captured in one
//!   bulk `INSERT … SELECT FROM __pgt_new / __pgt_old` using PostgreSQL 10+
//!   transition tables.  Gives **50–80% less write-side overhead** for bulk
//!   DML (e.g. `UPDATE … WHERE region = 'north'` hitting 20K rows).
//!
//! - **`row`**: Legacy `FOR EACH ROW` triggers — one trigger invocation and
//!   one change-buffer INSERT per affected row (behaviour before v0.4.0).
//!
//! # Prior Art
//!
//! Row-level AFTER triggers for change capture are a well-established
//! PostgreSQL technique predating all relevant patents. Equivalent
//! implementations appear in:
//!
//! - **Debezium** (Red Hat, open source since 2016): trigger-based CDC for
//!   PostgreSQL and other databases.
//! - **`pgaudit` extension** (2015): captures DML via AFTER row-level
//!   triggers for audit logging.
//! - Various ETL tools using PostgreSQL trigger-based CDC since the 1990s.
//! - "Trigger-based Change Data Capture in PostgreSQL", PostgreSQL wiki.
//!
//! Statement-level triggers with transition tables are documented in the
//! PostgreSQL manual §43.9 "Trigger Procedures" (available since PG 10).
//!
//! The `pgtrickle_changes` schema and buffer-table pattern is a standard
//! change-capture approach documented in PostgreSQL community literature.
//!
//! # Architecture
//!
//! - One PL/pgSQL trigger function + trigger per tracked base table
//! - Changes are written into `pgtrickle_changes.changes_<oid>` buffer tables
//! - Buffer tables are append-only; consumed changes are deleted after refresh

use pgrx::prelude::*;
use std::collections::HashMap;

use crate::config;
use crate::config::normalize_change_buffer_durability;
use crate::error::PgTrickleError;

#[cfg(not(test))]
thread_local! {
    static INTERNAL_TRIGGER_DDL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(not(test))]
pub(crate) fn internal_trigger_ddl_active() -> bool {
    INTERNAL_TRIGGER_DDL.with(|depth| depth.get() != 0)
}

#[cfg(not(test))]
pub(crate) fn with_internal_trigger_ddl<T>(
    operation: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    INTERNAL_TRIGGER_DDL.with(|depth| depth.set(depth.get() + 1));
    pgrx::PgTryBuilder::new(std::panic::AssertUnwindSafe(operation))
        .finally(|| INTERNAL_TRIGGER_DDL.with(|depth| depth.set(depth.get() - 1)))
        .execute()
}

#[cfg(test)]
pub(crate) fn with_internal_trigger_ddl<T>(
    operation: impl FnOnce() -> Result<T, PgTrickleError>,
) -> Result<T, PgTrickleError> {
    operation()
}

// ── A45-7: Submodules extracted from this file ────────────────────────────

mod frontier_sql;
pub(crate) mod rebuild;
/// Trigger rebuild and WAL availability helpers.
pub(crate) mod window;

/// Polling-based CDC for foreign tables and materialized views.
pub(crate) mod polling;

// ── QUAL-3 (v0.60.0): Further module decomposition ────────────────────────

/// Trigger SQL builders and column-name escaping (QUAL-3).
pub(crate) mod triggers;

/// Change-buffer naming helpers (QUAL-3).
pub(crate) mod buffer;

/// Compaction result type (QUAL-3).
pub(crate) mod compact;

// Re-export all public items from submodules to preserve the existing API.
pub use polling::{
    poll_foreign_table_changes, poll_matview_changes, setup_foreign_table_polling,
    setup_matview_polling,
};
// Re-export for test modules within this file.
#[allow(unused_imports)]
pub(crate) use rebuild::trigger_name_for_source;
pub use rebuild::{
    can_use_logical_replication_for_mode, check_replica_identity, get_replica_identity_mode,
    has_user_triggers, rebuild_cdc_trigger, rebuild_cdc_trigger_function, trigger_exists,
};

// ── Reserved change-buffer column names ─────────────────────────────────────
// Moved to src/cdc/triggers.rs (QUAL-3). Re-exported here for API compatibility.
pub use triggers::build_changed_cols_bitmask_expr;
pub use triggers::cb_col_name;

// ── CITUS-4: Stable buffer naming helpers ──────────────────────────────────

/// Return the base name (without schema) for the change buffer table of a source.
///
/// Checks `pgt_change_tracking.source_stable_name` first; falls back to the
/// OID-based name `changes_{oid}` for rows created before v0.32.0 (STAB-1).
pub fn buffer_base_name_for_oid(source_oid: pg_sys::Oid) -> String {
    let stable = Spi::get_one_with_args::<String>(
        "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1",
        &[(source_oid.to_u32() as i64).into()],
    )
    .unwrap_or(None);

    match stable {
        Some(name) => format!("changes_{name}"),
        None => format!("changes_{}", source_oid.to_u32()),
    }
}

/// Return the schema-qualified change buffer table path for a source OID.
pub fn buffer_qualified_name_for_oid(change_schema: &str, source_oid: pg_sys::Oid) -> String {
    let base = buffer_base_name_for_oid(source_oid);
    // SEC-4: Use sql_builder::qualified() to properly quote the schema identifier.
    crate::sql_builder::qualified(change_schema, &base)
}

/// CITUS-4: Get the CDC object name suffix (stable_name or OID fallback) for a source.
///
/// Used by rebuild functions to name trigger functions and buffer tables consistently
/// with however the source was originally set up.
pub fn get_cdc_name_for_source(source_oid: pg_sys::Oid) -> String {
    Spi::get_one_with_args::<String>(
        "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1",
        &[(source_oid.to_u32() as i64).into()],
    )
    .unwrap_or(None)
    .unwrap_or_else(|| source_oid.to_u32().to_string())
}

/// Verify that a TimescaleDB metadata relation belongs to the installed
/// `timescaledb` extension, is owned by the extension owner, has expected
/// relkind and columns, and is readable by the current role.
fn has_trusted_timescaledb_relation(
    schema_name: &str,
    relname: &str,
    relkind: &str,
    schema_col: &str,
    table_col: &str,
) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS ( \
             SELECT 1 \
             FROM pg_catalog.pg_extension e \
             JOIN pg_catalog.pg_depend d \
               ON d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass \
              AND d.refobjid = e.oid \
              AND d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass \
              AND d.deptype = 'e' \
             JOIN pg_catalog.pg_class c ON c.oid = d.objid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE e.extname = 'timescaledb' \
               AND n.nspname::text = $1 \
               AND c.relname::text = $2 \
               AND c.relkind::text = $3 \
               AND n.nspowner = e.extowner \
               AND c.relowner = e.extowner \
               AND (c.relkind <> 'r' OR NOT c.relrowsecurity) \
               AND pg_catalog.has_schema_privilege(n.oid, 'USAGE') \
               AND pg_catalog.has_table_privilege(c.oid, 'SELECT') \
               AND EXISTS ( \
                   SELECT 1 FROM pg_catalog.pg_attribute a \
                   WHERE a.attrelid = c.oid AND a.attname::text = $4 AND NOT a.attisdropped \
               ) \
               AND EXISTS ( \
                   SELECT 1 FROM pg_catalog.pg_attribute a \
                   WHERE a.attrelid = c.oid AND a.attname::text = $5 AND NOT a.attisdropped \
               ) \
         )",
        &[
            schema_name.into(),
            relname.into(),
            relkind.into(),
            schema_col.into(),
            table_col.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|found| found.unwrap_or(false))
}

#[derive(Clone, Copy)]
enum TrustedHypertableCatalog {
    InformationView,
    InternalTable,
}

impl TrustedHypertableCatalog {
    /// SQL fragment joining `c` (`pg_class`) and `n` (`pg_namespace`) to the
    /// trusted TimescaleDB hypertable catalog with zero embedded OIDs.
    fn trigger_root_lookup_sql(self) -> (&'static str, &'static str) {
        match self {
            Self::InformationView => (
                "timescaledb_information.hypertables h",
                "h.hypertable_schema::pg_catalog.text OPERATOR(pg_catalog.=) n.nspname::pg_catalog.text \
                 AND h.hypertable_name::pg_catalog.text OPERATOR(pg_catalog.=) c.relname::pg_catalog.text",
            ),
            Self::InternalTable => (
                "_timescaledb_catalog.hypertable h",
                "h.schema_name::pg_catalog.text OPERATOR(pg_catalog.=) n.nspname::pg_catalog.text \
                 AND h.table_name::pg_catalog.text OPERATOR(pg_catalog.=) c.relname::pg_catalog.text",
            ),
        }
    }
}

fn trusted_hypertable_catalog_source() -> Result<Option<TrustedHypertableCatalog>, PgTrickleError> {
    let installed = Spi::get_one::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'timescaledb')",
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !installed {
        return Ok(None);
    }

    if has_trusted_timescaledb_relation(
        "timescaledb_information",
        "hypertables",
        "v",
        "hypertable_schema",
        "hypertable_name",
    )? {
        return Ok(Some(TrustedHypertableCatalog::InformationView));
    }

    if has_trusted_timescaledb_relation(
        "_timescaledb_catalog",
        "hypertable",
        "r",
        "schema_name",
        "table_name",
    )? {
        return Ok(Some(TrustedHypertableCatalog::InternalTable));
    }

    Ok(None)
}

/// The public chunks view is the authoritative logical-membership source used
/// for hypertables; private backing relations are deliberately not inferred.
pub(crate) fn trusted_timescaledb_chunks_available() -> Result<bool, PgTrickleError> {
    if !has_trusted_timescaledb_relation(
        "timescaledb_information",
        "chunks",
        "v",
        "hypertable_schema",
        "chunk_name",
    )? {
        return Ok(false);
    }
    Spi::get_one::<bool>(
        "SELECT bool_and(EXISTS ( \
             SELECT 1 FROM pg_catalog.pg_attribute a \
             WHERE a.attrelid = 'timescaledb_information.chunks'::pg_catalog.regclass \
               AND a.attname::text = required.column_name AND NOT a.attisdropped \
         )) \
         FROM unnest(ARRAY['chunk_schema','chunk_creation_time','is_compressed', \
                           'range_start','range_end','primary_dimension']) required(column_name)",
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    .map(|found| found.unwrap_or(false))
}

/// Check whether `source_oid` is an authentic TimescaleDB hypertable.
///
/// Requires `timescaledb` to be installed in `pg_catalog.pg_extension` and
/// validates extension membership (`pg_depend` with `deptype = 'e'`) and
/// extension-owner ownership before consulting `timescaledb_information.hypertables`
/// (preferred documented interface) or `_timescaledb_catalog.hypertable` (fallback).
/// Spoofed schemas, tables, or views are ignored without being queried.
pub(crate) fn is_timescaledb_hypertable(source_oid: pg_sys::Oid) -> Result<bool, PgTrickleError> {
    let Some(catalog) = trusted_hypertable_catalog_source()? else {
        return Ok(false);
    };
    let (join_rel, join_cond) = catalog.trigger_root_lookup_sql();
    let sql = format!(
        "SELECT EXISTS ( \
             SELECT 1 \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN {join_rel} ON {join_cond} \
             WHERE c.oid = $1 \
         )"
    );
    // nosemgrep: rust.spi.get-one.dynamic-format -- static compile-time literal relation & predicate from TrustedHypertableCatalog.
    Spi::get_one_with_args::<bool>(&sql, &[source_oid.into()])
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        .map(|found| found.unwrap_or(false))
}

/// Check whether `source_oid` is an authentic TimescaleDB hypertable or an
/// inheritance chunk of one.
///
/// Reuses `trusted_hypertable_catalog_source()` so spoofed metadata without an
/// installed `timescaledb` extension is ignored with zero extra queries.
pub(crate) fn is_timescaledb_hypertable_or_chunk(
    source_oid: pg_sys::Oid,
) -> Result<bool, PgTrickleError> {
    let Some(catalog) = trusted_hypertable_catalog_source()? else {
        return Ok(false);
    };
    let (join_rel, join_cond) = catalog.trigger_root_lookup_sql();
    let sql = format!(
        "WITH RECURSIVE lineage(oid) AS ( \
             SELECT $1::oid \
             UNION \
             SELECT i.inhparent \
             FROM pg_catalog.pg_inherits i \
             JOIN lineage l ON i.inhrelid = l.oid \
         ) \
         SELECT EXISTS ( \
             SELECT 1 \
             FROM lineage l \
             JOIN pg_catalog.pg_class c ON c.oid = l.oid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN {join_rel} ON {join_cond} \
         )"
    );
    // nosemgrep: rust.spi.get-one.dynamic-format -- static compile-time literal relation & predicate from TrustedHypertableCatalog.
    Spi::get_one_with_args::<bool>(&sql, &[source_oid.into()])
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
        .map(|found| found.unwrap_or(false))
}

/// Format a relation OID as `schema.table` (falling back to `OID <n>`).
pub(crate) fn format_relation_name(source_oid: pg_sys::Oid) -> String {
    Spi::get_one_with_args::<String>(
        "SELECT format('%I.%I', n.nspname, c.relname) \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = $1",
        &[source_oid.into()],
    )
    .unwrap_or(None)
    .unwrap_or_else(|| format!("OID {}", source_oid.to_u32()))
}

/// Expand any `VIEW` (`relkind = 'v'`) OIDs in `oids` to include all
/// transitively referenced relation OIDs via `pg_rewrite` and `pg_depend`.
fn expand_view_base_oids(oids: &[pg_sys::Oid]) -> Result<Vec<pg_sys::Oid>, PgTrickleError> {
    if oids.is_empty() {
        return Ok(Vec::new());
    }
    Spi::connect(|client| {
        let rows = client
            .select(
                "WITH RECURSIVE rels(relid) AS ( \
                     SELECT unnest($1::oid[]) \
                     UNION \
                     SELECT d.refobjid \
                     FROM rels r \
                     JOIN pg_catalog.pg_class vc ON vc.oid = r.relid AND vc.relkind = 'v' \
                     JOIN pg_catalog.pg_rewrite rw ON rw.ev_class = vc.oid AND rw.ev_type = '1' \
                     JOIN pg_catalog.pg_depend d \
                       ON d.classid = 'pg_catalog.pg_rewrite'::regclass \
                      AND d.objid = rw.oid \
                      AND d.refclassid = 'pg_catalog.pg_class'::regclass \
                      AND d.refobjid <> r.relid \
                 ) \
                 SELECT DISTINCT relid FROM rels ORDER BY relid",
                None,
                &[oids.to_vec().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(oid) = row
                .get::<pg_sys::Oid>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            {
                out.push(oid);
            }
        }
        Ok(out)
    })
}

/// Return the formatted name of the first TimescaleDB hypertable (or chunk)
/// among `oids` (expanding any un-inlined views via `pg_rewrite`), or `None`.
pub(crate) fn first_timescaledb_hypertable_source(
    oids: &[pg_sys::Oid],
) -> Result<Option<String>, PgTrickleError> {
    if oids.is_empty() || trusted_hypertable_catalog_source()?.is_none() {
        return Ok(None);
    }
    for oid in expand_view_base_oids(oids)? {
        if is_timescaledb_hypertable_or_chunk(oid)? {
            return Ok(Some(format_relation_name(oid)));
        }
    }
    Ok(None)
}

/// Return the formatted name of the first TimescaleDB hypertable (or chunk)
/// among `(oid, source_type)` pairs, or `None`.
pub(crate) fn first_timescaledb_hypertable_for_sources(
    sources: &[(pg_sys::Oid, String)],
) -> Result<Option<String>, PgTrickleError> {
    let oids: Vec<pg_sys::Oid> = sources.iter().map(|(oid, _)| *oid).collect();
    first_timescaledb_hypertable_source(&oids)
}

/// Return the formatted name of the first TimescaleDB hypertable (or chunk)
/// among tracked dependencies of `pgt_id`, or `None`.
pub(crate) fn first_timescaledb_hypertable_for_st(
    pgt_id: i64,
) -> Result<Option<String>, PgTrickleError> {
    if trusted_hypertable_catalog_source()?.is_none() {
        return Ok(None);
    }
    let oids = Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT DISTINCT source_relid \
                 FROM pgtrickle.pgt_dependencies \
                 WHERE pgt_id = $1 \
                   AND source_type IN ('TABLE', 'VIEW') \
                 ORDER BY source_relid",
                None,
                &[pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(oid) = row
                .get::<pg_sys::Oid>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            {
                out.push(oid);
            }
        }
        Ok::<_, PgTrickleError>(out)
    })?;
    first_timescaledb_hypertable_source(&oids)
}

/// Targeted diagnostic error for rejecting IMMEDIATE refresh mode on a
/// TimescaleDB hypertable source.
pub(crate) fn immediate_hypertable_rejection_error(source_name: &str) -> PgTrickleError {
    PgTrickleError::InvalidArgument(format!(
        "IMMEDIATE refresh mode is not supported for TimescaleDB hypertable source \"{source_name}\" — \
         use 'DIFFERENTIAL', 'FULL', or 'AUTO' mode instead"
    ))
}

/// Return the OID-free root-membership SQL `(relation, predicate)` when
/// `source_oid` is an authentic TimescaleDB hypertable, or `None` for ordinary
/// tables/partitions so ordinary row-level CDC paths incur zero extra queries.
pub(crate) fn hypertable_trigger_root_lookup(
    source_oid: pg_sys::Oid,
) -> Result<Option<(&'static str, &'static str)>, PgTrickleError> {
    if !is_timescaledb_hypertable(source_oid)? {
        return Ok(None);
    }
    Ok(trusted_hypertable_catalog_source()?.map(TrustedHypertableCatalog::trigger_root_lookup_sql))
}

/// Retention sources and TimescaleDB hypertables require row triggers so
/// direct child/chunk writes are captured and transition-table restrictions
/// are respected.
pub(crate) fn trigger_mode_for_source(
    source_oid: pg_sys::Oid,
) -> Result<config::CdcTriggerMode, PgTrickleError> {
    let guc_mode = config::pg_trickle_cdc_trigger_mode();
    if guc_mode == config::CdcTriggerMode::Row {
        return Ok(config::CdcTriggerMode::Row);
    }
    let retention = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_dependencies \
         WHERE source_relid = $1 AND source_type = 'TABLE' \
           AND column_snapshot ? 'partition_retention')",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if retention || is_timescaledb_hypertable(source_oid)? {
        Ok(config::CdcTriggerMode::Row)
    } else {
        Ok(guc_mode)
    }
}

fn resolve_relation_info(
    source_oid: pg_sys::Oid,
) -> Result<Option<(String, String)>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT format('%I.%I', n.nspname, c.relname), c.relkind::text \
                 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = $1 AND c.relkind <> 'm'",
                Some(1),
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        rows.into_iter()
            .next()
            .map(|row| {
                let name = row
                    .get::<String>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                let relkind = row
                    .get::<String>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Ok(name.zip(relkind))
            })
            .transpose()
            .map(Option::flatten)
    })
}

fn resolve_relation_name(source_oid: pg_sys::Oid) -> Result<Option<String>, PgTrickleError> {
    Ok(resolve_relation_info(source_oid)?.map(|(name, _)| name))
}

/// Lock all managed source relations, including partition descendants, with
/// parents before children and sibling relations in OID order.
pub fn lock_source_relations(source_oids: &[pg_sys::Oid]) -> Result<(), PgTrickleError> {
    lock_source_relations_with_mode(source_oids, SourceRelationLockMode::Share)
}

/// Fence membership changes without blocking ordinary source DML.
pub(crate) fn lock_source_topology(source_oids: &[pg_sys::Oid]) -> Result<(), PgTrickleError> {
    lock_source_relations_with_mode(source_oids, SourceRelationLockMode::ShareUpdateExclusive)
}

/// Hold the active capture-function definitions stable through refresh commit.
pub(crate) fn lock_capture_trigger_functions(
    source_oid: pg_sys::Oid,
) -> Result<(), PgTrickleError> {
    let stable_name = get_cdc_name_for_source(source_oid);
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let function_names = [
        format!("pg_trickle_cdc_fn_{stable_name}"),
        format!("pg_trickle_cdc_ins_fn_{stable_name}"),
        format!("pg_trickle_cdc_upd_fn_{stable_name}"),
        format!("pg_trickle_cdc_del_fn_{stable_name}"),
        format!("pg_trickle_cdc_truncate_fn_{stable_name}"),
    ];
    Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT p.oid::text FROM pg_catalog.pg_proc p \
                 JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                 WHERE n.nspname::text = $1 \
                   AND p.proname IN ($2, $3, $4, $5, $6) \
                 ORDER BY p.oid FOR SHARE OF p",
                None,
                &[
                    change_schema.as_str().into(),
                    function_names[0].as_str().into(),
                    function_names[1].as_str().into(),
                    function_names[2].as_str().into(),
                    function_names[3].as_str().into(),
                    function_names[4].as_str().into(),
                ],
            )
            .map_err(|e| PgTrickleError::SpiError(format!("capture function lock failed: {e}")))?;
        for row in rows {
            let _: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("capture function OID is NULL".into())
                })?;
        }
        Ok(())
    })
}

#[derive(Clone, Copy)]
enum SourceRelationLockMode {
    Share,
    ShareUpdateExclusive,
}

impl SourceRelationLockMode {
    fn sql(self) -> &'static str {
        match self {
            Self::Share => "SHARE MODE",
            Self::ShareUpdateExclusive => "SHARE UPDATE EXCLUSIVE MODE",
        }
    }
}

fn lock_source_relations_with_mode(
    source_oids: &[pg_sys::Oid],
    mode: SourceRelationLockMode,
) -> Result<(), PgTrickleError> {
    if source_oids.is_empty() {
        return Ok(());
    }
    // TimescaleDB detaches a chunk while holding the hypertable root first,
    // then takes the chunk lock. Use the same parent-first order even when a
    // preexisting attached chunk has an OID lower than its hypertable.
    let relation_oids = Spi::connect(|client| {
        let rows = client
            .select(
                "WITH RECURSIVE rels(oid) AS (
                     SELECT unnest($1::oid[])
                     UNION
                     SELECT i.inhrelid FROM pg_inherits i JOIN rels r ON r.oid = i.inhparent
                 ), roots(oid) AS (
                     SELECT r.oid FROM rels r
                     WHERE NOT EXISTS (
                         SELECT 1 FROM pg_inherits i
                         JOIN rels parent ON parent.oid = i.inhparent
                         WHERE i.inhrelid = r.oid
                     )
                 ), ordered(oid, depth) AS (
                     SELECT oid, 0 FROM roots
                     UNION ALL
                     SELECT i.inhrelid, ordered.depth + 1
                     FROM ordered
                     JOIN pg_inherits i ON i.inhparent = ordered.oid
                     JOIN rels child ON child.oid = i.inhrelid
                 )
                 SELECT oid::text FROM ordered GROUP BY oid
                 ORDER BY min(depth), oid",
                None,
                &[source_oids.to_vec().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut oids = Vec::new();
        for row in rows {
            oids.push(
                row.get::<String>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .ok_or_else(|| PgTrickleError::NotFound("source relation OID is NULL".into()))?
                    .parse::<u32>()
                    .map_err(|e| {
                        PgTrickleError::SpiError(format!("invalid source relation OID: {e}"))
                    })?,
            );
        }
        Ok::<_, PgTrickleError>(oids)
    })?;

    for oid in relation_oids {
        let Some((table, relkind)) = resolve_relation_info(pg_sys::Oid::from(oid))? else {
            continue;
        };
        if relkind == "f" {
            continue;
        }
        Spi::run(&format!("LOCK TABLE {table} IN {}", mode.sql())) // nosemgrep: rust.spi.run.dynamic-format — table is returned by PostgreSQL format('%I.%I') from a catalog OID; lock mode is a closed enum.
            .map_err(|e| {
                PgTrickleError::LockTimeout(format!("could not lock source {table}: {e}"))
            })?;
    }
    Ok(())
}

/// Lock upstream metadata before storage so a competing refresh cannot wait
/// for a storage lock while holding the catalog row needed by this baseline.
pub fn lock_stream_table_source_catalogs(
    pgt_id: i64,
    dependencies: &[crate::catalog::StDependency],
) -> Result<(), PgTrickleError> {
    let mut relation_oids: Vec<pg_sys::Oid> = dependencies
        .iter()
        .filter(|dep| dep.source_type == "STREAM_TABLE")
        .map(|dep| dep.source_relid)
        .collect();
    relation_oids.sort_unstable_by_key(|oid| oid.to_u32());
    relation_oids.dedup();
    for source_oid in relation_oids {
        let upstream_id = Spi::get_one_with_args::<i64>(
            "SELECT (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_relid = $1 FOR UPDATE SKIP LOCKED)",
            &[source_oid.into()],
        )
        .map_err(|e| PgTrickleError::CdcStateInvalid {
            pgt_id,
            source_name: format!("OID {}", source_oid.to_u32()),
            buffer: "stream-table catalog row".to_string(),
            reason: format!("could not lock upstream catalog row: {e}"),
        })?;
        if upstream_id.is_none() {
            let exists = Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = $1)",
                &[source_oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false);
            if exists {
                return Err(PgTrickleError::LockTimeout(format!(
                    "upstream stream-table metadata for OID {} is locked; retry the refresh",
                    source_oid.to_u32()
                )));
            }
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id,
                source_name: format!("OID {}", source_oid.to_u32()),
                buffer: "stream-table catalog row".to_string(),
                reason: "upstream stream-table metadata is missing".to_string(),
            });
        }
    }
    Ok(())
}

/// Protect the upstream frontier and storage throughout a FULL baseline.
pub fn lock_stream_table_sources(
    pgt_id: i64,
    dependencies: &[crate::catalog::StDependency],
) -> Result<(), PgTrickleError> {
    lock_stream_table_source_catalogs(pgt_id, dependencies)?;
    let mut relation_oids: Vec<pg_sys::Oid> = dependencies
        .iter()
        .filter(|dep| dep.source_type == "STREAM_TABLE")
        .map(|dep| dep.source_relid)
        .collect();
    relation_oids.sort_unstable_by_key(|oid| oid.to_u32());
    relation_oids.dedup();
    lock_source_relations(&relation_oids)
}

/// Returns true when the source table is INSERT-only by design and therefore
/// requires only an INSERT CDC trigger (no UPDATE / DELETE triggers).
///
/// CORR-4: `pgtrickle.pgt_refresh_history` is an append-only audit log.
/// Creating UPDATE/DELETE triggers on it would register non-insert CDC
/// triggers, violating the invariant checked by `test_cdc_insert_only_trigger_on_refresh_history`.
fn is_insert_only_table(source_oid: pg_sys::Oid) -> bool {
    Spi::get_one_with_args::<bool>(
        "SELECT n.nspname = 'pgtrickle' AND c.relname = 'pgt_refresh_history' \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = $1",
        &[source_oid.into()],
    )
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

pub(crate) fn buffer_uses_sync_commit(buffer_key: &str) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_change_buffers \
         WHERE buffer_key = $1 AND durability = 'sync')",
        &[buffer_key.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("change-buffer durability lookup failed: {e}")))
    .map(|sync| sync.unwrap_or(false))
}

fn sync_guard_sql(sync_commit: bool) -> &'static str {
    if sync_commit {
        "PERFORM set_config('synchronous_commit', 'on', true);"
    } else {
        ""
    }
}

pub(crate) fn with_sync_guard(sql: &str, sync_commit: bool) -> String {
    if sync_commit {
        sql.replacen(
            "BEGIN",
            &format!("BEGIN\n             {}", sync_guard_sql(sync_commit)),
            1,
        )
    } else {
        sql.to_string()
    }
}

/// Apply the registry's synchronous-commit policy to the current transaction.
pub(crate) fn set_sync_commit_for_buffer(buffer_key: &str) -> Result<(), PgTrickleError> {
    Spi::run_with_args(
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM pgtrickle.pgt_change_buffers \
                                  WHERE buffer_key = $1 AND durability = 'sync') \
                    THEN set_config('synchronous_commit', 'on', true) \
                    ELSE current_setting('synchronous_commit') END",
        &[buffer_key.into()],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: 0,
        source_name: "buffer registry".to_string(),
        buffer: buffer_key.to_string(),
        reason: format!("synchronous_commit setup failed: {e}"),
    })
}

fn register_change_buffer(
    change_schema: &str,
    buffer_name: &str,
    source_kind: &str,
    source_id: i64,
    durability: config::ChangeBufferDurability,
) -> Result<(), PgTrickleError> {
    let token = source_id;
    Spi::run_with_args(
        "INSERT INTO pgtrickle.pgt_change_buffers \
             (buffer_key, source_kind, source_id, durability, sentinel_token, row_identity_version, row_probe_version) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (source_kind, source_id) DO UPDATE
         SET durability = EXCLUDED.durability,
             row_identity_version = EXCLUDED.row_identity_version,
             row_probe_version = EXCLUDED.row_probe_version",
        &[
            buffer_name.into(),
            source_kind.into(),
            source_id.into(),
            durability.as_str().into(),
            token.into(),
            crate::hash::CURRENT_ROW_IDENTITY_VERSION.into(),
            (crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16).into(),
        ],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: if source_kind == "STREAM_TABLE" {
            source_id
        } else {
            0
        },
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("registry insert failed: {e}"),
    })?;

    // A logical dump can restore an old stable-name buffer with a sentinel
    // for a different relation OID. Keep real CDC rows, but replace all
    // synthetic markers so validation sees exactly the current sentinel.
    let clear_sentinels = format!("DELETE FROM {change_schema}.{buffer_name} WHERE action = 'S'");
    Spi::run(&clear_sentinels) // nosemgrep: rust.spi.run.dynamic-format — schema and buffer_name are extension-generated identifiers.
        .map_err(|e| PgTrickleError::CdcStateInvalid {
            pgt_id: if source_kind == "STREAM_TABLE" {
                source_id
            } else {
                0
            },
            source_name: source_kind.to_string(),
            buffer: buffer_name.to_string(),
            reason: format!("sentinel cleanup failed: {e}"),
        })?;

    let sql = format!(
        "INSERT INTO {change_schema}.{buffer_name} (lsn, action, __pgt_row_id) \
         SELECT '0/0'::pg_lsn, 'S', pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)) \
         WHERE NOT EXISTS (SELECT 1 FROM {change_schema}.{buffer_name} \
                           WHERE lsn = '0/0'::pg_lsn AND action = 'S' AND __pgt_row_id = pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)))",
    );
    Spi::run_with_args(&sql, &[token.into()]).map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: if source_kind == "STREAM_TABLE" {
            source_id
        } else {
            0
        },
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("sentinel insert failed: {e}"),
    })
}

pub(crate) fn restore_registered_sentinel(
    change_schema: &str,
    buffer_name: &str,
    source_kind: &str,
    source_id: i64,
) -> Result<(), PgTrickleError> {
    let token = Spi::get_one_with_args::<i64>(
        "SELECT sentinel_token FROM pgtrickle.pgt_change_buffers \
         WHERE source_kind = $1 AND source_id = $2",
        &[source_kind.into(), source_id.into()],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: source_id,
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("registry lookup failed after cleanup: {e}"),
    })?
    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
        pgt_id: source_id,
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: "registry row missing after cleanup".to_string(),
    })?;
    let sql = format!(
        "INSERT INTO {change_schema}.{buffer_name} (lsn, action, __pgt_row_id) \
         SELECT '0/0'::pg_lsn, 'S', pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)) \
         WHERE NOT EXISTS (SELECT 1 FROM {change_schema}.{buffer_name} \
                           WHERE lsn = '0/0'::pg_lsn AND action = 'S' AND __pgt_row_id = pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint)))"
    );
    Spi::run_with_args(&sql, &[token.into()]).map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: source_id,
        source_name: source_kind.to_string(),
        buffer: buffer_name.to_string(),
        reason: format!("sentinel restore failed: {e}"),
    })
}

/// A validated buffer descriptor reused by correctness paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedChangeBuffer {
    pub source_kind: String,
    pub source_id: i64,
    pub buffer_name: String,
    pub durability: config::ChangeBufferDurability,
    pub sentinel_token: i64,
    pub row_identity_version: i16,
    pub row_probe_version: i16,
}

pub(crate) fn validate_st_change_buffer(
    pgt_id: i64,
    change_schema: &str,
) -> Result<ResolvedChangeBuffer, PgTrickleError> {
    validate_one_change_buffer(
        pgt_id,
        &format!("stream table {pgt_id}"),
        "STREAM_TABLE",
        pgt_id,
        &format!("changes_pgt_{pgt_id}"),
        change_schema.trim_matches('"'),
        false,
    )
}

/// Lock an ST downstream change buffer in `ROW EXCLUSIVE` mode before checking
/// catalog and rewrite-rule invariants so concurrent DDL/`CREATE RULE` cannot
/// race between validation and publication (#1649), then validate and return the
/// schema-qualified target relation identifier.
pub(crate) fn lock_and_validate_st_change_buffer(
    pgt_id: i64,
    raw_change_schema: &str,
) -> Result<String, PgTrickleError> {
    let trimmed_schema = raw_change_schema.trim_matches('"');
    let escaped_schema = trimmed_schema.replace('"', "\"\"");
    let target_table = format!("\"{escaped_schema}\".changes_pgt_{pgt_id}");
    if has_st_change_buffer(pgt_id, trimmed_schema) {
        // Hold ROW EXCLUSIVE before checking rewrite rules so CREATE RULE cannot
        // sneak in between validation and downstream INSERT (#1649).
        // nosemgrep: rust.spi.run.dynamic-format — escaped_schema is identifier-escaped and pgt_id is i64.
        Spi::run(&format!("LOCK TABLE {target_table} IN ROW EXCLUSIVE MODE"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    set_sync_commit_for_buffer(&format!("changes_pgt_{pgt_id}"))?;
    validate_st_change_buffer(pgt_id, trimmed_schema)?;
    Ok(target_table)
}

/// Older selective rebuilds could omit unprojected identity fields. Never
/// treat SQL NULL backfilled by ADD COLUMN as a captured value.
pub(crate) fn incomplete_keyless_layout(
    source: pg_sys::Oid,
    schema: &str,
    buffer: &str,
) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT NOT EXISTS (SELECT FROM pg_catalog.pg_constraint
                            WHERE conrelid=$1 AND contype='p')
            AND EXISTS (
                SELECT FROM pg_catalog.pg_attribute a
                WHERE a.attrelid=$1 AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated=''
                  AND NOT EXISTS (
                    SELECT FROM pg_catalog.pg_attribute b
                    WHERE b.attrelid=pg_catalog.to_regclass(pg_catalog.format('%I.%I',$2::text,$3::text))
                      AND b.attnum>0 AND NOT b.attisdropped
                      AND b.attname::text=CASE WHEN a.attname::text=ANY($4::text[])
                          THEN '__usr_' || a.attname::text ELSE a.attname::text END
                      AND b.atttypid=a.atttypid AND b.atttypmod=a.atttypmod))",
        &[source.into(),schema.trim_matches('"').into(),buffer.into(),triggers::RESERVED_CB_COLS.to_vec().into()]
    ).map_err(|e|PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(||PgTrickleError::InternalError("missing keyless layout result".into()))
}

fn validate_one_change_buffer(
    pgt_id: i64,
    source: &str,
    source_kind: &str,
    source_id: i64,
    buffer_name: &str,
    change_schema: &str,
    allow_uninitialized: bool,
) -> Result<ResolvedChangeBuffer, PgTrickleError> {
    let invalid = |reason: String| PgTrickleError::CdcStateInvalid {
        pgt_id,
        source_name: source.to_string(),
        buffer: format!("{change_schema}.{buffer_name}"),
        reason,
    };
    let registry = Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT buffer_key::text, durability::text, sentinel_token::text, \
                        row_identity_version, \
                        NULLIF(to_jsonb(cb)->>'row_probe_version', '')::smallint AS row_probe_version \
                 FROM pgtrickle.pgt_change_buffers cb \
                 WHERE source_kind = $1 AND source_id = $2",
                None,
                &[source_kind.into(), source_id.into()],
            )
            .map_err(|e| invalid(format!("registry lookup failed: {e}")))?;
        if rows.is_empty() {
            return Err(invalid("registry row missing".into()));
        }
        let row = rows.first();
        let key = row
            .get::<String>(1)
            .map_err(|e| invalid(format!("registry buffer key unreadable: {e}")))?
            .ok_or_else(|| invalid("registry buffer key is NULL".into()))?;
        let durability = row
            .get::<String>(2)
            .map_err(|e| invalid(format!("registry durability unreadable: {e}")))?
            .ok_or_else(|| invalid("registry durability is NULL".into()))?;
        let token = row
            .get::<String>(3)
            .map_err(|e| invalid(format!("registry sentinel token unreadable: {e}")))?
            .ok_or_else(|| invalid("registry sentinel token is NULL".into()))?
            .parse::<i64>()
            .map_err(|e| invalid(format!("registry sentinel token malformed: {e}")))?;
        let row_identity_version = row
            .get::<i16>(4)
            .map_err(|e| invalid(format!("registry row identity version unreadable: {e}")))?;
        let row_probe_version = row
            .get::<i16>(5)
            .map_err(|e| invalid(format!("registry row probe version unreadable: {e}")))?;
        Ok::<_, PgTrickleError>((
            key,
            durability,
            token,
            row_identity_version,
            row_probe_version,
        ))
    })?;
    if registry.0 != buffer_name {
        return Err(invalid(format!(
            "registered buffer name '{}' does not match expected '{buffer_name}'",
            registry.0
        )));
    }
    if let Some(version) = registry.3
        && version != crate::hash::CURRENT_ROW_IDENTITY_VERSION
    {
        return Err(invalid(format!(
            "row identity version {} does not match binary version {}",
            version,
            crate::hash::CURRENT_ROW_IDENTITY_VERSION
        )));
    }
    if let Some(version) = registry.4
        && version != crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16
    {
        return Err(invalid(format!(
            "row probe version {} does not match binary version {}",
            version,
            crate::dvm::row_id_v2::PROBE_VERSION_V1
        )));
    }
    if !allow_uninitialized && (registry.3.is_none() || registry.4.is_none()) {
        return Err(invalid(
            "row identity or probe version is unknown; FULL reinitialization is required".into(),
        ));
    }
    let durability = normalize_change_buffer_durability(Some(registry.1.clone()));
    if !matches!(registry.1.as_str(), "logged" | "unlogged" | "sync") {
        return Err(invalid(format!(
            "unsupported registered durability '{}'",
            registry.1
        )));
    }
    let relation = Spi::get_two_with_args::<pg_sys::Oid, String>(
        "SELECT c.oid, c.relpersistence::text FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')",
        &[change_schema.into(), buffer_name.into()],
    )
    .map_err(|e| invalid(format!("relation lookup failed: {e}")))?;
    let (Some(relation_oid), Some(relpersistence)) = relation else {
        return Err(invalid(
            "buffer relation missing or has invalid relkind".into(),
        ));
    };
    if source_kind == "BASE"
        && incomplete_keyless_layout(
            pg_sys::Oid::from(source_id as u32),
            change_schema,
            buffer_name,
        )?
    {
        return Err(invalid("incomplete keyless capture descriptor. Run repair_stream_table and protected reinitialization for affected consumers".into()));
    }
    let expected_persistence = if durability == config::ChangeBufferDurability::Unlogged {
        "u"
    } else {
        "p"
    };
    if relpersistence != expected_persistence {
        return Err(invalid(format!(
            "relation persistence '{relpersistence}' does not match durability '{}'",
            durability.as_str()
        )));
    }
    let columns_ok = Spi::get_one_with_args::<bool>(
        "SELECT COUNT(*) FILTER (WHERE (a.attname::text, a.atttypid) IN (\
                    ('change_id', 'int8'::regtype),\
                    ('lsn', 'pg_lsn'::regtype),\
                    ('action', 'bpchar'::regtype),\
                    ('__pgt_row_id', 'bytea'::regtype))) = 4 \
           AND COALESCE(BOOL_AND(a.attname <> '__pgt_row_id' OR a.attnotnull), false) \
           FROM pg_attribute a \
         WHERE a.attrelid = $1 AND a.attnum > 0 \
           AND NOT a.attisdropped AND a.attname::text IN ('change_id', 'lsn', 'action', '__pgt_row_id')",
        &[relation_oid.into()],
    )
    .map_err(|e| invalid(format!("buffer schema lookup failed: {e}")))?
    .unwrap_or(false);
    if !columns_ok {
        return Err(invalid("required control columns are missing".into()));
    }
    // nosemgrep: rust.spi.get_one_with_args.dynamic-format — change_schema is quote-escaped config and buffer_name is OID-derived.
    let sentinel_ok = Spi::get_one_with_args::<bool>(
        &format!(
            "SELECT COUNT(*) = 1 AND BOOL_AND(__pgt_row_id = \
                    pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($1::bigint))) \
             FROM {change_schema}.{buffer_name} \
             WHERE lsn = '0/0'::pg_lsn AND action = 'S'"
        ),
        &[registry.2.into()],
    )
    .map_err(|e| invalid(format!("sentinel lookup failed: {e}")))?
    .unwrap_or(false);
    if !sentinel_ok {
        return Err(invalid("sentinel is missing or malformed".into()));
    }
    let has_rewrite_rules = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite WHERE ev_class = $1)",
        &[relation_oid.into()],
    )
    .map_err(|e| invalid(format!("rewrite rule lookup failed: {e}")))?
    .unwrap_or(true);
    if has_rewrite_rules {
        return Err(invalid("change buffer has untrusted rewrite rules".into()));
    }
    Ok(ResolvedChangeBuffer {
        source_kind: source_kind.to_string(),
        source_id,
        buffer_name: buffer_name.to_string(),
        durability,
        sentinel_token: registry.2,
        row_identity_version: registry
            .3
            .unwrap_or(crate::hash::CURRENT_ROW_IDENTITY_VERSION),
        row_probe_version: registry
            .4
            .unwrap_or(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16),
    })
}

/// Validate every CDC buffer needed by one stream table before differential work.
pub fn validate_required_change_buffers(
    st: &crate::catalog::StreamTableMeta,
    dependencies: &[crate::catalog::StDependency],
) -> Result<Vec<ResolvedChangeBuffer>, PgTrickleError> {
    validate_required_change_buffers_inner(st, dependencies, false)
}

fn validate_required_change_buffers_inner(
    st: &crate::catalog::StreamTableMeta,
    dependencies: &[crate::catalog::StDependency],
    allow_uninitialized_buffers: bool,
) -> Result<Vec<ResolvedChangeBuffer>, PgTrickleError> {
    let expected_identity_version = crate::hash::CURRENT_ROW_IDENTITY_VERSION;
    match st.row_identity_version {
        Some(version) if version == expected_identity_version => {}
        Some(version) => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: format!(
                    "row identity version {} does not match binary version {}",
                    version, expected_identity_version
                ),
            });
        }
        None => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: "row identity version is unknown; FULL reinitialization is required"
                    .to_string(),
            });
        }
    }
    match st.row_probe_version {
        Some(version) if version == crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16 => {}
        Some(version) => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: format!(
                    "row probe version {} does not match binary version {}",
                    version,
                    crate::dvm::row_id_v2::PROBE_VERSION_V1
                ),
            });
        }
        None => {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id: st.pgt_id,
                source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
                buffer: "pgt_stream_tables".to_string(),
                reason: "row probe version is unknown; FULL reinitialization is required"
                    .to_string(),
            });
        }
    }
    let change_schema_setting = config::pg_trickle_change_buffer_schema();
    let change_schema = change_schema_setting.trim_matches('"');
    dependencies
        .iter()
        .filter(|dependency| {
            matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW" | "STREAM_TABLE"
            )
        })
        .map(|dependency| {
            if matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            ) {
                Ok((
                    dependency.source_type.clone(),
                    "BASE",
                    dependency.source_relid.to_u32() as i64,
                    buffer_base_name_for_oid(dependency.source_relid),
                ))
            } else {
                let id = crate::catalog::StreamTableMeta::pgt_id_for_relid(dependency.source_relid)
                    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("OID {}", dependency.source_relid.to_u32()),
                        buffer: "stream-table dependency".to_string(),
                        reason: "upstream stream table metadata is missing".to_string(),
                    })?;
                Ok((
                    dependency.source_type.clone(),
                    "STREAM_TABLE",
                    id,
                    format!("changes_pgt_{id}"),
                ))
            }
        })
        .map(|descriptor| {
            let (source, kind, id, name) = descriptor?;
            validate_one_change_buffer(
                st.pgt_id,
                &source,
                kind,
                id,
                &name,
                change_schema,
                allow_uninitialized_buffers,
            )
        })
        .collect()
}

/// Validate buffers for a protected FULL reinitialization.
///
/// An upgrade marks existing stream tables for reinitialization before their
/// persisted rows have been rebuilt.  The full path may validate the newly
/// converted buffers while the catalog row still carries the legacy identity
/// version; differential paths continue to use the strict validator above.
pub fn validate_required_change_buffers_for_full(
    st: &crate::catalog::StreamTableMeta,
    dependencies: &[crate::catalog::StDependency],
) -> Result<Vec<ResolvedChangeBuffer>, PgTrickleError> {
    if st.row_identity_version == Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION)
        && st.row_probe_version == Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16)
    {
        return validate_required_change_buffers(st, dependencies);
    }

    let mut reinitializing = st.clone();
    reinitializing.row_identity_version = Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION);
    reinitializing.row_probe_version = Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16);
    validate_required_change_buffers_inner(&reinitializing, dependencies, true)
}

/// Reject a V1 stream-table relation before a refresh can mutate it.
pub(crate) fn validate_stream_table_row_identity(
    st: &crate::catalog::StreamTableMeta,
) -> Result<(), PgTrickleError> {
    let valid = Spi::get_one_with_args::<bool>(
        "SELECT a.atttypid = 'bytea'::regtype AND a.attnotnull \
           FROM pg_attribute a \
          WHERE a.attrelid = $1 AND a.attname = '__pgt_row_id' \
            AND a.attnum > 0 AND NOT a.attisdropped",
        &[st.pgt_relid.into()],
    )
    .map_err(|e| PgTrickleError::CdcStateInvalid {
        pgt_id: st.pgt_id,
        source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
        buffer: "stream-table storage".to_string(),
        reason: format!("could not inspect __pgt_row_id: {e}"),
    })?
    .unwrap_or(false);

    if valid {
        Ok(())
    } else {
        Err(PgTrickleError::CdcStateInvalid {
            pgt_id: st.pgt_id,
            source_name: format!("{}.{}", st.pgt_schema, st.pgt_name),
            buffer: "stream-table storage".to_string(),
            reason: "__pgt_row_id must be BYTEA NOT NULL; V1 storage must be recreated".to_string(),
        })
    }
}

/// Generate the TRUNCATE capture function for new and rebuilt CDC triggers.
///
/// CDC capture must not issue NOTIFY: PostgreSQL serializes transactions with
/// queued notifications at COMMIT, while the scheduler independently polls
/// change buffers.
fn build_truncate_trigger_fn_sql(change_schema: &str, name: &str, sync_commit: bool) -> String {
    let sync_guard = sync_guard_sql(sync_commit);
    format!(
        "CREATE OR REPLACE FUNCTION {change_schema}.pg_trickle_cdc_truncate_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         BEGIN
             {sync_guard}
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             INSERT INTO {change_schema}.changes_{name}
                 (lsn, action, __pgt_row_id, source_xid, source_commit_at)
             VALUES (pg_current_wal_insert_lsn(), 'T',
                     pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)),
                     NULL::xid, NULL::timestamptz);
             RETURN NULL;
         END;
         $$",
    )
}

/// Create a CDC trigger on a source table.
///
/// Dispatches to statement-level (`FOR EACH STATEMENT … REFERENCING NEW TABLE
/// AS __pgt_new OLD TABLE AS __pgt_old`) or row-level (`FOR EACH ROW`) based
/// on the `pg_trickle.cdc_trigger_mode` GUC (default: `'statement'`).
///
/// The trigger function name is always `pg_trickle_cdc_fn_{oid}` regardless
/// of mode, so `CREATE OR REPLACE FUNCTION` can switch bodies without touching
/// the trigger DDL.
///
/// `pk_columns` drives the `__pgt_row_id` computation and (for statement mode) the
/// UPDATE JOIN key.  `columns` contains `(name, sql_type)` pairs for the typed
/// change-buffer columns.
pub fn create_change_trigger(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    pk_columns: &[String],
    columns: &[(String, String)],
    stable_name: &str,
) -> Result<String, PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4: Use stable_name for all trigger/function names.
    let trigger_name = format!("pg_trickle_cdc_{}", stable_name);

    // Get the fully-qualified source table name
    let source_table = resolve_relation_name(source_oid)?
        .ok_or_else(|| PgTrickleError::NotFound(format!("Table with OID {} not found", oid_u32)))?;

    // Create trigger function(s) and DML trigger(s) for the current mode.
    //
    // IMPORTANT: all builders use pg_current_wal_insert_lsn() — NOT
    // pg_current_wal_lsn().  The INSERT position advances immediately within
    // the generating transaction, guaranteeing the captured LSN is always
    // ahead of any prior frontier.  pg_current_wal_lsn() (the write position)
    // can lag behind within an uncommitted transaction and produce stale values
    // that cause silent no-op refreshes.
    //
    // PostgreSQL does NOT allow combining INSERT OR UPDATE OR DELETE in a single
    // FOR EACH STATEMENT trigger that also declares REFERENCING transition tables.
    // Statement mode therefore creates 3 per-event triggers.
    //
    // CORR-4: INSERT-only tables (e.g. pgt_refresh_history) must not receive
    // UPDATE or DELETE CDC triggers — only an INSERT trigger is registered.
    let insert_only = is_insert_only_table(source_oid);
    let mode = trigger_mode_for_source(source_oid)?;
    let buffer_key = format!("changes_{stable_name}");
    let sync_commit = buffer_uses_sync_commit(&buffer_key)?;
    match mode {
        config::CdcTriggerMode::Statement => {
            let (ins_fn, upd_fn, del_fn) = build_stmt_trigger_fn_sql(
                change_schema,
                stable_name,
                pk_columns,
                columns,
                has_immediate_primary_key(source_oid)?,
            );
            Spi::run(&with_sync_guard(&ins_fn, sync_commit)).map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to create CDC INSERT trigger function: {}",
                    e
                ))
            })?;
            if !insert_only {
                Spi::run(&with_sync_guard(&upd_fn, sync_commit)).map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC UPDATE trigger function: {}",
                        e
                    ))
                })?;
                Spi::run(&with_sync_guard(&del_fn, sync_commit)).map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC DELETE trigger function: {}",
                        e
                    ))
                })?;
            }
            Spi::run(&format!(
                "CREATE OR REPLACE TRIGGER pg_trickle_cdc_ins_{name} \
                 AFTER INSERT ON {table} \
                 REFERENCING NEW TABLE AS __pgt_new \
                 FOR EACH STATEMENT EXECUTE FUNCTION {cs}.pg_trickle_cdc_ins_fn_{name}()",
                name = stable_name,
                table = source_table,
                cs = change_schema,
            ))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to create CDC INSERT trigger on {}: {}",
                    source_table, e
                ))
            })?;
            if !insert_only {
                Spi::run(&format!(
                    "CREATE OR REPLACE TRIGGER pg_trickle_cdc_upd_{name} \
                     AFTER UPDATE ON {table} \
                     REFERENCING NEW TABLE AS __pgt_new OLD TABLE AS __pgt_old \
                     FOR EACH STATEMENT EXECUTE FUNCTION {cs}.pg_trickle_cdc_upd_fn_{name}()",
                    name = stable_name,
                    table = source_table,
                    cs = change_schema,
                ))
                .map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC UPDATE trigger on {}: {}",
                        source_table, e
                    ))
                })?;
                Spi::run(&format!(
                    "CREATE OR REPLACE TRIGGER pg_trickle_cdc_del_{name} \
                     AFTER DELETE ON {table} \
                     REFERENCING OLD TABLE AS __pgt_old \
                     FOR EACH STATEMENT EXECUTE FUNCTION {cs}.pg_trickle_cdc_del_fn_{name}()",
                    name = stable_name,
                    table = source_table,
                    cs = change_schema,
                ))
                .map_err(|e| {
                    PgTrickleError::SpiError(format!(
                        "Failed to create CDC DELETE trigger on {}: {}",
                        source_table, e
                    ))
                })?;
            }
        }
        config::CdcTriggerMode::Row => {
            let hypertable_lookup = hypertable_trigger_root_lookup(source_oid)?;
            let fn_sql = build_row_trigger_fn_sql(
                change_schema,
                stable_name,
                pk_columns,
                columns,
                hypertable_lookup,
            );
            Spi::run(&with_sync_guard(&fn_sql, sync_commit)).map_err(|e| {
                PgTrickleError::SpiError(format!("Failed to create CDC trigger function: {}", e))
            })?;
            let dml_events = if insert_only {
                "INSERT"
            } else {
                "INSERT OR UPDATE OR DELETE"
            };
            Spi::run(&format!(
                "CREATE OR REPLACE TRIGGER {trigger} \
                 AFTER {events} ON {table} \
                 FOR EACH ROW EXECUTE FUNCTION {cs}.pg_trickle_cdc_fn_{name}()",
                trigger = trigger_name,
                events = dml_events,
                table = source_table,
                cs = change_schema,
                name = stable_name,
            ))
            .map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to create CDC trigger on {}: {}",
                    source_table, e
                ))
            })?;
        }
    }

    // ── TRUNCATE capture (statement-level trigger) ──────────────────
    let truncate_fn_sql = build_truncate_trigger_fn_sql(change_schema, stable_name, sync_commit);

    Spi::run(&truncate_fn_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create CDC TRUNCATE trigger function: {}",
            e
        ))
    })?;

    let truncate_trigger_name = format!("pg_trickle_cdc_truncate_{}", stable_name);
    let create_truncate_trigger_sql = format!(
        "CREATE OR REPLACE TRIGGER {trigger}
         AFTER TRUNCATE ON {table}
         FOR EACH STATEMENT EXECUTE FUNCTION {change_schema}.pg_trickle_cdc_truncate_fn_{name}()",
        trigger = truncate_trigger_name,
        table = source_table,
        change_schema = change_schema,
        name = stable_name,
    );

    Spi::run(&create_truncate_trigger_sql).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to create CDC TRUNCATE trigger on {}: {}",
            source_table, e
        ))
    })?;

    // Return the representative trigger name (used for logging only).
    let primary_trig = match mode {
        config::CdcTriggerMode::Statement => format!("pg_trickle_cdc_ins_{}", stable_name),
        config::CdcTriggerMode::Row => trigger_name,
    };
    Ok(primary_trig)
}

/// Drop verified `pg_trickle` CDC / guard triggers from detached chunk/child
/// tables under `ACCESS EXCLUSIVE` lock after verifying detachment in `pg_inherits`.
///
/// Only drops triggers whose schema (`change_schema`), function name, and trigger
/// name match the exact expected identity for `source_oid`.
#[cfg(not(test))]
pub(crate) fn cleanup_detached_child_triggers(
    source_oid: pg_sys::Oid,
    removed_oids: &[pg_sys::Oid],
) -> Result<(), PgTrickleError> {
    if removed_oids.is_empty() {
        return Ok(());
    }
    // Preserve parent -> detached child locking order, deduplicated and sorted by OID.
    lock_source_topology(&[source_oid])?;
    let mut targets: Vec<u32> = removed_oids
        .iter()
        .copied()
        .filter(|oid| *oid != source_oid && *oid != pg_sys::InvalidOid)
        .map(|oid| oid.to_u32())
        .collect();
    targets.sort_unstable();
    targets.dedup();
    if targets.is_empty() {
        return Ok(());
    }

    let change_schema = config::pg_trickle_change_buffer_schema();
    let escaped_schema = change_schema.replace('\'', "''");
    let stable_name = get_cdc_name_for_source(source_oid);
    let oid_str = source_oid.to_u32().to_string();

    // Enumerate exact (trigger_name, proname) pairs owned by `source_oid` so we
    // never drop user triggers or triggers cloned from another inheritance parent.
    let mut allowed_pairs: Vec<(String, String)> = Vec::new();
    for suffix in [&stable_name, &oid_str] {
        allowed_pairs.push((
            format!("pg_trickle_cdc_{suffix}"),
            format!("pg_trickle_cdc_fn_{suffix}"),
        ));
        allowed_pairs.push((
            format!("pg_trickle_cdc_ins_{suffix}"),
            format!("pg_trickle_cdc_ins_fn_{suffix}"),
        ));
        allowed_pairs.push((
            format!("pg_trickle_cdc_upd_{suffix}"),
            format!("pg_trickle_cdc_upd_fn_{suffix}"),
        ));
        allowed_pairs.push((
            format!("pg_trickle_cdc_del_{suffix}"),
            format!("pg_trickle_cdc_del_fn_{suffix}"),
        ));
        allowed_pairs.push((
            format!("pg_trickle_cdc_truncate_{suffix}"),
            format!("pg_trickle_cdc_truncate_fn_{suffix}"),
        ));
        allowed_pairs.push((
            format!("pg_trickle_retention_truncate_{suffix}"),
            format!("pg_trickle_retention_truncate_fn_{suffix}"),
        ));
    }
    let allowed_values_sql = allowed_pairs
        .iter()
        .map(|(tg, fn_name)| {
            format!(
                "('{}', '{}')",
                tg.replace('\'', "''"),
                fn_name.replace('\'', "''")
            )
        })
        .collect::<Vec<_>>()
        .join(", ");

    let source_oid_u32 = source_oid.to_u32();
    for child_oid in targets {
        let cleanup_sql = format!(
            "DO $$
             DECLARE
                 v_schema TEXT;
                 v_table  TEXT;
                 v_trig   RECORD;
             BEGIN
                 SELECT n.nspname::text, c.relname::text
                   INTO v_schema, v_table
                   FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE c.oid = {child_oid}::oid
                    AND c.relkind IN ('r', 'p');
                 IF NOT FOUND THEN
                     RETURN;
                 END IF;

                 BEGIN
                     EXECUTE pg_catalog.format(
                         'LOCK TABLE %I.%I IN ACCESS EXCLUSIVE MODE',
                         v_schema,
                         v_table
                     );
                 EXCEPTION
                     WHEN undefined_table THEN
                         RETURN;
                 END;

                 -- Re-verify under ACCESS EXCLUSIVE lock that child_oid is still detached.
                 IF EXISTS (
                     WITH RECURSIVE ancestors(oid) AS (
                         SELECT i.inhparent FROM pg_catalog.pg_inherits i
                          WHERE i.inhrelid = {child_oid}::oid
                         UNION ALL
                         SELECT i.inhparent FROM pg_catalog.pg_inherits i
                         JOIN ancestors a ON i.inhrelid = a.oid
                     )
                     SELECT 1 FROM ancestors WHERE oid = {source_oid_u32}::oid
                 ) THEN
                     RETURN;
                 END IF;

                 FOR v_trig IN
                     SELECT t.tgname::text AS tgname
                       FROM pg_catalog.pg_trigger t
                       JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
                       JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace
                      WHERE t.tgrelid = {child_oid}::oid
                        AND NOT t.tgisinternal
                        AND t.tgparentid = 0
                        AND pn.nspname::text = '{escaped_schema}'
                        AND (t.tgname::text, p.proname::text) IN ({allowed_values_sql})
                 LOOP
                     EXECUTE pg_catalog.format(
                         'DROP TRIGGER IF EXISTS %I ON %I.%I',
                         v_trig.tgname,
                         v_schema,
                         v_table
                     );
                 END LOOP;
             END $$"
        );
        // nosemgrep: rust.spi.run.dynamic-format -- internal OIDs, quoted schema, and static trigger/fn allowlist for source_oid; re-verifies detachment under ACCESS EXCLUSIVE lock.
        Spi::run(&cleanup_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn cleanup_detached_child_triggers(
    _source_oid: pg_sys::Oid,
    _removed_oids: &[pg_sys::Oid],
) -> Result<(), PgTrickleError> {
    Ok(())
}

/// Drop a CDC trigger and its function for a source table.
pub fn drop_change_trigger(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    let oid_u32 = source_oid.to_u32();
    // CITUS-4/STAB-1: Try stable_name first; fall back to OID-based names for
    // backward compat with objects created before v0.32.0.
    let stable_name = get_cdc_name_for_source(source_oid);

    // Get the source table name for the trigger drop.
    let source_table = resolve_relation_name(source_oid).unwrap_or(None);

    // Drop all trigger variants using IF EXISTS — handles both row-level
    // (combined) and statement-level (per-event) triggers safely.
    if let Some(ref table) = source_table {
        // Drop stable-name triggers first, then legacy OID-based triggers.
        let all_triggers: Vec<String> = vec![
            format!("pg_trickle_cdc_{}", stable_name), // row-level combined (stable)
            format!("pg_trickle_cdc_ins_{}", stable_name), // statement INSERT (stable)
            format!("pg_trickle_cdc_upd_{}", stable_name), // statement UPDATE (stable)
            format!("pg_trickle_cdc_del_{}", stable_name), // statement DELETE (stable)
            format!("pg_trickle_cdc_truncate_{}", stable_name), // TRUNCATE (stable)
            format!("pg_trickle_cdc_{}", oid_u32),     // row-level combined (legacy)
            format!("pg_trickle_cdc_ins_{}", oid_u32), // statement INSERT (legacy)
            format!("pg_trickle_cdc_upd_{}", oid_u32), // statement UPDATE (legacy)
            format!("pg_trickle_cdc_del_{}", oid_u32), // statement DELETE (legacy)
            format!("pg_trickle_cdc_truncate_{}", oid_u32), // TRUNCATE (legacy)
        ];
        for trig in &all_triggers {
            let _ = Spi::run(&format!("DROP TRIGGER IF EXISTS {trig} ON {table}")); // nosemgrep: rust.spi.run.dynamic-format — DDL cannot be parameterized; trig is an oid_u32 integer, table is a regclass-quoted identifier.
        }
    }

    // Drop all function variants — stable-name variants first, then legacy.
    let all_fn_suffixes: Vec<String> = vec![
        format!("pg_trickle_cdc_fn_{}", stable_name), // row-level combined (stable)
        format!("pg_trickle_cdc_ins_fn_{}", stable_name), // statement INSERT (stable)
        format!("pg_trickle_cdc_upd_fn_{}", stable_name), // statement UPDATE (stable)
        format!("pg_trickle_cdc_del_fn_{}", stable_name), // statement DELETE (stable)
        format!("pg_trickle_cdc_truncate_fn_{}", stable_name), // TRUNCATE (stable)
        format!("pg_trickle_cdc_fn_{}", oid_u32),     // row-level combined (legacy)
        format!("pg_trickle_cdc_ins_fn_{}", oid_u32), // statement INSERT (legacy)
        format!("pg_trickle_cdc_upd_fn_{}", oid_u32), // statement UPDATE (legacy)
        format!("pg_trickle_cdc_del_fn_{}", oid_u32), // statement DELETE (legacy)
        format!("pg_trickle_cdc_truncate_fn_{}", oid_u32), // TRUNCATE (legacy)
    ];
    for fn_suffix in &all_fn_suffixes {
        let _ = Spi::run(&format!(
            "DROP FUNCTION IF EXISTS {cs}.{fn_s}() CASCADE",
            cs = change_schema,
            fn_s = fn_suffix,
        ));
    }

    Ok(())
}

/// Build typed column definitions for a change buffer table.
/// A44-10 (v0.43.0 — D+I schema): Build typed column definitions for the
/// change buffer table using FLAT column names (no `new_`/`old_` prefix).
///
/// Produces SQL fragments like `,"col" TYPE` for each column in the input.
/// In the D+I schema, the same flat column holds either the old value
/// (action='D' row) or the new value (action='I' row) — the `action` column
/// determines which interpretation applies.
///
/// **Previous wide schema** (< v0.43.0): each column mirrored as
/// `"new_col" TYPE, "old_col" TYPE` and UPDATE stored as a single 'U' row.
/// **D+I schema** (>= v0.43.0): flat `"col" TYPE`, UPDATE decomposed
/// into a D-row + I-row at write time in the CDC trigger.
fn build_typed_col_defs(columns: &[(String, String)]) -> String {
    columns
        .iter()
        .map(|(name, type_name)| {
            let cb_name = cb_col_name(name);
            let qname = cb_name.replace('"', "\"\"");
            format!(",\"{qname}\" {type_name}")
        })
        .collect::<Vec<_>>()
        .join("")
}

pub fn create_change_buffer_table(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    columns: &[(String, String)],
    stable_name: &str,
) -> Result<(), PgTrickleError> {
    // __pgt_row_id is always present as the complete V3 identity.
    // changed_cols is a VARBIT bitmask for UPDATE rows — bit i (leftmost=0)
    // is B'1' when column i changed. NULL for INSERT/DELETE rows.
    let pk_col = ",__pgt_row_id BYTEA NOT NULL,changed_cols VARBIT,capture_relid OID";

    // Build typed column definitions: "new_col" TYPE, "old_col" TYPE
    let typed_col_defs = build_typed_col_defs(columns);

    // Task 3.3: Determine whether to use partitioned buffer tables.
    let partitioning_mode = crate::config::pg_trickle_buffer_partitioning();
    let use_partitioning = partitioning_mode == "on"
        || (partitioning_mode == "auto" && should_auto_partition(source_oid));

    let partition_clause = if use_partitioning {
        " PARTITION BY RANGE (lsn)"
    } else {
        ""
    };

    // COR-003/ARCH-001 (v0.68.0): Use change_buffer_durability GUC to determine
    // table persistence.  Unlogged = UNLOGGED (no WAL, max throughput);
    // Logged/Sync = permanent WAL-logged table.  The Sync variant additionally
    // sets synchronous_commit at the session level but that is handled by the
    // CDC trigger execution path, not at table-creation time.
    let durability = crate::config::pg_trickle_change_buffer_durability();
    let unlogged_kw = if durability == crate::config::ChangeBufferDurability::Unlogged {
        "UNLOGGED "
    } else {
        ""
    };

    // F10 (v0.37.0): __pgt_trace_context column always included in new change buffer
    // tables. Stores the W3C traceparent from session GUC pg_trickle.trace_id at
    // trigger execution time (NULL when GUC not set). Reading/exporting trace context
    // is gated on pg_trickle.enable_trace_propagation = on at refresh time.
    // Always-on column avoids conditional trigger SQL and ALTER TABLE migrations.

    // Preserve CACHE 1 for cursor consumers (#536). Even with CACHE 1,
    // nested statements allocate in capture order, not mutation order.
    // Reconstruct endpoints only from signed images in a complete window.
    // CITUS-4: Use stable_name instead of OID for all object names so that
    // names survive pg_dump/restore and are identical across Citus nodes.
    let sql = format!(
        "CREATE {unlogged_kw}TABLE IF NOT EXISTS {schema}.changes_{name} (\
            change_id             BIGSERIAL,\
            lsn                   PG_LSN NOT NULL,\
            action                CHAR(1) NOT NULL,\
            source_xid            XID DEFAULT pg_current_xact_id()::xid,\
            source_commit_at     TIMESTAMPTZ\
            {pk_col}\
            {typed_col_defs},\
            __pgt_trace_context   TEXT\
        ){partition_clause}",
        schema = change_schema,
        name = stable_name,
    );

    Spi::run(&sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create change buffer table: {}", e))
    })?;

    // R2: Explicitly disable RLS on change buffer tables so CDC trigger
    // inserts always succeed, regardless of any schema-level RLS settings.
    let disable_rls_sql = format!(
        "ALTER TABLE {schema}.changes_{name} DISABLE ROW LEVEL SECURITY",
        schema = change_schema,
        name = stable_name,
    );
    Spi::run(&disable_rls_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to disable RLS on change buffer: {}", e))
    })?;

    // For partitioned tables, create a default partition to accept any LSN
    // values until the first refresh cycle creates a range partition.
    if use_partitioning {
        let default_part_sql = format!(
            "CREATE TABLE IF NOT EXISTS {schema}.changes_{name}_default \
             PARTITION OF {schema}.changes_{name} DEFAULT",
            schema = change_schema,
            name = stable_name,
        );
        Spi::run(&default_part_sql).map_err(|e| {
            PgTrickleError::SpiError(format!("Failed to create default partition: {}", e))
        })?;
    }

    register_change_buffer(
        change_schema,
        &format!("changes_{stable_name}"),
        "BASE",
        source_oid.to_u32() as i64,
        durability,
    )?;

    // AA1: Probe-accelerated covering index; full identity equality remains
    // mandatory in every consumer predicate.
    // CITUS-4: Index name uses stable_name.
    let idx_sql = format!(
        "CREATE INDEX IF NOT EXISTS idx_changes_{name}_lsn_pk_cid \
         ON {schema}.changes_{name} (lsn, pgtrickle.row_probe_v1(__pgt_row_id), change_id) INCLUDE (action)",
        schema = change_schema,
        name = stable_name,
    );
    Spi::run(&idx_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create change buffer index: {}", e))
    })?;

    Ok(())
}

// ── ST-to-ST Change Buffer Infrastructure (Phase 8) ────────────────────

/// Create a change buffer table for a stream table source.
///
/// ST change buffers use `changes_pgt_{pgt_id}` naming to avoid collision
/// with base-table buffers (`changes_{oid}`). With the A44-10 D+I schema,
/// both base-table and ST change buffers share the same flat column layout
/// — flat `"col" TYPE` columns, `action ∈ {'I','D'}`.
///
/// `columns` are the output columns of the upstream ST (name, type pairs).
pub fn create_st_change_buffer_table(
    pgt_id: i64,
    change_schema: &str,
    columns: &[(String, String)],
) -> Result<(), PgTrickleError> {
    // A44-10: Use the same flat column schema as base-table buffers.
    let typed_col_defs = build_typed_col_defs(columns);

    // COR-003/ARCH-001 (v0.68.0): Use change_buffer_durability GUC.
    let durability = crate::config::pg_trickle_change_buffer_durability();
    let unlogged_kw = if durability == crate::config::ChangeBufferDurability::Unlogged {
        "UNLOGGED "
    } else {
        ""
    };

    // Preserve the existing CACHE 1 cursor contract (#536).
    let sql = format!(
        "CREATE {unlogged_kw}TABLE IF NOT EXISTS {schema}.changes_pgt_{id} (\
            change_id             BIGSERIAL,\
            lsn                   PG_LSN NOT NULL,\
            action                CHAR(1) NOT NULL,\
            source_xid            XID,\
            source_commit_at     TIMESTAMPTZ,\
            __pgt_row_id               BYTEA NOT NULL\
            {typed_col_defs},\
            __pgt_trace_context   TEXT\
        )",
        schema = change_schema,
        id = pgt_id,
    );

    Spi::run(&sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create ST change buffer table: {}", e))
    })?;

    // Disable RLS on ST change buffer
    let disable_rls_sql = format!(
        "ALTER TABLE {schema}.changes_pgt_{id} DISABLE ROW LEVEL SECURITY",
        schema = change_schema,
        id = pgt_id,
    );
    Spi::run(&disable_rls_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to disable RLS on ST change buffer: {}", e))
    })?;

    register_change_buffer(
        change_schema,
        &format!("changes_pgt_{pgt_id}"),
        "STREAM_TABLE",
        pgt_id,
        durability,
    )?;

    // Covering index matching base-table buffer pattern
    let idx_sql = format!(
        "CREATE INDEX IF NOT EXISTS idx_changes_pgt_{id}_lsn_pk_cid \
         ON {schema}.changes_pgt_{id} (lsn, pgtrickle.row_probe_v1(__pgt_row_id), change_id) INCLUDE (action)",
        schema = change_schema,
        id = pgt_id,
    );
    Spi::run(&idx_sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to create ST change buffer index: {}", e))
    })?;

    Ok(())
}

/// Drop the change buffer table for a stream table source.
pub fn drop_st_change_buffer_table(pgt_id: i64, change_schema: &str) -> Result<(), PgTrickleError> {
    let sql = format!(
        "DROP TABLE IF EXISTS {schema}.changes_pgt_{id} CASCADE",
        schema = change_schema,
        id = pgt_id,
    );
    Spi::run(&sql).map_err(|e| {
        PgTrickleError::SpiError(format!("Failed to drop ST change buffer table: {}", e))
    })?;
    Spi::run_with_args(
        "DELETE FROM pgtrickle.pgt_change_buffers \
         WHERE source_kind = 'STREAM_TABLE' AND source_id = $1",
        &[pgt_id.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to remove ST change buffer registry row: {}",
            e
        ))
    })?;
    Ok(())
}

/// Check whether a ST change buffer table exists.
pub fn has_st_change_buffer(pgt_id: i64, change_schema: &str) -> bool {
    Spi::get_one::<bool>(&format!(
        "SELECT EXISTS(\
           SELECT 1 FROM pg_class c \
           JOIN pg_namespace n ON n.oid = c.relnamespace \
           WHERE n.nspname = '{schema}' \
             AND c.relname = 'changes_pgt_{id}'\
         )",
        schema = change_schema,
        id = pgt_id,
    ))
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

/// Resolve the output columns of a stream table for ST change buffer creation.
///
/// Returns `(column_name, column_type)` pairs from the ST's storage table,
/// excluding internal columns (`__pgt_row_id`, `__pgt_count`, etc.).
pub fn resolve_st_output_columns(
    pgt_relid: pg_sys::Oid,
) -> Result<Vec<(String, String)>, PgTrickleError> {
    let columns = Spi::connect(|client| {
        let table = client
            .select(
                "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod) AS type_name \
                 FROM pg_attribute a \
                 WHERE a.attrelid = $1 \
                   AND a.attnum > 0 \
                   AND NOT a.attisdropped \
                   AND NOT starts_with(a.attname::text, '__pgt_') \
                 ORDER BY a.attnum",
                None,
                &[pgt_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let mut cols = Vec::new();
        for row in table {
            let name = row
                .get::<String>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let typ = row
                .get::<String>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_else(|| "text".to_string());
            cols.push((name, typ));
        }
        Ok(cols)
    })?;
    Ok(columns)
}

/// Ensure a ST change buffer exists for an upstream ST that has downstream consumers.
///
/// Called when a new dependency is created (create_stream_table with ST source)
/// or during upgrade migration. Idempotent — skips if buffer already exists.
pub fn ensure_st_change_buffer(
    upstream_pgt_id: i64,
    upstream_pgt_relid: pg_sys::Oid,
    change_schema: &str,
) -> Result<(), PgTrickleError> {
    if has_st_change_buffer(upstream_pgt_id, change_schema) {
        return Ok(());
    }

    let columns = resolve_st_output_columns(upstream_pgt_relid)?;
    create_st_change_buffer_table(upstream_pgt_id, change_schema, &columns)
}

/// Count consumers that require a stream-table change buffer.
pub fn count_downstream_st_consumers(pgt_id: i64) -> Result<i64, PgTrickleError> {
    // IMMEDIATE dependants consume changes through IVM triggers, not this
    // buffer. Output-delta consumers still require the same durable capture.
    // Read both consumer classes in one catalog snapshot. A failed query
    // still propagates rather than being interpreted as no consumers.
    Spi::get_one_with_args::<i64>(
        "SELECT (SELECT COUNT(*)::bigint FROM pgtrickle.pgt_dependencies \
         WHERE source_relid = (\
             SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1\
         ) AND source_type = 'STREAM_TABLE' \
           AND EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_stream_tables downstream \
             WHERE downstream.pgt_id = pgt_dependencies.pgt_id \
               AND downstream.refresh_mode <> 'IMMEDIATE'\
           )) + CASE WHEN EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_output_delta_consumers \
             WHERE pgt_id = $1 AND state <> 'DROPPED'\
           ) THEN 1::bigint ELSE 0::bigint END",
        &[pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("downstream consumer discovery: {e}")))?
    .ok_or_else(|| PgTrickleError::InternalError("downstream consumer count returned NULL".into()))
}

/// Called only after finding no eligible consumers and marking suspended
/// dependants for reinitialization. Keep TRUNCATE's lock order and strength:
/// two concurrent probes must not both take ACCESS SHARE then try to upgrade.
fn clear_inactive_st_buffer(pgt_id: i64, change_schema: &str) -> Result<(), PgTrickleError> {
    let name = format!("changes_pgt_{pgt_id}");
    let buffer = crate::sql_builder::qualified(change_schema, &name);
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT to_regclass($1) IS NOT NULL",
        &[buffer.clone().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("checking stream-table buffer {buffer}: {e}")))?
    .unwrap_or(false);
    if !exists {
        return Ok(());
    }

    // nosemgrep: rust.spi.run.dynamic-format — buffer is a quoted schema and numeric stream-table ID.
    Spi::run(&format!("LOCK TABLE {buffer} IN ACCESS EXCLUSIVE MODE"))
        .map_err(|e| PgTrickleError::SpiError(format!("locking inactive buffer {buffer}: {e}")))?;

    // Probe the whole buffer, not just action = 'S'. A second row of any
    // kind disproves cleanliness, even a duplicate of the correct sentinel.
    let sql = format!(
        "SELECT count(*) = 1 AND bool_and(\
             b.lsn = '0/0'::pg_lsn AND b.action = 'S' AND b.__pgt_row_id = (\
                 SELECT pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(sentinel_token::bigint)) \
                 FROM pgtrickle.pgt_change_buffers \
                 WHERE source_kind = 'STREAM_TABLE' AND source_id = $1 AND buffer_key = $2\
             )) \
         FROM (SELECT lsn, action, __pgt_row_id FROM {buffer} LIMIT 2) b"
    );
    let clean = Spi::get_one_with_args::<bool>(&sql, &[pgt_id.into(), name.as_str().into()])
        .map_err(|e| PgTrickleError::SpiError(format!("checking inactive buffer {buffer}: {e}")))?;
    if clean == Some(true) {
        return Ok(());
    }

    // nosemgrep: rust.spi.run.dynamic-format — buffer is a quoted schema and numeric stream-table ID.
    Spi::run(&format!("TRUNCATE TABLE {buffer}")).map_err(|e| {
        PgTrickleError::SpiError(format!(
            "clearing inactive stream-table buffer {buffer}: {e}"
        ))
    })?;
    restore_registered_sentinel(change_schema, &name, "STREAM_TABLE", pgt_id)
}

/// Keep an ST change buffer only while at least one consumer can use its deltas.
///
/// When every downstream ST is suspended or errored, those consumers need a
/// protected reinitialization on resume, so their stale buffered deltas can be
/// discarded. A pending retention detach is temporary and still needs history;
/// output-delta consumers require capture until dropped.
pub fn sync_st_change_buffer_capture(pgt_id: i64) -> Result<bool, PgTrickleError> {
    let has_buffer_consumer = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_stream_tables upstream ON upstream.pgt_relid = d.source_relid \
             JOIN pgtrickle.pgt_stream_tables downstream ON downstream.pgt_id = d.pgt_id \
             WHERE upstream.pgt_id = $1 AND d.source_type = 'STREAM_TABLE' \
               AND downstream.refresh_mode <> 'IMMEDIATE' \
               AND (downstream.status IN ('ACTIVE', 'INITIALIZING') \
                    OR (downstream.status = 'SUSPENDED' \
                        AND downstream.refresh_reason LIKE 'RETENTION_DETACH:%'))\
         ) OR EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_output_delta_consumers \
             WHERE pgt_id = $1 AND state <> 'DROPPED'\
         )",
        &[pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(format!("downstream consumer discovery: {e}")))?
    .unwrap_or(false);

    if has_buffer_consumer {
        return Ok(true);
    }

    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_stream_tables downstream \
         SET needs_reinit = true, updated_at = now() \
         WHERE downstream.status IN ('SUSPENDED', 'ERROR') AND NOT downstream.needs_reinit \
           AND EXISTS (\
             SELECT 1 FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_stream_tables upstream ON upstream.pgt_relid = d.source_relid \
             WHERE d.pgt_id = downstream.pgt_id AND upstream.pgt_id = $1 \
               AND d.source_type = 'STREAM_TABLE' \
               AND downstream.refresh_mode <> 'IMMEDIATE'\
           )",
        &[pgt_id.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "marking suspended downstream tables for reinit: {e}"
        ))
    })?;

    clear_inactive_st_buffer(pgt_id, &crate::config::pg_trickle_change_buffer_schema())?;
    Ok(false)
}

// QUAL-3: CompactionResult moved to src/cdc/compact.rs.
pub use compact::CompactionResult;

/// C-4: Remove only certified zero-sum subsets of the fenced history.
///
/// COR-4: Returns [`CompactionResult`] instead of `Result<i64>` so callers
/// can distinguish "contended" from "nothing to compact".
///
/// Uses `pg_try_advisory_xact_lock` to serialise with concurrent refresh
/// operations — if the lock cannot be acquired, returns `Contended`.
///
/// **Safety:** Uses `change_id` (the BIGSERIAL primary key) for deletion,
/// never `ctid` which is unstable under concurrent VACUUM.
pub fn compact_change_buffer(
    change_schema: &str,
    source_oid: u32,
    prev_lsn: &str,
    new_lsn: &str,
) -> Result<CompactionResult, PgTrickleError> {
    let threshold = crate::config::pg_trickle_compact_threshold();
    if threshold <= 0 {
        return Ok(CompactionResult::BelowThreshold);
    }

    // CITUS-4: Use stable buffer name (v0.32.0+).
    let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid));

    // Quick count check — skip if below threshold.
    let pending_count: i64 = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM (\
           SELECT 1 FROM \"{schema}\".{buf} \
           WHERE action IN ('I', 'D') \
             AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn \
           LIMIT {limit}\
         ) __pgt_cnt",
        schema = change_schema,
        buf = buf_name,
        limit = threshold + 1,
    ))
    .unwrap_or(Some(0))
    .unwrap_or(0);

    if pending_count <= threshold {
        return Ok(CompactionResult::BelowThreshold);
    }

    // Acquire unified per-source retention lock BEFORE reading catalog facts
    // or shadow-build pins (#1519 I-4).
    let got_lock = crate::refresh::shadow_lifecycle::acquire_retention_xact_lock(
        pg_sys::Oid::from(source_oid),
        false,
    )?;
    if !got_lock {
        pgrx::debug1!(
            "[pg_trickle] C-4: skipping compaction for changes_{} (retention lock busy)",
            source_oid,
        );
        crate::shmem::increment_cdc_compact_contended();
        return Ok(CompactionResult::Contended);
    }

    if crate::refresh::shadow_lifecycle::is_source_pinned_by_shadow_build(source_oid)? {
        pgrx::debug1!(
            "[pg_trickle] #1519 I-4: skipping compaction for changes_{} (pinned by active shadow build)",
            source_oid,
        );
        return Ok(CompactionResult::BelowThreshold);
    }

    // ponytail: keep shared/keyless histories intact; compact them only with
    // a multiplicity-preserving algorithm that respects every consumer frontier.
    let (has_immediate_unique_identity, has_single_consumer, has_truncate_barrier, has_delete) =
        Spi::connect(|client| {
            let facts = client
                .select(
                    &format!(
                        "SELECT EXISTS (SELECT 1 FROM pg_constraint
                                        WHERE conrelid = $1 AND contype = 'p' AND NOT condeferrable),
                                (SELECT count(DISTINCT pgt_id) FROM pgtrickle.pgt_dependencies
                                 WHERE source_relid = $1) = 1,
                                COALESCE(b.has_truncate, false),
                                COALESCE(b.has_delete, false)
                           FROM (
                             SELECT bool_or(action = 'T') AS has_truncate,
                                    bool_or(action = 'D') AS has_delete
                               FROM \"{schema}\".{buffer}
                              WHERE action IN ('D', 'T')
                                AND lsn > '{prev_lsn}'::pg_lsn
                                AND lsn <= '{new_lsn}'::pg_lsn
                           ) b",
                        schema = change_schema,
                        buffer = buf_name,
                    ),
                    None,
                    &[pg_sys::Oid::from(source_oid).into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let row = facts.first();
            Ok::<_, PgTrickleError>((
                row.get::<bool>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(4)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
            ))
        })?;
    if !should_execute_compaction(
        crate::cdc_elision::can_compact_history(
            has_immediate_unique_identity,
            has_single_consumer,
            has_truncate_barrier,
        ),
        has_delete,
    ) {
        return Ok(CompactionResult::BelowThreshold);
    }

    let table = crate::sql_builder::qualified(change_schema, &buf_name);
    let compact_sql = build_compact_sql(&table, prev_lsn, new_lsn, &compact_payload(&table)?, true);

    let deleted = Spi::connect_mut(|client| {
        let result = client
            .update(&compact_sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(format!("C-4 compaction failed: {}", e)))?;
        Ok::<i64, PgTrickleError>(result.len() as i64)
    })?;

    if deleted > 0 {
        pgrx::info!(
            "[pg_trickle] C-4: compacted changes_{} — removed {} rows ({} pending → {})",
            source_oid,
            deleted,
            pending_count,
            pending_count - deleted,
        );
    }

    Ok(CompactionResult::Compacted(deleted))
}

/// DAG-5: Compact an ST change buffer (`changes_pgt_{pgt_id}`).
///
/// Applies the same net-effect computation as [`compact_change_buffer`] to
/// ST-to-ST change buffers. During rapid-fire upstream refreshes, multiple
/// rounds of I/D pairs for the same `__pgt_row_id` accumulate between downstream
/// reads. This function:
///
/// Keeps the minimal endpoints for each `__pgt_row_id`: none for I→D, both for
/// D→I, only the last row for I→I, and only the first row for D→D.
///
/// Called from `execute_refresh()` before the downstream reads its ST sources'
/// change buffers. Uses the same compaction threshold as base-table compaction.
pub fn compact_st_change_buffer(
    change_schema: &str,
    pgt_id: i64,
    prev_lsn: &str,
    new_lsn: &str,
) -> Result<i64, PgTrickleError> {
    let threshold = crate::config::pg_trickle_compact_threshold();
    if threshold <= 0 {
        return Ok(0);
    }

    // Quick count check — skip if below threshold.
    let pending_count: i64 = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM (\
           SELECT 1 FROM \"{schema}\".changes_pgt_{id} \
           WHERE action IN ('I', 'D') \
             AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn \
           LIMIT {limit}\
         ) __pgt_cnt",
        schema = change_schema,
        id = pgt_id,
        limit = threshold + 1,
    ))
    .unwrap_or(Some(0))
    .unwrap_or(0);

    if pending_count <= threshold {
        return Ok(0);
    }

    let Some(st_relid) = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    else {
        return Ok(0);
    };

    // Acquire unified per-source retention lock BEFORE reading catalog facts
    // or shadow-build pins (#1519 I-4).
    let got_lock = crate::refresh::shadow_lifecycle::acquire_retention_xact_lock(st_relid, false)?;
    if !got_lock {
        pgrx::debug1!(
            "[pg_trickle] DAG-5: skipping ST buffer compaction for changes_pgt_{} (retention lock busy)",
            pgt_id,
        );
        return Ok(0);
    }

    if crate::refresh::shadow_lifecycle::is_source_pinned_by_shadow_build(st_relid.to_u32())? {
        pgrx::debug1!(
            "[pg_trickle] #1519 I-4: skipping ST buffer compaction for changes_pgt_{} (pinned by active shadow build)",
            pgt_id,
        );
        return Ok(0);
    }

    // The row-id index is the ST equivalent of a source primary key. Keep the
    // same verified one-consumer and no-reset-window gate for both buffers.
    let (has_immediate_unique_identity, has_single_consumer, has_truncate_barrier, has_delete) =
        Spi::connect(|client| {
            let facts = client
                .select(
                    &format!(
                        "SELECT EXISTS (
                             SELECT 1 FROM pgtrickle.pgt_stream_tables st
                             JOIN pg_index i ON i.indrelid = st.pgt_relid
                             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                             WHERE st.pgt_id = $1 AND a.attname = '__pgt_row_id'
                               AND i.indisunique AND i.indisvalid AND i.indimmediate
                               AND i.indnkeyatts = 1 AND i.indpred IS NULL AND i.indexprs IS NULL
                         ),
                         (SELECT count(DISTINCT dep.pgt_id)
                          FROM pgtrickle.pgt_dependencies dep
                          JOIN pgtrickle.pgt_stream_tables st ON st.pgt_relid = dep.source_relid
                          WHERE st.pgt_id = $1) = 1,
                         COALESCE(b.has_truncate, false),
                         COALESCE(b.has_delete, false)
                         FROM (
                             SELECT bool_or(action = 'T') AS has_truncate,
                                    bool_or(action = 'D') AS has_delete
                               FROM \"{schema}\".changes_pgt_{id}
                              WHERE action IN ('D', 'T')
                                AND lsn > '{prev_lsn}'::pg_lsn
                                AND lsn <= '{new_lsn}'::pg_lsn
                         ) b",
                        schema = change_schema,
                        id = pgt_id,
                    ),
                    None,
                    &[pgt_id.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let row = facts.first();
            Ok::<_, PgTrickleError>((
                row.get::<bool>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
                row.get::<bool>(4)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false),
            ))
        })?;
    if !should_execute_compaction(
        crate::cdc_elision::can_compact_history(
            has_immediate_unique_identity,
            has_single_consumer,
            has_truncate_barrier,
        ),
        has_delete,
    ) {
        return Ok(0);
    }

    let table = crate::sql_builder::qualified(change_schema, &format!("changes_pgt_{pgt_id}"));
    let compact_sql =
        build_compact_sql(&table, prev_lsn, new_lsn, &compact_payload(&table)?, false);

    let deleted = Spi::connect_mut(|client| {
        let result = client.update(&compact_sql, None, &[]).map_err(|e| {
            PgTrickleError::SpiError(format!("DAG-5 ST buffer compaction failed: {}", e))
        })?;
        Ok::<i64, PgTrickleError>(result.len() as i64)
    })?;

    if deleted > 0 {
        pgrx::info!(
            "[pg_trickle] DAG-5: compacted changes_pgt_{} — removed {} rows ({} pending → {})",
            pgt_id,
            deleted,
            pending_count,
            pending_count - deleted,
        );
    }

    Ok(deleted)
}

/// Pure predicate: skip expensive window-function compaction when the checked
/// barrier disallows compaction or when no `D` row exists in an
/// immediate-unique-identity window (insert-only keys cannot repeat or cancel
/// without a delete).
fn should_execute_compaction(barrier_allows: bool, has_delete: bool) -> bool {
    barrier_allows && has_delete
}

// Read the buffer layout, including captured columns no longer projected by
// the current consumer. Compare typed images without invoking type senders.
fn compact_payload(table: &str) -> Result<String, PgTrickleError> {
    Spi::get_one_with_args::<String>(
        "SELECT string_agg(pg_catalog.quote_ident(attname),', ' ORDER BY attnum)
           FROM pg_catalog.pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped
             AND attname NOT IN ('change_id','lsn','action','source_xid','source_commit_at',
                                 'changed_cols','__pgt_trace_context')",
        &[table.into()]
    ).map_err(|e|PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(||PgTrickleError::InternalError(format!("missing CDC payload in {table}")))
}

// Ordered pruning only proposes a subset. A nested statement may invalidate
// the proposal. Never delete a bucket unless its exact signed sum is zero.
fn build_compact_sql(
    table: &str,
    prev_lsn: &str,
    new_lsn: &str,
    payload: &str,
    base: bool,
) -> String {
    let prune =
        crate::cdc_elision::compaction_prune_sql("first_act", "last_act", "rn_asc", "rn_desc");
    let weight = crate::cdc_elision::image_event_weight_sql("action");
    // An UPDATE mask describes the original pair, not the surviving pair.
    // Clear it for survivors of changed keys in the same atomic command.
    let reset = if base {
        format!(
            ", reset_masks AS (UPDATE {table} SET changed_cols=NULL
          WHERE changed_cols IS NOT NULL AND change_id IN (
            SELECT change_id FROM ranked WHERE __pgt_row_id IN (SELECT __pgt_row_id FROM removable)
            EXCEPT SELECT change_id FROM removable))"
        )
    } else {
        String::new()
    };
    // A singleton cannot balance. Of two events, only I then D can
    // cancel: D then I preserves both endpoints, even for identical
    // images. Admit every longer history (including nested statements)
    // as a whole so ranking and mask resets see all of its events.
    let window = format!(
        "action IN ('I','D') AND lsn > '{prev_lsn}'::pg_lsn AND lsn <= '{new_lsn}'::pg_lsn"
    );
    format!(
        "WITH candidate_keys AS (
           SELECT __pgt_row_id FROM {table} WHERE {window}
           GROUP BY __pgt_row_id
           HAVING count(*) > 2
               OR min(change_id) FILTER (WHERE action = 'I')
                  < max(change_id) FILTER (WHERE action = 'D')
         ), ranked AS MATERIALIZED (
           SELECT change_id,__pgt_row_id,action,
                  dense_rank() OVER (PARTITION BY __pgt_row_id ORDER BY ROW({payload}) USING OPERATOR(pg_catalog.*<)) AS image_rank,
                  ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id) AS rn_asc,
                  ROW_NUMBER() OVER (PARTITION BY __pgt_row_id ORDER BY change_id DESC) AS rn_desc,
                  FIRST_VALUE(action) OVER (PARTITION BY __pgt_row_id ORDER BY change_id) AS first_act,
                  LAST_VALUE(action) OVER (PARTITION BY __pgt_row_id ORDER BY change_id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_act
             FROM {table} WHERE {window}
              AND __pgt_row_id IN (SELECT __pgt_row_id FROM candidate_keys)
         ), removable AS MATERIALIZED (
            SELECT change_id,__pgt_row_id FROM (
                SELECT change_id,__pgt_row_id,SUM({weight}) OVER (PARTITION BY __pgt_row_id,image_rank) AS balance
                  FROM ranked WHERE {prune}
            ) proposed WHERE balance=0
         ){reset}
         DELETE FROM {table} WHERE change_id IN (SELECT change_id FROM removable)"
    )
}

// Compaction uses unified (RETENTION_LOCK_NS, source_oid) in shadow_lifecycle.

/// Task 3.3: Check whether the given source table's effective refresh schedule
/// warrants auto-partitioning (>= 30 s).
fn should_auto_partition(source_oid: pg_sys::Oid) -> bool {
    // Look up schedules for all stream tables that depend on this source.
    // If ALL consumers refresh at >= 30 s intervals, the DDL overhead per
    // cycle is worthwhile.
    let default_secs = crate::config::pg_trickle_default_schedule_seconds() as i64;

    let schedules: Vec<Option<String>> = Spi::connect(|client| {
        let table = client
            .select(
                &format!(
                    "SELECT s.schedule::text AS sched \
                     FROM pgtrickle.pgt_stream_tables s \
                     JOIN pgtrickle.pgt_dependencies d ON d.pgt_id = s.pgt_id \
                     WHERE d.source_relid = {oid} AND d.source_type = 'TABLE'",
                    oid = source_oid.to_u32(),
                ),
                None,
                &[],
            )
            .ok()?;
        let mut v = Vec::new();
        for row in table {
            v.push(row.get_by_name::<String, _>("sched").ok().flatten());
        }
        Some(v)
    })
    .unwrap_or_default();

    if schedules.is_empty() {
        return false;
    }

    // Parse each schedule text into seconds; treat unparseable schedules
    // (cron, 'calculated', NULL) as the global default.
    let min_secs = schedules
        .iter()
        .map(|s| {
            s.as_deref()
                .and_then(|txt| crate::api::parse_duration(txt).ok())
                .unwrap_or(default_secs)
        })
        .min()
        .unwrap_or(0);

    min_secs >= 30
}

/// Task 3.3: Check if a change buffer table is partitioned.
pub fn is_buffer_partitioned(change_schema: &str, source_oid: u32) -> bool {
    let buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid));
    Spi::get_one::<bool>(&format!(
        "SELECT c.relkind = 'p' \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{buf_name}'",
        schema = change_schema,
        buf_name = buf_name,
    ))
    .unwrap_or(Some(false))
    .unwrap_or(false)
}

/// Task 3.3: Detach and drop consumed partitions from a partitioned buffer table.
///
/// After a refresh cycle consumes all changes up to `safe_lsn`, any
/// partitions whose upper bound is <= `safe_lsn` are fully consumed and
/// can be detached + dropped.  This is O(1) — no VACUUM needed.
///
/// The default partition is never detached.
pub fn detach_consumed_partitions(
    change_schema: &str,
    source_oid: u32,
    safe_lsn: &str,
) -> Result<u32, PgTrickleError> {
    if !crate::refresh::shadow_lifecycle::acquire_retention_xact_lock(
        pg_sys::Oid::from(source_oid),
        false,
    )? {
        return Ok(0);
    }
    let pins = crate::refresh::shadow_lifecycle::active_shadow_pins_for_source(
        source_oid,
        crate::version::FrontierSourceKey::BaseRelation(source_oid),
    )?;
    let Some(effective_safe_lsn) =
        crate::refresh::shadow_lifecycle::compute_effective_gc_lsn(&[Some(safe_lsn)], &pins, false)
    else {
        return Ok(0);
    };
    let safe_lsn = effective_safe_lsn.as_str();
    // Find child partitions with range upper bound <= safe_lsn.
    // pg_catalog.pg_partition_upper_bound() is PG 14+ but we need to
    // parse pg_get_expr(relpartbound) for portability.
    //
    // Partition naming convention: changes_{oid}_p{seq}
    // Each has a bound like: FOR VALUES FROM ('X/Y') TO ('A/B')
    // We find partitions whose upper bound <= safe_lsn.
    let partitions: Vec<(String, String)> = Spi::connect(|client| {
        let sql = format!(
            "SELECT c.relname::text, \
                    pg_get_expr(c.relpartbound, c.oid)::text AS bound_expr \
             FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE i.inhparent = ('{schema}.{buf_name}')::regclass \
               AND n.nspname = '{schema}' \
               AND c.relname != '{buf_name}_default'",
            schema = change_schema,
            buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid)),
        );
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut parts = Vec::new();
        for row in result {
            let name: String = row.get(1).unwrap_or(None).unwrap_or_default();
            let bound: String = row.get(2).unwrap_or(None).unwrap_or_default();
            parts.push((name, bound));
        }
        Ok::<_, PgTrickleError>(parts)
    })?;

    let mut detached = 0u32;
    for (part_name, bound_expr) in &partitions {
        // Parse upper bound from "FOR VALUES FROM ('X/Y') TO ('A/B')"
        let upper = match parse_partition_upper_bound(bound_expr) {
            Some(u) => u,
            None => continue,
        };

        // Compare: upper_bound <= safe_lsn
        let is_consumed =
            Spi::get_one::<bool>(&format!("SELECT '{upper}'::pg_lsn <= '{safe_lsn}'::pg_lsn",))
                .unwrap_or(Some(false))
                .unwrap_or(false);

        if is_consumed {
            // Keep the crash-recovery sentinel even if an administrator
            // placed it in an explicit low-LSN partition rather than DEFAULT.
            let child = crate::sql_builder::qualified(change_schema, part_name);
            // nosemgrep: rust.spi.query.dynamic-format — child uses qualified() to quote both identifiers; action is a fixed literal.
            let has_sentinel = Spi::get_one::<bool>(&format!(
                "SELECT EXISTS (SELECT 1 FROM {child} WHERE action = 'S')"
            ))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(true);
            if has_sentinel {
                continue;
            }
            // CONCURRENTLY is not available inside a transaction, so use
            // plain DETACH + DROP.
            let detach_sql = format!(
                "ALTER TABLE \"{schema}\".\"{buf_name}\" DETACH PARTITION \"{schema}\".\"{part}\"",
                schema = change_schema,
                buf_name = buffer_base_name_for_oid(pg_sys::Oid::from(source_oid)),
                part = part_name,
            );
            if let Err(e) = Spi::run(&detach_sql) {
                pgrx::warning!(
                    "[pg_trickle] Failed to detach partition {}: {}",
                    part_name,
                    e
                );
                continue;
            }
            let drop_sql = format!(
                "DROP TABLE IF EXISTS \"{schema}\".\"{part}\"",
                schema = change_schema,
                part = part_name,
            );
            if let Err(e) = Spi::run(&drop_sql) {
                pgrx::warning!(
                    "[pg_trickle] Failed to drop detached partition {}: {}",
                    part_name,
                    e
                );
            }
            detached += 1;
        }
    }

    Ok(detached)
}

/// Parse the upper bound LSN from a partition bound expression.
///
/// Input format: `FOR VALUES FROM ('0/1234') TO ('0/5678')`
/// Returns: `Some("0/5678")`
fn parse_partition_upper_bound(bound_expr: &str) -> Option<String> {
    // Look for "TO ('" and extract the LSN between the quotes.
    let to_idx = bound_expr.find("TO ('")?;
    let start = to_idx + 5; // skip "TO ('"
    let rest = &bound_expr[start..];
    let end = rest.find("')")?;
    Some(rest[..end].to_string())
}

/// Task 3.5: Extend an existing change buffer table after ADD COLUMN DDL on the
/// source table, and rebuild the CDC trigger function in-place — without a full
/// ST reinitialize.
///
/// For each source column that does **not** yet have a corresponding `new_<col>`
/// column in the change buffer:
/// - `ALTER TABLE changes_{oid} ADD COLUMN IF NOT EXISTS "new_<col>" <type>`
/// - `ALTER TABLE changes_{oid} ADD COLUMN IF NOT EXISTS "old_<col>" <type>`
///
/// After the buffer is extended the CDC trigger function is recreated via
/// `rebuild_cdc_trigger_function`, and the stored column snapshot is refreshed
/// so that the next DDL event picks up the new baseline correctly.
pub fn alter_change_buffer_add_columns(
    source_oid: pg_sys::Oid,
    change_schema: &str,
    pgt_id: i64,
) -> Result<(), PgTrickleError> {
    // Resolve current source columns.
    let source_cols = resolve_source_column_defs(source_oid)?;

    // Resolve the buffer base name (stable name or OID fallback).
    let buf_base = buffer_base_name_for_oid(source_oid);

    // Query existing columns in the change buffer.
    let buffer_table = format!("{}.{}", change_schema, buf_base);
    let existing_sql = format!(
        "SELECT attname::text FROM pg_attribute \
         WHERE attrelid = '{}'::regclass AND attnum > 0 AND NOT attisdropped",
        buffer_table.replace('\'', "''"),
    );
    let existing_set: std::collections::HashSet<String> = Spi::connect(|client| {
        let rows = client
            .select(&existing_sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut s = std::collections::HashSet::new();
        for row in rows {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            s.insert(name);
        }
        Ok(s)
    })?;

    // For each source column missing from the buffer, add both new_ and old_ variants.
    // Ensure changed_cols VARBIT column exists (WB-1: migrated from BIGINT).
    if !existing_set.contains("changed_cols") {
        let add_sql = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS changed_cols VARBIT",
            schema = change_schema,
            buf = buf_base,
        );
        if let Err(e) = Spi::run(&add_sql) {
            pgrx::debug1!(
                "[pg_trickle] alter_change_buffer_add_columns: failed to add changed_cols: {e}"
            );
        }
    } else {
        // atttypid 20 = int8 (BIGINT). NULL-out existing rows — changed_cols
        // is a performance hint only; losing old bitmasks is safe.
        let is_bigint: bool = Spi::get_one::<bool>(&format!(
            "SELECT a.atttypid = 20 \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{schema}' AND c.relname = '{buf}' \
             AND a.attname = 'changed_cols' AND a.attnum > 0 AND NOT a.attisdropped",
            schema = change_schema,
            buf = buf_base,
        ))
        .unwrap_or(Some(false))
        .unwrap_or(false);
        if is_bigint {
            let migrate_sql = format!(
                "ALTER TABLE {schema}.{buf} \
                 ALTER COLUMN changed_cols TYPE VARBIT USING NULL",
                schema = change_schema,
                buf = buf_base,
            );
            if let Err(e) = Spi::run(&migrate_sql) {
                pgrx::debug1!(
                    "[pg_trickle] alter_change_buffer_add_columns: \
                     failed to migrate changed_cols to VARBIT: {e}"
                );
            }
        }
    }

    // F10 (v0.37.0): Ensure __pgt_trace_context column exists (upgrade migration path).
    // Fresh change buffers created in v0.37.0+ always have the column; buffers from
    // v0.36.0 or earlier need the column added here so the rebuilt trigger function works.
    if !existing_set.contains("__pgt_trace_context") {
        let add_trace_sql = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS __pgt_trace_context TEXT",
            schema = change_schema,
            buf = buf_base,
        );
        if let Err(e) = Spi::run(&add_trace_sql) {
            pgrx::debug1!(
                "[pg_trickle] alter_change_buffer_add_columns: \
                 failed to add __pgt_trace_context: {e}"
            );
        }
    }

    // v0.90.0: provenance is nullable so existing buffered rows remain safe
    // but are excluded from exact freshness samples.
    if !existing_set.contains("source_xid") {
        let add_source_xid = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS source_xid XID",
            schema = change_schema,
            buf = buf_base,
        );
        Spi::run(&add_source_xid).map_err(|e| {
            PgTrickleError::SpiError(format!("Failed to add source_xid to change buffer: {e}"))
        })?;
    }
    if !existing_set.contains("source_commit_at") {
        let add_source_commit = format!(
            "ALTER TABLE {schema}.{buf} ADD COLUMN IF NOT EXISTS source_commit_at TIMESTAMPTZ",
            schema = change_schema,
            buf = buf_base,
        );
        Spi::run(&add_source_commit).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "Failed to add source_commit_at to change buffer: {e}"
            ))
        })?;
    }

    for (col_name, col_type) in &source_cols {
        // A44-10 (D+I schema): add flat column "col" instead of "new_col"/"old_col".
        // Use cb_col_name() so reserved names (e.g. "action") are stored as "__usr_action".
        let cb_name = cb_col_name(col_name);
        if !existing_set.contains(cb_name.as_str()) {
            let qcol = cb_name.replace('"', "\"\"");
            let qtype = col_type.as_str();
            let add_flat = format!(
                "ALTER TABLE {schema}.{buf} \
                 ADD COLUMN IF NOT EXISTS \"{qcol}\" {qtype}",
                schema = change_schema,
                buf = buf_base,
            );
            Spi::run(&add_flat).map_err(|e| {
                PgTrickleError::SpiError(format!(
                    "Failed to add {} column to change buffer: {}",
                    col_name, e
                ))
            })?;
        }
    }

    // Rebuild CDC trigger function to capture the new columns.
    rebuild_cdc_trigger_function(source_oid, change_schema)?;

    // Refresh stored column snapshot so the next DDL event uses the updated baseline.
    if let Err(e) = crate::catalog::store_column_snapshot_for_pgt_id(pgt_id, source_oid) {
        pgrx::debug1!(
            "[pg_trickle] alter_change_buffer_add_columns: failed to refresh snapshot for ST {}: {}",
            pgt_id,
            e
        );
    }

    Ok(())
}

// ── PK hash helpers ─────────────────────────────────────────────────

/// Resolve all user column definitions for a source table.
///
/// Returns `(column_name, sql_type_name)` pairs using `format_type()` to
/// get the full SQL type including modifiers (e.g. `numeric`, `character varying(100)`).
///
/// Used by `create_change_buffer_table()` and `create_change_trigger()`
/// to generate typed change buffer columns and per-column trigger INSERTs.
pub fn resolve_source_column_defs(
    source_oid: pg_sys::Oid,
) -> Result<Vec<(String, String)>, PgTrickleError> {
    let sql = format!(
        "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) \
         FROM pg_attribute a \
         WHERE a.attrelid = {} AND a.attnum > 0 AND NOT a.attisdropped \
           AND a.attgenerated = '' \
         ORDER BY a.attnum",
        source_oid.to_u32(),
    );

    Spi::connect(|client| {
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut cols = Vec::new();
        for row in result {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            let type_name: String = row
                .get(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_else(|| "text".to_string());
            cols.push((name, type_name));
        }
        Ok(cols)
    })
}

/// Resolves the subset of columns required by all downstream stream tables for
/// CDC capture of `source_oid` (F15: Selective CDC Column Capture).
///
/// ## Algorithm
/// 1. Query `pgt_dependencies` for the **union** of `columns_used` across every
///    ST that lists `source_oid` as a base-table dependency.
/// 2. If any ST has `columns_used = NULL` (meaning "all columns", e.g. `SELECT *`),
///    fall back to the full column list to avoid silently dropping needed columns.
/// 3. Always include PK columns (required for `__pgt_row_id` computation and row
///    identity in the change buffer — dropping them would break CDC correctness).
/// 4. Filter `resolve_source_column_defs` to the union ∪ PK set and return only
///    those (column_name, type) pairs in original table ordinal order.
///
/// When the catalog contains no dependencies yet (first-time setup before the
/// ST row has been written), `union_referenced_columns_for_source` returns `None`
/// and this function also falls back to full capture.
pub fn resolve_referenced_column_defs(
    source_oid: pg_sys::Oid,
) -> Result<Vec<(String, String)>, PgTrickleError> {
    // Step 1: ask the catalog for the minimal column set across all downstream STs.
    let maybe_referenced =
        crate::catalog::StDependency::union_referenced_columns_for_source(source_oid)?;

    let referenced = match maybe_referenced.as_deref() {
        // NULL in any row, no rows, or empty list → we cannot safely omit anything.
        None | Some([]) => return resolve_source_column_defs(source_oid),
        Some(cols) => cols.to_vec(),
    };

    // Step 2: always include PK columns.
    let pk_cols = resolve_pk_columns(source_oid)?;

    // A keyless CDC identity includes every source attribute, even if
    // consumers currently reference only a subset of the payload.
    if pk_cols.is_empty() {
        return resolve_source_column_defs(source_oid);
    }

    // Quoted PostgreSQL identifiers are case-sensitive. Keep the catalog and
    // parser spellings exact; unquoted identifiers have already been folded by
    // PostgreSQL before they reach this path.
    let mut keep: std::collections::HashSet<String> = referenced.iter().cloned().collect();
    for pk in &pk_cols {
        keep.insert(pk.clone());
    }

    // Step 3: filter the full column list to the keep set, preserving ordinal order.
    let all_cols = resolve_source_column_defs(source_oid)?;
    let filtered: Vec<(String, String)> = all_cols
        .into_iter()
        .filter(|(name, _)| keep.contains(name))
        .collect();

    // Safety: if the filter would drop all columns (should not happen), fall back.
    if filtered.is_empty() {
        return resolve_source_column_defs(source_oid);
    }

    Ok(filtered)
}

/// Returns `true` when F15 selective capture would restrict the tracked columns
/// for `source_oid` (i.e. not every column on the source is needed).
///
/// Used in monitoring and explain output to indicate that column-level pruning
/// is active for a given source table.
pub fn is_selective_capture_active(source_oid: pg_sys::Oid) -> bool {
    // Selective capture is active when the union of referenced columns is
    // a strict subset of the full column list.
    let Ok(Some(referenced)) =
        crate::catalog::StDependency::union_referenced_columns_for_source(source_oid)
    else {
        return false;
    };
    let Ok(pk_cols) = resolve_pk_columns(source_oid) else {
        return false;
    };
    if pk_cols.is_empty() {
        return false;
    }
    let Ok(all_cols) = resolve_source_column_defs(source_oid) else {
        return false;
    };
    let mut keep: std::collections::HashSet<String> = referenced.iter().cloned().collect();
    for pk in &pk_cols {
        keep.insert(pk.clone());
    }
    keep.len() < all_cols.len()
}

/// Deferred keys cannot pair statement transition rows by key within a transaction.
pub fn has_immediate_primary_key(source_oid: pg_sys::Oid) -> Result<bool, PgTrickleError> {
    Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
         WHERE conrelid=$1 AND contype='p' AND NOT condeferrable)",
        &[source_oid.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "source {} key constraints: {e}",
            source_oid.to_u32()
        ))
    })
    .map(|found| found.unwrap_or(false))
}

/// Resolve primary key column names in key order; missing keys return an empty list.
pub fn resolve_pk_columns(source_oid: pg_sys::Oid) -> Result<Vec<String>, PgTrickleError> {
    let sql = format!(
        "SELECT a.attname::text \
         FROM pg_constraint c \
         JOIN pg_attribute a ON a.attrelid = c.conrelid \
           AND a.attnum = ANY(c.conkey) \
         WHERE c.conrelid = {} AND c.contype = 'p' \
         ORDER BY array_position(c.conkey, a.attnum)",
        source_oid.to_u32(),
    );

    Spi::connect(|client| {
        let result = client
            .select(&sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut pk_cols = Vec::new();
        for row in result {
            let name: String = row
                .get(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or_default();
            pk_cols.push(name);
        }
        Ok(pk_cols)
    })
}

/// RLS-3: Return the schema-qualified name of the first relation among
/// `oids` that has row-level security enabled, or `None` if none do.
///
/// Differential and IMMEDIATE maintenance can only check whether a row is
/// visible in the *current* state of a source table — they cannot
/// reconstruct whether an old row image was ever visible to the stream
/// owner before a policy-relevant UPDATE/DELETE. Callers use this to keep
/// RLS-protected sources on FULL refresh, which always re-evaluates the
/// defining query under the owner's current row_security from scratch.
pub(crate) fn first_rls_enabled_source(oids: &[u32]) -> Result<Option<String>, PgTrickleError> {
    for &oid in oids {
        let found = Spi::connect(|client| {
            let mut rows = client
                .select(
                    "SELECT format('%I.%I', n.nspname, c.relname) \
                     FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE c.oid = $1 AND c.relrowsecurity",
                    None,
                    &[pg_sys::Oid::from(oid).into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            rows.next()
                .map(|row| {
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError(
                                "RLS source name unexpectedly returned NULL".into(),
                            )
                        })
                })
                .transpose()
        })?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

/// Return the first RLS-enabled source that the given role cannot bypass.
/// PostgreSQL roles with `rolsuper` or `rolbypassrls` bypass RLS even when a
/// table has `FORCE ROW LEVEL SECURITY` set.
pub(crate) fn first_rls_source_for_role(
    oids: &[u32],
    role_oid: pg_sys::Oid,
) -> Result<Option<String>, PgTrickleError> {
    let bypasses_rls = Spi::get_one_with_args::<bool>(
        "SELECT rolsuper OR rolbypassrls \
           FROM pg_catalog.pg_roles \
          WHERE oid = $1",
        &[role_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);

    if bypasses_rls {
        Ok(None)
    } else {
        first_rls_enabled_source(oids)
    }
}

/// Build PL/pgSQL expressions for computing `__pgt_row_id` in a CDC trigger.
///
/// Returns `(new_expr, old_expr)` — the expression using NEW record keys
/// and the expression using OLD record keys respectively.
///
/// For a single-column PK `id`, emits a typed `SCAN_KEY` record identity.
///
/// **S10 — Keyless tables:** When `pk_columns` is empty, computes an
/// all-column content hash from `all_columns` so that every row gets a
/// meaningful `__pgt_row_id` even without a primary key.
fn build_pk_hash_trigger_exprs(
    pk_columns: &[String],
    all_columns: &[(String, String)],
) -> (String, String) {
    let domain = if pk_columns.is_empty() {
        "KEYLESS_ROW"
    } else {
        "SCAN_KEY"
    };
    // Determine effective hash columns: PK if available, otherwise all columns.
    let hash_cols: Vec<String> = if pk_columns.is_empty() {
        all_columns.iter().map(|(name, _)| name.clone()).collect()
    } else {
        pk_columns.to_vec()
    };

    if hash_cols.is_empty() {
        // Degenerate case: table with zero columns (shouldn't happen).
        return (
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string(),
            "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string(),
        );
    }

    if hash_cols.len() == 1 {
        let col = format!("\"{}\"", hash_cols[0].replace('"', "\"\""));
        let sql_type = all_columns
            .iter()
            .find(|(name, _)| name == &hash_cols[0])
            .map(|(_, sql_type)| sql_type.as_str())
            .unwrap_or("");
        let expr = |prefix: &str| {
            let value = format!("{prefix}.{col}");
            scalar_pk_row_id_expr(domain, &value, sql_type)
                .unwrap_or_else(|| format!("pgtrickle.encode_row_id_v3('{domain}', ROW({value}))"))
        };
        (expr("NEW"), expr("OLD"))
    } else {
        let new_items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("NEW.\"{}\"", c.replace('"', "\"\"")))
            .collect();
        let old_items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("OLD.\"{}\"", c.replace('"', "\"\"")))
            .collect();
        (
            crate::hash::build_row_identity_expr(domain, &new_items),
            crate::hash::build_row_identity_expr(domain, &old_items),
        )
    }
}

/// Build the same complete row identity used by the row CDC trigger for a
/// source-row alias. This is used only to verify newly attached chunk contents.
pub(crate) fn source_row_id_expr(
    source_oid: pg_sys::Oid,
    row_alias: &str,
) -> Result<String, PgTrickleError> {
    let pk_columns = resolve_pk_columns(source_oid)?;
    let columns = resolve_source_column_defs(source_oid)?;
    let (expr, _) = build_pk_hash_trigger_exprs(&pk_columns, &columns);
    Ok(expr.replace("NEW.", &format!("{row_alias}.")))
}

/// Append a shared continuity barrier so every consumer whose frontier is
/// behind this point can recover after trigger coverage was uncertain.
pub(crate) fn mark_hypertable_capture_discontinuity(
    source_oid: pg_sys::Oid,
) -> Result<(), PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = buffer_qualified_name_for_oid(&change_schema, source_oid);
    // nosemgrep: rust.spi.run_with_args.dynamic-format — buffer is a quoted internal relation name derived from the source OID; source_oid remains bound.
    Spi::run_with_args(
        &format!(
            "INSERT INTO {buffer} (lsn, action, __pgt_row_id, capture_relid, source_xid) \
             VALUES (pg_catalog.pg_current_wal_insert_lsn(), 'T', \
                     pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)), \
                     $1, pg_catalog.pg_current_xact_id()::xid)"
        ),
        &[source_oid.into()],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to fence hypertable CDC continuity for source {}: {e}",
            source_oid.to_u32()
        ))
    })
}

/// Append a generic full-refresh barrier after trigger CDC coverage was lost.
pub(crate) fn mark_source_capture_discontinuity(
    source_oid: pg_sys::Oid,
) -> Result<(), PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = buffer_qualified_name_for_oid(&change_schema, source_oid);
    // nosemgrep: rust.spi.run.dynamic-format — buffer is quoted by buffer_qualified_name_for_oid.
    Spi::run(&format!(
        "INSERT INTO {buffer} (lsn, action, __pgt_row_id, source_xid) \
         VALUES (pg_catalog.pg_current_wal_insert_lsn(), 'T', \
                 pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)), \
                 pg_catalog.pg_current_xact_id()::xid)"
    ))
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "Failed to fence source CDC continuity for source {}: {e}",
            source_oid.to_u32()
        ))
    })
}

/// Verify that trigger CDC remains installed and active for a generic source.
pub(crate) fn source_capture_triggers_healthy(
    source_oid: pg_sys::Oid,
) -> Result<bool, PgTrickleError> {
    let stable_name = get_cdc_name_for_source(source_oid);
    let insert_only = is_insert_only_table(source_oid);
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let row_trigger = format!("pg_trickle_cdc_{stable_name}");
    let row_function = format!("pg_trickle_cdc_fn_{stable_name}");
    let truncate_trigger = format!("pg_trickle_cdc_truncate_{stable_name}");
    let truncate_function = format!("pg_trickle_cdc_truncate_fn_{stable_name}");
    let insert_trigger = format!("pg_trickle_cdc_ins_{stable_name}");
    let insert_function = format!("pg_trickle_cdc_ins_fn_{stable_name}");
    let update_trigger = format!("pg_trickle_cdc_upd_{stable_name}");
    let update_function = format!("pg_trickle_cdc_upd_fn_{stable_name}");
    let delete_trigger = format!("pg_trickle_cdc_del_{stable_name}");
    let delete_function = format!("pg_trickle_cdc_del_fn_{stable_name}");
    let [
        row_body,
        truncate_body,
        insert_body,
        update_body,
        delete_body,
    ] = expected_capture_function_bodies(source_oid, &stable_name, &change_schema, None)?;
    Spi::get_one_with_args::<bool>(
        "WITH RECURSIVE expected_functions AS ( \
             SELECT p.oid, p.proname, p.prosrc FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             JOIN pg_catalog.pg_language l ON l.oid = p.prolang \
             WHERE n.nspname::text = $14 AND l.lanname = 'plpgsql' \
               AND p.prorettype = 'trigger'::pg_catalog.regtype AND p.prosecdef \
               AND p.proconfig = ARRAY[ \
                   'search_path=pgtrickle_changes, pgtrickle, pg_catalog, pg_temp' \
               ]::text[] \
         ), rels(oid) AS ( \
             SELECT $1::oid UNION \
             SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN rels r ON i.inhparent = r.oid \
         ), row_mode(enabled) AS ( \
             SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger \
                             WHERE tgrelid = $1 AND tgname = $2 AND (tgtype::int & 1) = 1) \
         ) \
         SELECT CASE WHEN row_mode.enabled THEN \
             NOT EXISTS (SELECT 1 FROM rels r WHERE NOT EXISTS ( \
                 SELECT 1 FROM pg_catalog.pg_trigger t \
                 JOIN expected_functions p ON p.oid = t.tgfoid \
                  WHERE t.tgrelid = r.oid AND t.tgname = $2 \
                    AND t.tgenabled IN ('O', 'A') \
                    AND (t.tgtype::int & 1) = 1 AND (t.tgtype::int & 2) = 0 \
                    AND (t.tgtype::int & 28) = $3 \
                    AND t.tgqual IS NULL \
                    AND p.proname = $4 \
                    AND p.prosrc = $15 \
             )) \
             AND EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t \
                         JOIN expected_functions p ON p.oid = t.tgfoid \
                          WHERE t.tgrelid = $1 AND t.tgname = $5 \
                            AND t.tgenabled IN ('O', 'A') AND (t.tgtype::int & 32) = 32 \
                            AND t.tgqual IS NULL \
                            AND p.proname = $6 \
                            AND p.prosrc = $16) \
         ELSE \
             EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t \
                     JOIN expected_functions p ON p.oid = t.tgfoid \
                      WHERE t.tgrelid = $1 AND t.tgname = $7 \
                        AND t.tgenabled IN ('O', 'A') AND (t.tgtype::int & 1) = 0 \
                        AND (t.tgtype::int & 2) = 0 AND (t.tgtype::int & 28) = 4 \
                        AND t.tgqual IS NULL \
                        AND p.proname = $8 \
                        AND p.prosrc = $17) \
             AND ($13::boolean OR ( \
                 EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t \
                         JOIN expected_functions p ON p.oid = t.tgfoid \
                          WHERE t.tgrelid = $1 AND t.tgname = $9 \
                            AND t.tgenabled IN ('O', 'A') AND (t.tgtype::int & 1) = 0 \
                            AND (t.tgtype::int & 2) = 0 AND (t.tgtype::int & 28) = 16 \
                            AND t.tgqual IS NULL \
                            AND p.proname = $10 \
                            AND p.prosrc = $18) \
                 AND EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t \
                             JOIN expected_functions p ON p.oid = t.tgfoid \
                              WHERE t.tgrelid = $1 AND t.tgname = $11 \
                                AND t.tgenabled IN ('O', 'A') AND (t.tgtype::int & 1) = 0 \
                                AND (t.tgtype::int & 2) = 0 AND (t.tgtype::int & 28) = 8 \
                                AND t.tgqual IS NULL \
                                AND p.proname = $12 \
                                AND p.prosrc = $19) \
             )) \
             AND EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t \
                         JOIN expected_functions p ON p.oid = t.tgfoid \
                          WHERE t.tgrelid = $1 AND t.tgname = $5 \
                            AND t.tgenabled IN ('O', 'A') AND (t.tgtype::int & 32) = 32 \
                            AND t.tgqual IS NULL \
                            AND p.proname = $6 \
                            AND p.prosrc = $16) \
         END FROM row_mode",
        &[
            source_oid.into(),
            row_trigger.as_str().into(),
            (if insert_only { 4i32 } else { 28i32 }).into(),
            row_function.as_str().into(),
            truncate_trigger.as_str().into(),
            truncate_function.as_str().into(),
            insert_trigger.as_str().into(),
            insert_function.as_str().into(),
            update_trigger.as_str().into(),
            update_function.as_str().into(),
            delete_trigger.as_str().into(),
            delete_function.as_str().into(),
            insert_only.into(),
            change_schema.as_str().into(),
            row_body.as_str().into(),
            truncate_body.as_str().into(),
            insert_body.as_str().into(),
            update_body.as_str().into(),
            delete_body.as_str().into(),
        ],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "source CDC trigger inspection for source {}: {e}",
            source_oid.to_u32()
        ))
    })
    .map(|healthy| healthy.unwrap_or(false))
}

fn trigger_function_body(sql: &str) -> Result<String, PgTrickleError> {
    sql.split_once(" AS $$")
        .and_then(|(_, body)| body.strip_suffix("$$"))
        .map(str::to_owned)
        .ok_or_else(|| {
            PgTrickleError::InternalError(
                "generated CDC trigger function SQL has no body delimiter".into(),
            )
        })
}

fn expected_capture_function_bodies(
    source_oid: pg_sys::Oid,
    stable_name: &str,
    change_schema: &str,
    hypertable_lookup: Option<(&str, &str)>,
) -> Result<[String; 5], PgTrickleError> {
    let pk_columns = resolve_pk_columns(source_oid)?;
    let columns = resolve_referenced_column_defs(source_oid)?;
    let sync_commit = buffer_uses_sync_commit(&format!("changes_{stable_name}"))?;
    let row = build_row_trigger_fn_sql(
        change_schema,
        stable_name,
        &pk_columns,
        &columns,
        hypertable_lookup,
    );
    let (insert, update, delete) = build_stmt_trigger_fn_sql(
        change_schema,
        stable_name,
        &pk_columns,
        &columns,
        has_immediate_primary_key(source_oid)?,
    );
    let truncate = build_truncate_trigger_fn_sql(change_schema, stable_name, sync_commit);
    Ok([
        trigger_function_body(&with_sync_guard(&row, sync_commit))?,
        trigger_function_body(&truncate)?,
        trigger_function_body(&with_sync_guard(&insert, sync_commit))?,
        trigger_function_body(&with_sync_guard(&update, sync_commit))?,
        trigger_function_body(&with_sync_guard(&delete, sync_commit))?,
    ])
}

/// Verify that the root and every current chunk have the expected active row
/// trigger body. This inventory check is necessary but is not itself proof of
/// historical capture; newly added chunks are checked against their buffered row IDs.
pub(crate) fn hypertable_capture_triggers_healthy(
    source_oid: pg_sys::Oid,
) -> Result<bool, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let stable_name = get_cdc_name_for_source(source_oid);
    let insert_only = is_insert_only_table(source_oid);
    let expected_events = if insert_only { 4i32 } else { 28i32 };
    let buffer = buffer_qualified_name_for_oid(&change_schema, source_oid);
    let buffer_ready = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute \
         WHERE attrelid = $1::pg_catalog.regclass AND attname = 'capture_relid' \
           AND atttypid = 'pg_catalog.oid'::pg_catalog.regtype \
           AND attnum > 0 AND NOT attisdropped)",
        &[buffer.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !buffer_ready {
        return Ok(false);
    }

    let row_trigger = format!("pg_trickle_cdc_{stable_name}");
    let row_function = format!("pg_trickle_cdc_fn_{stable_name}");
    let truncate_trigger = format!("pg_trickle_cdc_truncate_{stable_name}");
    let truncate_function = format!("pg_trickle_cdc_truncate_fn_{stable_name}");
    let buffer_name = format!("changes_{stable_name}");
    let function_lookup = hypertable_trigger_root_lookup(source_oid)?;
    let [row_body, truncate_body, _, _, _] = expected_capture_function_bodies(
        source_oid,
        &stable_name,
        &change_schema,
        function_lookup,
    )?;
    Spi::get_one_with_args::<bool>(
        "WITH RECURSIVE expected_functions AS ( \
             SELECT p.oid, p.proname, p.prosrc FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             JOIN pg_catalog.pg_language l ON l.oid = p.prolang \
             WHERE n.nspname::text = $5 AND l.lanname = 'plpgsql' \
               AND p.prorettype = 'trigger'::pg_catalog.regtype AND p.prosecdef \
               AND p.proconfig = ARRAY[ \
                   'search_path=pgtrickle_changes, pgtrickle, pg_catalog, pg_temp' \
               ]::text[] \
         ), rels(oid) AS ( \
             SELECT $1::oid UNION \
             SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN rels r ON i.inhparent = r.oid \
         ) \
         SELECT NOT EXISTS ( \
             SELECT 1 FROM rels r WHERE NOT EXISTS ( \
                 SELECT 1 FROM pg_catalog.pg_trigger t \
                 JOIN expected_functions p ON p.oid = t.tgfoid \
                 WHERE t.tgrelid = r.oid AND t.tgname = $2 \
                   AND t.tgenabled IN ('O','A') \
                   AND (t.tgtype::int & 1) = 1 AND (t.tgtype::int & 2) = 0 \
                   AND (t.tgtype::int & 28) = $3 \
                   AND t.tgqual IS NULL \
                   AND p.proname = $4 \
                   AND p.prosrc = $9 \
             ) \
         ) AND EXISTS ( \
                 SELECT 1 FROM pg_catalog.pg_trigger t \
                 JOIN expected_functions p ON p.oid = t.tgfoid \
                 WHERE t.tgrelid = $1::oid AND t.tgname = $6 \
                   AND t.tgenabled IN ('O','A') AND (t.tgtype::int & 32) = 32 \
                   AND p.proname = $7 \
                   AND p.prosrc = $10 \
         )",
        &[
            source_oid.into(),
            row_trigger.as_str().into(),
            expected_events.into(),
            row_function.as_str().into(),
            change_schema.as_str().into(),
            truncate_trigger.as_str().into(),
            truncate_function.as_str().into(),
            buffer_name.as_str().into(),
            row_body.as_str().into(),
            truncate_body.as_str().into(),
        ],
    )
    .map_err(|e| {
        PgTrickleError::SpiError(format!(
            "hypertable CDC trigger inspection for source {}: {e}",
            source_oid.to_u32()
        ))
    })
    .map(|healthy| healthy.unwrap_or(false))
}

/// Direct V3 frame for a proven non-null scalar integer primary key.
pub(crate) fn scalar_pk_row_id_expr(domain: &str, value: &str, sql_type: &str) -> Option<String> {
    if domain != "SCAN_KEY" {
        return None;
    }
    let (type_tag, send, sign_bit) = match sql_type {
        "smallint" => (0x02, "int2send", "(-32768)::smallint"),
        "integer" => (0x03, "int4send", "(-2147483648)::integer"),
        "bigint" => (0x04, "int8send", "(-9223372036854775808)::bigint"),
        _ => return None,
    };
    Some(format!(
        "pg_catalog.decode('030100000001{type_tag:02x}01','hex') || pg_catalog.{send}(({value}) # {sign_bit}) || pg_catalog.decode('ff','hex')"
    ))
}

// ── Trigger SQL builders ──────────────────────────────────────────────────

/// Generate the PL/pgSQL function body for a **row-level** CDC trigger.
///
/// Uses `NEW` / `OLD` record variables available in `FOR EACH ROW` triggers.
/// Produces one change-buffer INSERT per affected row.
///
/// A44-10 (v0.43.0 — D+I schema): UPDATE is decomposed into two INSERT
/// statements — D-row first (OLD values), then I-row (NEW values) — using
/// the same flat column names for both.
///
/// **`change_id` ordering invariant:** the D-row must be emitted before the
/// I-row.  PL/pgSQL executes sequential INSERT statements within a single
/// trigger invocation in order, and BIGSERIAL CACHE=1 issues values
/// monotonically within the transaction.  This invariant is preserved by
/// construction and must not be changed if the trigger body is restructured.
/// -- D-row must be emitted before I-row (change_id ordering invariant).
pub(crate) fn build_row_trigger_fn_sql(
    change_schema: &str,
    name: &str,
    pk_columns: &[String],
    columns: &[(String, String)],
    hypertable_root_lookup: Option<(&str, &str)>,
) -> String {
    let (pk_hash_new, pk_hash_old) = build_pk_hash_trigger_exprs(pk_columns, columns);
    let ins_pk = format!(", {pk_hash_new}");
    let del_pk = format!(", {pk_hash_old}");

    let bitmask_opt = build_changed_cols_bitmask_expr(pk_columns, columns);
    let capture_column = if hypertable_root_lookup.is_some() {
        ", capture_relid"
    } else {
        ""
    };
    let capture_value = if hypertable_root_lookup.is_some() {
        ", TG_RELID"
    } else {
        ""
    };
    // A44-10: Both D-row and I-row from UPDATE carry the same changed_cols bitmask.
    let upd_cc_decl = if bitmask_opt.is_some() {
        ", changed_cols"
    } else {
        ""
    };
    let upd_cc_val = bitmask_opt
        .as_deref()
        .map(|e| format!(",\n        ({e})"))
        .unwrap_or_default();

    // A44-10: Flat column names (no new_/old_ prefix).
    // Use cb_col_name() so reserved names (e.g. "action") are stored as "__usr_action".
    let cn: String = columns
        .iter()
        .map(|(n, _)| format!(", \"{}\"", cb_col_name(n).replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("");
    // NEW row values (for INSERT and the I-row of UPDATE).
    // Always reference the source record with the original column name.
    let nv: String = columns
        .iter()
        .map(|(n, _)| format!(", NEW.\"{}\"", n.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("");
    // OLD row values (for DELETE and the D-row of UPDATE).
    let ov: String = columns
        .iter()
        .map(|(n, _)| format!(", OLD.\"{}\"", n.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("");

    let detach_guard_sql = if let Some((join_rel, join_cond)) = hypertable_root_lookup {
        format!(
            "             -- Guard against detached hypertable chunks whose cloned trigger has not yet\n\
             -- been cleaned up after leaving pg_inherits (OID-free for restore safety).\n\
             IF NOT EXISTS (\n\
                 SELECT 1\n\
                 FROM pg_catalog.pg_inherits i\n\
                 JOIN pg_catalog.pg_trigger pt\n\
                   ON pt.tgrelid OPERATOR(pg_catalog.=) i.inhparent\n\
                  AND pt.tgname OPERATOR(pg_catalog.=) TG_NAME\n\
                 WHERE i.inhrelid OPERATOR(pg_catalog.=) TG_RELID\n\
             ) AND NOT EXISTS (\n\
                 SELECT 1\n\
                 FROM pg_catalog.pg_class c\n\
                 JOIN pg_catalog.pg_namespace n\n\
                   ON n.oid OPERATOR(pg_catalog.=) c.relnamespace\n\
                 JOIN {join_rel}\n\
                   ON {join_cond}\n\
                 WHERE c.oid OPERATOR(pg_catalog.=) TG_RELID\n\
             ) THEN\n\
                 RETURN NULL;\n\
             END IF;\n"
        )
    } else {
        String::new()
    };

    // The scheduler polls change buffers; notifying here would serialize
    // concurrent source transactions at COMMIT.
    //
    // F10: Capture W3C traceparent from session GUC into __pgt_trace_context.
    // current_setting returns '' when GUC is not set; NULLIF converts to NULL.
    //
    // A44-10 UPDATE: emit D-row then I-row.  changed_cols carried by both rows
    // (WB-1 ADR: same VARBIT bitmask on both rows; NULL for genuine I/D).
    format!(
        "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         BEGIN
{guard}             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             IF TG_OP = 'INSERT' THEN
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action{capture_column}, __pgt_row_id{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'I'
                         {capture_value}
                         {ip}{nv},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 RETURN NEW;
             ELSIF TG_OP = 'UPDATE' THEN
                 -- A44-10: D+I decomposition — D-row must be emitted before I-row.
                 -- changed_cols IS NULL for INSERT/DELETE rows.
                 -- D-row (OLD values):
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action{capture_column}, __pgt_row_id{uccd}{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'D'
                         {capture_value}
                         {dp}{ucv}{ov},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 -- I-row (NEW values):
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action{capture_column}, __pgt_row_id{uccd}{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'I'
                         {capture_value}
                         {ip}{ucv}{nv},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 RETURN NEW;
             ELSIF TG_OP = 'DELETE' THEN
                 INSERT INTO {cs}.changes_{name}
                     (lsn, action{capture_column}, __pgt_row_id{cn}, __pgt_trace_context)
                 VALUES (pg_current_wal_insert_lsn(), 'D'
                         {capture_value}
                         {dp}{ov},
                         NULLIF(current_setting('pg_trickle.trace_id', true), ''));
                 RETURN OLD;
             END IF;
             RETURN NULL;
         END;
         $$",
        cs = change_schema,
        name = name,
        guard = detach_guard_sql,
        ip = ins_pk,
        uccd = upd_cc_decl,
        capture_column = capture_column,
        capture_value = capture_value,
        ucv = upd_cc_val,
        dp = del_pk,
    )
}

/// Generate the PL/pgSQL function body for a **statement-level** CDC trigger.
///
/// Uses `__pgt_new` / `__pgt_old` transition table aliases (declared in the
/// trigger's `REFERENCING` clause).  All affected rows are captured in a
/// single bulk `INSERT … SELECT FROM __pgt_new/old`, giving **50–80% less
/// write-side overhead** for bulk DML versus per-row triggers.
///
/// A44-10 (v0.43.0 — D+I schema):
/// - *Keyed tables*: Pair old/new transition rows once and materialize their
///   row identity and `changed_cols` mask before emitting D/I events together.
/// - *Keyless tables*: no stable row identity for a JOIN.  UPDATE is split
///   into DELETE from `__pgt_old` + INSERT from `__pgt_new`, preserving the
///   DVM semantics the downstream engine expects.
fn build_stmt_trigger_fn_sql(
    change_schema: &str,
    name: &str,
    pk_columns: &[String],
    columns: &[(String, String)],
    pair_updates: bool,
) -> (String, String, String) {
    let pkn = build_pk_hash_stmt_expr("n", pk_columns, columns);
    let pko = build_pk_hash_stmt_expr("o", pk_columns, columns);

    // A44-10: Flat column names (no new_/old_ prefix) for INSERT/DELETE/UPDATE.
    // Use cb_col_name() so reserved names (e.g. "action") are stored as "__usr_action".
    // PERF-10-02: Use String::with_capacity + push_str to avoid N intermediate allocations.
    let avg_col_len = 20usize;
    let mut cn = String::with_capacity(columns.len() * avg_col_len);
    for (n, _) in columns {
        cn.push_str(", \"");
        cn.push_str(&cb_col_name(n).replace('"', "\"\""));
        cn.push('"');
    }
    // New-row values (n.col from __pgt_new).
    // Always reference the transition table with the original column name.
    let mut ncr = String::with_capacity(columns.len() * avg_col_len);
    for (n, _) in columns {
        ncr.push_str(", n.\"");
        ncr.push_str(&n.replace('"', "\"\""));
        ncr.push('"');
    }
    // Old-row values (o.col from __pgt_old).
    let mut ocr = String::with_capacity(columns.len() * avg_col_len);
    for (n, _) in columns {
        ocr.push_str(", o.\"");
        ocr.push_str(&n.replace('"', "\"\""));
        ocr.push('"');
    }

    // INSERT trigger function — only accesses __pgt_new transition table.
    // F10: Capture W3C traceparent from session GUC into __pgt_trace_context.
    let ins_fn = format!(
        "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_ins_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'I', {pkn}{ncr}, trace_context
             FROM __pgt_new n;
             RETURN NULL;
         END;
         $$",
        cs = change_schema,
        name = name,
    );

    // UPDATE trigger function — accesses both __pgt_new and __pgt_old.
    // A44-10: D+I decomposition — emit D-row (OLD values) + I-row (NEW values).
    let upd_fn = if pk_columns.is_empty() || !pair_updates {
        // Keyless/deferred keys cannot pair transition rows uniquely by key.
        // Two separate INSERT … SELECT statements (row-level trigger cannot batch).
        format!(
            "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_upd_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             -- D-row (OLD values) — must be emitted before I-row.
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'D', {pko}{ocr}, trace_context
             FROM __pgt_old o;
             -- I-row (NEW values).
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'I', {pkn}{ncr}, trace_context
             FROM __pgt_new n;
             RETURN NULL;
         END;
         $$",
            cs = change_schema,
            name = name,
        )
    } else {
        let join = build_pk_join_condition(pk_columns);
        let bitmask_opt = build_changed_cols_bitmask_stmt_expr(pk_columns, columns);
        let uccd = if bitmask_opt.is_some() {
            ", changed_cols"
        } else {
            ""
        };
        let event_changed_cols = if bitmask_opt.is_some() {
            ", p.changed_cols"
        } else {
            ""
        };
        let first_pk = pk_columns[0].replace('"', "\"\"");
        let n_present = format!("n.\"{first_pk}\" IS NOT NULL");
        let o_present = format!("o.\"{first_pk}\" IS NOT NULL");
        let pair_row_id = format!("CASE WHEN {o_present} THEN {pko} ELSE {pkn} END");
        let old_event_cols = columns
            .iter()
            .enumerate()
            .map(|(i, _)| format!(", p.__pgt_old_{}", i + 1))
            .collect::<String>();
        let new_event_cols = columns
            .iter()
            .enumerate()
            .map(|(i, _)| format!(", p.__pgt_new_{}", i + 1))
            .collect::<String>();
        let new_pair_cols = columns
            .iter()
            .enumerate()
            .map(|(i, (col, _))| {
                format!("n.\"{}\" AS __pgt_new_{}", col.replace('"', "\"\""), i + 1)
            })
            .collect::<Vec<_>>()
            .join(", ");
        let old_pair_cols = columns
            .iter()
            .enumerate()
            .map(|(i, (col, _))| {
                format!("o.\"{}\" AS __pgt_old_{}", col.replace('"', "\"\""), i + 1)
            })
            .collect::<Vec<_>>()
            .join(", ");
        let matched_changed_cols = bitmask_opt.as_deref().map_or_else(
            || "NULL::varbit".to_string(),
            |bitmask| format!("CASE WHEN {n_present} AND {o_present} THEN ({bitmask}) END"),
        );
        // A materialized pair CTE computes identity and the changed mask once
        // per matched UPDATE. For stable capture within this statement, order
        // the D/I stream; UNION ALL alone does not guarantee row order.
        format!(
            "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_upd_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             -- Pair stable keys and PK-changing UPDATEs once, then emit D before I.
             WITH pair_rows AS MATERIALIZED (
                 SELECT {new_pair_cols}, {old_pair_cols},
                        ({n_present}) AS __pgt_new_present,
                        ({o_present}) AS __pgt_old_present,
                        ({pair_row_id}) AS __pgt_row_id,
                        ({matched_changed_cols}) AS changed_cols
                 FROM __pgt_new n FULL JOIN __pgt_old o ON {join}
             )
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{uccd}{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'D', p.__pgt_row_id{event_changed_cols}{old_event_cols}, trace_context
             FROM pair_rows p
             WHERE p.__pgt_old_present
             UNION ALL
             SELECT statement_lsn, 'I', p.__pgt_row_id{event_changed_cols}{new_event_cols}, trace_context
             FROM pair_rows p
             WHERE p.__pgt_new_present
             ORDER BY 2;
             RETURN NULL;
         END;
         $$",
            cs = change_schema,
            name = name,
        )
    };

    // DELETE trigger function — only accesses __pgt_old transition table.
    // F10: Capture W3C traceparent from session GUC into __pgt_trace_context.
    let del_fn = format!(
        "CREATE OR REPLACE FUNCTION {cs}.pg_trickle_cdc_del_fn_{name}()
         RETURNS trigger LANGUAGE plpgsql
         SECURITY DEFINER -- nosemgrep: sql.security-definer.present
         SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$
         DECLARE
             statement_lsn PG_LSN := pg_current_wal_insert_lsn();
             trace_context TEXT := NULLIF(current_setting('pg_trickle.trace_id', true), '');
         BEGIN
             -- A07: discard mode is lossy; hold mode keeps capture active.
             IF (current_setting('pg_trickle.cdc_paused', true) = 'on'
                 AND current_setting('pg_trickle.cdc_capture_mode', true)
                     IS DISTINCT FROM 'hold') THEN
                 RETURN NULL;
             END IF;
             INSERT INTO {cs}.changes_{name}
                 (lsn, action, __pgt_row_id{cn}, __pgt_trace_context)
             SELECT statement_lsn, 'D', {pko}{ocr}, trace_context
             FROM __pgt_old o;
             RETURN NULL;
         END;
         $$",
        cs = change_schema,
        name = name,
    );

    (ins_fn, upd_fn, del_fn)
}

/// Build a trigger function body that performs no CDC writes.
pub(crate) fn build_inactive_trigger_fn_sql(
    change_schema: &str,
    name: &str,
    sync_commit: bool,
) -> (String, String, String, String, String) {
    let body = |function: &str| {
        let guard = sync_guard_sql(sync_commit);
        format!(
            "CREATE OR REPLACE FUNCTION {change_schema}.{function}_{name}()\n             RETURNS trigger LANGUAGE plpgsql\n             SECURITY DEFINER -- nosemgrep: sql.security-definer.present\n             SET search_path = pgtrickle_changes, pgtrickle, pg_catalog, pg_temp AS $$\n             BEGIN\n                 {guard}\n                 RETURN NULL;\n             END;\n             $$",
            function = function,
        )
    };
    (
        body("pg_trickle_cdc_fn"),
        body("pg_trickle_cdc_ins_fn"),
        body("pg_trickle_cdc_upd_fn"),
        body("pg_trickle_cdc_del_fn"),
        body("pg_trickle_cdc_truncate_fn"),
    )
}

/// Install either the normal capture body or the inactive no-op body for a source.
pub fn refresh_capture_body_for_source(
    source_oid: pg_sys::Oid,
    capture_enabled: bool,
) -> Result<(), PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let name = get_cdc_name_for_source(source_oid);
    if capture_enabled {
        return rebuild_cdc_trigger_function(source_oid, &change_schema);
    }

    let sync_commit = buffer_uses_sync_commit(&format!("changes_{name}"))?;
    let (row, insert, update, delete, truncate) =
        build_inactive_trigger_fn_sql(&change_schema, &name, sync_commit);
    let functions = if trigger_mode_for_source(source_oid)? == config::CdcTriggerMode::Statement {
        vec![insert, update, delete, truncate]
    } else {
        vec![row, truncate]
    };
    for sql in functions {
        Spi::run(&sql).map_err(|e| {
            PgTrickleError::SpiError(format!(
                "failed to install inactive CDC body for source {}: {}",
                source_oid.to_u32(),
                e
            ))
        })?;
    }
    Ok(())
}

/// Recompute whether a source still has an active capture consumer.
pub fn sync_capture_body_for_source(source_oid: pg_sys::Oid) -> Result<(), PgTrickleError> {
    let has_active_consumer = Spi::get_one_with_args::<bool>(
        r#"
            SELECT EXISTS (
                SELECT 1
                  FROM pgtrickle.pgt_dependencies d
                  JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = d.pgt_id
                 WHERE d.source_relid = $1
                   AND (st.status IN ('ACTIVE', 'INITIALIZING')
                        OR (st.status = 'SUSPENDED' AND NOT st.needs_reinit
                            AND st.refresh_reason = 'CDC_REPLAY_PAUSE')
                        OR d.column_snapshot ? 'partition_retention')
            )"#,
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    refresh_capture_body_for_source(source_oid, has_active_consumer)
}

/// Build a `__pgt_row_id` expression for statement-level triggers using a table alias.
///
/// Echoes `build_pk_hash_trigger_exprs` but generates `{prefix}."col"` instead
/// of `NEW."col"` / `OLD."col"`.
fn build_pk_hash_stmt_expr(
    prefix: &str,
    pk_columns: &[String],
    all_columns: &[(String, String)],
) -> String {
    let domain = if pk_columns.is_empty() {
        "KEYLESS_ROW"
    } else {
        "SCAN_KEY"
    };
    let hash_cols: Vec<String> = if pk_columns.is_empty() {
        all_columns.iter().map(|(n, _)| n.clone()).collect()
    } else {
        pk_columns.to_vec()
    };

    if hash_cols.is_empty() {
        return "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8))".to_string();
    }

    if hash_cols.len() == 1 {
        let col = format!("\"{}\"", hash_cols[0].replace('"', "\"\""));
        let value = format!("{prefix}.{col}");
        let sql_type = all_columns
            .iter()
            .find(|(name, _)| name == &hash_cols[0])
            .map(|(_, sql_type)| sql_type.as_str())
            .unwrap_or("");
        scalar_pk_row_id_expr(domain, &value, sql_type)
            .unwrap_or_else(|| format!("pgtrickle.encode_row_id_v3('{domain}', ROW({value}))"))
    } else {
        let items: Vec<String> = hash_cols
            .iter()
            .map(|c| format!("{prefix}.\"{}\"", c.replace('"', "\"\"")))
            .collect();
        crate::hash::build_row_identity_expr(domain, &items)
    }
}

/// WB-1: Build the `changed_cols` VARBIT expression for statement-level UPDATE triggers.
///
/// Uses the row-level conservative image policy with transition-table aliases.
/// Bit position `i` follows capture column order.
fn build_changed_cols_bitmask_stmt_expr(
    pk_columns: &[String],
    columns: &[(String, String)],
) -> Option<String> {
    if pk_columns.is_empty() {
        return None;
    }
    let parts: Vec<String> = columns
        .iter()
        .map(|(col_name, sql_type)| {
            let qcol = col_name.replace('"', "\"\"");
            crate::cdc_elision::changed_column_sql_for_type(
                &format!("o.\"{qcol}\""),
                &format!("n.\"{qcol}\""),
                sql_type,
            )
        })
        .collect();
    Some(parts.join(" ||\n\t\t        "))
}

/// Build the JOIN condition for the UPDATE path in statement-level triggers.
///
/// Returns hash/merge-joinable equality for non-null primary-key columns.
/// Returns `"TRUE"` when called with an empty PK — should not normally happen
/// because keyless tables take the DELETE+INSERT path instead.
fn build_pk_join_condition(pk_columns: &[String]) -> String {
    if pk_columns.is_empty() {
        return "TRUE".to_string();
    }
    pk_columns
        .iter()
        .map(|col| {
            let qcol = col.replace('"', "\"\"");
            format!("n.\"{qcol}\" = o.\"{qcol}\"")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

// ── Frontier / Position Queries ─────────────────────────────────────────

/// Get the current WAL insert LSN (the latest insert position).
///
/// This represents the "now" position in the WAL and is used as the
/// upper bound of the new frontier.
///
/// Uses `pg_current_wal_insert_lsn()` rather than `pg_current_wal_lsn()`
/// to match the trigger function.  The insert position is always >=
/// the write position and reflects WAL records generated by the current
/// (not-yet-committed) transaction.  See the trigger function comment
/// in `install_trigger_for_source` for the full rationale.
/// Get the schema-qualified table name (schema.table) for a source OID.
///
/// Always includes the schema, even for tables in the search path
/// (e.g. returns `public.orders` not just `orders`), because the
/// `test_decoding` logical decoding plugin always emits fully qualified
/// names in its output.
pub fn get_qualified_table_name(source_oid: pg_sys::Oid) -> Result<String, PgTrickleError> {
    Spi::get_one_with_args::<String>(
        "SELECT format('%I.%I', n.nspname::text, c.relname::text) \
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = $1",
        &[source_oid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::NotFound(format!("Table with OID {} not found", source_oid.to_u32()))
    })
}

pub fn get_current_wal_lsn() -> Result<String, PgTrickleError> {
    let lsn = Spi::get_one::<String>("SELECT pg_current_wal_insert_lsn()::text")
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

    lsn.ok_or_else(|| frontier_error("WAL insertion position was NULL"))
}

/// Legacy raw-position API. Correctness paths must provide a proven bound via
/// [`get_slot_positions_at_bound`].
#[deprecated(
    since = "0.82.0",
    note = "Use get_slot_positions_at_bound() with a proven safe frontier"
)]
pub fn get_slot_positions(
    _source_oids: &[pg_sys::Oid],
) -> Result<HashMap<u32, String>, PgTrickleError> {
    Err(PgTrickleError::SafeFrontierUnavailable {
        context: "legacy source frontier API".to_string(),
        reason: "a proven safe bound is required; call get_slot_positions_at_bound".to_string(),
    })
}

/// Build per-source frontier positions from one already-proven safe bound.
/// DIFFERENTIAL WAL sources use only the decoder position committed with buffer
/// writes; trigger sources use the visible buffer high-water mark, capped by
/// the immutable visibility bound.
///
/// A protected FULL baseline is different: callers must first lock all source
/// relations against writes, then pass a fresh WAL insertion LSN captured under
/// those locks.  The source snapshot already includes every earlier committed
/// write, even if WAL decoding lags; using the decoder's older position would
/// replay those writes on the next differential refresh (#1417).
pub fn get_slot_positions_at_bound(
    source_oids: &[pg_sys::Oid],
    safe_bound: &str,
    full_baseline: bool,
) -> Result<HashMap<u32, String>, PgTrickleError> {
    if !is_valid_lsn(safe_bound) {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: "source frontier construction".to_string(),
            reason: format!("malformed safe bound '{safe_bound}'"),
        });
    }
    let mut positions = HashMap::new();
    for oid in source_oids {
        // WAL appears before its first decoder checkpoint, so do not treat it as trigger/immediate here.
        // Read the same two catalog facts from one statement snapshot.
        // Scalar subqueries preserve NULL for missing dependency/tracking rows.
        let (wal_position, tracking_slot) = Spi::get_two_with_args::<String, String>(
            "SELECT (SELECT CASE WHEN cdc_mode = 'WAL' \
                      THEN LEAST(COALESCE(decoder_confirmed_lsn, '0/0'::pg_lsn), $1::pg_lsn)::text \
                    WHEN cdc_mode = 'TRANSITIONING' \
                      THEN LEAST(COALESCE(decoder_confirmed_lsn, '0/0'::pg_lsn), \
                                COALESCE(cutover_lsn, $1::pg_lsn), $1::pg_lsn)::text \
                    ELSE NULL END \
             FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = $2::oid \
             ORDER BY pgt_id LIMIT 1), \
             (SELECT slot_name::text FROM pgtrickle.pgt_change_tracking WHERE source_relid = $2)",
            &[safe_bound.into(), (*oid).into()],
        )
        .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
            context: format!("source OID {}", oid.to_u32()),
            reason: e.to_string(),
        })?;
        let untracked_full_buffer =
            if full_baseline && wal_position.is_none() && tracking_slot.is_none() {
                let change_schema = crate::config::pg_trickle_change_buffer_schema();
                let buffer = buffer_qualified_name_for_oid(&change_schema, *oid);
                let exists = Spi::get_one_with_args::<bool>(
                    "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
                    &[buffer.as_str().into()],
                )
                .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("protected source OID {}", oid.to_u32()),
                    reason: format!("change-buffer existence lookup failed: {e}"),
                })?
                .unwrap_or(false);
                Some((buffer, exists))
            } else {
                None
            };
        let position = match wal_position {
            Some(_) if full_baseline => protected_full_baseline_position(*oid, safe_bound)?,
            Some(lsn) => confirmed_wal_position(*oid, &lsn)?,
            None if tracking_slot.is_none()
                && !untracked_full_buffer
                    .as_ref()
                    .is_some_and(|(_, exists)| *exists) =>
            {
                safe_bound.to_string()
            }
            None if full_baseline
                && tracking_slot
                    .as_deref()
                    .is_some_and(|slot| slot.starts_with("foreign_poll_")) =>
            {
                let change_schema = crate::config::pg_trickle_change_buffer_schema();
                let buffer = buffer_qualified_name_for_oid(&change_schema, *oid);
                // nosemgrep: rust.spi.get_one_with_args.dynamic-format — buffer is a quoted catalog-derived identifier; safe_bound is a parameter.
                Spi::get_one_with_args::<String>(
                    &format!(
                        "SELECT COALESCE(MAX(lsn), $1::pg_lsn)::text \
                         FROM {buffer} WHERE lsn > '0/0'::pg_lsn"
                    ),
                    &[safe_bound.into()],
                )
                .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("polling source OID {}", oid.to_u32()),
                    reason: format!("polling baseline frontier lookup failed: {e}"),
                })?
                .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("polling source OID {}", oid.to_u32()),
                    reason: "polling baseline frontier was NULL".to_string(),
                })?
            }
            None if full_baseline => protected_full_baseline_position(*oid, safe_bound)?,
            None => {
                let change_schema = crate::config::pg_trickle_change_buffer_schema();
                let buffer = buffer_qualified_name_for_oid(&change_schema, *oid);
                // Keep the plain MAX eligible for an index endpoint plan even
                // when PostgreSQL cannot fold parameters in a generic plan.
                Spi::get_one_with_args::<String>(
                    &frontier_sql::differential(&buffer),
                    &[safe_bound.into()],
                )
                .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("trigger source OID {}", oid.to_u32()),
                    reason: format!("visible buffer frontier lookup failed: {e}"),
                })?
                .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
                    context: format!("trigger source OID {}", oid.to_u32()),
                    reason: "visible buffer frontier was NULL".to_string(),
                })?
            }
        };
        positions.insert(oid.to_u32(), position);
    }
    Ok(positions)
}

fn protected_full_baseline_position(
    source_oid: pg_sys::Oid,
    safe_bound: &str,
) -> Result<String, PgTrickleError> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let buffer = buffer_qualified_name_for_oid(&change_schema, source_oid);
    Spi::get_one_with_args::<String>(&frontier_sql::protected(&buffer), &[safe_bound.into()])
        .map_err(|e| PgTrickleError::SafeFrontierUnavailable {
            context: format!("protected source OID {}", source_oid.to_u32()),
            reason: format!("capture discontinuity frontier lookup failed: {e}"),
        })?
        .ok_or_else(|| PgTrickleError::SafeFrontierUnavailable {
            context: format!("protected source OID {}", source_oid.to_u32()),
            reason: "capture discontinuity frontier was NULL".to_string(),
        })
}

fn confirmed_wal_position(source_oid: pg_sys::Oid, lsn: &str) -> Result<String, PgTrickleError> {
    if !is_valid_lsn(lsn) {
        return Err(PgTrickleError::CdcStateInvalid {
            pgt_id: 0,
            source_name: format!("OID {}", source_oid.to_u32()),
            buffer: "WAL decoder position".to_string(),
            reason: "required committed decoder position is invalid".to_string(),
        });
    }
    if lsn == "0/0" {
        return Err(PgTrickleError::SafeFrontierUnavailable {
            context: format!("source OID {}", source_oid.to_u32()),
            reason: "WAL decoder has not confirmed a committed position yet".to_string(),
        });
    }
    Ok(lsn.to_string())
}

/// No-op: with trigger-based CDC, changes are written directly to buffer
/// tables by the trigger. No "consumption" step needed.
///
/// Returns the count of pending changes (for informational purposes).
///
/// **Deprecated:** This function performs a full `SELECT count(*)`
/// on the change buffer table which is wasteful. It is no longer called
/// from the refresh pipeline. Kept for potential diagnostic use only.
///
/// Q-4 (v0.79.0): Formally marked `#[deprecated]`; prefer
/// `pending_change_count()` or inspect the buffer table directly.
#[deprecated(
    since = "0.79.0",
    note = "Use `pending_change_count(source_oid, change_schema)` or query \
            `{change_schema}.changes_{oid}` directly. \
            consume_slot_changes() performs a full COUNT(*) and is never \
            called from the refresh pipeline."
)]
pub fn consume_slot_changes(
    source_oid: pg_sys::Oid,
    change_schema: &str,
) -> Result<i64, PgTrickleError> {
    // With triggers, changes are already in the buffer table.
    // Just return how many uncommitted changes exist (informational).
    let count = Spi::get_one::<i64>(&format!(
        "SELECT count(*)::bigint FROM {schema}.changes_{oid} WHERE action IN ('I', 'D')",
        schema = change_schema,
        oid = source_oid.to_u32(),
    ))
    .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;

    Ok(count.unwrap_or(0))
}

/// PRED-2: Estimate total pending change buffer rows across all sources for a stream table.
///
/// This uses `pg_class.reltuples` for a fast estimate (no sequential scan).
/// Returns `Ok(None)` if no change buffers exist for this ST.
pub fn estimate_pending_changes(pgt_id: i64) -> Option<i64> {
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    Spi::connect(|client| {
        client
            .select(
                // v0.32.0+: join via pgt_change_tracking to get stable buffer name.
                "SELECT COALESCE(SUM(c.reltuples::bigint), 0)::bigint \
                 FROM pgtrickle.pgt_dependencies d \
                 JOIN pgtrickle.pgt_change_tracking ct ON ct.source_relid = d.source_relid \
                 JOIN pg_catalog.pg_class c \
                   ON c.relname = 'changes_' || ct.source_stable_name \
                 JOIN pg_catalog.pg_namespace n \
                   ON n.oid = c.relnamespace AND n.nspname = $1 \
                 WHERE d.pgt_id = $2 AND d.source_type = 'TABLE'",
                None,
                &[change_schema.into(), pgt_id.into()],
            )
            .ok()
            .and_then(|r| {
                if r.is_empty() {
                    None
                } else {
                    r.first().get::<i64>(1).ok()?
                }
            })
    })
}

// ── v0.82.0: Frontier visibility proof ───────────────────────────────────

// Keep discovery identical for the nonblocking probe and protected graph endpoints.
const FRONTIER_SOURCES: &str = "WITH RECURSIVE consumers AS (
    SELECT pgt_id FROM pgtrickle.pgt_stream_tables
    WHERE $1::bigint[] IS NULL OR pgt_id = ANY($1)
), deps AS MATERIALIZED (
    SELECT d.pgt_id, d.source_type, d.source_relid
      FROM pgtrickle.pgt_dependencies d JOIN consumers USING (pgt_id)
), roots(pgt_id, oid, buffer) AS (
    SELECT pgt_id, source_relid, false FROM deps
    WHERE source_type IN ('TABLE','FOREIGN_TABLE','MATVIEW','STREAM_TABLE')
    UNION ALL
    SELECT d.pgt_id, c.oid, true FROM deps d
    LEFT JOIN pgtrickle.pgt_stream_tables upstream
      ON d.source_type = 'STREAM_TABLE' AND upstream.pgt_relid = d.source_relid
    JOIN pgtrickle.pgt_change_buffers cb
      ON (cb.source_kind = 'BASE' AND d.source_type IN ('TABLE','FOREIGN_TABLE','MATVIEW')
          AND cb.source_id = d.source_relid::bigint)
      OR (cb.source_kind = 'STREAM_TABLE' AND d.source_type = 'STREAM_TABLE'
          AND cb.source_id = upstream.pgt_id)
    JOIN pg_catalog.pg_namespace n ON n.nspname = $2
    JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = cb.buffer_key
      AND c.relkind IN ('r','p')
), sources(pgt_id, oid, buffer) AS (
    SELECT * FROM roots
    UNION
    SELECT s.pgt_id, i.inhrelid, s.buffer FROM pg_catalog.pg_inherits i
    JOIN sources s ON i.inhparent = s.oid
)";

fn frontier_error(reason: impl ToString) -> PgTrickleError {
    PgTrickleError::SafeFrontierUnavailable {
        context: "source frontier".into(),
        reason: reason.to_string(),
    }
}

pub(crate) fn require_frontier_snapshot() -> Result<(), PgTrickleError> {
    let fresh =
        Spi::get_one::<bool>("SELECT current_setting('transaction_isolation') = 'read committed'")
            .map_err(frontier_error)?;
    if fresh == Some(true) {
        Ok(())
    } else {
        Err(frontier_error(
            "source frontier requires READ COMMITTED isolation",
        ))
    }
}

/// Acquire source locks before buffer locks, in the same order as a capturing writer.
pub(crate) fn lock_consumer_sources(ids: &[i64]) -> Result<(), PgTrickleError> {
    require_frontier_snapshot()?;
    let sql = format!(
        "{FRONTIER_SOURCES}
        SELECT s.oid FROM sources s GROUP BY s.oid ORDER BY bool_and(s.buffer), s.oid"
    );
    let oids = Spi::connect(|client| {
        client
            .select(
                &sql,
                None,
                &[
                    ids.to_vec().into(),
                    crate::config::pg_trickle_change_buffer_schema()
                        .as_str()
                        .into(),
                ],
            )
            .map_err(frontier_error)?
            .map(|row| {
                row.get::<pg_sys::Oid>(1)
                    .map_err(frontier_error)?
                    .ok_or_else(|| frontier_error("missing source OID"))
            })
            .collect::<Result<Vec<_>, _>>()
    })?;
    for oid in oids {
        let (name, kind) = resolve_relation_info(oid)?
            .ok_or_else(|| frontier_error("source disappeared before locking"))?;
        if kind != "f" {
            // nosemgrep: rust.spi.run.dynamic-format — resolve_relation_info returns PostgreSQL format('%I.%I') for this catalog OID.
            Spi::run(&format!("LOCK TABLE {name} IN SHARE MODE")).map_err(frontier_error)?;
        }
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct WriterFences {
    previous_candidate: u64,
    // An empty entry means we observed this relation with no writers.
    relations: HashMap<u32, HashMap<String, u64>>,
}

#[derive(Default)]
pub(crate) struct SourceFrontiers {
    bounds: HashMap<i64, u64>,
    pub candidate: u64,
    pub oldest_xid: u64,
    pub oldest_age: u64,
}

impl SourceFrontiers {
    pub fn bound(&self, ids: &[i64]) -> Option<String> {
        let (first, rest) = ids.split_first()?;
        let mut lowest = *self.bounds.get(first)?;
        for id in rest {
            lowest = lowest.min(*self.bounds.get(id)?);
        }
        Some(crate::version::u64_to_lsn(lowest))
    }

    pub fn lowest(&self) -> u64 {
        self.bounds
            .values()
            .copied()
            .min()
            .unwrap_or(self.candidate)
    }
}

impl WriterFences {
    /// Seed `WriterFences` from Phase 1's proven writer-free fence (`F_0`).
    ///
    /// Every fenced source and buffer OID starts with an empty active-writer
    /// map `{}` so Round 1 treats any writer observed after Phase 1 released
    /// `SHARE` as starting at `F_0` rather than `0/0`.
    pub(crate) fn seeded_from_fence(
        baseline_lsn: &str,
        fenced_oids: &[u32],
    ) -> Result<Self, PgTrickleError> {
        let previous_candidate =
            crate::version::lsn_to_u64(baseline_lsn).map_err(frontier_error)?;
        let mut relations = HashMap::with_capacity(fenced_oids.len());
        for &oid in fenced_oids {
            relations.insert(oid, HashMap::new());
        }
        Ok(Self {
            previous_candidate,
            relations,
        })
    }

    fn transition_writer_fences(&self, oid: u32, vxid: &str) -> u64 {
        self.relations.get(&oid).map_or(0, |writers| {
            writers
                .get(vxid)
                .copied()
                .unwrap_or(self.previous_candidate)
        })
    }
}

fn strict_frontier(insert: u64, margin: u64) -> u64 {
    insert.saturating_sub(margin.max(1))
}

/// Sample the strict endpoint before taking the lock snapshot. A writer acquiring
/// its first write lock later can stamp an equal insertion LSN on unlogged storage.
pub(crate) fn compute_safe_upper_bound(
    state: &mut WriterFences,
    ids: Option<Vec<i64>>,
    margin: u64,
) -> Result<SourceFrontiers, PgTrickleError> {
    require_frontier_snapshot()?;
    let lsn = get_current_wal_lsn()?;
    let insert = crate::version::lsn_to_u64(&lsn).map_err(frontier_error)?;
    let candidate = strict_frontier(insert, 0);
    let limit = strict_frontier(insert, margin);
    let sql = format!("{FRONTIER_SOURCES}, writers AS MATERIALIZED (
        SELECT l.relation, l.virtualtransaction, l.pid IS NULL AS prepared,
               COALESCE(a.backend_xid, p.transaction)::text::bigint AS xid,
               floor(EXTRACT(EPOCH FROM (clock_timestamp() - COALESCE(a.xact_start, p.prepared))))::bigint AS age
        FROM pg_catalog.pg_locks l
        LEFT JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
        LEFT JOIN pg_catalog.pg_prepared_xacts p ON l.pid IS NULL AND p.database = current_database()
          AND l.virtualtransaction = '-1/' || p.transaction::text
        WHERE l.locktype = 'relation' AND l.granted AND l.pid IS DISTINCT FROM pg_backend_pid()
          AND l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
          AND l.relation IN (SELECT oid FROM sources)
          AND l.mode IN ('RowExclusiveLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock')
    ) SELECT c.pgt_id, s.oid, w.virtualtransaction, w.prepared, w.xid, w.age
      FROM consumers c LEFT JOIN sources s USING (pgt_id)
      LEFT JOIN writers w ON w.relation = s.oid");
    let mut next = WriterFences {
        previous_candidate: candidate,
        ..Default::default()
    };
    let mut cuts = SourceFrontiers {
        candidate,
        ..Default::default()
    };
    Spi::connect_mut(|client| {
        let rows = client
            .update(
                &sql,
                None,
                &[
                    ids.into(),
                    crate::config::pg_trickle_change_buffer_schema()
                        .as_str()
                        .into(),
                ],
            )
            .map_err(frontier_error)?;
        for row in rows {
            let id = row
                .get::<i64>(1)
                .map_err(frontier_error)?
                .ok_or_else(|| frontier_error("missing consumer identity"))?;
            let bound = cuts.bounds.entry(id).or_insert(limit);
            let Some(oid) = row.get::<pg_sys::Oid>(2).map_err(frontier_error)? else {
                continue;
            };
            let writers = next.relations.entry(oid.to_u32()).or_default();
            let Some(prepared) = row.get::<bool>(4).map_err(frontier_error)? else {
                continue;
            };
            // Prepared transactions can change lock ownership. Unknown identities
            // and relations first seen with a writer have no proven prior cut.
            let fence = match (prepared, row.get::<String>(3).map_err(frontier_error)?) {
                (false, Some(vxid)) => *writers
                    .entry(vxid.clone())
                    .or_insert_with(|| state.transition_writer_fences(oid.to_u32(), &vxid)),
                _ => 0,
            };
            *bound = (*bound).min(fence);
            if let Some(xid) = row.get::<i64>(5).map_err(frontier_error)? {
                cuts.oldest_xid = if cuts.oldest_xid == 0 {
                    xid as u64
                } else {
                    cuts.oldest_xid.min(xid as u64)
                };
            }
            cuts.oldest_age = cuts.oldest_age.max(frontier_transaction_age(
                row.get::<i64>(6).map_err(frontier_error)?,
            ));
        }
        Ok::<_, PgTrickleError>(())
    })?;
    *state = next;
    Ok(cuts)
}

pub(crate) fn manual_safe_bound(id: i64) -> Result<String, PgTrickleError> {
    compute_safe_upper_bound(&mut WriterFences::default(), Some(vec![id]), 0)?
        .bound(&[id])
        .ok_or_else(|| frontier_error("stream disappeared during frontier probe"))
}

/// Pure-logic holdback classifier — no SPI calls, fully unit-testable.
///
/// Returns `true` when the frontier should be held back to prevent
/// silently skipping change-buffer rows from a long-running transaction.
///
/// # Arguments
/// - `prev_oldest_xmin`: the minimum `backend_xmin` observed at the
///   **previous** scheduler tick. `0` means "no baseline yet" (first tick
///   or holdback was just enabled).
/// - `current_oldest_xmin`: the minimum `backend_xmin` across all
///   currently in-progress transactions (regular + 2PC). `0` means
///   there are no in-progress transactions right now.
///
/// # Decision logic
/// - No in-progress transactions → safe to advance → returns `false`.
/// - First tick (no baseline) and in-progress transaction exists → hold
///   back conservatively → returns `true`.
/// - `current_oldest_xmin <= prev_oldest_xmin` → the same (or an older)
///   transaction from before the last tick is still running → returns `true`.
/// - `current_oldest_xmin > prev_oldest_xmin` → all pre-baseline
///   transactions committed; new ones are safe → returns `false`.
pub fn classify_holdback(prev_oldest_xmin: u64, current_oldest_xmin: u64) -> bool {
    if current_oldest_xmin == 0 {
        // No in-progress transactions — always safe to advance.
        return false;
    }
    if prev_oldest_xmin == 0 {
        // No baseline from previous tick; be conservative.
        return true;
    }
    // Hold back if the oldest still-running xmin is at or before the baseline.
    //
    // Note: xids are 32-bit and wrap around at ~4 billion. We treat them as
    // linear u64 here. True wraparound between two consecutive scheduler ticks
    // (100ms–10s apart) would require ~4 billion transactions to commit in that
    // window, which is impossible in practice. This assumption holds for PG18.
    current_oldest_xmin <= prev_oldest_xmin
}

/// Transaction age is diagnostic, not part of the writer visibility proof.
/// PostgreSQL copies activity timestamps separately from PGPROC transaction
/// IDs, so an active XID can have no reported start time (also when
/// track_activities is off). Clock adjustments can produce a negative age.
/// Neither condition may discard the blocker or fail the entire probe.
fn frontier_transaction_age(age_secs: Option<i64>) -> u64 {
    age_secs.unwrap_or(0).max(0) as u64
}

fn is_valid_lsn(lsn: &str) -> bool {
    crate::lsn::Lsn::parse(lsn).is_ok()
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn frontier_transaction_age_accepts_missing_and_negative_diagnostics() {
        assert_eq!(frontier_transaction_age(None), 0);
        assert_eq!(frontier_transaction_age(Some(-1)), 0);
        assert_eq!(frontier_transaction_age(Some(i64::MIN)), 0);
        assert_eq!(frontier_transaction_age(Some(0)), 0);
        assert_eq!(frontier_transaction_age(Some(120)), 120);
        assert_eq!(frontier_transaction_age(Some(i64::MAX)), i64::MAX as u64);
    }

    #[test]
    fn strict_frontier_excludes_equal_unlogged_lsn_in_every_mode() {
        for margin in [0, 1, 16, 256] {
            let cut = strict_frontier(128, margin);
            assert!(cut < 128);
            assert!(cut <= 128u64.saturating_sub(margin));
        }
        assert_eq!(strict_frontier(128, 0), 127);
        assert_eq!(strict_frontier(128, 16), 112);
    }

    #[test]
    fn writer_fences_follow_relation_and_transaction() {
        let state = WriterFences {
            previous_candidate: 100,
            relations: HashMap::from([
                (1, HashMap::from([("1/42".into(), 50)])),
                (2, HashMap::new()),
            ]),
        };
        assert_eq!(state.transition_writer_fences(1, "1/42"), 50);
        assert_eq!(state.transition_writer_fences(1, "1/43"), 100);
        assert_eq!(state.transition_writer_fences(2, "1/42"), 100);
        assert_eq!(state.transition_writer_fences(3, "1/42"), 0);
        let cuts = SourceFrontiers {
            bounds: HashMap::from([(1, 50), (2, 100)]),
            ..Default::default()
        };
        assert_eq!(cuts.bound(&[2, 1]), Some(crate::version::u64_to_lsn(50)));
        assert_eq!(cuts.bound(&[2, 3]), None);
    }

    #[test]
    fn wal_frontier_waits_for_first_confirmed_decoder_position() {
        let error = confirmed_wal_position(pg_sys::Oid::from(42), "0/0").unwrap_err();
        assert!(matches!(
            &error,
            PgTrickleError::SafeFrontierUnavailable { .. }
        ));
        assert!(error.is_retryable());
        assert!(!error.requires_reinitialize());
    }

    #[test]
    fn wal_frontier_accepts_confirmed_decoder_position() {
        assert_eq!(
            confirmed_wal_position(pg_sys::Oid::from(42), "0/10").unwrap(),
            "0/10"
        );
    }

    #[test]
    fn wal_frontier_rejects_malformed_decoder_position() {
        let error = confirmed_wal_position(pg_sys::Oid::from(42), "not-an-lsn").unwrap_err();
        assert!(matches!(&error, PgTrickleError::CdcStateInvalid { .. }));
        assert!(error.requires_reinitialize());
    }

    // ── trigger_name_for_source tests ───────────────────────────────

    #[test]
    fn test_trigger_name_for_source_basic() {
        let oid = pgrx::pg_sys::Oid::from(12345u32);
        assert_eq!(trigger_name_for_source(oid), "pg_trickle_cdc_12345");
    }

    #[test]
    fn test_trigger_name_for_source_zero() {
        let oid = pgrx::pg_sys::Oid::from(0u32);
        assert_eq!(trigger_name_for_source(oid), "pg_trickle_cdc_0");
    }

    #[test]
    fn test_trigger_name_for_source_large_oid() {
        let oid = pgrx::pg_sys::Oid::from(4294967295u32); // u32::MAX
        assert_eq!(trigger_name_for_source(oid), "pg_trickle_cdc_4294967295");
    }

    #[test]
    fn test_capture_trigger_sql_never_queues_notifications() {
        let pk = vec!["id".to_string()];
        let columns = vec![
            ("id".to_string(), "integer".to_string()),
            ("value".to_string(), "text".to_string()),
        ];
        let row = build_row_trigger_fn_sql("pgtrickle_changes", "source", &pk, &columns, None);
        assert!(!row.contains("TG_RELID"));
        assert!(!row.contains("capture_relid"));
        let guarded_row = build_row_trigger_fn_sql(
            "pgtrickle_changes",
            "source",
            &pk,
            &columns,
            Some(TrustedHypertableCatalog::InformationView.trigger_root_lookup_sql()),
        );
        assert!(guarded_row.contains("TG_RELID"));
        assert!(guarded_row.contains("capture_relid"));
        assert!(guarded_row.contains("TG_NAME"));
        assert!(guarded_row.contains("timescaledb_information.hypertables"));
        let guard_header = guarded_row.split("-- A07:").next().unwrap_or("");
        assert!(!guard_header.contains("::oid"));
        let (insert, paired_update, delete) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "source", &pk, &columns, true);
        let (_, unpaired_update, _) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "source", &pk, &columns, false);
        let truncate = build_truncate_trigger_fn_sql("pgtrickle_changes", "source", false);

        for (kind, sql) in [
            ("row", row.as_str()),
            ("insert", insert.as_str()),
            ("paired update", paired_update.as_str()),
            ("unpaired update", unpaired_update.as_str()),
            ("delete", delete.as_str()),
            ("truncate", truncate.as_str()),
        ] {
            assert!(
                sql.contains("INSERT INTO"),
                "{kind} must write to the change buffer"
            );
            assert!(
                !sql.to_ascii_lowercase().contains("notify"),
                "{kind} must not queue a commit-time notification: {sql}"
            );
        }

        let sync_truncate = build_truncate_trigger_fn_sql("pgtrickle_changes", "source", true);
        assert!(sync_truncate.contains("set_config('synchronous_commit', 'on', true)"));
        assert!(!sync_truncate.to_ascii_lowercase().contains("notify"));
    }

    #[test]
    fn test_inactive_trigger_bodies_are_write_free() {
        let (row, insert, update, delete, truncate) =
            build_inactive_trigger_fn_sql("pgtrickle_changes", "pg_trickle_cdc_42", false);
        for body in [row, insert, update, delete, truncate] {
            assert!(body.contains("RETURN NULL;"));
            assert!(!body.contains("INSERT INTO"));
            assert!(!body.contains("NOTIFY"));
            assert!(!body.contains("pgt_change_buffers"));
        }
    }

    #[test]
    fn test_sync_guard_is_baked_into_trigger_function() {
        let trigger_fn = "BEGIN\n    RETURN NULL;\nEND;";
        let logged_fn = with_sync_guard(trigger_fn, false);
        assert_eq!(logged_fn, trigger_fn);

        let sync_guard = sync_guard_sql(true);
        assert!(sync_guard.contains("set_config('synchronous_commit', 'on', true)"));
        assert!(!sync_guard.contains("pgt_change_buffers"));
        assert_eq!(sync_guard_sql(false), "");

        let sync_fn = with_sync_guard(trigger_fn, true);
        assert!(sync_fn.contains("set_config('synchronous_commit', 'on', true)"));
        assert!(!sync_fn.contains("pgt_change_buffers"));
    }

    #[test]
    fn trigger_function_body_extracts_only_the_generated_plpgsql_body() {
        assert_eq!(
            trigger_function_body(
                "CREATE FUNCTION x() RETURNS trigger AS $$\nBEGIN\nRETURN NULL;\nEND;\n$$"
            )
            .unwrap(),
            "\nBEGIN\nRETURN NULL;\nEND;\n"
        );
        assert!(trigger_function_body("CREATE FUNCTION x() RETURNS trigger").is_err());
    }

    #[test]
    fn test_statement_update_capture_uses_one_full_join() {
        let pk = vec!["id".to_string()];
        let columns = vec![
            ("id".to_string(), "integer".to_string()),
            ("value".to_string(), "text".to_string()),
        ];
        let (_, update, _) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "test_source", &pk, &columns, true);

        assert!(update.contains("FULL JOIN __pgt_old"), "{update}");
        assert!(
            update.contains("WITH pair_rows AS MATERIALIZED"),
            "{update}"
        );
        assert!(update.contains("p.__pgt_old_2"), "{update}");
        assert!(update.contains("p.__pgt_new_2"), "{update}");
        assert!(!update.contains("__pgt_old_row"), "{update}");
        assert!(!update.contains("__pgt_new_row"), "{update}");
        let d_row = update
            .find("SELECT statement_lsn, 'D'")
            .expect("D event query");
        let union = update[d_row..].find("UNION ALL").expect("D/I union") + d_row;
        let i_row = update[union..]
            .find("SELECT statement_lsn, 'I'")
            .expect("I event query")
            + union;
        assert!(
            d_row < union && union < i_row,
            "D must precede I in {update}"
        );
        assert!(update.contains("ORDER BY 2;"), "{update}");
        assert!(!update.contains("NOT EXISTS"), "{update}");
    }

    #[test]
    fn test_statement_deferred_key_update_retains_unpaired_transition_rows() {
        let pk = vec!["id".to_string()];
        let columns = vec![
            ("id".to_string(), "integer".to_string()),
            ("n".to_string(), "numeric".to_string()),
        ];
        let (_, update, _) =
            build_stmt_trigger_fn_sql("pgtrickle_changes", "test_source", &pk, &columns, false);
        assert!(!update.contains("FULL JOIN"), "{update}");
        assert!(update.contains("FROM __pgt_old o"));
        assert!(update.contains("FROM __pgt_new n"));
        assert!(update.contains("0301000000010301"), "{update}");
    }

    // ── build_pk_hash_trigger_exprs tests ────────────────────────────

    #[test]
    fn test_build_pk_hash_single_column() {
        let pk = vec!["id".to_string()];
        let all = vec![("id".to_string(), "integer".to_string())];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert_eq!(
            new_expr,
            "pg_catalog.decode('0301000000010301','hex') || pg_catalog.int4send((NEW.\"id\") # (-2147483648)::integer) || pg_catalog.decode('ff','hex')"
        );
        assert_eq!(
            old_expr,
            "pg_catalog.decode('0301000000010301','hex') || pg_catalog.int4send((OLD.\"id\") # (-2147483648)::integer) || pg_catalog.decode('ff','hex')"
        );
        assert_eq!(
            build_pk_hash_stmt_expr("n", &pk, &all),
            "pg_catalog.decode('0301000000010301','hex') || pg_catalog.int4send((n.\"id\") # (-2147483648)::integer) || pg_catalog.decode('ff','hex')"
        );
    }

    #[test]
    fn test_build_pk_hash_integer_widths_and_fallback() {
        for (sql_type, tag, send, sign_bit) in [
            ("smallint", "02", "int2send", "(-32768)::smallint"),
            ("integer", "03", "int4send", "(-2147483648)::integer"),
            ("bigint", "04", "int8send", "(-9223372036854775808)::bigint"),
        ] {
            let pk = vec!["id".to_string()];
            let columns = vec![("id".to_string(), sql_type.to_string())];
            let expr = build_pk_hash_stmt_expr("n", &pk, &columns);
            assert_eq!(
                expr,
                format!(
                    "pg_catalog.decode('030100000001{tag}01','hex') || pg_catalog.{send}((n.\"id\") # {sign_bit}) || pg_catalog.decode('ff','hex')"
                ),
                "{sql_type}"
            );
        }

        let pk = vec!["id".to_string()];
        let columns = vec![("id".to_string(), "text".to_string())];
        assert_eq!(
            build_pk_hash_stmt_expr("n", &pk, &columns),
            r#"pgtrickle.encode_row_id_v3('SCAN_KEY', ROW(n."id"))"#
        );
    }

    #[test]
    fn test_build_pk_hash_composite_key() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let all = vec![
            ("a".to_string(), "integer".to_string()),
            ("b".to_string(), "text".to_string()),
        ];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert!(new_expr.contains("pgtrickle.encode_row_id_v3('SCAN_KEY'"));
        assert!(new_expr.contains(r#"NEW."a""#));
        assert!(new_expr.contains(r#"NEW."b""#));
        assert!(old_expr.contains(r#"OLD."a""#));
        assert!(old_expr.contains(r#"OLD."b""#));
    }

    #[test]
    fn test_build_pk_hash_empty_pk_falls_back_to_all_columns() {
        // S10: Keyless table — should hash all columns, not return "0".
        let pk: Vec<String> = vec![];
        let all = vec![
            ("name".to_string(), "text".to_string()),
            ("value".to_string(), "integer".to_string()),
        ];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert!(
            new_expr.contains("pgtrickle.encode_row_id_v3('KEYLESS_ROW'"),
            "Got: {new_expr}",
        );
        assert!(new_expr.contains(r#"NEW."name""#), "Got: {new_expr}");
        assert!(new_expr.contains(r#"NEW."value""#), "Got: {new_expr}",);
        assert!(old_expr.contains(r#"OLD."name""#), "Got: {old_expr}");
        assert!(old_expr.contains(r#"OLD."value""#), "Got: {old_expr}",);
    }

    #[test]
    fn test_build_pk_hash_empty_pk_single_all_column() {
        // Keyless table with a single column uses the keyless identity domain.
        let pk: Vec<String> = vec![];
        let all = vec![("val".to_string(), "text".to_string())];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        assert_eq!(
            new_expr,
            r#"pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(NEW."val"))"#
        );
        assert_eq!(
            old_expr,
            r#"pgtrickle.encode_row_id_v3('KEYLESS_ROW', ROW(OLD."val"))"#
        );
    }

    #[test]
    fn test_build_pk_hash_special_chars() {
        let pk = vec![r#"col"name"#.to_string()];
        let all = vec![(r#"col"name"#.to_string(), "text".to_string())];
        let (new_expr, old_expr) = build_pk_hash_trigger_exprs(&pk, &all);
        // The embedded quote should be doubled
        assert!(new_expr.contains(r#"col""name"#), "Got: {new_expr}");
        assert!(old_expr.contains(r#"col""name"#), "Got: {old_expr}");
    }

    // ── build_changed_cols_bitmask_expr tests ────────────────────────

    #[test]
    fn test_bitmask_none_when_empty_pk() {
        let cols = vec![("a".to_string(), "int".to_string())];
        assert!(build_changed_cols_bitmask_expr(&[], &cols).is_none());
    }

    #[test]
    fn test_bitmask_wide_table_64plus_cols_is_ok() {
        // WB-1: 64+ column tables must produce a bitmask (VARBIT, no cap).
        let pk = vec!["id".to_string()];
        let cols: Vec<_> = (0..64)
            .map(|i| (format!("c{i}"), "int".to_string()))
            .collect();
        assert!(
            build_changed_cols_bitmask_expr(&pk, &cols).is_some(),
            "WB-1: should produce VARBIT bitmask for 64 columns"
        );
    }

    #[test]
    fn test_bitmask_63_cols_is_ok() {
        let pk = vec!["id".to_string()];
        let cols: Vec<_> = (0..63)
            .map(|i| (format!("c{i}"), "int".to_string()))
            .collect();
        assert!(build_changed_cols_bitmask_expr(&pk, &cols).is_some());
    }

    #[test]
    fn test_bitmask_single_non_pk_col() {
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("val".to_string(), "text".to_string()),
        ];
        let expr = build_changed_cols_bitmask_expr(&pk, &cols).unwrap();
        // Each column gets a CASE expression with its bit value
        assert!(
            expr.contains("IS DISTINCT FROM"),
            "should use IS DISTINCT FROM: {expr}"
        );
        assert!(expr.contains("NEW."), "should reference NEW: {expr}");
        assert!(expr.contains("OLD."), "should reference OLD: {expr}");
    }

    #[test]
    fn test_statement_bitmask_retains_unknown_numeric_changes() {
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("amount".to_string(), "numeric(12, 2)".to_string()),
        ];
        let expr = build_changed_cols_bitmask_stmt_expr(&pk, &cols).unwrap();
        assert!(
            expr.contains("o.\"id\" IS DISTINCT FROM n.\"id\""),
            "fixed-width columns should use scalar comparison: {expr}"
        );
        assert!(
            expr.contains("pg_catalog.pg_typeof(n.\"amount\")::oid IN")
                && expr.contains("ELSE B'1' END)::varbit"),
            "statement changed_cols must conservatively retain numeric changes: {expr}"
        );
    }

    #[test]
    fn test_bitmask_uses_varbit_concatenation() {
        // WB-1: bitmask expression must use VARBIT (not BIGINT) and concat (||).
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("a".to_string(), "int".to_string()),
            ("b".to_string(), "int".to_string()),
            ("c".to_string(), "int".to_string()),
        ];
        let expr = build_changed_cols_bitmask_expr(&pk, &cols).unwrap();
        assert!(expr.contains("::varbit"), "should use VARBIT type: {expr}");
        assert!(expr.contains("B'1'"), "should use B'1' literal: {expr}");
        assert!(expr.contains("B'0'"), "should use B'0' literal: {expr}");
        assert!(expr.contains("||"), "should use || concatenation: {expr}");
        assert!(
            !expr.contains("::BIGINT"),
            "must not use BIGINT (old format): {expr}"
        );
    }

    #[test]
    fn test_bitmask_quotes_column_names() {
        let pk = vec!["id".to_string()];
        let cols = vec![
            ("id".to_string(), "int".to_string()),
            (r#"has"quote"#.to_string(), "text".to_string()),
        ];
        let expr = build_changed_cols_bitmask_expr(&pk, &cols).unwrap();
        assert!(
            expr.contains(r#"has""quote"#),
            "should double-quote: {expr}"
        );
    }

    // ── parse_partition_upper_bound tests ────────────────────────────

    #[test]
    fn test_parse_valid_range() {
        assert_eq!(
            parse_partition_upper_bound("FOR VALUES FROM ('0/0') TO ('1/A3F')"),
            Some("1/A3F".to_string()),
        );
    }

    #[test]
    fn test_parse_no_match() {
        assert_eq!(parse_partition_upper_bound("LIST (1, 2, 3)"), None);
    }

    #[test]
    fn test_parse_empty_string() {
        assert_eq!(parse_partition_upper_bound(""), None);
    }

    #[test]
    fn test_parse_only_from_no_to() {
        assert_eq!(parse_partition_upper_bound("FOR VALUES FROM ('0/0')"), None,);
    }

    #[test]
    fn test_parse_realistic_lsn_bounds() {
        assert_eq!(
            parse_partition_upper_bound("FOR VALUES FROM ('0/15B3D20') TO ('0/2A7C640')"),
            Some("0/2A7C640".to_string()),
        );
    }

    // ── build_typed_col_defs tests ──────────────────────────────────

    #[test]
    fn test_typed_col_defs_basic() {
        // A44-10 (D+I schema): flat column defs — no new_/old_ prefix
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "text".to_string()),
        ];
        let result = build_typed_col_defs(&cols);
        assert!(
            result.contains(r#","id" integer"#),
            "flat id expected: {result}"
        );
        assert!(
            result.contains(r#","name" text"#),
            "flat name expected: {result}"
        );
        assert!(
            !result.contains("new_id"),
            "no new_ prefix in D+I schema: {result}"
        );
        assert!(
            !result.contains("old_id"),
            "no old_ prefix in D+I schema: {result}"
        );
    }

    #[test]
    fn test_typed_col_defs_empty() {
        assert_eq!(build_typed_col_defs(&[]), "");
    }

    #[test]
    fn test_typed_col_defs_quotes_special_chars() {
        // A44-10 (D+I schema): flat column defs — quote escaping still applies
        let cols = vec![(r#"my"col"#.to_string(), "varchar(100)".to_string())];
        let result = build_typed_col_defs(&cols);
        assert!(
            result.contains(r#""my""col" varchar(100)"#),
            "should double-quote: {result}"
        );
    }

    #[test]
    fn test_typed_col_defs_preserves_type() {
        let cols = vec![("ts".to_string(), "timestamp with time zone".to_string())];
        let result = build_typed_col_defs(&cols);
        assert!(result.contains("timestamp with time zone"));
    }

    #[test]
    fn test_typed_col_defs_reserved_name_prefixed() {
        // A source column named "action" must be stored as "__usr_action" to
        // avoid colliding with the built-in change-buffer metadata column.
        let cols = vec![
            ("id".to_string(), "integer".to_string()),
            ("action".to_string(), "text".to_string()),
            ("lsn".to_string(), "bigint".to_string()),
        ];
        let result = build_typed_col_defs(&cols);
        assert!(
            result.contains(r#","id" integer"#),
            "non-reserved column unchanged: {result}"
        );
        assert!(
            result.contains(r#","__usr_action" text"#),
            "reserved 'action' should become '__usr_action': {result}"
        );
        assert!(
            result.contains(r#","__usr_lsn" bigint"#),
            "reserved 'lsn' should become '__usr_lsn': {result}"
        );
        assert!(
            !result.contains(r#","action" text"#),
            "bare 'action' must not appear: {result}"
        );
    }

    #[test]
    fn test_cb_col_name_reserved_names() {
        assert_eq!(cb_col_name("action"), "__usr_action");
        assert_eq!(cb_col_name("lsn"), "__usr_lsn");
        assert_eq!(cb_col_name("__pgt_row_id"), "__usr___pgt_row_id");
        assert_eq!(cb_col_name("changed_cols"), "__usr_changed_cols");
        assert_eq!(cb_col_name("change_id"), "__usr_change_id");
        // Non-reserved names pass through unchanged.
        assert_eq!(cb_col_name("id"), "id");
        assert_eq!(cb_col_name("status"), "status");
        assert_eq!(cb_col_name("amount"), "amount");
    }

    // ── F15: Selective CDC Column Capture ─────────────────────────────────────

    /// Pure helper that mirrors the filter logic inside `resolve_referenced_column_defs`,
    /// extracted so it can be unit-tested without a PostgreSQL backend.
    ///
    /// Given:
    /// - `all_cols`   — the full ordered column list of the source table
    /// - `referenced` — union of `columns_used` across all downstream STs (`None` = keep all)
    /// - `pk_cols`    — primary key column names (always retained)
    ///
    /// Returns the filtered column list, preserving original ordinal order.
    fn filter_cdc_columns<'a>(
        all_cols: &'a [(String, String)],
        referenced: Option<&[String]>,
        pk_cols: &[String],
    ) -> Vec<&'a (String, String)> {
        let referenced = match referenced {
            None | Some([]) => return all_cols.iter().collect(),
            Some(r) => r,
        };

        let mut keep: std::collections::HashSet<String> = referenced.iter().cloned().collect();
        for pk in pk_cols {
            keep.insert(pk.clone());
        }

        let filtered: Vec<&(String, String)> = all_cols
            .iter()
            .filter(|(name, _)| keep.contains(name))
            .collect();

        if filtered.is_empty() {
            all_cols.iter().collect()
        } else {
            filtered
        }
    }

    fn s(name: &str, ty: &str) -> (String, String) {
        (name.to_string(), ty.to_string())
    }

    #[test]
    fn test_f15_filter_none_referenced_keeps_all() {
        // When referenced is None (SELECT * or no deps), all columns are kept.
        let all = vec![s("id", "int4"), s("name", "text"), s("secret", "text")];
        let result = filter_cdc_columns(&all, None, &[]);
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn test_f15_filter_preserves_quoted_identifier_case() {
        let all = vec![s("Value", "text"), s("value", "text"), s("id", "int4")];
        let result = filter_cdc_columns(&all, Some(&["Value".to_string()]), &["id".to_string()]);
        assert_eq!(
            result
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["Value", "id"]
        );
    }

    #[test]
    fn test_f15_filter_empty_referenced_keeps_all() {
        // Empty referenced slice also falls back to full capture.
        let all = vec![s("id", "int4"), s("name", "text")];
        let result = filter_cdc_columns(&all, Some(&[]), &[]);
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_f15_filter_restricts_to_referenced_plus_pk() {
        let all = vec![
            s("id", "int4"),
            s("name", "text"),
            s("email", "text"),
            s("secret", "text"),
        ];
        let referenced = vec!["name".to_string()];
        let pk = vec!["id".to_string()];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        // id (pk) and name (referenced) must be present; email and secret must not.
        assert!(names.contains(&"id"), "PK column must be retained");
        assert!(
            names.contains(&"name"),
            "referenced column must be retained"
        );
        assert!(
            !names.contains(&"email"),
            "unreferenced column must be dropped"
        );
        assert!(
            !names.contains(&"secret"),
            "unreferenced column must be dropped"
        );
    }

    #[test]
    fn test_f15_filter_preserves_ordinal_order() {
        let all = vec![
            s("a", "int4"),
            s("b", "text"),
            s("c", "boolean"),
            s("d", "float8"),
        ];
        let referenced = vec!["d".to_string(), "b".to_string()];
        let pk = vec!["a".to_string()];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        // Must be in original table ordinal order: a, b, d  (c dropped).
        assert_eq!(names, vec!["a", "b", "d"]);
    }

    #[test]
    fn test_f15_filter_preserves_identifier_case() {
        let all = vec![s("UserID", "int4"), s("Email", "text"), s("Notes", "text")];
        let referenced = vec!["Email".to_string()];
        let pk = vec!["UserID".to_string()];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        let names: Vec<&str> = result.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"UserID"), "PK matched exactly");
        assert!(names.contains(&"Email"), "referenced matched exactly");
        assert!(!names.contains(&"Notes"), "unreferenced column dropped");
    }

    #[test]
    fn test_f15_filter_fallback_when_filtered_set_empty() {
        // If the filter accidentally produces zero columns, fall back to all.
        let all = vec![s("id", "int4"), s("val", "text")];
        // Referenced and pk contain a column that doesn't exist on the table.
        let referenced = vec!["nonexistent".to_string()];
        let pk: Vec<String> = vec![];
        let result = filter_cdc_columns(&all, Some(&referenced), &pk);
        // Should fall back to full list because filtered set is empty.
        assert_eq!(result.len(), 2);
    }

    // ── build_pk_join_condition tests (SF-9) ────────────────────────

    #[test]
    fn test_pk_join_single_column_uses_equality() {
        let pk = vec!["id".to_string()];
        let result = build_pk_join_condition(&pk);
        assert!(
            result.contains(r#"n."id" = o."id""#),
            "should use equality for non-null PK columns, got: {result}"
        );
        assert!(!result.contains("IS NOT DISTINCT FROM"), "got: {result}");
    }

    #[test]
    fn test_pk_join_composite_key() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let result = build_pk_join_condition(&pk);
        assert!(result.contains(" AND "), "got: {result}");
        assert!(result.contains(r#"n."a" = o."a""#), "got: {result}");
        assert!(result.contains(r#"n."b" = o."b""#), "got: {result}");
    }

    #[test]
    fn test_pk_join_empty_returns_true() {
        assert_eq!(build_pk_join_condition(&[]), "TRUE");
    }

    // ── DAG-5: ST buffer compaction tests ─────────────────────────────

    fn build_st_compact_sql(schema: &str, id: i64, prev: &str, new: &str) -> String {
        build_compact_sql(
            &format!("\"{schema}\".changes_pgt_{id}"),
            prev,
            new,
            "id, val",
            false,
        )
    }

    #[test]
    fn test_compaction_filters_whole_keys_inside_the_same_window() {
        for base in [true, false] {
            let sql = build_compact_sql("buf", "0/1", "0/F", "id, val", base);
            let window = "action IN ('I','D') AND lsn > '0/1'::pg_lsn AND lsn <= '0/F'::pg_lsn";
            assert_eq!(sql.matches(window).count(), 2);
            let (keys, ranked) = sql.split_once("ranked AS MATERIALIZED").unwrap();
            assert!(!keys.contains("id, val"));
            assert!(keys.contains("GROUP BY __pgt_row_id"));
            assert!(keys.contains("HAVING count(*) > 2"));
            assert!(keys.contains("OR min(change_id) FILTER (WHERE action = 'I')"));
            assert!(keys.contains("< max(change_id) FILTER (WHERE action = 'D')"));
            assert!(ranked.contains("__pgt_row_id IN (SELECT __pgt_row_id FROM candidate_keys)"));
        }
    }

    #[test]
    fn test_compaction_certifies_exact_image_balance_and_invalidates_old_masks() {
        for base in [true, false] {
            let sql = build_compact_sql("buf", "0/0", "0/F", "id, val", base);
            assert!(sql.contains("ROW(id, val) USING OPERATOR(pg_catalog.*<)"));
            assert!(sql.contains("PARTITION BY __pgt_row_id,image_rank"));
            assert!(sql.contains("WHERE balance=0"));
            assert_eq!(sql.contains("SET changed_cols=NULL"), base);
        }
    }

    #[test]
    fn test_build_st_compact_sql_contains_table_name() {
        let sql = build_st_compact_sql("pgtrickle_changes", 42, "0/0", "0/FFFF");
        assert!(
            sql.contains("changes_pgt_42"),
            "SQL should reference the ST change buffer table, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_uses_lsn_range() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/1000", "0/2000");
        assert!(
            sql.contains("'0/1000'::pg_lsn"),
            "SQL should contain prev_lsn, got: {sql}"
        );
        assert!(
            sql.contains("'0/2000'::pg_lsn"),
            "SQL should contain new_lsn, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_removes_net_zero_groups() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/0", "0/FFFF");
        assert!(
            sql.contains("first_act = 'I' AND last_act = 'D'"),
            "Should remove net-zero INSERT→DELETE groups, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_removes_intermediates() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/0", "0/FFFF");
        assert!(
            sql.contains("rn_asc > 1 AND rn_desc > 1"),
            "Should remove intermediate rows, got: {sql}"
        );
        assert!(
            sql.contains("first_act = 'I' AND last_act = 'I' AND rn_asc = 1 AND rn_desc > 1"),
            "Should keep only the final INSERT when the history begins and ends absent, got: {sql}"
        );
        assert!(
            sql.contains("first_act = 'D' AND last_act = 'D' AND rn_desc = 1 AND rn_asc > 1"),
            "Should keep only the first DELETE when the history begins and ends present, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_uses_schema() {
        let sql = build_st_compact_sql("my_schema", 99, "0/0", "0/FFFF");
        assert!(
            sql.contains("\"my_schema\".changes_pgt_99"),
            "SQL should use the provided schema, got: {sql}"
        );
    }

    #[test]
    fn test_build_st_compact_sql_partitions_by_pk_hash() {
        let sql = build_st_compact_sql("pgtrickle_changes", 1, "0/0", "0/FFFF");
        assert!(
            sql.contains("PARTITION BY __pgt_row_id"),
            "Should partition by __pgt_row_id, got: {sql}"
        );
    }

    #[test]
    fn test_retention_lock_ns_distinct_from_scheduler_locks() {
        assert_ne!(
            crate::refresh::shadow_lifecycle::RETENTION_LOCK_NS,
            1346851927
        );
        assert_ne!(
            crate::refresh::shadow_lifecycle::RETENTION_LOCK_NS,
            1346851928
        );
    }

    // ── #536: classify_holdback unit tests ─────────────────────────

    #[test]
    fn test_classify_holdback_no_active_txns_never_holds() {
        // current_oldest_xmin == 0 means no in-progress transactions.
        assert!(!classify_holdback(0, 0));
        assert!(!classify_holdback(100, 0));
        assert!(!classify_holdback(u64::MAX, 0));
    }

    #[test]
    fn test_classify_holdback_first_tick_with_active_txn_holds() {
        // prev_oldest_xmin == 0 means no baseline yet.
        assert!(classify_holdback(0, 50));
        assert!(classify_holdback(0, 1));
        assert!(classify_holdback(0, u64::MAX));
    }

    #[test]
    fn test_classify_holdback_same_xmin_holds() {
        // Same long-running transaction still active.
        assert!(classify_holdback(100, 100));
    }

    #[test]
    fn test_classify_holdback_xmin_advanced_safe() {
        // All pre-baseline transactions committed; new ones are newer.
        assert!(!classify_holdback(100, 101));
        assert!(!classify_holdback(100, 200));
        assert!(!classify_holdback(100, u64::MAX));
    }

    #[test]
    fn test_classify_holdback_xmin_retreated_holds() {
        // current xmin smaller than prev (defensive — xids are monotone
        // but we handle it safely).
        assert!(classify_holdback(200, 100));
        assert!(classify_holdback(200, 1));
    }

    #[test]
    fn test_writer_fences_seeded_from_phase1_fence() {
        let fences = WriterFences::seeded_from_fence("0/200", &[101, 202]).expect("valid lsn");
        // Fenced OIDs with empty writer map bound new writers at F_0 = 0x200.
        assert_eq!(fences.transition_writer_fences(101, "3/45"), 0x200);
        assert_eq!(fences.transition_writer_fences(202, "9/1"), 0x200);
        // Unobserved OIDs still fail closed to 0.
        assert_eq!(fences.transition_writer_fences(999, "3/45"), 0);
    }

    #[test]
    fn test_should_execute_compaction_skips_delete_free_windows() {
        assert!(!should_execute_compaction(true, false));
        assert!(should_execute_compaction(true, true));
        assert!(!should_execute_compaction(false, true));
        assert!(!should_execute_compaction(false, false));
    }

    #[test]
    fn test_immediate_hypertable_rejection_error_mentions_source_and_alternatives() {
        let err = immediate_hypertable_rejection_error("tm.ht");
        let msg = err.to_string();
        assert!(msg.contains("IMMEDIATE"), "expected IMMEDIATE in {msg}");
        assert!(
            msg.contains("TimescaleDB hypertable"),
            "expected hypertable in {msg}"
        );
        assert!(msg.contains("tm.ht"), "expected source name in {msg}");
        assert!(
            msg.contains("DIFFERENTIAL") && msg.contains("FULL") && msg.contains("AUTO"),
            "expected alternative modes in {msg}"
        );
    }
}

#[cfg(feature = "pg_test")]
#[pgrx::pg_schema]
mod tests {
    use super::*;
    use crate::catalog::{StDependency, StreamTableMeta};

    #[pg_test]
    fn protected_reinitialize_covers_same_transaction_capture_barrier() {
        Spi::run("CREATE TABLE public.cdc_reinit_frontier_left (id INT PRIMARY KEY, value TEXT)")
            .expect("create left source");
        Spi::run("CREATE TABLE public.cdc_reinit_frontier_right (id INT PRIMARY KEY, value TEXT)")
            .expect("create right source");
        Spi::run("INSERT INTO public.cdc_reinit_frontier_left VALUES (1, 'left-before')")
            .expect("seed left source");
        Spi::run("INSERT INTO public.cdc_reinit_frontier_right VALUES (2, 'right-before')")
            .expect("seed right source");
        Spi::run("SET LOCAL pg_trickle.cdc_mode = 'trigger'").expect("select trigger CDC");
        Spi::run(
            "SELECT pgtrickle.create_stream_table(\
                name => 'public.cdc_reinit_frontier_st',\
                query => 'SELECT id, value FROM public.cdc_reinit_frontier_left \
                          UNION ALL \
                          SELECT id, value FROM public.cdc_reinit_frontier_right',\
                schedule => '1h', refresh_mode => 'DIFFERENTIAL', initialize => false)",
        )
        .expect("create stream table");
        Spi::run("RESET pg_trickle.cdc_mode").expect("reset CDC mode");
        Spi::run("SELECT pgtrickle.refresh_stream_table('public.cdc_reinit_frontier_st')")
            .expect("establish initial baseline");

        let pgt_id = Spi::get_one::<i64>(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'cdc_reinit_frontier_st'",
        )
        .expect("read stream table ID")
        .expect("stream table exists");
        let source_xid =
            Spi::get_one::<String>("SELECT pg_catalog.pg_current_xact_id()::xid::text")
                .expect("read current transaction ID")
                .expect("transaction ID exists");
        let source_oids = StDependency::get_for_st(pgt_id)
            .expect("load dependencies")
            .into_iter()
            .filter(|dependency| dependency.source_type == "TABLE")
            .map(|dependency| dependency.source_relid)
            .collect::<Vec<_>>();
        assert_eq!(source_oids.len(), 2, "both base sources must be tracked");

        let change_schema = crate::config::pg_trickle_change_buffer_schema();
        let legacy_buffers = source_oids
            .iter()
            .map(|source_oid| {
                let tracked_buffer = buffer_qualified_name_for_oid(&change_schema, *source_oid);
                let legacy_buffer = crate::sql_builder::qualified(
                    &change_schema,
                    &format!("changes_{}", source_oid.to_u32()),
                );
                // nosemgrep: rust.spi.run.dynamic-format — both relation names are quoted by sql_builder::qualified; the legacy name includes only a numeric OID.
                Spi::run(&format!(
                    "CREATE TABLE {legacy_buffer} (LIKE {tracked_buffer} INCLUDING ALL)"
                ))
                .expect("create legacy OID-named change buffer");
                // nosemgrep: rust.spi.run.dynamic-format — both buffer identifiers are quoted by sql_builder::qualified.
                Spi::run(&format!(
                    "INSERT INTO {legacy_buffer} SELECT * FROM {tracked_buffer}"
                ))
                .expect("copy CDC rows into legacy buffer");
                legacy_buffer
            })
            .collect::<Vec<_>>();
        Spi::run_with_args(
            "CREATE TEMP TABLE pg_temp.cdc_reinit_frontier_tracking ON COMMIT DROP AS \
             SELECT * FROM pgtrickle.pgt_change_tracking \
             WHERE source_relid IN (SELECT source_relid FROM pgtrickle.pgt_dependencies \
                                   WHERE pgt_id = $1)",
            &[pgt_id.into()],
        )
        .expect("save source tracking rows");
        for source_oid in &source_oids {
            Spi::run_with_args(
                "UPDATE pgtrickle.pgt_change_buffers SET buffer_key = $1 \
                 WHERE source_kind = 'BASE' AND source_id = $2",
                &[
                    format!("changes_{}", source_oid.to_u32()).into(),
                    (source_oid.to_u32() as i64).into(),
                ],
            )
            .expect("model legacy OID-based buffer registry");
        }
        Spi::run_with_args(
            "DELETE FROM pgtrickle.pgt_change_tracking \
             WHERE source_relid IN (SELECT source_relid FROM pgtrickle.pgt_dependencies \
                                   WHERE pgt_id = $1)",
            &[pgt_id.into()],
        )
        .expect("model legacy sources without tracking rows");
        let tracking_absent = Spi::get_one_with_args::<bool>(
            "SELECT NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_change_tracking \
             WHERE source_relid IN (SELECT source_relid FROM pgtrickle.pgt_dependencies \
                                   WHERE pgt_id = $1))",
            &[pgt_id.into()],
        )
        .expect("inspect legacy tracking state")
        .expect("tracking state exists");
        assert!(tracking_absent, "legacy tracking rows must remain absent");

        // Legacy installs used OID-named buffers and trigger functions.
        for source_oid in &source_oids {
            crate::cdc::rebuild::rebuild_cdc_trigger(*source_oid, &change_schema)
                .expect("rebuild legacy OID-named capture");
            let stable_name = Spi::get_one_with_args::<String>(
                "SELECT source_stable_name FROM pg_temp.cdc_reinit_frontier_tracking \
                 WHERE source_relid = $1",
                &[(*source_oid).into()],
            )
            .expect("read prior stable CDC name")
            .expect("prior stable CDC name exists");
            let source_table = resolve_relation_name(*source_oid)
                .expect("resolve legacy source")
                .expect("legacy source exists");
            Spi::run(&format!(
                "DROP TRIGGER IF EXISTS {} ON {source_table}",
                crate::api::helpers::quote_identifier(&format!(
                    "pg_trickle_cdc_truncate_{stable_name}"
                ))
            ))
            .expect("drop stable-name TRUNCATE trigger");
            let truncate_function = crate::api::helpers::quote_identifier(&format!(
                "pg_trickle_cdc_truncate_fn_{}",
                source_oid.to_u32()
            ));
            Spi::run(&format!(
                "CREATE TRIGGER pg_trickle_cdc_truncate_{} \
                 AFTER TRUNCATE ON {source_table} FOR EACH STATEMENT \
                 EXECUTE FUNCTION {}.{truncate_function}()",
                source_oid.to_u32(),
                crate::api::helpers::quote_identifier(&change_schema)
            ))
            .expect("create legacy OID-named TRUNCATE trigger");
            assert!(
                source_capture_triggers_healthy(*source_oid)
                    .expect("inspect legacy OID-named capture"),
                "legacy OID-named CDC triggers must be healthy"
            );
        }

        // Model a graph cut already fixed at 0/1, then emit recovery's T row
        // in that same transaction before the protected FULL refresh runs.
        let stale_bound = "0/1";
        for (source_oid, buffer) in source_oids.iter().zip(&legacy_buffers) {
            // nosemgrep: rust.spi.run.dynamic-format — buffer is quoted by sql_builder::qualified from the CDC schema and numeric source OID.
            Spi::run(&format!("DELETE FROM {buffer} WHERE action <> 'S'"))
                .expect("retain only the valid legacy buffer sentinel");
            // nosemgrep: rust.spi.query.dynamic-format — buffer is quoted by sql_builder::qualified from the CDC schema and numeric source OID.
            let count = Spi::get_one::<i64>(&format!("SELECT count(*) FROM {buffer}"))
                .expect("count sentinel-only legacy buffer")
                .expect("buffer row count exists");
            assert_eq!(count, 1, "source {source_oid} has its sentinel");
        }
        let sentinel_only_positions = get_slot_positions_at_bound(&source_oids, stale_bound, true)
            .expect("sentinel-only legacy buffers preserve the safe bound");
        for source_oid in &source_oids {
            assert_eq!(
                sentinel_only_positions
                    .get(&source_oid.to_u32())
                    .map(String::as_str),
                Some(stale_bound),
                "sentinel-only buffer for source {source_oid} does not advance its frontier"
            );
        }
        let unrelated_xid = if source_xid == "1" { "2" } else { "1" };
        let mut barriers = Vec::with_capacity(source_oids.len());
        for (source_oid, buffer) in source_oids.iter().zip(&legacy_buffers) {
            mark_source_capture_discontinuity(*source_oid).expect("append capture barrier");
            // nosemgrep: rust.spi.query.dynamic-format — buffer is quoted by sql_builder::qualified from the CDC schema and numeric source OID.
            let (barrier_lsn, barrier_xid) = Spi::get_two::<String, String>(&format!(
                "SELECT lsn::text, source_xid::text FROM {buffer} \
                 WHERE action = 'T' ORDER BY change_id DESC LIMIT 1"
            ))
            .expect("read same-transaction capture barrier");
            let barrier_lsn = barrier_lsn.expect("barrier LSN exists");
            assert_eq!(barrier_xid.as_deref(), Some(source_xid.as_str()));
            assert!(
                crate::lsn::Lsn::parse(&barrier_lsn).expect("valid barrier LSN")
                    > crate::lsn::Lsn::parse(stale_bound).expect("valid stale LSN")
            );
            // Keep a later, unrelated T marker and ordinary captured row in
            // the legacy buffer. Neither may extend the protected baseline.
            // nosemgrep: rust.spi.run_with_args.dynamic-format — buffer is quoted from the CDC schema and numeric source OID; values are bound.
            Spi::run_with_args(
                &format!(
                    "INSERT INTO {buffer} (lsn, action, __pgt_row_id, source_xid) \
                     VALUES ($1::pg_lsn + 10000::bigint, 'T', \
                             pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($2::int8)), $3::xid)"
                ),
                &[
                    barrier_lsn.as_str().into(),
                    (source_oid.to_u32() as i64).into(),
                    unrelated_xid.into(),
                ],
            )
            .expect("append unrelated transaction barrier above safe bound");
            // nosemgrep: rust.spi.run_with_args.dynamic-format — buffer is quoted from the CDC schema and numeric source OID; values are bound.
            Spi::run_with_args(
                &format!(
                    "INSERT INTO {buffer} \
                         (lsn, action, __pgt_row_id, source_xid, id, value) \
                     VALUES ($1::pg_lsn + 20000::bigint, 'I', \
                             pgtrickle.encode_row_id_v3('SYNTHETIC', ROW($2::int8)), $3::xid, \
                             99, 'unrelated-buffer-row')"
                ),
                &[
                    barrier_lsn.as_str().into(),
                    (source_oid.to_u32() as i64).into(),
                    unrelated_xid.into(),
                ],
            )
            .expect("append ordinary captured row above safe bound");
            let (unrelated_barrier_lsn, ordinary_change_lsn) = Spi::get_two_with_args::<
                String,
                String,
            >(
                &format!(
                    "SELECT MAX(lsn) FILTER (WHERE action = 'T' AND source_xid = $1::xid)::text, \
                            MAX(lsn) FILTER (WHERE action = 'I' AND id = 99)::text \
                     FROM {buffer}"
                ),
                &[unrelated_xid.into()],
            )
            .expect("read independent above-bound buffer evidence");
            let unrelated_barrier_lsn = unrelated_barrier_lsn.expect("unrelated marker exists");
            let ordinary_change_lsn = ordinary_change_lsn.expect("ordinary CDC row exists");
            assert!(
                crate::lsn::Lsn::parse(&unrelated_barrier_lsn).expect("valid unrelated LSN")
                    > crate::lsn::Lsn::parse(&barrier_lsn).expect("valid own marker LSN")
            );
            assert!(
                crate::lsn::Lsn::parse(&ordinary_change_lsn).expect("valid DML LSN")
                    > crate::lsn::Lsn::parse(&unrelated_barrier_lsn).expect("valid unrelated LSN")
            );
            barriers.push((
                *source_oid,
                barrier_lsn,
                unrelated_barrier_lsn,
                ordinary_change_lsn,
            ));
        }

        StreamTableMeta::mark_for_reinitialize(pgt_id).expect("request protected reinitialization");
        let st = StreamTableMeta::get_by_id(pgt_id)
            .expect("load stream table")
            .expect("stream table exists");
        let result = crate::refresh::with_refresh_context(
            crate::refresh::RefreshContext::graph(stale_bound, crate::refresh::FullPolicy::Allow),
            || {
                crate::api::refresh_ops::execute_manual_refresh(
                    &st,
                    "public",
                    "cdc_reinit_frontier_st",
                    &source_oids,
                )
            },
        );
        result.expect("protected reinitialization must complete");

        for (source_oid, barrier_lsn, unrelated_barrier_lsn, ordinary_change_lsn) in &barriers {
            let frontier_disposition = Spi::get_one_with_args::<bool>(
                "SELECT h.action = 'REINITIALIZE' AND h.xmin::text = $1 \
                        AND (s.frontier->'sources'->($2::oid::text)->>'lsn')::pg_lsn = $3::pg_lsn \
                        AND (s.frontier->'sources'->($2::oid::text)->>'lsn')::pg_lsn < $4::pg_lsn \
                        AND (s.frontier->'sources'->($2::oid::text)->>'lsn')::pg_lsn < $5::pg_lsn \
                 FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
                 WHERE s.pgt_id = $6 ORDER BY h.refresh_id DESC LIMIT 1",
                &[
                    source_xid.as_str().into(),
                    (*source_oid).into(),
                    barrier_lsn.as_str().into(),
                    unrelated_barrier_lsn.as_str().into(),
                    ordinary_change_lsn.as_str().into(),
                    pgt_id.into(),
                ],
            )
            .expect("verify protected frontier discrimination")
            .expect("reinitialization history exists");
            assert!(
                frontier_disposition,
                "protected frontier must include only its own marker, excluding later unrelated T and DML for OID {}",
                source_oid.to_u32()
            );
        }

        for (source_oid, barrier_lsn, _, _) in &barriers {
            let buffer = legacy_buffers
                .iter()
                .zip(&source_oids)
                .find_map(|(buffer, oid)| (oid == source_oid).then_some(buffer))
                .expect("legacy buffer exists for each source");
            // nosemgrep: rust.spi.run_with_args.dynamic-format — legacy buffer is quoted by sql_builder::qualified from the CDC schema and numeric source OID; both values are bound.
            Spi::run_with_args(
                &format!("DELETE FROM {buffer} WHERE source_xid = $1::xid AND lsn > $2::pg_lsn"),
                &[unrelated_xid.into(), barrier_lsn.as_str().into()],
            )
            .expect("remove synthetic above-bound rows before ordinary maintenance");
        }

        let exact_sql = "WITH expected AS (\
                SELECT id, value FROM public.cdc_reinit_frontier_left \
                UNION ALL \
                SELECT id, value FROM public.cdc_reinit_frontier_right\
            ), differences AS (\
                (SELECT id, value FROM public.cdc_reinit_frontier_st EXCEPT ALL SELECT id, value FROM expected) \
                UNION ALL \
                (SELECT id, value FROM expected EXCEPT ALL SELECT id, value FROM public.cdc_reinit_frontier_st)\
            ) SELECT NOT EXISTS (SELECT 1 FROM differences)";
        let exact_after_reinitialize = Spi::get_one::<bool>(exact_sql)
            .expect("compare reinitialized stream table")
            .expect("comparison result exists");
        assert!(
            exact_after_reinitialize,
            "reinitialize must match both sources"
        );

        Spi::run("UPDATE public.cdc_reinit_frontier_left SET value = 'left-after' WHERE id = 1")
            .expect("mutate left source after recovery");
        Spi::run("UPDATE public.cdc_reinit_frontier_right SET value = 'right-after' WHERE id = 2")
            .expect("mutate right source after recovery");
        let st = StreamTableMeta::get_by_id(pgt_id)
            .expect("reload stream table")
            .expect("stream table exists");
        crate::refresh::with_refresh_context(crate::refresh::RefreshContext::manual(), || {
            crate::api::refresh_ops::execute_manual_refresh(
                &st,
                "public",
                "cdc_reinit_frontier_st",
                &source_oids,
            )
        })
        .expect("differential maintenance after recovery");

        let differential_completed = Spi::get_one_with_args::<bool>(
            "SELECT action = 'DIFFERENTIAL' AND status = 'COMPLETED' AND NOT was_full_fallback \
             FROM pgtrickle.pgt_refresh_history WHERE pgt_id = $1 \
             ORDER BY refresh_id DESC LIMIT 1",
            &[pgt_id.into()],
        )
        .expect("inspect differential history")
        .expect("differential history exists");
        assert!(
            differential_completed,
            "ordinary maintenance after recovery must stay differential"
        );
        let exact_after_differential = Spi::get_one::<bool>(exact_sql)
            .expect("compare stream table with source")
            .expect("comparison result exists");
        assert!(
            exact_after_differential,
            "differential follow-up must preserve exact source rows"
        );
    }

    #[pg_test]
    fn immediate_full_baseline_without_change_buffer_uses_safe_bound() {
        Spi::run("CREATE TABLE public.cdc_reinit_immediate_source (id INT PRIMARY KEY)")
            .expect("create immediate source");
        Spi::run(
            "SELECT pgtrickle.create_stream_table(\
                name => 'public.cdc_reinit_immediate_st',\
                query => 'SELECT id FROM public.cdc_reinit_immediate_source',\
                schedule => '1h', refresh_mode => 'IMMEDIATE', initialize => false)",
        )
        .expect("create IMMEDIATE stream table");

        let source_oid = Spi::get_one::<pg_sys::Oid>(
            "SELECT source_relid FROM pgtrickle.pgt_dependencies \
             WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                            WHERE pgt_name = 'cdc_reinit_immediate_st')",
        )
        .expect("read immediate source dependency")
        .expect("immediate source dependency exists");
        let tracking_absent = Spi::get_one_with_args::<bool>(
            "SELECT NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_change_tracking WHERE source_relid = $1)",
            &[source_oid.into()],
        )
        .expect("inspect immediate source tracking")
        .expect("tracking inspection result exists");
        let buffer = buffer_qualified_name_for_oid(
            &crate::config::pg_trickle_change_buffer_schema(),
            source_oid,
        );
        let buffer_absent = Spi::get_one_with_args::<bool>(
            "SELECT pg_catalog.to_regclass($1) IS NULL",
            &[buffer.as_str().into()],
        )
        .expect("inspect immediate source buffer")
        .expect("buffer inspection result exists");
        assert!(tracking_absent, "IMMEDIATE source has no CDC tracking row");
        assert!(buffer_absent, "IMMEDIATE source has no CDC buffer");
        let positions = get_slot_positions_at_bound(&[source_oid], "0/1", true)
            .expect("untracked IMMEDIATE source has no CDC buffer")
            .get(&source_oid.to_u32())
            .cloned();
        assert_eq!(positions.as_deref(), Some("0/1"));
    }
}
