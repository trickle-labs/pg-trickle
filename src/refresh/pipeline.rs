//! Bounded differential refresh pipeline.
//!
//! The portal and its temporary batch relation stay inside the caller's outer
//! transaction. Each batch is an apply unit; frontier and refresh history are
//! still finalized once by the normal refresh finalizer.

#[cfg(not(test))]
use pgrx::prelude::*;

use crate::error::PgTrickleError;

const FETCH_CHUNK: usize = 256;

/// The row cap is exact. Physical size (including TOAST) is observable only
/// after staging, so the byte threshold can overshoot by one bounded fetch.
/// Use the observed average to shrink subsequent fetches near the threshold.
fn next_fetch(limit: usize, budget: u64, rows: usize, bytes: u64) -> usize {
    let remaining = limit.max(1).saturating_sub(rows);
    if rows == 0 {
        return FETCH_CHUNK.min(remaining);
    }
    if bytes >= budget {
        return 0;
    }
    let average = bytes.div_ceil(rows as u64).max(1);
    let estimate = ((budget - bytes) / average).clamp(1, FETCH_CHUNK as u64);
    remaining.min(estimate as usize)
}

/// Stable reason for choosing the direct or portal path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineReason {
    SmallNonAmplifying,
    LargeInput,
    PotentialAmplification,
    CompatibilityFallback,
}

impl PipelineReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SmallNonAmplifying => "small_non_amplifying",
            Self::LargeInput => "large_input",
            Self::PotentialAmplification => "potential_amplification",
            Self::CompatibilityFallback => "compatibility_fallback",
        }
    }
}

/// The one pure admission decision for ordinary differential refreshes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineMode {
    Direct,
    Pipelined,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineDecision {
    pub mode: PipelineMode,
    pub reason: PipelineReason,
}

pub const fn decide_pipeline(
    pending_rows: i64,
    batch_size: usize,
    proven_non_amplifying: bool,
    compatibility_exclusion: bool,
) -> PipelineDecision {
    if compatibility_exclusion {
        return PipelineDecision {
            mode: PipelineMode::Direct,
            reason: PipelineReason::CompatibilityFallback,
        };
    }
    if pending_rows >= 0 && (pending_rows as usize) <= batch_size && proven_non_amplifying {
        PipelineDecision {
            mode: PipelineMode::Direct,
            reason: PipelineReason::SmallNonAmplifying,
        }
    } else if !proven_non_amplifying {
        PipelineDecision {
            mode: PipelineMode::Pipelined,
            reason: PipelineReason::PotentialAmplification,
        }
    } else {
        PipelineDecision {
            mode: PipelineMode::Pipelined,
            reason: PipelineReason::LargeInput,
        }
    }
}

/// Counters returned by one pipelined apply.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PipelineStats {
    pub batches_completed: u64,
    pub rows_staged: u64,
    pub bytes_staged: u64,
    pub largest_batch_rows: u64,
    pub largest_batch_bytes: u64,
    pub oversize_batches: u64,
}

impl PipelineStats {
    fn add_batch(
        &mut self,
        rows: usize,
        bytes: u64,
        byte_limit: u64,
    ) -> Result<(), PgTrickleError> {
        self.batches_completed = self.batches_completed.checked_add(1).ok_or_else(|| {
            PgTrickleError::InternalError("pipeline batch counter overflow".to_string())
        })?;
        self.rows_staged = self.rows_staged.checked_add(rows as u64).ok_or_else(|| {
            PgTrickleError::InternalError("pipeline row counter overflow".to_string())
        })?;
        self.bytes_staged = self.bytes_staged.checked_add(bytes).ok_or_else(|| {
            PgTrickleError::InternalError("pipeline byte counter overflow".to_string())
        })?;
        self.largest_batch_rows = self.largest_batch_rows.max(rows as u64);
        self.largest_batch_bytes = self.largest_batch_bytes.max(bytes);
        if bytes > byte_limit {
            self.oversize_batches = self.oversize_batches.checked_add(1).ok_or_else(|| {
                PgTrickleError::InternalError("pipeline oversize counter overflow".to_string())
            })?;
        }
        Ok(())
    }
}

fn relation_name(pgt_id: i64, backend_pid: i32) -> String {
    format!("__pgt_pipeline_{pgt_id}_{backend_pid}")
}

/// Replace the exact known generated source rather than matching a nested
/// AS d ON token that can occur inside the delta subquery.
pub(crate) fn replace_merge_source(
    merge_sql: &str,
    delta_sql: &str,
    relation: &str,
) -> Result<String, PgTrickleError> {
    let source = format!("USING {delta_sql} AS d ON ");
    let (prefix, suffix) = merge_sql.split_once(&source).ok_or_else(|| {
        PgTrickleError::InternalError("MERGE does not contain its expected delta source".into())
    })?;
    Ok(format!("{prefix}USING {relation} AS d ON {suffix}"))
}

#[cfg(not(test))]
fn copy_table_rows(
    table: pgrx::spi::SpiTupleTable<'_>,
    relation_oid: pg_sys::Oid,
) -> Result<usize, PgTrickleError> {
    let relation = unsafe {
        // SAFETY: relation_oid came from to_regclass for the temp relation in
        // this backend and transaction; RowExclusiveLock is valid for inserts.
        pg_sys::table_open(relation_oid, pg_sys::RowExclusiveLock as _)
    };
    if relation.is_null() {
        return Err(PgTrickleError::InternalError(
            "pipeline batch relation could not be opened".to_string(),
        ));
    }

    let tuple_desc = unsafe {
        // SAFETY: table_open returned a live relation owned by this backend.
        (*relation).rd_att
    };
    let expected_columns = unsafe {
        // SAFETY: rd_att is the relation's live tuple descriptor.
        (*tuple_desc).natts as usize
    };
    // Bound the number of owned heap tuples independently of the portal
    // fetch size. Other table AMs retain the single-row insertion path.
    const SLOT_LIMIT: usize = 16;
    let heap = unsafe {
        // SAFETY: the open relation pins its catalog entry.
        (*(*relation).rd_rel).relam == pg_sys::HEAP_TABLE_AM_OID
    };
    let capacity = table.len().min(if heap { SLOT_LIMIT } else { 1 });
    let mut slots = Vec::with_capacity(capacity);
    let result = (|| {
        let mut values = Vec::with_capacity(expected_columns);
        let mut nulls = Vec::with_capacity(expected_columns);
        let mut copied = 0usize;
        let mut pending = 0usize;
        let total = table.len();
        for tuple in table {
            // One SPI fetch has a single descriptor, including for NULLs.
            if copied == 0 && tuple.columns() != expected_columns {
                return Err(PgTrickleError::InternalError(
                    "pipeline tuple descriptor column count mismatch".to_string(),
                ));
            }
            values.clear();
            nulls.clear();
            for ordinal in 1..=expected_columns {
                let entry = tuple
                    .get_datum_by_ordinal(ordinal)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                if copied == 0 {
                    let target_oid = unsafe {
                        // SAFETY: ordinal is within the validated target descriptor.
                        (*pg_sys::TupleDescAttr(tuple_desc, (ordinal - 1) as _)).atttypid
                    };
                    if target_oid != entry.oid() {
                        return Err(PgTrickleError::InternalError(format!(
                            "pipeline tuple descriptor type mismatch at column {ordinal}"
                        )));
                    }
                }
                let datum = entry
                    .value::<pgrx::AnyElement>()
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .map(|value| value.datum());
                nulls.push(datum.is_none());
                values.push(datum.unwrap_or_else(|| pg_sys::Datum::from(0)));
            }
            unsafe {
                // SAFETY: slots share the pinned descriptor. heap_form_tuple
                // copies by-reference fields before the SPI row is released.
                if pending == slots.len() {
                    let slot = pg_sys::MakeSingleTupleTableSlot(
                        tuple_desc,
                        &pg_sys::TTSOpsHeapTuple as *const _,
                    );
                    if slot.is_null() {
                        return Err(PgTrickleError::InternalError(
                            "pipeline tuple slot allocation failed".to_string(),
                        ));
                    }
                    slots.push(slot);
                }
                let row = pg_sys::heap_form_tuple(tuple_desc, values.as_ptr(), nulls.as_ptr());
                if row.is_null() {
                    return Err(PgTrickleError::InternalError(
                        "pipeline tuple formation failed".to_string(),
                    ));
                }
                pg_sys::ExecStoreHeapTuple(row, slots[pending], true);
                pending += 1;
                copied += 1;
                if pending == capacity || copied == total {
                    let cid = pg_sys::GetCurrentCommandId(true);
                    if pending == 1 {
                        pg_sys::table_tuple_insert(
                            relation,
                            slots[0],
                            cid,
                            0,
                            std::ptr::null_mut(),
                        );
                    } else {
                        pg_sys::table_multi_insert(
                            relation,
                            slots.as_mut_ptr(),
                            pending as i32,
                            cid,
                            0,
                            std::ptr::null_mut(),
                        );
                    }
                    for &slot in &slots[..pending] {
                        pg_sys::ExecClearTuple(slot);
                    }
                    pending = 0;
                }
            }
        }
        Ok(copied)
    })();
    unsafe {
        // SAFETY: all slots belong to this fetch. Drop also releases any
        // pending owned tuples on a conversion or formation error.
        for slot in slots {
            pg_sys::ExecDropSingleTupleTableSlot(slot);
        }
        if result.is_ok() {
            pg_sys::CommandCounterIncrement();
        }
        pg_sys::table_close(relation, pg_sys::RowExclusiveLock as _);
    }
    result
}

/// Execute an ordinary MERGE through a named SQL cursor and bounded temp batch relation.
#[cfg(not(test))]
pub fn prepare_merge_pipeline(
    st: &crate::catalog::StreamTableMeta,
    pgt_id: i64,
    delta_sql: &str,
) -> Result<(), PgTrickleError> {
    let backend_pid = Spi::get_one::<i32>("SELECT pg_backend_pid()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("backend PID is NULL".to_string()))?;
    let relation = relation_name(pgt_id, backend_pid);
    let empty_select = format!("SELECT * FROM ({delta_sql}) __pgt_pipeline_empty LIMIT 0");
    // delta_sql is definition-derived: parse/analyze it under the owner's
    // identity and stored search_path, not this privileged caller's.
    crate::refresh::with_stream_owner(st, || {
        crate::refresh::prepare_owner_temp_table(st, &relation, &empty_select)
    })?;
    Ok(())
}

#[cfg(test)]
pub fn prepare_merge_pipeline(
    _st: &crate::catalog::StreamTableMeta,
    _pgt_id: i64,
    _delta_sql: &str,
) -> Result<(), PgTrickleError> {
    Ok(())
}

#[cfg(not(test))]
pub fn execute_merge_pipeline(
    pgt_id: i64,
    delta_sql: &str,
    merge_sql: &str,
    batch_size: usize,
    byte_limit: u64,
    prepare_apply: impl Fn(&str, usize) -> Result<(), PgTrickleError>,
) -> Result<(usize, PipelineStats), PgTrickleError> {
    let backend_pid = Spi::get_one::<i32>("SELECT pg_backend_pid()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("backend PID is NULL".to_string()))?;
    let relation = relation_name(pgt_id, backend_pid);
    let quoted_relation = format!("pg_temp.\"{relation}\"");
    let relation_oid = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT $1::regclass::oid",
        &[quoted_relation.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::InternalError("pipeline batch relation OID is NULL".to_string())
    })?;

    let cursor_name = format!("__pgt_pipeline_cursor_{pgt_id}_{backend_pid}");
    let quoted_cursor = format!("\"{cursor_name}\"");
    // nosemgrep: rust.spi.run.dynamic-format — quoted_cursor is backend-generated and delta_sql is an internal generated query.
    Spi::run(&format!(
        "DECLARE {quoted_cursor} NO SCROLL CURSOR FOR {delta_sql}"
    ))
    .map_err(|e| PgTrickleError::SpiError(format!("pipeline cursor open: {e}")))?;

    let batch_sql = replace_merge_source(merge_sql, delta_sql, &quoted_relation)?;
    let mut stats = PipelineStats::default();
    let mut applied = 0usize;
    let result = (|| {
        let mut rows = 0;
        let mut staged_bytes = 0;
        loop {
            let fetch_count = next_fetch(batch_size, byte_limit, rows, staged_bytes);
            let fetched = Spi::connect_mut(|client| {
                // nosemgrep: rust.spi.connect_mut.dynamic-format — fetch_count is numeric and quoted_cursor is backend-generated.
                let table = client
                    .update(
                        &format!("FETCH FORWARD {fetch_count} FROM {quoted_cursor}"),
                        None,
                        &[],
                    )
                    .map_err(|e| PgTrickleError::SpiError(format!("pipeline cursor fetch: {e}")))?;
                if table.is_empty() {
                    return Ok::<usize, PgTrickleError>(0);
                }
                copy_table_rows(table, relation_oid)
            })?;
            let eof = fetched < fetch_count;
            rows += fetched;
            if rows == 0 {
                break;
            }
            if fetched > 0 {
                staged_bytes = Spi::get_one_with_args::<i64>(
                    "SELECT pg_catalog.pg_table_size($1::oid)",
                    &[relation_oid.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("pipeline relation size is NULL".into())
                })?
                .max(0) as u64;
            }
            if !eof && next_fetch(batch_size, byte_limit, rows, staged_bytes) > 0 {
                continue;
            }
            stats.add_batch(rows, staged_bytes, byte_limit)?;
            // The cursor has already planned delta generation. Each target
            // apply needs statistics and its own planner scope. Restore the
            // generation settings before fetching the next batch.
            let changed = crate::api::security_context::with_refresh_guc_scope(|| {
                prepare_apply(&quoted_relation, rows)?;
                Spi::connect_mut(|client| {
                    let result = client.update(&batch_sql, None, &[]).map_err(|e| {
                        PgTrickleError::SpiError(format!("pipeline batch apply: {e}"))
                    })?;
                    Ok::<usize, PgTrickleError>(result.len())
                })
            })?;
            applied = applied.checked_add(changed).ok_or_else(|| {
                PgTrickleError::InternalError("pipeline apply counter overflow".to_string())
            })?;
            Spi::run(&format!("TRUNCATE TABLE {quoted_relation}")) // nosemgrep: rust.spi.run.dynamic-format — quoted_relation is a backend-generated temporary identifier
                .map_err(|e| PgTrickleError::SpiError(format!("pipeline batch cleanup: {e}")))?;
            if eof {
                break;
            }
            rows = 0;
            staged_bytes = 0;
        }
        Ok::<(), PgTrickleError>(())
    })();
    let _ = Spi::run(&format!("CLOSE {quoted_cursor}")); // nosemgrep: rust.spi.run.dynamic-format — quoted_cursor is backend-generated.
    result.map(|()| (applied, stats))
}

#[cfg(test)]
pub fn execute_merge_pipeline(
    _pgt_id: i64,
    _delta_sql: &str,
    _merge_sql: &str,
    _batch_size: usize,
    _byte_limit: u64,
    _prepare_apply: impl Fn(&str, usize) -> Result<(), PgTrickleError>,
) -> Result<(usize, PipelineStats), PgTrickleError> {
    Err(PgTrickleError::InternalError(
        "pipeline execution requires a PostgreSQL backend".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decision_keeps_small_proven_delta_direct() {
        let decision = decide_pipeline(2, 4, true, false);
        assert_eq!(decision.mode, PipelineMode::Direct);
        assert_eq!(decision.reason.as_str(), "small_non_amplifying");
    }

    #[test]
    fn decision_bounds_large_and_unknown_shapes() {
        assert_eq!(
            decide_pipeline(5, 4, true, false).reason,
            PipelineReason::LargeInput
        );
        assert_eq!(
            decide_pipeline(1, 4, false, false).reason,
            PipelineReason::PotentialAmplification
        );
        assert_eq!(
            decide_pipeline(100, 4, true, true).reason,
            PipelineReason::CompatibilityFallback
        );
    }

    #[test]
    fn fetches_fill_the_apply_limit_without_crossing_it() {
        for limit in [128, 256, 257, 4096] {
            let mut rows = 0;
            let mut fetches = 0;
            loop {
                let count = next_fetch(limit, u64::MAX, rows, rows as u64);
                if count == 0 {
                    break;
                }
                assert!(count <= 256);
                rows += count;
                fetches += 1;
            }
            assert_eq!(rows, limit);
            assert_eq!(fetches, limit.div_ceil(256));
        }
    }

    #[test]
    fn byte_pressure_reduces_fetches_and_flushes_oversized_rows() {
        assert_eq!(next_fetch(4096, 1024, 8, 819), 1);
        assert_eq!(next_fetch(4096, 1024, 8, 1024), 0);
        assert_eq!(next_fetch(4096, 1024, 1, 2048), 0);
        assert!(next_fetch(4096, 0, 0, 0) > 0);
    }

    #[test]
    fn stats_accumulate_and_mark_oversize_batches() {
        let mut stats = PipelineStats::default();
        stats.add_batch(2, 10, 8).expect("counter fits");
        assert_eq!(stats.rows_staged, 2);
        assert_eq!(stats.oversize_batches, 1);
    }

    #[test]
    fn merge_source_replacement_keeps_the_merge_shell() {
        let sql = "MERGE INTO st AS st USING (SELECT * FROM delta) AS d ON st.id = d.id";
        assert_eq!(
            replace_merge_source(sql, "(SELECT * FROM delta)", "\"__pgt_pipeline_1_2\"")
                .expect("valid merge"),
            "MERGE INTO st AS st USING \"__pgt_pipeline_1_2\" AS d ON st.id = d.id"
        );
    }
    #[test]
    fn merge_source_replacement_does_not_split_nested_join() {
        let delta = "(SELECT a.id FROM a JOIN b AS d ON a.id = d.id)";
        let sql = format!("MERGE INTO st AS st USING {delta} AS d ON st.id = d.id");
        assert_eq!(
            replace_merge_source(&sql, delta, "pg_temp.batch").expect("known source"),
            "MERGE INTO st AS st USING pg_temp.batch AS d ON st.id = d.id"
        );
        assert!(replace_merge_source(&sql, "(SELECT 1)", "pg_temp.batch").is_err());
    }
}
