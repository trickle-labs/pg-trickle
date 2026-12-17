//! Privileged staging of bounded CDC windows for owner-executed delta SQL.

use crate::catalog::{StDependency, StreamTableMeta};
use crate::error::PgTrickleError;
use crate::version::Frontier;
use pgrx::prelude::*;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Keep SPI result memory proportional to a small number of tuples, even for
/// wide rows. Larger batches trade higher transient memory for fewer fetches.
#[cfg(not(test))]
const BOUNDED_STAGE_BATCH_ROWS: std::ffi::c_long = 32;

#[derive(Debug, Clone)]
struct PendingBoundedSource {
    source_relid: pg_sys::Oid,
    source_type: String,
    buffer: String,
    new_lsn: String,
    source_table: String,
    hash_columns: Vec<String>,
    columns_used: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
struct BoundedCtePlan {
    bound_name: String,
    cte_defs: Vec<String>,
}

#[derive(Debug, Clone)]
struct ArmedBoundedSource {
    new_lsn_u64: u64,
    cdc_sql: String,
    cdc_col_types: Vec<(pg_sys::Oid, i32)>,
    snapshot_sql: Option<String>,
    snapshot_col_types: Option<Vec<(pg_sys::Oid, i32)>>,
    #[cfg(not(test))]
    batch_barrier: Option<(StreamTableMeta, &'static str)>,
    #[cfg(not(test))]
    subxid: pg_sys::SubTransactionId,
}

thread_local! {
    static ARMED_BOUNDED_SOURCES: std::cell::RefCell<HashMap<(i64, u32), ArmedBoundedSource>> =
        std::cell::RefCell::new(HashMap::new());
}

#[cfg(not(test))]
static XACT_CALLBACKS_REGISTERED: std::sync::Once = std::sync::Once::new();

#[cfg(not(test))]
unsafe extern "C-unwind" fn bounded_stage_xact_callback(
    event: pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    if matches!(
        event,
        pg_sys::XactEvent::XACT_EVENT_ABORT
            | pg_sys::XactEvent::XACT_EVENT_COMMIT
            | pg_sys::XactEvent::XACT_EVENT_PARALLEL_ABORT
            | pg_sys::XactEvent::XACT_EVENT_PARALLEL_COMMIT
    ) {
        ARMED_BOUNDED_SOURCES.with(|map| map.borrow_mut().clear());
    }
}

#[cfg(not(test))]
unsafe extern "C-unwind" fn bounded_stage_subxact_callback(
    event: pg_sys::SubXactEvent::Type,
    my_subid: pg_sys::SubTransactionId,
    _parent_subid: pg_sys::SubTransactionId,
    _arg: *mut std::ffi::c_void,
) {
    if event == pg_sys::SubXactEvent::SUBXACT_EVENT_ABORT_SUB {
        ARMED_BOUNDED_SOURCES.with(|map| {
            map.borrow_mut().retain(|_, entry| entry.subxid != my_subid);
        });
    }
}

#[cfg(not(test))]
fn ensure_xact_callbacks_registered() {
    XACT_CALLBACKS_REGISTERED.call_once(|| {
        // SAFETY: Registered once per backend in the main PostgreSQL process to
        // guarantee armed bounded-scan capabilities are cleared on any
        // transaction or subtransaction abort, even across siglongjmp.
        unsafe {
            pg_sys::RegisterXactCallback(Some(bounded_stage_xact_callback), std::ptr::null_mut());
            pg_sys::RegisterSubXactCallback(
                Some(bounded_stage_subxact_callback),
                std::ptr::null_mut(),
            );
        }
    });
}

#[unsafe(no_mangle)]
#[doc(hidden)]
pub extern "C" fn pg_finfo__bounded_stage_scan_wrapper() -> &'static pg_sys::Pg_finfo_record {
    const V1_API: pg_sys::Pg_finfo_record = pg_sys::Pg_finfo_record { api_version: 1 };
    &V1_API
}

/// PostgreSQL SRF entry point backing `pgtrickle._bounded_stage_scan`.
///
/// # Safety
///
/// Must only be invoked by PostgreSQL's `FunctionCallInfo` V1 call convention.
#[pg_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn _bounded_stage_scan_wrapper(
    fcinfo: pg_sys::FunctionCallInfo,
) -> pg_sys::Datum {
    #[cfg(not(test))]
    {
        // SAFETY: PostgreSQL invokes this wrapper with a valid FunctionCallInfo
        // for a STRICT SETOF record function.
        unsafe { execute_bounded_stage_scan(fcinfo) }
    }
    #[cfg(test)]
    {
        let _ = fcinfo;
        pg_sys::Datum::from(0usize)
    }
}

#[cfg(not(test))]
unsafe fn execute_bounded_stage_scan(fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum {
    // SAFETY: Caller is PostgreSQL's fmgr_security_definer trampoline. All
    // pointers (`fcinfo`, `rsinfo`, `expected_desc`, `SPI_tuptable`) are
    // validated non-null and owned by PostgreSQL for the duration of this call.
    unsafe {
        let rsinfo = (*fcinfo).resultinfo as *mut pg_sys::ReturnSetInfo;
        if rsinfo.is_null() || (*rsinfo).type_ != pg_sys::NodeTag::T_ReturnSetInfo {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "set-valued function called in context that cannot accept a set"
            );
        }
        if ((*rsinfo).allowedModes & (pg_sys::SetFunctionReturnMode::SFRM_Materialize as i32)) == 0
        {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "materialize mode required, but it is not allowed in this context"
            );
        }
        let expected_desc = (*rsinfo).expectedDesc;
        if expected_desc.is_null() {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "a column definition list is required for functions returning \"record\""
            );
        }

        let pgt_id = pgrx::pg_getarg::<i64>(fcinfo, 0).unwrap_or(0);
        let source_oid = pgrx::pg_getarg::<pg_sys::Oid>(fcinfo, 1).unwrap_or(pg_sys::InvalidOid);
        let new_lsn_u64 = pgrx::pg_getarg_datum_raw(fcinfo, 2).value() as u64;
        let mode = pgrx::pg_getarg::<i16>(fcinfo, 3).unwrap_or(-1);

        let armed = ARMED_BOUNDED_SOURCES
            .with(|map| map.borrow().get(&(pgt_id, source_oid.to_u32())).cloned())
            .unwrap_or_else(|| {
                pgrx::ereport!(
                    PgLogLevel::ERROR,
                    PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
                    "bounded stage scan is not authorized outside an active refresh boundary"
                );
                unreachable!()
            });

        if new_lsn_u64 != armed.new_lsn_u64 {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
                "bounded stage scan LSN does not match active refresh boundary"
            );
        }

        let (query_sql, expected_types): (&str, &[(pg_sys::Oid, i32)]) = match mode {
            0 => (&armed.cdc_sql, &armed.cdc_col_types),
            1 => match (&armed.snapshot_sql, &armed.snapshot_col_types) {
                (Some(sql), Some(types)) => (sql.as_str(), types.as_slice()),
                _ => {
                    pgrx::ereport!(
                        PgLogLevel::ERROR,
                        PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
                        "bounded snapshot scan is not armed for this source"
                    );
                    unreachable!()
                }
            },
            _ => {
                pgrx::ereport!(
                    PgLogLevel::ERROR,
                    PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
                    "invalid bounded stage scan mode"
                );
                unreachable!()
            }
        };

        let expected_natts = (*expected_desc).natts as usize;
        if expected_natts != expected_types.len() {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
                "bounded stage scan column count does not match expected record definition"
            );
        }
        for (i, &(exp_oid, exp_typmod)) in expected_types.iter().enumerate() {
            let attr = &*pg_sys::TupleDescAttr(expected_desc, i as _);
            if attr.attisdropped || attr.atttypid != exp_oid || attr.atttypmod != exp_typmod {
                pgrx::ereport!(
                    PgLogLevel::ERROR,
                    PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
                    "bounded stage scan column types do not match expected record definition"
                );
            }
        }

        let per_query_ctx = (*(*rsinfo).econtext).ecxt_per_query_memory;
        let old_ctx = pg_sys::MemoryContextSwitchTo(per_query_ctx);
        let tupstore = pg_sys::tuplestore_begin_heap(true, false, pg_sys::work_mem);
        let set_desc = pg_sys::BlessTupleDesc(pg_sys::CreateTupleDescCopy(expected_desc));
        pg_sys::MemoryContextSwitchTo(old_ctx);

        let c_sql = std::ffi::CString::new(query_sql).unwrap_or_else(|_| {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "invalid SQL in bounded stage scan"
            );
            unreachable!()
        });

        if pg_sys::SPI_connect() != pg_sys::SPI_OK_CONNECT as i32 {
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "SPI_connect failed in bounded stage scan"
            );
        }

        // A read-only portal retains the caller's active snapshot across fetches.
        let mut arg_types = [pg_sys::PG_LSNOID];
        let mut datums = [pg_sys::Datum::from(armed.new_lsn_u64)];
        let nulls = [b' ' as std::os::raw::c_char];
        let portal = pg_sys::SPI_cursor_open_with_args(
            std::ptr::null(),
            c_sql.as_ptr(),
            if mode == 0 { 1 } else { 0 },
            arg_types.as_mut_ptr(),
            datums.as_mut_ptr(),
            nulls.as_ptr(),
            true,
            0,
        );
        if portal.is_null() {
            pg_sys::SPI_finish();
            pgrx::ereport!(
                PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "SPI cursor open failed in bounded stage scan"
            );
        }

        let mut values = vec![pg_sys::Datum::from(0usize); expected_types.len()];
        let mut nulls = vec![false; expected_types.len()];
        let mut witnessed_batch = false;
        loop {
            pg_sys::SPI_cursor_fetch(portal, true, BOUNDED_STAGE_BATCH_ROWS);
            let processed = pg_sys::SPI_processed;
            let tuptable = pg_sys::SPI_tuptable;
            if tuptable.is_null() {
                pgrx::ereport!(
                    PgLogLevel::ERROR,
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                    "SPI cursor fetch failed in bounded stage scan"
                );
            }
            let spi_desc = (*tuptable).tupdesc;
            if (*spi_desc).natts as usize != expected_types.len() {
                pg_sys::SPI_finish();
                pgrx::ereport!(
                    PgLogLevel::ERROR,
                    PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
                    "bounded stage scan tuple width mismatch"
                );
            }
            for (i, &(exp_oid, exp_typmod)) in expected_types.iter().enumerate() {
                let spi_attr = &*pg_sys::TupleDescAttr(spi_desc, i as _);
                if spi_attr.atttypid != exp_oid || spi_attr.atttypmod != exp_typmod {
                    pg_sys::SPI_finish();
                    pgrx::ereport!(
                        PgLogLevel::ERROR,
                        PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
                        "bounded stage scan column type mismatch"
                    );
                }
            }
            for row_idx in 0..processed {
                pgrx::check_for_interrupts!();
                let tuple = *(*tuptable).vals.add(row_idx as usize);
                pg_sys::heap_deform_tuple(tuple, spi_desc, values.as_mut_ptr(), nulls.as_mut_ptr());
                pg_sys::tuplestore_putvalues(
                    tupstore,
                    set_desc,
                    values.as_mut_ptr(),
                    nulls.as_mut_ptr(),
                );
                // The spill checkpoint must observe the actual tuplestore state,
                // not infer it from row count. Both test checkpoints run while
                // the cursor, SPI result and partially copied store are live.
                if !witnessed_batch
                    && let Some((st, phase)) = &armed.batch_barrier
                    && (*phase == "bounded_stage_batch" || !pg_sys::tuplestore_in_memory(tupstore))
                {
                    witnessed_batch = true;
                    let _ = crate::refresh::test_atomicity_barrier(st, phase, i64::from(mode) + 1);
                }
            }
            pg_sys::SPI_freetuptable(tuptable);
            if processed == 0 {
                break;
            }
        }

        pg_sys::SPI_cursor_close(portal);
        pg_sys::SPI_finish();

        (*rsinfo).returnMode = pg_sys::SetFunctionReturnMode::SFRM_Materialize;
        (*rsinfo).setResult = tupstore;
        (*rsinfo).setDesc = set_desc;
        pg_sys::Datum::from(0usize)
    }
}

#[derive(Debug, Clone, Default)]
pub struct DeltaStage {
    names: HashMap<u32, String>,
    /// Per-source metadata captured during CDC staging so bounded historical
    /// CTEs can be prepared lazily on demand only for sources actually read.
    pending_bounded: HashMap<u32, PendingBoundedSource>,
    /// Source OIDs whose bounded historical CTEs are currently active.
    staged_bounded: HashSet<u32>,
    /// Total distinct source OIDs whose bounded historical CTEs were staged
    /// during this refresh (retained across cleanup for observability).
    staged_bounded_history: HashSet<u32>,
    /// Armed capability keys in `ARMED_BOUNDED_SOURCES` for this refresh.
    armed_bounded: Vec<(i64, u32)>,
    /// Prepared CTE definitions per source OID for SQL inlining.
    bounded_ctes: BTreeMap<u32, BoundedCtePlan>,
    /// Lock-free inverse CTEs require a post-read check for any
    /// post-bound TRUNCATE that committed before or during DVM execution.
    bounded_view_guards: Vec<(u32, String, String)>,
    centroid_nonce: Option<u64>,
}

impl Drop for DeltaStage {
    fn drop(&mut self) {
        let keys = std::mem::take(&mut self.armed_bounded);
        if !keys.is_empty() {
            ARMED_BOUNDED_SOURCES.with(|map| {
                let mut map = map.borrow_mut();
                for key in keys {
                    map.remove(&key);
                }
            });
        }
    }
}

impl DeltaStage {
    pub fn source_tables(&self) -> &HashMap<u32, String> {
        &self.names
    }

    pub fn staged_bounded_source_count(&self) -> usize {
        self.staged_bounded_history.len()
    }

    pub fn table_name(pgt_id: i64, source_oid: u32) -> String {
        format!("__pgt_cdc_{pgt_id}_{source_oid}")
    }

    /// A source relation as of its NEW frontier, for every live read in DVM.
    /// The name is stable so cached delta templates can refer to it.
    pub fn bounded_table_name(pgt_id: i64, source_oid: u32) -> String {
        format!("__pgt_bound_{pgt_id}_{source_oid}")
    }

    fn bounded_name(&self, pgt_id: i64, source_oid: u32) -> String {
        match self.centroid_nonce {
            Some(nonce) => format!("__pgt_bound_{pgt_id}_{source_oid}_{nonce}"),
            None => Self::bounded_table_name(pgt_id, source_oid),
        }
    }

    /// Copy every source's immutable refresh window before changing identity.
    pub fn prepare(
        st: &StreamTableMeta,
        dependencies: &[StDependency],
        prev_frontier: &Frontier,
        new_frontier: &Frontier,
    ) -> Result<Self, PgTrickleError> {
        Self::prepare_inner(st, dependencies, prev_frontier, new_frontier, None)
    }

    pub(crate) fn prepare_centroid(
        st: &StreamTableMeta,
        dependencies: &[StDependency],
        prev_frontier: &Frontier,
        new_frontier: &Frontier,
        nonce: u64,
    ) -> Result<Self, PgTrickleError> {
        Self::prepare_inner(st, dependencies, prev_frontier, new_frontier, Some(nonce))
    }

    fn prepare_inner(
        st: &StreamTableMeta,
        dependencies: &[StDependency],
        prev_frontier: &Frontier,
        new_frontier: &Frontier,
        centroid_nonce: Option<u64>,
    ) -> Result<Self, PgTrickleError> {
        let owner = crate::refresh::stream_owner_name(st)?;
        let owner = quote_ident(&owner);
        let change_schema = crate::config::pg_trickle_change_buffer_schema();
        let mut stage = Self {
            names: HashMap::new(),
            pending_bounded: HashMap::new(),
            staged_bounded: HashSet::new(),
            staged_bounded_history: HashSet::new(),
            armed_bounded: Vec::new(),
            bounded_ctes: BTreeMap::new(),
            bounded_view_guards: Vec::new(),
            centroid_nonce,
        };

        // Never acquire SHARE locks on source tables during differential
        // refresh: holding SHARE through MERGE blocks concurrent OLTP writes
        // on the source relation. Stage only the bounded CDC window here;
        // historical source views are created lazily on demand only for
        // sources that the generated DVM query or early checks actually read.
        for dependency in dependencies {
            let source_oid = dependency.source_relid.to_u32();
            let (buffer, prev_lsn, new_lsn) = if dependency.source_type == "STREAM_TABLE" {
                let upstream_pgt_id = StreamTableMeta::pgt_id_for_relid(dependency.source_relid)
                    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("OID {source_oid}"),
                        buffer: "stream-table dependency".to_string(),
                        reason: "upstream stream table metadata is missing".to_string(),
                    })?;
                let key = format!("pgt_{upstream_pgt_id}");
                #[cfg(feature = "e2e-unsafe-test-hooks")]
                let buffer = Self::e2e_signed_segment_reader(upstream_pgt_id, &change_schema)?;
                #[cfg(not(feature = "e2e-unsafe-test-hooks"))]
                let buffer = format!("{change_schema}.changes_pgt_{upstream_pgt_id}");
                // The persistent buffer is the authoritative history for
                // both (prev, new] and post-bound inverse reconstruction.
                // A current-refresh-only delta cannot substitute for it.
                (
                    buffer,
                    frontier_lsn(prev_frontier, &key),
                    frontier_lsn(new_frontier, &key),
                )
            } else if matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            ) {
                (
                    format!(
                        "{change_schema}.{}",
                        crate::cdc::buffer_base_name_for_oid(dependency.source_relid)
                    ),
                    prev_frontier.get_lsn(source_oid),
                    new_frontier.get_lsn(source_oid),
                )
            } else {
                continue;
            };

            stage.stage_source(st, dependency, &buffer, &prev_lsn, &new_lsn, &owner)?;
        }

        Ok(stage)
    }

    /// Test-only opt-in for a manifest-backed reader over immutable Phase 3.5
    /// relations. Release builds always read the existing CDC parent directly.
    #[cfg(feature = "e2e-unsafe-test-hooks")]
    pub(crate) fn e2e_signed_segment_reader(
        pgt_id: i64,
        change_schema: &str,
    ) -> Result<String, PgTrickleError> {
        let enabled = Spi::get_one::<bool>(
            "SELECT COALESCE(current_setting('pg_trickle.e2e_signed_segment_reader', true) = 'on', false)",
        )
        .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
        .unwrap_or(false);
        let buffer = if enabled {
            format!("{change_schema}.__pgt_segment_reader_{pgt_id}")
        } else {
            format!("{change_schema}.changes_pgt_{pgt_id}")
        };
        let exists = Spi::get_one_with_args::<bool>(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
            &[buffer.as_str().into()],
        )
        .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
        .unwrap_or(false);
        if !exists {
            return Err(PgTrickleError::CdcStateInvalid {
                pgt_id,
                source_name: format!("pgt_{pgt_id}"),
                buffer,
                reason: "the test-only signed-segment reader relation is missing".into(),
            });
        }
        Ok(buffer)
    }

    #[cfg(feature = "e2e-unsafe-test-hooks")]
    pub(crate) fn e2e_signed_segment_reader_quoted(
        pgt_id: i64,
        change_schema: &str,
    ) -> Result<String, PgTrickleError> {
        let buffer = Self::e2e_signed_segment_reader(pgt_id, change_schema)?;
        quote_qualified(&buffer)
    }

    fn stage_source(
        &mut self,
        st: &StreamTableMeta,
        dependency: &StDependency,
        source_buffer: &str,
        prev_lsn: &str,
        new_lsn: &str,
        owner: &str,
    ) -> Result<(), PgTrickleError> {
        let pgt_id = st.pgt_id;
        let source_oid = dependency.source_relid.to_u32();
        let name = match self.centroid_nonce {
            Some(nonce) => format!("__pgt_cd_{pgt_id}_{source_oid}_{nonce}"),
            None => Self::table_name(pgt_id, source_oid),
        };
        let qualified_name = format!("pg_temp.{}", quote_ident(&name));
        let source = quote_qualified(source_buffer)?;
        if matches!(dependency.source_type.as_str(), "FOREIGN_TABLE" | "MATVIEW") {
            // Match the poller's transaction lock: a snapshot and its CDC
            // publication must never straddle two different polling passes.
            Spi::run_with_args(
                "SELECT pg_catalog.pg_advisory_xact_lock( \
                     (SELECT oid::int4 FROM pg_catalog.pg_database \
                      WHERE datname = current_database()), $1::int4)",
                &[i64::from(source_oid).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        #[cfg(feature = "e2e-unsafe-test-hooks")]
        let direct = self.centroid_nonce.is_none()
            && dependency.source_type == "STREAM_TABLE"
            && st.defining_query == "SELECT satz_id, payload_001 FROM public.segment_live"
            && source_buffer.contains(".__pgt_segment_reader_")
            && Spi::get_one::<bool>(
                "SELECT current_setting('pg_trickle.e2e_direct_segment', true) = 'on'",
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false)
            && Spi::get_one_with_args::<bool>(
                "SELECT count(*)=1 FROM public.test_phase35_segment_manifest WHERE pgt_id=(SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid=$1) AND state='PUBLISHED'",
                &[dependency.source_relid.into()],
            ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?.unwrap_or(false);
        #[cfg(not(feature = "e2e-unsafe-test-hooks"))]
        let direct = false;
        if self.centroid_nonce.is_some() {
            let existing = Spi::get_one_with_args::<pg_sys::Oid>(
                "SELECT pg_catalog.to_regclass($1)::oid",
                &[qualified_name.as_str().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if existing.is_some() {
                return Err(PgTrickleError::InternalError(format!(
                    "centroid CDC staging relation {qualified_name} already exists"
                )));
            }
        } else {
            #[cfg(feature = "e2e-unsafe-test-hooks")]
            let kind = Spi::get_one_with_args::<String>(
                "SELECT (SELECT relkind::text FROM pg_catalog.pg_class WHERE oid=pg_catalog.to_regclass($1))",
                &[qualified_name.as_str().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            #[cfg(feature = "e2e-unsafe-test-hooks")]
            let kind = if kind.as_deref() == Some("v") {
                "VIEW"
            } else {
                "TABLE"
            };
            #[cfg(not(feature = "e2e-unsafe-test-hooks"))]
            let kind = "TABLE";
            Spi::run(&format!("DROP {kind} IF EXISTS {qualified_name}")) // nosemgrep: rust.spi.run.dynamic-format — qualified_name is built from quote_ident.
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        // nosemgrep: rust.spi.run_with_args.dynamic-format — qualified_name and source are quoted identifiers; LSNs are parameters.
        if direct {
            #[cfg(feature = "e2e-unsafe-test-hooks")]
            {
                let upstream = StreamTableMeta::pgt_id_for_relid(dependency.source_relid)
                    .ok_or_else(|| PgTrickleError::InternalError("missing test upstream".into()))?;
                let schema = quote_ident(&crate::config::pg_trickle_change_buffer_schema());
                // nosemgrep: rust.spi.run.dynamic-format — schema is quoted and upstream is numeric.
                Spi::run(&format!(
                    "LOCK TABLE {schema}.changes_pgt_{upstream} IN SHARE MODE"
                ))
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                // nosemgrep: rust.spi.run.dynamic-format — source is a quoted test reader identifier.
                Spi::run(&format!("LOCK TABLE {source} IN ACCESS SHARE MODE"))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                let (segment, segment_oid) = Spi::get_two_with_args::<String, pg_sys::Oid>(
                    "SELECT pg_catalog.format('%I.%I', n.nspname, c.relname), c.oid FROM public.test_phase35_segment_manifest m JOIN pg_catalog.pg_class c ON c.oid=m.segment_relid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE m.pgt_id=$1 AND m.state='PUBLISHED' AND m.parent_relid=pg_catalog.to_regclass($2)::oid AND (SELECT count(*) FROM public.test_phase35_segment_manifest WHERE pgt_id=$1 AND state='PUBLISHED')=1",
                    &[upstream.into(), format!("{}.changes_pgt_{upstream}", crate::config::pg_trickle_change_buffer_schema()).as_str().into()],
                ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                ;
                let segment = segment.ok_or_else(|| {
                    PgTrickleError::InternalError("missing or ambiguous test segment".into())
                })?;
                let segment_oid = segment_oid.ok_or_else(|| {
                    PgTrickleError::InternalError("missing test segment OID".into())
                })?;
                // nosemgrep: rust.spi.run.dynamic-format — segment is returned by PostgreSQL format('%I.%I').
                Spi::run(&format!("LOCK TABLE {segment} IN SHARE MODE"))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                Spi::run("LOCK TABLE public.test_phase35_segment_manifest, public.test_phase35_segment_change_ids IN SHARE MODE")
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                let matches = Spi::get_one_with_args::<bool>(
                    "SELECT pg_catalog.to_regclass($1)::oid=$2 AND EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r JOIN pg_catalog.pg_depend d ON d.objid=r.oid WHERE r.ev_class=pg_catalog.to_regclass($3)::oid AND d.refobjid=$2) AND (SELECT count(*) FROM public.test_phase35_segment_manifest WHERE pgt_id=$4 AND state='PUBLISHED')=1 AND EXISTS (SELECT 1 FROM public.test_phase35_segment_manifest WHERE pgt_id=$4 AND state='PUBLISHED' AND segment_relid=$2 AND parent_relid=pg_catalog.to_regclass($5)::oid)",
                    &[segment.as_str().into(), segment_oid.into(), source_buffer.into(), upstream.into(), format!("{}.changes_pgt_{upstream}", crate::config::pg_trickle_change_buffer_schema()).as_str().into()],
                ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?.unwrap_or(false);
                if !matches {
                    return Err(PgTrickleError::InternalError(
                        "test segment identity changed while locking".into(),
                    ));
                }
                let prev = crate::lsn::Lsn::parse(prev_lsn)
                    .map_err(|e| PgTrickleError::InvalidArgument(e.to_string()))?;
                let new = crate::lsn::Lsn::parse(new_lsn)
                    .map_err(|e| PgTrickleError::InvalidArgument(e.to_string()))?;
                let anchor = format!("pg_temp.{}", quote_ident(&format!("{name}_anchor")));
                // nosemgrep: rust.spi.run.dynamic-format — anchor is a quoted temporary identifier.
                Spi::run(&format!("DROP TABLE IF EXISTS {anchor}"))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                // nosemgrep: rust.spi.run.dynamic-format — anchor is a quoted temporary identifier.
                Spi::run(&format!(
                    "CREATE TEMP TABLE {anchor} ON COMMIT DROP AS SELECT 1 AS present"
                ))
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
                // nosemgrep: rust.spi.run.dynamic-format — identifiers are quoted and LSNs are parsed and formatted.
                Spi::run(&format!("CREATE TEMP VIEW {qualified_name} WITH (security_barrier = true) AS SELECT * FROM {source} WHERE lsn > '{}'::pg_lsn AND lsn <= '{}'::pg_lsn AND EXISTS (SELECT 1 FROM {anchor})", prev.format(), new.format()))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            }
        } else {
            Spi::run_with_args(
                &format!(
                    "CREATE TEMP TABLE {qualified_name} ON COMMIT DROP AS \
                     SELECT * FROM {source} WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn"
                ),
                &[prev_lsn.into(), new_lsn.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        let (source_table, hash_columns) =
            crate::refresh::source_visibility_key(dependency.source_relid)?;
        // Admission and ordinary refresh already reject RLS-constrained
        // differential maintenance. Recheck under the actual execution role
        // before exposing any privileged CDC images, without touching the live
        // relation. A bypassing owner sees the complete history: filtering
        // against today's source would lose a valid insert deleted after the
        // immutable input cut, and first/last compaction could also discard
        // duplicate occurrences.
        crate::refresh::with_stream_owner(st, || {
            let can_select = Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.has_table_privilege($1::oid, 'SELECT')",
                &[dependency.source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::InternalError("table privilege status unexpectedly NULL".into())
            })?;
            if !can_select {
                return Err(PgTrickleError::PermissionDenied(format!(
                    "cannot stage historical CDC for source OID {source_oid}: stream owner lacks SELECT privilege"
                )));
            }
            let active = Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.row_security_active($1::regclass)",
                &[dependency.source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::InternalError("row security status unexpectedly NULL".into())
            })?;
            if active {
                return Err(PgTrickleError::UnsupportedOperator(format!(
                    "cannot stage historical CDC for source OID {source_oid} with active row-level security"
                )));
            }
            Ok(())
        })?;
        // nosemgrep: rust.spi.run.dynamic-format -- qualified_name and owner are quoted identifiers.
        Spi::run(&format!(
            "GRANT SELECT ON TABLE {qualified_name} TO {owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        // The graph executor already holds every source lock across its shared
        // cut, so the live source is the exact NEW-frontier state. Otherwise
        // defer bounded-source view creation until a caller explicitly demands
        // this source OID (compile-time lazy staging).
        if !crate::refresh::current_graph_sources_locked() {
            self.pending_bounded.insert(
                source_oid,
                PendingBoundedSource {
                    source_relid: dependency.source_relid,
                    source_type: dependency.source_type.clone(),
                    buffer: source,
                    new_lsn: new_lsn.to_string(),
                    source_table,
                    hash_columns,
                    columns_used: dependency.columns_used.clone(),
                },
            );
        }
        self.names.insert(source_oid, qualified_name);
        Ok(())
    }

    /// Lazily stage inverse bounded-source views ONLY for `required_oids`.
    /// Idempotent: sources already staged in this refresh are skipped.
    /// Delta-only queries pass an empty set and pay zero bounded-source cost.
    pub(crate) fn ensure_bounded_sources(
        &mut self,
        st: &StreamTableMeta,
        required_oids: &HashSet<u32>,
    ) -> Result<(), PgTrickleError> {
        if required_oids.is_empty() || crate::refresh::current_graph_sources_locked() {
            return Ok(());
        }
        let mut oids: Vec<u32> = required_oids
            .iter()
            .copied()
            .filter(|oid| !self.staged_bounded.contains(oid))
            .collect();
        oids.sort_unstable();
        for oid in oids {
            let pending = self.pending_bounded.get(&oid).cloned().ok_or_else(|| {
                PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {oid}"),
                    buffer: "bounded source staging".to_string(),
                    reason: format!(
                        "generated SQL requires source OID {oid}, but CDC preparation did not record its bounded-source metadata"
                    ),
                }
            })?;
            self.stage_bounded_source(st, &pending)?;
            self.staged_bounded.insert(oid);
            self.staged_bounded_history.insert(oid);
        }
        Ok(())
    }

    /// Disarm capability tokens and clear inlined CTE state for this refresh.
    /// No session-local views are created or dropped, avoiding `pg_rewrite`
    /// catalog bloat and cross-transaction `pg_depend` locks on base tables.
    pub(crate) fn cleanup_bounded_views(&mut self) -> Result<(), PgTrickleError> {
        let keys = std::mem::take(&mut self.armed_bounded);
        if !keys.is_empty() {
            ARMED_BOUNDED_SOURCES.with(|map| {
                let mut map = map.borrow_mut();
                for key in keys {
                    map.remove(&key);
                }
            });
        }
        self.bounded_ctes.clear();
        self.bounded_view_guards.clear();
        self.staged_bounded.clear();
        Ok(())
    }

    /// Verify that no post-bound TRUNCATE invalidated any lock-free inverse
    /// CTE during DVM execution, then clear the armed capabilities and CTEs.
    pub(crate) fn verify_and_cleanup_bounded_views(&mut self) -> Result<(), PgTrickleError> {
        let guards = std::mem::take(&mut self.bounded_view_guards);
        for (source_oid, buffer, new_lsn) in guards {
            let probe_sql = format!(
                "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE lsn > $1::pg_lsn AND action = 'T')"
            );
            // nosemgrep: rust.spi.get_one_with_args.dynamic-format -- buffer is catalog-derived and quoted; the frontier LSN is a parameter.
            let future_truncate =
                Spi::get_one_with_args::<bool>(&probe_sql, &[new_lsn.as_str().into()])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if future_truncate != Some(false) {
                let _ = self.cleanup_bounded_views();
                return Err(PgTrickleError::UnsupportedOperator(format!(
                    "post-bound TRUNCATE for source OID {source_oid} requires FULL refresh"
                )));
            }
        }
        self.cleanup_bounded_views()
    }

    /// Rewrite `sql` by replacing staged bounded-source relation references
    /// (`pg_temp."__pgt_bound_*"` / `"pg_temp"."__pgt_bound_*"`) with
    /// inlined `WITH` CTEs backed by `pgtrickle._bounded_stage_scan`.
    pub(crate) fn rewrite_bounded_sql(&self, sql: &str) -> Result<String, PgTrickleError> {
        if self.bounded_ctes.is_empty() {
            return Ok(sql.to_string());
        }
        let mut needed_ctes = Vec::new();
        let mut rewritten = sql.to_string();
        for plan in self.bounded_ctes.values() {
            let (next_sql, replaced) = rewrite_bounded_cte_refs(&rewritten, &plan.bound_name);
            if replaced {
                needed_ctes.extend(plan.cte_defs.iter().cloned());
            }
            rewritten = next_sql;
        }
        if needed_ctes.is_empty() {
            return Ok(sql.to_string());
        }
        inject_ctes_into_sql(&rewritten, &needed_ctes)
    }

    /// Build a source snapshot at the NEW logical frontier without holding a
    /// SHARE lock on the source relation or creating a catalog `VIEW`.
    ///
    /// Prepares inlined `WITH` CTEs over the live source and a static
    /// `SECURITY DEFINER STABLE` future-CDC reader. Each DVM statement reads
    /// the as-of state under its own MVCC snapshot without creating rows in
    /// `pg_catalog.pg_rewrite`.
    fn stage_bounded_source(
        &mut self,
        st: &StreamTableMeta,
        pending: &PendingBoundedSource,
    ) -> Result<(), PgTrickleError> {
        let source_relid = pending.source_relid;
        let source_type = pending.source_type.as_str();
        let buffer = pending.buffer.as_str();
        let new_lsn = pending.new_lsn.as_str();
        let source_table = pending.source_table.as_str();
        let hash_columns = pending.hash_columns.as_slice();

        let source_oid = source_relid.to_u32();
        let name = self.bounded_name(st.pgt_id, source_oid);
        let prefix = match self.centroid_nonce {
            Some(nonce) => format!("__pgt_b_{}_{source_oid}_{nonce}", st.pgt_id),
            None => format!("__pgt_b_{}_{source_oid}", st.pgt_id),
        };
        let parsed_lsn = crate::lsn::Lsn::parse(new_lsn).map_err(|error| {
            PgTrickleError::InvalidArgument(format!("invalid bounded source frontier LSN: {error}"))
        })?;
        let new_lsn_u64 = parsed_lsn.position();

        // Polling CDC describes the persisted poll image, not subsequent
        // changes to a remote relation or a materialized view. Undo future
        // captured events against that image while holding the poll lock.
        let polling_snapshot = if matches!(source_type, "FOREIGN_TABLE" | "MATVIEW") {
            let stable_name = crate::citus::stable_name_for_oid(source_relid)
                .unwrap_or_else(|_| source_oid.to_string());
            Some(crate::sql_builder::qualified(
                &crate::config::pg_trickle_change_buffer_schema(),
                &format!("snapshot_{stable_name}"),
            ))
        } else {
            None
        };

        // Reject an already-visible post-bound TRUNCATE. The final guard
        // below also catches one that commits while DVM execution is active.
        let probe_sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE lsn > $1::pg_lsn AND action = 'T')"
        );
        // nosemgrep: rust.spi.get_one_with_args.dynamic-format -- buffer is catalog-derived and quoted; new_lsn is a bind parameter.
        let future_truncate = Spi::get_one_with_args::<bool>(&probe_sql, &[new_lsn.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if future_truncate != Some(false) {
            return Err(PgTrickleError::UnsupportedOperator(format!(
                "post-bound TRUNCATE or unknown CDC status for source OID {source_oid} requires FULL refresh"
            )));
        }
        let _ = crate::refresh::test_atomicity_barrier(st, "bounded_source_probed", 0);

        let pk_columns = crate::cdc::resolve_pk_columns(source_relid)?;
        let is_st = source_type == "STREAM_TABLE";
        let keyless = !is_st && pk_columns.is_empty();
        // Stream-table storage may contain repeated identities; its row-id
        // index is not necessarily unique. A deferred base primary key also
        // permits an INSERT of a replacement before DELETE of the old image.
        // Unique sources have at most one residual image per sign.
        let unique_st_identity = if is_st {
            Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_attribute a
                      ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                    WHERE i.indrelid = $1 AND a.attname = '__pgt_row_id'
                      AND i.indisunique AND i.indisvalid AND i.indimmediate
                      AND i.indnkeyatts = 1 AND i.indpred IS NULL
                      AND i.indexprs IS NULL
                 )",
                &[source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false)
        } else {
            false
        };
        let deferred_key = if !is_st && !keyless {
            Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_constraint
                    WHERE conrelid = $1 AND contype = 'p' AND condeferrable
                 )",
                &[source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(true)
        } else {
            false
        };
        // A keyless identity can canonicalize distinct images (1.0, 1.00).
        let signed_bag = keyless || (is_st && !unique_st_identity) || deferred_key;

        // Use the real column order, but only columns captured in CDC.
        // The change buffer can track a superset of this ST's columns;
        // absent source columns are never referenced by the DVM plan.
        let columns = Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT attname::text FROM pg_catalog.pg_attribute \
                     WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped \
                     ORDER BY attnum",
                    None,
                    &[source_relid.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            rows.into_iter()
                .map(|row| {
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError(
                                "source column name unexpectedly NULL".into(),
                            )
                        })
                })
                .collect::<Result<Vec<_>, _>>()
        })?;
        let buffer_attrs = load_relation_attr_types(buffer)?;
        let mut cols = columns
            .into_iter()
            .filter(|col| buffer_attrs.contains_key(&crate::cdc::cb_col_name(col)))
            .collect::<Vec<_>>();
        if !signed_bag
            && !is_st
            && let Some(used) = pending
                .columns_used
                .as_ref()
                .filter(|used| !used.is_empty())
        {
            cols.retain(|col| used.contains(col) || hash_columns.contains(col));
        }
        if is_st && !cols.iter().any(|col| col == "__pgt_row_id") {
            cols.push("__pgt_row_id".to_string());
        }
        if cols.is_empty() {
            return Err(PgTrickleError::UnsupportedOperator(format!(
                "cannot reconstruct source OID {source_oid} without captured columns"
            )));
        }

        // Resolve exact (atttypid, atttypmod) metadata from the change buffer
        // so `AS c(...)` matches the SRF TupleDesc identically under the
        // stream owner's search_path.
        let rowid_type =
            *buffer_attrs
                .get("__pgt_row_id")
                .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {source_oid}"),
                    buffer: buffer.to_string(),
                    reason: "change buffer missing __pgt_row_id column".into(),
                })?;
        let action_type =
            *buffer_attrs
                .get("action")
                .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {source_oid}"),
                    buffer: buffer.to_string(),
                    reason: "change buffer missing action column".into(),
                })?;
        let seq_type =
            *buffer_attrs
                .get("change_id")
                .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {source_oid}"),
                    buffer: buffer.to_string(),
                    reason: "change buffer missing change_id column".into(),
                })?;

        let non_rowid_cols: Vec<&String> = cols
            .iter()
            .filter(|c| !(is_st && *c == "__pgt_row_id"))
            .collect();
        let mut cdc_select_exprs = vec![
            "c.\"__pgt_row_id\"".to_string(),
            "c.\"action\"".to_string(),
            "c.\"change_id\"".to_string(),
        ];
        let mut cdc_col_types = vec![rowid_type, action_type, seq_type];
        for col in &non_rowid_cols {
            let cb_name = crate::cdc::cb_col_name(col);
            let ty =
                *buffer_attrs
                    .get(&cb_name)
                    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("OID {source_oid}"),
                        buffer: buffer.to_string(),
                        reason: format!("change buffer missing column {cb_name}"),
                    })?;
            cdc_select_exprs.push(format!("c.{}", quote_ident(&cb_name)));
            cdc_col_types.push(ty);
        }
        let cdc_sql = format!(
            "SELECT {} FROM {buffer} c WHERE c.lsn > $1 AND c.action IN ('I', 'D')",
            cdc_select_exprs.join(", ")
        );

        let (snapshot_sql, snapshot_col_types) = if let Some(snapshot_table) = &polling_snapshot {
            let snap_attrs = load_relation_attr_types(snapshot_table)?;
            let mut snap_selects = Vec::with_capacity(cols.len());
            let mut snap_types = Vec::with_capacity(cols.len());
            for col in &cols {
                let ty = *snap_attrs
                    .get(col)
                    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("OID {source_oid}"),
                        buffer: snapshot_table.to_string(),
                        reason: format!("polling snapshot missing column {col}"),
                    })?;
                snap_selects.push(quote_ident(col));
                snap_types.push(ty);
            }
            (
                Some(format!(
                    "SELECT {} FROM {snapshot_table}",
                    snap_selects.join(", ")
                )),
                Some(snap_types),
            )
        } else {
            (None, None)
        };

        let mut all_types_to_format = cdc_col_types.clone();
        if let Some(ref snap_types) = snapshot_col_types {
            all_types_to_format.extend_from_slice(snap_types);
        }
        let formatted_types = format_types_for_owner(st, &all_types_to_format)?;
        let (cdc_type_names, snap_type_names) = formatted_types.split_at(cdc_col_types.len());

        let mut srf_col_defs = Vec::with_capacity(cdc_col_types.len());
        srf_col_defs.push(format!("__pgt_event_identity {}", cdc_type_names[0]));
        srf_col_defs.push(format!("__pgt_event_action {}", cdc_type_names[1]));
        srf_col_defs.push(format!("__pgt_event_sequence {}", cdc_type_names[2]));
        for (idx, ty_name) in cdc_type_names[3..].iter().enumerate() {
            srf_col_defs.push(format!("__pgt_c{idx} {ty_name}"));
        }
        let srf_col_defs_sql = srf_col_defs.join(", ");

        let mut cte_defs = Vec::new();
        let effective_source_table = if polling_snapshot.is_some() {
            let snap_defs = cols
                .iter()
                .zip(snap_type_names)
                .map(|(col, ty_name)| format!("{} {ty_name}", quote_ident(col)))
                .collect::<Vec<_>>()
                .join(", ");
            let snap_cte = format!("{prefix}_s");
            cte_defs.push(format!(
                "{snap_cte} AS MATERIALIZED (\
                   SELECT * FROM pgtrickle._bounded_stage_scan({pgt_id}::bigint, {source_oid}::oid, '{new_lsn}'::pg_lsn, 1::smallint) \
                     AS s({snap_defs})\
                 )",
                pgt_id = st.pgt_id,
            ));
            snap_cte
        } else {
            source_table.to_string()
        };

        if signed_bag {
            // Match complete binary row images, not a logical key alone.
            // Numeric scale and floating-point bit patterns can be observable
            // even when PostgreSQL equality or canonical row identity agrees.
            // record_send invokes type send functions, so never use an
            // arbitrary user-defined sender from privileged staging SQL.
            let vector_senders = crate::dvm::pgvector_binary_senders()?;
            let type_info = Spi::connect(|client| {
                let rows = client.select(
                    "SELECT a.attname::text, a.atttypid::bigint,
                            (t.typtype = 'e' AND p.pronamespace = 'pg_catalog'::regnamespace)
                            OR (t.typnamespace = 'pg_catalog'::regnamespace
                                AND p.pronamespace = 'pg_catalog'::regnamespace
                                AND t.typtype = 'b') AS trusted
                     FROM pg_catalog.pg_attribute a
                     JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
                     LEFT JOIN pg_catalog.pg_proc p ON p.oid = t.typsend
                     WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped",
                    None,
                    &[source_relid.into()],
                )?;
                let mut result = HashMap::new();
                for row in rows {
                    if let (Some(name), Some(oid)) = (row.get::<String>(1)?, row.get::<i64>(2)?) {
                        result.insert(name, (oid as u32, row.get::<bool>(3)?.unwrap_or(false)));
                    }
                }
                Ok::<_, pgrx::spi::Error>(result)
            })
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            for col in &cols {
                if !type_info
                    .get(col)
                    .is_some_and(|(oid, trusted)| *trusted || vector_senders.contains_key(oid))
                {
                    return Err(PgTrickleError::UnsupportedOperator(format!(
                        "cannot safely compare binary CDC payload for source OID {source_oid}, column {col}"
                    )));
                }
            }
            cte_defs.extend(build_signed_bag_inverse_ctes(
                &prefix,
                &name,
                st.pgt_id,
                source_oid,
                new_lsn,
                &effective_source_table,
                &srf_col_defs_sql,
                &cols,
                is_st,
                &pk_columns,
                keyless.then_some(hash_columns),
            ));
        } else {
            let identity = if is_st {
                "s.__pgt_row_id".to_string()
            } else {
                crate::refresh::codegen::build_content_hash_expr_for_domain(
                    "s.",
                    hash_columns,
                    "SCAN_KEY",
                )
            };
            cte_defs.extend(build_normal_inverse_ctes(
                &prefix,
                &name,
                st.pgt_id,
                source_oid,
                new_lsn,
                &effective_source_table,
                &srf_col_defs_sql,
                &cols,
                is_st,
                &identity,
            ));
        }

        arm_bounded_source(
            (st.pgt_id, source_oid),
            ArmedBoundedSource {
                new_lsn_u64,
                cdc_sql,
                cdc_col_types,
                snapshot_sql,
                snapshot_col_types,
                #[cfg(not(test))]
                batch_barrier: if crate::config::pg_trickle_test_chaos_for_table() == st.pgt_name {
                    match crate::config::pg_trickle_test_chaos_phase().as_str() {
                        "bounded_stage_batch" => Some((st.clone(), "bounded_stage_batch")),
                        "bounded_stage_spill" => Some((st.clone(), "bounded_stage_spill")),
                        _ => None,
                    }
                } else {
                    None
                },
                #[cfg(not(test))]
                subxid: current_subxid(),
            },
        );
        self.armed_bounded.push((st.pgt_id, source_oid));
        self.bounded_ctes.insert(
            source_oid,
            BoundedCtePlan {
                bound_name: name,
                cte_defs,
            },
        );
        self.bounded_view_guards
            .push((source_oid, buffer.to_string(), new_lsn.to_string()));
        Ok(())
    }
}

#[cfg(not(test))]
fn current_subxid() -> pg_sys::SubTransactionId {
    // SAFETY: GetCurrentSubTransactionId reads the current backend's
    // PostgreSQL transaction state stack.
    unsafe { pg_sys::GetCurrentSubTransactionId() }
}

fn arm_bounded_source(key: (i64, u32), armed: ArmedBoundedSource) {
    #[cfg(not(test))]
    ensure_xact_callbacks_registered();
    ARMED_BOUNDED_SOURCES.with(|map| {
        map.borrow_mut().insert(key, armed);
    });
}

fn load_relation_attr_types(
    relation: &str,
) -> Result<HashMap<String, (pg_sys::Oid, i32)>, PgTrickleError> {
    Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT a.attname::text, a.atttypid::bigint, a.atttypmod::int4 \
                 FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = pg_catalog.to_regclass($1) \
                   AND a.attnum > 0 AND NOT a.attisdropped",
                None,
                &[relation.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let mut result = HashMap::new();
        for row in rows {
            let name = row
                .get::<String>(1)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("attribute name unexpectedly NULL".into())
                })?;
            let typid = row
                .get::<i64>(2)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("attribute type OID unexpectedly NULL".into())
                })?;
            let typmod = row
                .get::<i32>(3)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(-1);
            result.insert(name, (pg_sys::Oid::from(typid as u32), typmod));
        }
        Ok(result)
    })
}

fn format_types_for_owner(
    st: &StreamTableMeta,
    types: &[(pg_sys::Oid, i32)],
) -> Result<Vec<String>, PgTrickleError> {
    let type_oids: Vec<i64> = types
        .iter()
        .map(|(oid, _)| i64::from(oid.to_u32()))
        .collect();
    let type_mods: Vec<i32> = types.iter().map(|(_, typmod)| *typmod).collect();
    crate::refresh::with_stream_owner(st, || {
        Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT pg_catalog.format_type(u.t::oid, u.m) \
                     FROM ROWS FROM (pg_catalog.unnest($1::bigint[]), pg_catalog.unnest($2::int4[])) \
                     WITH ORDINALITY AS u(t, m, ord) \
                     ORDER BY u.ord",
                    None,
                    &[type_oids.into(), type_mods.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            rows.into_iter()
                .map(|row| {
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError(
                                "formatted type name unexpectedly NULL".into(),
                            )
                        })
                })
                .collect::<Result<Vec<_>, _>>()
        })
    })
}

fn build_srf_future_scan_sql(
    pgt_id: i64,
    source_oid: u32,
    new_lsn: &str,
    srf_col_defs_sql: &str,
    cols: &[String],
    is_st: bool,
) -> (String, String, Vec<(String, String)>) {
    let mut non_rowid_idx = 0usize;
    let mut srf_col_exprs = Vec::with_capacity(cols.len());
    let mut future_projections = Vec::new();
    for col in cols {
        if is_st && col == "__pgt_row_id" {
            srf_col_exprs.push((col.clone(), "c.__pgt_event_identity".to_string()));
        } else {
            let expr = format!("c.__pgt_c{non_rowid_idx}");
            non_rowid_idx += 1;
            future_projections.push(format!("{expr} AS {}", quote_ident(col)));
            srf_col_exprs.push((col.clone(), expr));
        }
    }
    let future_cols = if future_projections.is_empty() {
        String::new()
    } else {
        format!(", {}", future_projections.join(", "))
    };
    let srf_call = format!(
        "pgtrickle._bounded_stage_scan({pgt_id}::bigint, {source_oid}::oid, '{new_lsn}'::pg_lsn, 0::smallint) AS c({srf_col_defs_sql})"
    );
    (srf_call, future_cols, srf_col_exprs)
}

#[allow(clippy::too_many_arguments)]
fn build_normal_inverse_ctes(
    prefix: &str,
    bound_name: &str,
    pgt_id: i64,
    source_oid: u32,
    new_lsn: &str,
    source_table: &str,
    srf_col_defs_sql: &str,
    cols: &[String],
    is_st: bool,
    identity: &str,
) -> Vec<String> {
    let (srf_call, _, fields) =
        build_srf_future_scan_sql(pgt_id, source_oid, new_lsn, srf_col_defs_sql, cols, is_st);
    let live_cols = cols
        .iter()
        .map(|c| format!("s.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    // A unique key gives a single old and new endpoint, not capture
    // order. Remove identities changed by the future signed bag and
    // restore precisely their negative images. A zero bag leaves live intact.
    let payload = fields
        .into_iter()
        .map(|(_, field)| field)
        .collect::<Vec<_>>()
        .join(", ");
    let f_cte = format!("{prefix}_f");
    let endpoints = format!("{prefix}_1");
    let q_bound = quote_ident(bound_name);
    let weight = crate::cdc_elision::image_event_weight_sql("__pgt_event_action");
    vec![
        format!(
            "{f_cte} AS MATERIALIZED (
               SELECT c.*,
                      dense_rank() OVER (PARTITION BY c.__pgt_event_identity
                        ORDER BY ROW({payload}) USING OPERATOR(pg_catalog.*<)) AS __pgt_image_rank
               FROM {srf_call}
             )"
        ),
        format!(
            "{endpoints} AS MATERIALIZED (
               SELECT DISTINCT ON (f.__pgt_event_identity, f.__pgt_event_action) f.*
               FROM (SELECT *,SUM({weight}) OVER (PARTITION BY __pgt_event_identity,__pgt_image_rank) AS __pgt_balance
                     FROM {f_cte}) f
               WHERE (f.__pgt_balance<0 AND f.__pgt_event_action='D')
                  OR (f.__pgt_balance>0 AND f.__pgt_event_action='I')
             )"
        ),
        format!(
            "{q_bound} AS NOT MATERIALIZED (
               SELECT {live_cols} FROM {source_table} s
               WHERE NOT EXISTS (SELECT FROM {endpoints} f WHERE f.__pgt_event_identity={identity})
               UNION ALL SELECT {payload} FROM {endpoints} c WHERE c.__pgt_event_action='D'
             )"
        ),
    ]
}

#[allow(clippy::too_many_arguments)]
fn build_signed_bag_inverse_ctes(
    prefix: &str,
    bound_name: &str,
    pgt_id: i64,
    source_oid: u32,
    new_lsn: &str,
    source_table: &str,
    srf_col_defs_sql: &str,
    cols: &[String],
    is_st: bool,
    pk_columns: &[String],
    keyless_columns: Option<&[String]>,
) -> Vec<String> {
    let (srf_call, _, srf_col_exprs) =
        build_srf_future_scan_sql(pgt_id, source_oid, new_lsn, srf_col_defs_sql, cols, is_st);
    let live_cols = cols
        .iter()
        .map(|c| format!("s.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    // Only the first UNION arm supplies output names. Keep user fields
    // out of the namespace of all intermediate event and ranking columns.
    let live_projection = cols
        .iter()
        .enumerate()
        .map(|(i, c)| format!("s.{} AS v{i}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let result_cols = (0..cols.len())
        .map(|i| format!("l.v{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let first_cols = (0..cols.len())
        .map(|i| format!("f.v{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let future_payload = srf_col_exprs
        .iter()
        .map(|(_, expr)| expr.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let future_projection = srf_col_exprs
        .iter()
        .enumerate()
        .map(|(i, (_, expr))| format!("{expr} AS v{i}"))
        .collect::<Vec<_>>()
        .join(", ");

    // Restrict binary payload serialization and ROW_NUMBER() ranking strictly
    // to candidate keys that have at least one net-inserted future row image.
    // Unaffected live rows bypass record_send() and window ranking completely
    // and retain outer predicate pushdown onto the live relation.
    let mut extra_key = String::new();
    let mut future_key = String::new();
    let mut live_key = String::new();
    let key_strategy = if let Some(all_cols) = keyless_columns {
        // Canonical IDs restrict the candidates. Only complete images cancel.
        let identity = crate::refresh::codegen::build_content_hash_expr_for_domain(
            "s.",
            all_cols,
            "KEYLESS_ROW",
        );
        let alias = "__pgt_affected_identity".to_owned();
        extra_key = format!("c.__pgt_event_identity AS {alias}, ");
        future_key = ", c.__pgt_event_identity".into();
        live_key = format!(", {identity}");
        let key_match = format!("{identity}=k.{alias}");
        Some((alias, key_match))
    } else if is_st {
        cols.iter().position(|c| c == "__pgt_row_id").map(|i| {
            (format!("v{i}"), format!("pgtrickle.row_probe_v1(s.\"__pgt_row_id\") = pgtrickle.row_probe_v1(k.v{i}) AND s.\"__pgt_row_id\" = k.v{i}"))
        })
    } else if !pk_columns.is_empty() {
        pk_columns
            .iter()
            .map(|pk| cols.iter().position(|col| col == pk))
            .collect::<Option<Vec<_>>>()
            .map(|indices| {
                let key_select = indices
                    .iter()
                    .map(|i| format!("v{i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let key_match = indices
                    .iter()
                    .map(|&i| format!("s.{} = k.v{i}", quote_ident(&cols[i])))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                (key_select, key_match)
            })
    } else {
        None
    };

    let f_cte = format!("{prefix}_f");
    let net_cte = format!("{prefix}_n");
    let pos_cte = format!("{prefix}_p");
    let keys_cte = format!("{prefix}_k");
    let q_bound = quote_ident(bound_name);

    let future_def = format!(
        "{f_cte} AS MATERIALIZED (\
           SELECT c.__pgt_event_action, c.__pgt_event_sequence, \
             {extra_key}pg_catalog.record_send(ROW({future_payload}{future_key})) AS __pgt_event_payload, \
             {future_projection} FROM {srf_call}\
         )"
    );

    if let Some((key_select, key_match)) = key_strategy {
        vec![
            future_def,
            format!(
                "{net_cte} AS MATERIALIZED (\
                   SELECT __pgt_event_payload, {key_select}, \
                     SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END)::bigint AS __pgt_net_count \
                   FROM {f_cte} GROUP BY __pgt_event_payload, {key_select} \
                   HAVING SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END) <> 0\
                 )"
            ),
            format!(
                "{pos_cte} AS MATERIALIZED (\
                   SELECT __pgt_event_payload, {key_select}, __pgt_net_count \
                   FROM {net_cte} WHERE __pgt_net_count > 0\
                 )"
            ),
            format!(
                "{keys_cte} AS MATERIALIZED (\
                   SELECT DISTINCT {key_select} FROM {pos_cte}\
                 )"
            ),
            format!(
                "{q_bound} AS NOT MATERIALIZED (\
                   WITH __pgt_first AS (\
                     SELECT DISTINCT ON (__pgt_event_payload) * FROM {f_cte} \
                     ORDER BY __pgt_event_payload, __pgt_event_sequence\
                   ), __pgt_live_affected AS (\
                     SELECT {live_projection}, pg_catalog.record_send(ROW({live_cols}{live_key})) AS __pgt_bound_payload \
                     FROM {keys_cte} k \
                     JOIN {source_table} s ON {key_match}\
                   ), __pgt_live AS (\
                     SELECT {result_cols}, l.__pgt_bound_payload, \
                       ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_payload) AS __pgt_bound_rn \
                     FROM __pgt_live_affected l\
                   ) \
                   SELECT {live_cols} FROM {source_table} s \
                   WHERE NOT EXISTS (SELECT 1 FROM {keys_cte} k WHERE {key_match}) \
                   UNION ALL SELECT {result_cols} FROM __pgt_live l \
                   LEFT JOIN {pos_cte} n ON n.__pgt_event_payload = l.__pgt_bound_payload \
                   WHERE l.__pgt_bound_rn > COALESCE(n.__pgt_net_count, 0) \
                   UNION ALL SELECT {first_cols} FROM __pgt_first f \
                   JOIN {net_cte} n ON n.__pgt_event_payload = f.__pgt_event_payload AND n.__pgt_net_count < 0 \
                   CROSS JOIN LATERAL pg_catalog.generate_series(1::bigint, -n.__pgt_net_count) g\
                 )"
            ),
        ]
    } else {
        vec![
            future_def,
            format!(
                "{net_cte} AS MATERIALIZED (\
                   SELECT __pgt_event_payload, \
                     SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END)::bigint AS __pgt_net_count \
                   FROM {f_cte} GROUP BY __pgt_event_payload \
                   HAVING SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END) <> 0\
                 )"
            ),
            format!(
                "{pos_cte} AS MATERIALIZED (\
                   SELECT __pgt_event_payload, __pgt_net_count \
                   FROM {net_cte} WHERE __pgt_net_count > 0\
                 )"
            ),
            format!(
                "{q_bound} AS NOT MATERIALIZED (\
                   WITH __pgt_first AS (\
                     SELECT DISTINCT ON (__pgt_event_payload) * FROM {f_cte} \
                     ORDER BY __pgt_event_payload, __pgt_event_sequence\
                   ), __pgt_live_affected AS (\
                     SELECT {live_projection}, pg_catalog.record_send(ROW({live_cols}{live_key})) AS __pgt_bound_payload \
                     FROM {source_table} s WHERE EXISTS (SELECT 1 FROM {pos_cte})\
                   ), __pgt_live AS (\
                     SELECT {result_cols}, l.__pgt_bound_payload, \
                       ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_payload) AS __pgt_bound_rn \
                     FROM __pgt_live_affected l\
                   ) \
                   SELECT {live_cols} FROM {source_table} s WHERE NOT EXISTS (SELECT 1 FROM {pos_cte}) \
                   UNION ALL SELECT {result_cols} FROM __pgt_live l \
                   LEFT JOIN {pos_cte} n ON n.__pgt_event_payload = l.__pgt_bound_payload \
                   WHERE l.__pgt_bound_rn > COALESCE(n.__pgt_net_count, 0) \
                   UNION ALL SELECT {first_cols} FROM __pgt_first f \
                   JOIN {net_cte} n ON n.__pgt_event_payload = f.__pgt_event_payload AND n.__pgt_net_count < 0 \
                   CROSS JOIN LATERAL pg_catalog.generate_series(1::bigint, -n.__pgt_net_count) g\
                 )"
            ),
        ]
    }
}

/// Replace identifier-bounded references to `pg_temp."<bound_name>"`,
/// `"pg_temp"."<bound_name>"`, or `pg_temp.<bound_name>` with `"<bound_name>"`,
/// skipping SQL string literals, comments, dollar-quoted blocks, and unrelated
/// quoted identifiers.
fn rewrite_bounded_cte_refs(sql: &str, bound_name: &str) -> (String, bool) {
    let q_name = quote_ident(bound_name);
    let patterns = [
        format!("pg_temp.{q_name}"),
        format!("\"pg_temp\".{q_name}"),
        format!("pg_temp.{bound_name}"),
    ];
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut replaced = false;
    let mut i = 0;
    let mut prev = 0;

    while i < bytes.len() {
        // Single-quoted string literal.
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        // Line comment.
        if bytes[i..].starts_with(b"--") {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment (nested).
        if bytes[i..].starts_with(b"/*") {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Dollar-quoted string.
        if bytes[i] == b'$'
            && let Some(rel) = bytes[i + 1..].iter().position(|&b| b == b'$')
        {
            let end = i + rel + 2;
            if bytes[i + 1..end - 1]
                .iter()
                .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
            {
                let delim = &sql[i..end];
                if let Some(close) = sql[end..].find(delim) {
                    i = end + close + delim.len();
                    continue;
                }
            }
        }

        // Check for `"pg_temp"."__pgt_bound_..."` or `pg_temp."__pgt_bound_..."`
        // or `pg_temp.__pgt_bound_...` on an identifier boundary.
        let before_ok = i == 0
            || !(bytes[i - 1].is_ascii_alphanumeric()
                || bytes[i - 1] == b'_'
                || bytes[i - 1] == b'.'
                || bytes[i - 1] == b'"');
        if before_ok && let Some(pat) = patterns.iter().find(|p| sql[i..].starts_with(p.as_str())) {
            let end = i + pat.len();
            let after_ok = end == bytes.len()
                || !(bytes[end].is_ascii_alphanumeric()
                    || bytes[end] == b'_'
                    || bytes[end] == b'"');
            if after_ok {
                out.push_str(&sql[prev..i]);
                out.push_str(&q_name);
                replaced = true;
                prev = end;
                i = end;
                continue;
            }
        }

        // Unrelated double-quoted identifier.
        if bytes[i] == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'"' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }

        i += 1;
    }

    out.push_str(&sql[prev..]);
    (out, replaced)
}

fn inject_ctes_into_sql(sql: &str, ctes: &[String]) -> Result<String, PgTrickleError> {
    if ctes.is_empty() {
        return Ok(sql.to_string());
    }
    let cte_block = ctes.join(", ");
    let trimmed = sql.trim_start();
    let leading_ws = &sql[..sql.len() - trimmed.len()];
    let upper_prefix: String = trimmed
        .chars()
        .take(16)
        .collect::<String>()
        .to_ascii_uppercase();

    if upper_prefix.starts_with("WITH RECURSIVE ") {
        let rest = &trimmed["WITH RECURSIVE ".len()..];
        return Ok(format!("{leading_ws}WITH RECURSIVE {cte_block}, {rest}"));
    }
    if upper_prefix.starts_with("WITH ") {
        let rest = &trimmed["WITH ".len()..];
        return Ok(format!("{leading_ws}WITH {cte_block}, {rest}"));
    }
    if upper_prefix.starts_with("INSERT INTO ") {
        // Vectorized finalize SQL has the exact form `INSERT INTO <target> WITH d0 AS (...)`.
        if let Some(with_pos) = find_top_level_with_keyword(trimmed) {
            let before = &trimmed[..with_pos + "WITH ".len()];
            let after = &trimmed[with_pos + "WITH ".len()..];
            return Ok(format!("{leading_ws}{before}{cte_block}, {after}"));
        }
        return Err(PgTrickleError::InternalError(
            "cannot inject bounded CTEs into INSERT statement without WITH clause".into(),
        ));
    }
    Ok(format!("{leading_ws}WITH {cte_block} {trimmed}"))
}

fn find_top_level_with_keyword(sql: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'"' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if bytes[i..].len() >= 5
            && bytes[i..i + 4].eq_ignore_ascii_case(b"WITH")
            && (i == 0 || bytes[i - 1].is_ascii_whitespace())
            && bytes[i + 4].is_ascii_whitespace()
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn frontier_lsn(frontier: &Frontier, key: &str) -> String {
    frontier
        .sources
        .get(key)
        .map(|source| source.lsn.clone())
        .unwrap_or_else(|| "0/0".to_string())
}

fn quote_ident(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn quote_qualified(value: &str) -> Result<String, PgTrickleError> {
    let mut parts = value.split('.');
    let schema = parts
        .next()
        .ok_or_else(|| PgTrickleError::InvalidArgument("empty CDC buffer name".into()))?;
    let table = parts.next().ok_or_else(|| {
        PgTrickleError::InvalidArgument("CDC buffer must be schema-qualified".into())
    })?;
    if parts.next().is_some() || schema.is_empty() || table.is_empty() {
        return Err(PgTrickleError::InvalidArgument(
            "invalid CDC buffer name".into(),
        ));
    }
    Ok(format!("{}.{}", quote_ident(schema), quote_ident(table)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_stream_and_oid_scoped() {
        assert_eq!(DeltaStage::table_name(7, 42), "__pgt_cdc_7_42");
        assert_eq!(DeltaStage::bounded_table_name(7, 42), "__pgt_bound_7_42");
    }

    #[test]
    fn signed_bag_st_inverse_scopes_record_send_and_ranking_to_affected_row_ids() {
        let cols = vec!["g".to_string(), "v".to_string(), "__pgt_row_id".to_string()];
        let sql = build_signed_bag_inverse_ctes(
            "__pgt_b_5_12",
            "__pgt_bound_5_12",
            5,
            12,
            "0/1000",
            "\"silver\".\"umsatzstatistik\"",
            "__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 integer, __pgt_c1 numeric",
            &cols,
            true,
            &[],
            None,
        )
        .join(", ");
        // Unaffected live rows must be filtered by __pgt_b_5_12_k without
        // computing record_send or ROW_NUMBER() across the whole table.
        assert!(sql.contains(
            "pgtrickle._bounded_stage_scan(5::bigint, 12::oid, '0/1000'::pg_lsn, 0::smallint)"
        ));
        assert!(
            sql.contains("__pgt_b_5_12_k AS MATERIALIZED (SELECT DISTINCT v2 FROM __pgt_b_5_12_p)")
        );
        assert!(sql.contains(
            "FROM __pgt_b_5_12_k k JOIN \"silver\".\"umsatzstatistik\" s ON pgtrickle.row_probe_v1(s.\"__pgt_row_id\") = pgtrickle.row_probe_v1(k.v2) AND s.\"__pgt_row_id\" = k.v2"
        ));
        assert!(sql.contains(
            "SELECT s.\"g\", s.\"v\", s.\"__pgt_row_id\" FROM \"silver\".\"umsatzstatistik\" s WHERE NOT EXISTS (SELECT 1 FROM __pgt_b_5_12_k k WHERE pgtrickle.row_probe_v1(s.\"__pgt_row_id\") = pgtrickle.row_probe_v1(k.v2) AND s.\"__pgt_row_id\" = k.v2)"
        ));
        assert!(sql.contains("ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_payload)"));
        assert!(sql.contains("__pgt_net_count < 0"));
        assert!(sql.contains("\"__pgt_bound_5_12\" AS NOT MATERIALIZED"));
    }

    #[test]
    fn signed_bag_deferred_pk_inverse_scopes_ranking_by_pk_and_avoids_net_column_collision() {
        // Include a user column named "net" to verify __pgt_net_count does not collide.
        let cols = vec!["id".to_string(), "net".to_string(), "v".to_string()];
        let pk = vec!["id".to_string(), "net".to_string()];
        let sql = build_signed_bag_inverse_ctes(
            "__pgt_b_9_1",
            "__pgt_bound_9_1",
            9,
            1,
            "0/2000",
            "\"public\".\"deferred_src\"",
            "__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 integer, __pgt_c1 integer, __pgt_c2 integer",
            &cols,
            false,
            &pk,
            None,
        )
        .join(", ");
        assert!(sql.contains("SELECT DISTINCT v0, v1 FROM __pgt_b_9_1_p"));
        assert!(sql.contains("s.\"id\" = k.v0 AND s.\"net\" = k.v1"));
        assert!(sql.contains("AS __pgt_net_count"));
    }

    #[test]
    fn keyless_inverse_matches_complete_payloads() {
        let cols = vec!["a".to_string(), "b".to_string()];
        let sql = build_signed_bag_inverse_ctes(
            "__pgt_b_3_7",
            "__pgt_bound_3_7",
            3,
            7,
            "0/3000",
            "\"public\".\"keyless_src\"",
            "__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 integer, __pgt_c1 text",
            &cols,
            false, &[], Some(&cols),
        )
        .join(", ");
        assert!(sql.contains("FROM __pgt_b_3_7_k k JOIN"));
        assert!(sql.contains("pg_catalog.record_send(ROW(s."));
        assert!(sql.contains("PARTITION BY l.__pgt_bound_payload"));
        assert!(sql.contains("GROUP BY __pgt_event_payload"));
    }

    #[test]
    fn rewrite_bounded_cte_refs_preserves_strings_comments_and_other_oids() {
        let sql = "WITH c1 AS (SELECT 'pg_temp.\"__pgt_bound_4_7\"' AS txt, * FROM pg_temp.\"__pgt_bound_4_70\" x) \
                   /* pg_temp.\"__pgt_bound_4_7\" */ \
                   SELECT * FROM pg_temp.\"__pgt_bound_4_7\" a JOIN \"pg_temp\".\"__pgt_bound_4_7\" b ON a.id = b.id";
        let (out, replaced) = rewrite_bounded_cte_refs(sql, "__pgt_bound_4_7");
        assert!(replaced);
        assert!(out.contains("'pg_temp.\"__pgt_bound_4_7\"'"));
        assert!(out.contains("pg_temp.\"__pgt_bound_4_70\""));
        assert!(out.contains("/* pg_temp.\"__pgt_bound_4_7\" */"));
        assert!(out.contains("FROM \"__pgt_bound_4_7\" a JOIN \"__pgt_bound_4_7\" b"));
    }

    #[test]
    fn inject_ctes_supports_with_recursive_insert_and_plain_select() {
        let ctes = vec!["__pgt_bound_1_2 AS NOT MATERIALIZED (SELECT 1)".to_string()];

        let with_sql = inject_ctes_into_sql("WITH x AS (SELECT 2) SELECT * FROM x", &ctes).unwrap();
        assert_eq!(
            with_sql,
            "WITH __pgt_bound_1_2 AS NOT MATERIALIZED (SELECT 1), x AS (SELECT 2) SELECT * FROM x"
        );

        let rec_sql = inject_ctes_into_sql(
            "WITH RECURSIVE r AS (SELECT 1 UNION ALL SELECT 2 FROM r) SELECT * FROM r",
            &ctes,
        )
        .unwrap();
        assert_eq!(
            rec_sql,
            "WITH RECURSIVE __pgt_bound_1_2 AS NOT MATERIALIZED (SELECT 1), r AS (SELECT 1 UNION ALL SELECT 2 FROM r) SELECT * FROM r"
        );

        let ins_sql = inject_ctes_into_sql(
            "INSERT INTO pg_temp.\"__pgt_delta_1\" WITH d0 AS (SELECT 1) SELECT * FROM d0",
            &ctes,
        )
        .unwrap();
        assert_eq!(
            ins_sql,
            "INSERT INTO pg_temp.\"__pgt_delta_1\" WITH __pgt_bound_1_2 AS NOT MATERIALIZED (SELECT 1), d0 AS (SELECT 1) SELECT * FROM d0"
        );

        let sel_sql = inject_ctes_into_sql("SELECT * FROM \"__pgt_bound_1_2\"", &ctes).unwrap();
        assert_eq!(
            sel_sql,
            "WITH __pgt_bound_1_2 AS NOT MATERIALIZED (SELECT 1) SELECT * FROM \"__pgt_bound_1_2\""
        );
    }
}
