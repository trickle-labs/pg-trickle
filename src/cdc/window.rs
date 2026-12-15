//! A local writer can see its own partial transition tables. The inter-backend
//! lock probe intentionally ignores this backend, so admission has to check
//! the enclosing command as well as the writer fence.
use crate::error::PgTrickleError;
use pgrx::prelude::*;
use std::cell::Cell;

thread_local! {
    static WRITING: Cell<bool> = const { Cell::new(false) };
    static UNOBSERVED_XID: Cell<u64> = const { Cell::new(0) };
}

static mut PREVIOUS_RUN: pg_sys::ExecutorRun_hook_type = None;
static mut PREVIOUS_FINISH: pg_sys::ExecutorFinish_hook_type = None;
static mut PREVIOUS_UTILITY: pg_sys::ProcessUtility_hook_type = None;

pub(crate) fn register(preloaded: bool) {
    // SAFETY: _PG_init runs once. Hook slots are backend-local after fork.
    unsafe {
        if !preloaded && pg_sys::IsTransactionState() {
            // Loading partway through a write cannot reconstruct its stack.
            UNOBSERVED_XID.set(pg_sys::GetTopFullTransactionIdIfAny().value);
        }
        PREVIOUS_RUN = pg_sys::ExecutorRun_hook;
        PREVIOUS_FINISH = pg_sys::ExecutorFinish_hook;
        PREVIOUS_UTILITY = pg_sys::ProcessUtility_hook;
        pg_sys::ExecutorRun_hook = Some(run);
        pg_sys::ExecutorFinish_hook = Some(finish);
        pg_sys::ProcessUtility_hook = Some(utility);
    }
}

pub(crate) fn require_complete() -> Result<(), PgTrickleError> {
    let prior = UNOBSERVED_XID.get();
    // SAFETY: Called in a transaction. Reading the full XID never assigns one.
    if prior != 0 && prior == unsafe { pg_sys::GetTopFullTransactionIdIfAny().value } {
        return Err(PgTrickleError::InvalidArgument(
            "CDC capture cannot be verified after loading pg_trickle mid-transaction. Load it before writing or refresh in a new transaction.".into()
        ));
    }
    if WRITING.get()
        || Spi::get_one::<bool>("SELECT pg_catalog.pg_trigger_depth() <> 0")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            != Some(false)
    {
        return Err(PgTrickleError::InvalidArgument(
            "unfinished source capture: run refresh after the writing statement and its triggers have finished".into()
        ));
    }
    Ok(())
}

// The previous hook can raise ERROR. All calls below use pgrx's FFI
// boundary so the guard also unwinds on an aborted statement/savepoint.
fn observe(writing: bool, command: impl FnOnce()) {
    if !writing || WRITING.replace(true) {
        command();
        return;
    }
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            WRITING.set(false);
        }
    }
    let _restore = Restore;
    command();
}

#[pg_guard]
unsafe extern "C-unwind" fn run(
    q: *mut pg_sys::QueryDesc,
    direction: pg_sys::ScanDirection::Type,
    count: u64,
) {
    // SAFETY: The executor owns the QueryDesc and plan for this invocation.
    unsafe {
        let writing =
            (*q).operation != pg_sys::CmdType::CMD_SELECT || (*(*q).plannedstmt).hasModifyingCTE;
        observe(writing, || match PREVIOUS_RUN {
            Some(f) => pg_sys::ffi::pg_guard_ffi_boundary(|| f(q, direction, count)),
            None => pg_sys::standard_ExecutorRun(q, direction, count),
        });
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn finish(q: *mut pg_sys::QueryDesc) {
    // SAFETY: ExecutorFinish runs pending modifying CTEs and AFTER triggers
    // with the same live plan. Chain without changing arguments.
    unsafe {
        let writing =
            (*q).operation != pg_sys::CmdType::CMD_SELECT || (*(*q).plannedstmt).hasModifyingCTE;
        observe(writing, || match PREVIOUS_FINISH {
            Some(f) => pg_sys::ffi::pg_guard_ffi_boundary(|| f(q)),
            None => pg_sys::standard_ExecutorFinish(q),
        });
    }
}

#[pg_guard]
#[allow(clippy::too_many_arguments)] // PostgreSQL ProcessUtility_hook ABI
unsafe extern "C-unwind" fn utility(
    plan: *mut pg_sys::PlannedStmt,
    query: *const std::ffi::c_char,
    read_only: bool,
    context: pg_sys::ProcessUtilityContext::Type,
    params: pg_sys::ParamListInfo,
    env: *mut pg_sys::QueryEnvironment,
    dest: *mut pg_sys::DestReceiver,
    qc: *mut pg_sys::QueryCompletion,
) {
    // SAFETY: The utility dispatcher supplies a live plan. Inspect the
    // CopyStmt only after validating its tag. COPY FROM bypasses ExecutorRun.
    unsafe {
        let node = (*plan).utilityStmt;
        let writing = !node.is_null()
            && (*node).type_ == pg_sys::NodeTag::T_CopyStmt
            && (*node.cast::<pg_sys::CopyStmt>()).is_from;
        observe(writing, || match PREVIOUS_UTILITY {
            Some(f) => pg_sys::ffi::pg_guard_ffi_boundary(|| {
                f(plan, query, read_only, context, params, env, dest, qc)
            }),
            None => pg_sys::standard_ProcessUtility(
                plan, query, read_only, context, params, env, dest, qc,
            ),
        });
    }
}
