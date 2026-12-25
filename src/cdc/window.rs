//! A local writer can see its own partial transition tables. The inter-backend
//! lock probe intentionally ignores this backend, so admission has to check
//! the enclosing command as well as the writer fence.
use crate::error::PgTrickleError;
use pgrx::prelude::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

// Backend-local state shared across serialized threads (for example when
// pg_duckdb / pg_ducklake invokes PostgreSQL from a worker thread).
static WRITING: AtomicBool = AtomicBool::new(false);
static UNOBSERVED_XID: AtomicU64 = AtomicU64::new(0);

static mut PREVIOUS_RUN: pg_sys::ExecutorRun_hook_type = None;
static mut PREVIOUS_FINISH: pg_sys::ExecutorFinish_hook_type = None;
static mut PREVIOUS_UTILITY: pg_sys::ProcessUtility_hook_type = None;

pub(crate) fn register(preloaded: bool) {
    // SAFETY: _PG_init runs once. Hook slots are backend-local after fork.
    unsafe {
        if !preloaded && pg_sys::IsTransactionState() {
            // Loading partway through a write cannot reconstruct its stack.
            UNOBSERVED_XID.store(
                pg_sys::GetTopFullTransactionIdIfAny().value,
                Ordering::Release,
            );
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
    let prior = UNOBSERVED_XID.load(Ordering::Acquire);
    // SAFETY: Called in a transaction. Reading the full XID never assigns one.
    if prior != 0 && prior == unsafe { pg_sys::GetTopFullTransactionIdIfAny().value } {
        return Err(PgTrickleError::InvalidArgument(
            "CDC capture cannot be verified after loading pg_trickle mid-transaction. Load it before writing or refresh in a new transaction.".into()
        ));
    }
    if WRITING.load(Ordering::Acquire)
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
    if !writing || WRITING.swap(true, Ordering::AcqRel) {
        command();
        return;
    }
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            WRITING.store(false, Ordering::Release);
        }
    }
    let _restore = Restore;
    command();
}

// Extensions such as pg_duckdb and pg_ducklake invoke PostgreSQL from a
// serialized worker thread. Clear pgrx's active-thread record on entry and
// exit so passing through these hooks neither panics nor strands the main
// thread on the next FFI call (including across caught/rethrown errors).
#[pg_guard(unsafe_entry_thread)]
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

#[pg_guard(unsafe_entry_thread)]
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

#[pg_guard(unsafe_entry_thread)]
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

/// Exercise running SQL through PostgreSQL's SPI/executor hooks from a
/// serialized non-main thread, matching C/C++ extensions such as pg_duckdb.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pg_extern(schema = "pgtrickle")]
fn e2e_run_sql_off_thread(sql: &str) -> Result<i32, PgTrickleError> {
    let c_sql =
        std::ffi::CString::new(sql).map_err(|e| PgTrickleError::InvalidArgument(e.to_string()))?;

    // Claim pgrx's active thread on the backend main thread right before
    // spawning so the worker thread reliably hits the cross-thread check.
    // SAFETY: Called on the backend main thread inside a SQL function call.
    unsafe {
        let _ = pg_sys::GetCurrentTransactionIdIfAny();
    }

    let status = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            // Call PostgreSQL directly without pgrx's bindgen wrapper so the
            // first pgrx active-thread check happens inside the hooks above.
            unsafe extern "C-unwind" {
                fn SPI_connect() -> std::ffi::c_int;
                fn SPI_execute(
                    src: *const std::ffi::c_char,
                    read_only: bool,
                    tcount: std::ffi::c_long,
                ) -> std::ffi::c_int;
                fn SPI_finish() -> std::ffi::c_int;
                fn set_stack_base() -> pg_sys::pg_stack_base_t;
                fn restore_stack_base(base: pg_sys::pg_stack_base_t);
            }
            struct RestoreStack(pg_sys::pg_stack_base_t);
            impl Drop for RestoreStack {
                fn drop(&mut self) {
                    // SAFETY: Restores the backend stack base saved on entry.
                    unsafe { restore_stack_base(self.0) };
                }
            }
            // SAFETY: The backend main thread is blocked in join(), so access
            // to PostgreSQL backend state is strictly serialized.
            unsafe {
                let _restore_stack = RestoreStack(set_stack_base());
                if SPI_connect() != pg_sys::SPI_OK_CONNECT as std::ffi::c_int {
                    return Err("SPI_connect failed on worker thread".to_string());
                }
                let rc = SPI_execute(c_sql.as_ptr(), false, 0);
                let finish_rc = SPI_finish();
                if finish_rc != pg_sys::SPI_OK_FINISH as std::ffi::c_int {
                    return Err(format!("SPI_finish failed on worker thread: {finish_rc}"));
                }
                Ok(rc)
            }
        })
        .map_err(|e| PgTrickleError::InternalError(format!("failed to spawn probe thread: {e}")))?
        .join()
        .map_err(|_| PgTrickleError::InternalError("off-thread SPI probe panicked".into()))?
        .map_err(PgTrickleError::InternalError)?;

    // Verify the hook cleared pgrx's active thread on exit so the backend main
    // thread can enter pgrx FFI again without panicking.
    // SAFETY: Called on the backend main thread after the worker joined.
    unsafe {
        let _ = pg_sys::GetCurrentTransactionIdIfAny();
    }
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static STATE_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_window_observe_non_writing_does_not_mark_writing() {
        let _guard = STATE_LOCK.lock().unwrap();
        WRITING.store(false, Ordering::Release);
        observe(false, || {
            assert!(!WRITING.load(Ordering::Acquire));
        });
        assert!(!WRITING.load(Ordering::Acquire));
    }

    #[test]
    fn test_window_observe_writing_is_visible_across_threads_and_restores() {
        let _guard = STATE_LOCK.lock().unwrap();
        WRITING.store(false, Ordering::Release);
        observe(true, || {
            assert!(WRITING.load(Ordering::Acquire));
            let seen_on_worker = std::thread::spawn(|| WRITING.load(Ordering::Acquire))
                .join()
                .unwrap();
            assert!(seen_on_worker);
            observe(true, || {
                assert!(WRITING.load(Ordering::Acquire));
            });
            // Nested writing command must not clear the outer write window.
            assert!(WRITING.load(Ordering::Acquire));
        });
        assert!(!WRITING.load(Ordering::Acquire));
    }

    #[test]
    fn test_window_observe_writing_restores_on_unwind() {
        let _guard = STATE_LOCK.lock().unwrap();
        WRITING.store(false, Ordering::Release);
        let result = std::panic::catch_unwind(|| {
            observe(true, || {
                assert!(WRITING.load(Ordering::Acquire));
                panic!("simulated error");
            });
        });
        assert!(result.is_err());
        assert!(!WRITING.load(Ordering::Acquire));
    }

    #[test]
    fn test_window_unobserved_xid_is_visible_across_threads() {
        let _guard = STATE_LOCK.lock().unwrap();
        UNOBSERVED_XID.store(42, Ordering::Release);
        let seen_on_worker = std::thread::spawn(|| UNOBSERVED_XID.load(Ordering::Acquire))
            .join()
            .unwrap();
        UNOBSERVED_XID.store(0, Ordering::Release);
        assert_eq!(seen_on_worker, 42);
    }
}
