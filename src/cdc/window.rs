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

fn check_unobserved_xid(current_xid: impl FnOnce() -> u64) -> Result<(), PgTrickleError> {
    let prior = UNOBSERVED_XID.load(Ordering::Acquire);
    if prior != 0 && prior == current_xid() {
        return Err(PgTrickleError::InvalidArgument(
            "CDC capture cannot be verified after loading pg_trickle mid-transaction. Load it before writing or refresh in a new transaction.".into()
        ));
    }
    Ok(())
}

pub(crate) fn require_complete() -> Result<(), PgTrickleError> {
    // SAFETY: Called in a transaction. Reading the full XID never assigns one.
    check_unobserved_xid(|| unsafe { pg_sys::GetTopFullTransactionIdIfAny().value })?;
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
//
// SAFETY INVARIANT: `unsafe_entry_thread` only permits thread handover when
// access to PostgreSQL backend state is strictly serialized by the calling
// extension (for example, pg_duckdb's mutex). Concurrent execution of
// PostgreSQL backend code across threads remains unsupported, and `observe()`
// assumes properly nested invocations rather than overlapping writes.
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

// SAFETY INVARIANT: Same strict serialization requirement as `run`.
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

// SAFETY INVARIANT: Same strict serialization requirement as `run`.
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
///
/// Installs a worker-local `sigsetjmp` exception boundary (via pgrx's existing
/// `call_closure_with_sigsetjmp` C shim) and internal subtransaction so an
/// escaping PostgreSQL `ERROR` unwinds onto the worker's own frame, rolls back
/// cleanly, and restores stack-base and backend state before returning.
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

    let result = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_sql_off_thread_worker(c_sql))
        .map_err(|e| PgTrickleError::InternalError(format!("failed to spawn probe thread: {e}")))?
        .join()
        .map_err(|_| PgTrickleError::InternalError("off-thread SPI probe panicked".into()))?;

    // Verify the hook cleared pgrx's active thread on exit so the backend main
    // thread can enter pgrx FFI again without panicking.
    // SAFETY: Called on the backend main thread after the worker joined.
    unsafe {
        let _ = pg_sys::GetCurrentTransactionIdIfAny();
    }
    result
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
fn run_sql_off_thread_worker(c_sql: std::ffi::CString) -> Result<i32, PgTrickleError> {
    // Call PostgreSQL and pgrx's C sigsetjmp shim directly without pgrx's
    // bindgen wrappers so the first active-thread check happens inside the
    // executor/utility hooks above.
    unsafe extern "C-unwind" {
        fn call_closure_with_sigsetjmp(
            savemask: std::ffi::c_int,
            closure_env_ptr: *mut std::ffi::c_void,
            closure_code: unsafe extern "C-unwind" fn(
                jbuf: *mut std::ffi::c_void,
                env_ptr: *mut std::ffi::c_void,
            ) -> std::ffi::c_int,
        ) -> std::ffi::c_int;
        fn BeginInternalSubTransaction(name: *const std::ffi::c_char);
        fn ReleaseCurrentSubTransaction();
        fn RollbackAndReleaseCurrentSubTransaction();
        fn GetCurrentTransactionNestLevel() -> std::ffi::c_int;
        fn CopyErrorData() -> *mut pg_sys::ErrorData;
        fn FreeErrorData(edata: *mut pg_sys::ErrorData);
        fn FlushErrorState();
        fn unpack_sql_state(sql_state: std::ffi::c_int) -> *mut std::ffi::c_char;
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

    struct OffThreadSpiEnv {
        sql: *const std::ffi::c_char,
        prev_exception_stack: *mut pg_sys::sigjmp_buf,
        prev_error_context_stack: *mut pg_sys::ErrorContextCallback,
        prev_memctx: pg_sys::MemoryContext,
        prev_resowner: pg_sys::ResourceOwner,
        prev_cur_xact_resowner: pg_sys::ResourceOwner,
        prev_nest_level: std::ffi::c_int,
        connect_rc: std::ffi::c_int,
        spi_rc: std::ffi::c_int,
        finish_rc: std::ffi::c_int,
        sqlstate: [u8; 8],
        sqlstate_len: usize,
        message: [u8; 512],
        message_len: usize,
    }

    // Plain-old-frame callback: no Rust Drop types may be live inside this
    // function because PostgreSQL may siglongjmp out of any called PG function.
    unsafe extern "C-unwind" fn body(
        jbuf: *mut std::ffi::c_void,
        env_ptr: *mut std::ffi::c_void,
    ) -> std::ffi::c_int {
        // SAFETY: `env_ptr` points to the live `OffThreadSpiEnv` on the caller
        // frame, and access to backend globals is serialized while the main
        // thread is blocked in `join()`.
        unsafe {
            let env = env_ptr.cast::<OffThreadSpiEnv>();
            pg_sys::PG_exception_stack = jbuf.cast::<pg_sys::sigjmp_buf>();
            BeginInternalSubTransaction(std::ptr::null());

            let connect_rc = SPI_connect();
            std::ptr::write_volatile(&raw mut (*env).connect_rc, connect_rc);
            if connect_rc == pg_sys::SPI_OK_CONNECT as std::ffi::c_int {
                let spi_rc = SPI_execute((*env).sql, false, 0);
                std::ptr::write_volatile(&raw mut (*env).spi_rc, spi_rc);
                let finish_rc = SPI_finish();
                std::ptr::write_volatile(&raw mut (*env).finish_rc, finish_rc);
            }

            ReleaseCurrentSubTransaction();
            pg_sys::PG_exception_stack = (*env).prev_exception_stack;
            pg_sys::error_context_stack = (*env).prev_error_context_stack;
            pg_sys::CurrentMemoryContext = (*env).prev_memctx;
            pg_sys::CurrentResourceOwner = (*env).prev_resowner;
            0
        }
    }

    // Plain-old-frame recovery callback: keeps PG_exception_stack pointing to a
    // worker-local frame while copying ErrorData, flushing the error stack, and
    // rolling back the subtransaction. No Rust Drop types or heap allocations
    // are live here.
    unsafe extern "C-unwind" fn cleanup_body(
        jbuf: *mut std::ffi::c_void,
        env_ptr: *mut std::ffi::c_void,
    ) -> std::ffi::c_int {
        // SAFETY: `env_ptr` points to the live `OffThreadSpiEnv` on the caller
        // frame, and backend access remains serialized while the main thread waits.
        unsafe {
            let env = env_ptr.cast::<OffThreadSpiEnv>();
            pg_sys::PG_exception_stack = jbuf.cast::<pg_sys::sigjmp_buf>();
            // CopyErrorData() asserts CurrentMemoryContext != ErrorContext.
            pg_sys::CurrentMemoryContext = (*env).prev_memctx;
            let edata = CopyErrorData();
            let sqlstate_ptr = unpack_sql_state((*edata).sqlerrcode);
            if !sqlstate_ptr.is_null() {
                let bytes = std::ffi::CStr::from_ptr(sqlstate_ptr).to_bytes();
                let n = bytes.len().min((*env).sqlstate.len());
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), (*env).sqlstate.as_mut_ptr(), n);
                std::ptr::write_volatile(&raw mut (*env).sqlstate_len, n);
            }
            if !(*edata).message.is_null() {
                let bytes = std::ffi::CStr::from_ptr((*edata).message).to_bytes();
                let n = bytes.len().min((*env).message.len());
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), (*env).message.as_mut_ptr(), n);
                std::ptr::write_volatile(&raw mut (*env).message_len, n);
            }
            FreeErrorData(edata);
            FlushErrorState();
            if GetCurrentTransactionNestLevel() == (*env).prev_nest_level + 1 {
                RollbackAndReleaseCurrentSubTransaction();
            }
            0
        }
    }

    struct RestoreStack(pg_sys::pg_stack_base_t);
    impl Drop for RestoreStack {
        fn drop(&mut self) {
            // SAFETY: Restores the backend stack base saved on entry.
            unsafe { restore_stack_base(self.0) };
        }
    }

    // SAFETY: The backend main thread is blocked in join(), so access to
    // PostgreSQL backend state is strictly serialized. `RestoreStack` lives
    // outside both `call_closure_with_sigsetjmp` calls so it always runs on return.
    unsafe {
        let _restore_stack = RestoreStack(set_stack_base());
        let mut env = OffThreadSpiEnv {
            sql: c_sql.as_ptr(),
            prev_exception_stack: pg_sys::PG_exception_stack,
            prev_error_context_stack: pg_sys::error_context_stack,
            prev_memctx: pg_sys::CurrentMemoryContext,
            prev_resowner: pg_sys::CurrentResourceOwner,
            prev_cur_xact_resowner: pg_sys::CurTransactionResourceOwner,
            prev_nest_level: GetCurrentTransactionNestLevel(),
            connect_rc: 0,
            spi_rc: 0,
            finish_rc: 0,
            sqlstate: [0; 8],
            sqlstate_len: 0,
            message: [0; 512],
            message_len: 0,
        };
        let jmp = call_closure_with_sigsetjmp(0, (&raw mut env).cast::<std::ffi::c_void>(), body);
        if jmp != 0 {
            let cleanup_jmp = call_closure_with_sigsetjmp(
                0,
                (&raw mut env).cast::<std::ffi::c_void>(),
                cleanup_body,
            );
            let post_cleanup_cur_xact_resowner = pg_sys::CurTransactionResourceOwner;
            pg_sys::PG_exception_stack = env.prev_exception_stack;
            pg_sys::error_context_stack = env.prev_error_context_stack;
            pg_sys::CurrentMemoryContext = env.prev_memctx;
            pg_sys::CurrentResourceOwner = env.prev_resowner;
            if cleanup_jmp != 0
                || GetCurrentTransactionNestLevel() != env.prev_nest_level
                || post_cleanup_cur_xact_resowner != env.prev_cur_xact_resowner
            {
                // Explicit policy for unrecoverable cleanup failure: a secondary
                // ERROR during cleanup or a mismatched subtransaction/resource-owner
                // state leaves backend transaction state indeterminate, so abort
                // rather than returning to the main thread.
                std::process::abort();
            }
            let sqlstate_len = std::ptr::read_volatile(&env.sqlstate_len);
            let sqlstate = if sqlstate_len == 0 {
                "XX000".to_string()
            } else {
                String::from_utf8_lossy(&env.sqlstate[..sqlstate_len]).into_owned()
            };
            let message_len = std::ptr::read_volatile(&env.message_len);
            let message = if message_len == 0 {
                "unknown PostgreSQL error".to_string()
            } else {
                String::from_utf8_lossy(&env.message[..message_len]).into_owned()
            };
            return Err(PgTrickleError::SpiError(format!(
                "off-thread SQL error ({sqlstate}): {message}"
            )));
        }

        if GetCurrentTransactionNestLevel() != env.prev_nest_level
            || pg_sys::CurTransactionResourceOwner != env.prev_cur_xact_resowner
            || pg_sys::CurrentResourceOwner != env.prev_resowner
        {
            std::process::abort();
        }

        let connect_rc = std::ptr::read_volatile(&env.connect_rc);
        if connect_rc != pg_sys::SPI_OK_CONNECT as std::ffi::c_int {
            return Err(PgTrickleError::InternalError(format!(
                "SPI_connect failed on worker thread: {connect_rc}"
            )));
        }
        let finish_rc = std::ptr::read_volatile(&env.finish_rc);
        if finish_rc != pg_sys::SPI_OK_FINISH as std::ffi::c_int {
            return Err(PgTrickleError::InternalError(format!(
                "SPI_finish failed on worker thread: {finish_rc}"
            )));
        }
        let spi_rc = std::ptr::read_volatile(&env.spi_rc);
        if spi_rc < 0 {
            return Err(PgTrickleError::SpiError(format!(
                "SPI_execute failed on worker thread with status {spi_rc}"
            )));
        }
        Ok(spi_rc)
    }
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
            std::thread::spawn(|| {
                observe(true, || {
                    assert!(WRITING.load(Ordering::Acquire));
                });
                // Nested writing command on worker must not clear the outer write window.
                assert!(WRITING.load(Ordering::Acquire));
            })
            .join()
            .unwrap();
            assert!(WRITING.load(Ordering::Acquire));
        });
        assert!(!WRITING.load(Ordering::Acquire));
    }

    #[test]
    fn test_window_observe_nested_worker_panic_preserves_outer_writing() {
        let _guard = STATE_LOCK.lock().unwrap();
        WRITING.store(false, Ordering::Release);
        observe(true, || {
            let worker_result = std::thread::spawn(|| {
                observe(true, || {
                    assert!(WRITING.load(Ordering::Acquire));
                    panic!("simulated nested worker error");
                });
            })
            .join();
            assert!(worker_result.is_err());
            // Unwinding the nested worker observation must not clear the outer write window.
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
        UNOBSERVED_XID.store(0, Ordering::Release);
        let mut called = false;
        let when_unset = check_unobserved_xid(|| {
            called = true;
            42
        });
        assert!(when_unset.is_ok());
        assert!(!called, "must not read XID when UNOBSERVED_XID is zero");

        UNOBSERVED_XID.store(42, Ordering::Release);
        let (same_txn, next_txn, no_xid) = std::thread::spawn(|| {
            (
                check_unobserved_xid(|| 42),
                check_unobserved_xid(|| 43),
                check_unobserved_xid(|| 0),
            )
        })
        .join()
        .unwrap();
        UNOBSERVED_XID.store(0, Ordering::Release);
        let after_clear = check_unobserved_xid(|| 42);
        assert!(matches!(same_txn, Err(PgTrickleError::InvalidArgument(msg))
                if msg.contains("CDC capture cannot be verified after loading pg_trickle mid-transaction")));
        assert!(next_txn.is_ok());
        assert!(no_xid.is_ok());
        assert!(after_clear.is_ok());
    }
}
