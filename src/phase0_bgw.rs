//! Test-only PostgreSQL background-worker primitive for the Phase 0 qualification.
//!
//! This module intentionally has no scheduler integration and never executes a
//! stream-table refresh. Its SQL entrypoints exist solely to drive two pgrx
//! background workers through the proposed snapshot handoff protocol.

use pgrx::bgworkers::{BackgroundWorker, BackgroundWorkerBuilder, SignalWakeFlags};
use pgrx::prelude::*;
use pgrx::{JsonB, PGRXSharedMemory, PgLwLock, pg_shmem_init};
use std::ffi::CString;
use std::time::{Duration, Instant};

const PHASE_IDLE: u8 = 0;
const PHASE_STARTING: u8 = 1;
const PHASE_DISCOVERED: u8 = 2;
const PHASE_EXPORTED: u8 = 3;
const PHASE_IMPORTED: u8 = 4;
const PHASE_PIN_PENDING: u8 = 5;
const PHASE_PIN_COMMITTED: u8 = 6;
const PHASE_COMPLETE: u8 = 7;
const PHASE_ABORTED: u8 = 8;
const PHASE_FAILED: u8 = 9;
const SNAPSHOT_CAPACITY: usize = 96;
const LSN_CAPACITY: usize = 32;
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Copy, Clone)]
pub(crate) struct Phase0BgwState {
    generation: u64,
    phase: u8,
    pause_after_discovery: bool,
    pause_before_pin_commit: bool,
    discovery_released: bool,
    pin_release: bool,
    helper_pid: i32,
    builder_pid: i32,
    snapshot_len: u8,
    snapshot: [u8; SNAPSHOT_CAPACITY],
    lsn_len: u8,
    lsn: [u8; LSN_CAPACITY],
    imported_count: i64,
    helper_registered: bool,
    builder_registered: bool,
}

impl Default for Phase0BgwState {
    fn default() -> Self {
        Self {
            generation: 0,
            phase: PHASE_IDLE,
            pause_after_discovery: false,
            pause_before_pin_commit: false,
            discovery_released: false,
            pin_release: false,
            helper_pid: 0,
            builder_pid: 0,
            snapshot_len: 0,
            snapshot: [0; SNAPSHOT_CAPACITY],
            lsn_len: 0,
            lsn: [0; LSN_CAPACITY],
            imported_count: -1,
            helper_registered: false,
            builder_registered: false,
        }
    }
}

// SAFETY: Phase0BgwState is Copy and contains only fixed-size scalar/array data.
unsafe impl PGRXSharedMemory for Phase0BgwState {}

// SAFETY: PgLwLock::new requires a static CStr name and is initialized before
// any backend calls phase0_bgw_start().
pub(crate) static PHASE0_BGW_STATE: PgLwLock<Phase0BgwState> =
    unsafe { PgLwLock::new(c"pg_trickle_phase0_bgw") };

pub(crate) fn init_shared_memory() {
    pg_shmem_init!(PHASE0_BGW_STATE);
}

fn phase_name(phase: u8) -> &'static str {
    match phase {
        PHASE_IDLE => "idle",
        PHASE_STARTING => "starting",
        PHASE_DISCOVERED => "discovered",
        PHASE_EXPORTED => "exported",
        PHASE_IMPORTED => "imported",
        PHASE_PIN_PENDING => "pin_pending",
        PHASE_PIN_COMMITTED => "pin_committed",
        PHASE_COMPLETE => "complete",
        PHASE_ABORTED => "aborted",
        PHASE_FAILED => "failed",
        _ => "unknown",
    }
}

fn text_from_bytes(bytes: &[u8], len: u8) -> String {
    String::from_utf8_lossy(&bytes[..usize::from(len)]).into_owned()
}

fn state_json(state: Phase0BgwState) -> JsonB {
    JsonB(serde_json::json!({
        "generation": state.generation,
        "phase": phase_name(state.phase),
        "helper_pid": state.helper_pid,
        "builder_pid": state.builder_pid,
        "helper_registered": state.helper_registered,
        "builder_registered": state.builder_registered,
        "snapshot": text_from_bytes(&state.snapshot, state.snapshot_len),
        "wal_boundary": text_from_bytes(&state.lsn, state.lsn_len),
        "imported_count": state.imported_count,
    }))
}

fn require_fixture() {
    let ready = Spi::get_one::<bool>(
        "SELECT to_regclass('public.phase0_bgw_source') IS NOT NULL \
           AND to_regclass('public.phase0_bgw_changes') IS NOT NULL \
           AND to_regclass('public.phase0_bgw_pin') IS NOT NULL",
    )
    .unwrap_or_else(|error| error!("phase0_bgw fixture probe failed: {error}"))
    .unwrap_or(false);
    if !ready {
        error!(
            "phase0_bgw requires the private Phase 0 fixture tables \
             phase0_bgw_source, phase0_bgw_changes, and phase0_bgw_pin"
        );
    }
}

fn database_name() -> String {
    Spi::get_one::<String>("SELECT current_database()::text")
        .unwrap_or_else(|error| error!("phase0_bgw database lookup failed: {error}"))
        .unwrap_or_else(|| error!("phase0_bgw database lookup returned NULL"))
}

fn copy_fixed<const N: usize>(value: &str, destination: &mut [u8; N]) -> u8 {
    let bytes = value.as_bytes();
    if bytes.len() >= N {
        error!(
            "phase0_bgw shared-memory value is too large: {} >= {N}",
            bytes.len()
        );
    }
    destination[..bytes.len()].copy_from_slice(bytes);
    bytes.len() as u8
}

fn mark_phase(generation: u64, phase: u8) {
    let mut state = PHASE0_BGW_STATE.exclusive();
    if state.generation == generation {
        state.phase = phase;
    }
}

fn snapshot_value() -> String {
    let state = *PHASE0_BGW_STATE.share();
    text_from_bytes(&state.snapshot, state.snapshot_len)
}

unsafe fn wake_pid(pid: i32) {
    if pid <= 0 {
        return;
    }
    // SAFETY: BackendPidGetProc returns a pointer to the PostgreSQL shared
    // PGPROC entry for this PID. Phase 0 only uses live, freshly registered
    // worker PIDs; a NULL result is a benign race with backend exit.
    let process = unsafe { pg_sys::BackendPidGetProc(pid) };
    if !process.is_null() {
        // SAFETY: process is a valid shared PGPROC returned above; procLatch is
        // the process latch PostgreSQL exposes for cross-process wakeups.
        unsafe { pg_sys::SetLatch(&raw mut (*process).procLatch) };
    }
}

fn pid_is_live(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: BackendPidGetProc only probes a PID read from synchronized
    // Phase 0 worker state; NULL is a normal backend-exit race.
    unsafe { !pg_sys::BackendPidGetProc(pid).is_null() }
}

fn wait_for_state(
    generation: u64,
    ready: impl Fn(Phase0BgwState) -> bool,
    peer_pid: impl Fn(Phase0BgwState) -> i32,
) -> bool {
    let deadline = Instant::now() + HANDOFF_TIMEOUT;
    loop {
        let state = *PHASE0_BGW_STATE.share();
        if state.generation != generation
            || state.phase == PHASE_ABORTED
            || state.phase == PHASE_FAILED
        {
            return false;
        }
        if ready(state) {
            return true;
        }
        let peer = peer_pid(state);
        if peer != 0 && !pid_is_live(peer) {
            mark_phase(generation, PHASE_ABORTED);
            return false;
        }
        if Instant::now() >= deadline {
            mark_phase(generation, PHASE_FAILED);
            return false;
        }
        if !BackgroundWorker::wait_latch(Some(Duration::from_millis(50))) {
            mark_phase(generation, PHASE_ABORTED);
            return false;
        }
    }
}

fn wait_for_phase(
    generation: u64,
    expected: &[u8],
    peer_pid: impl Fn(Phase0BgwState) -> i32,
) -> bool {
    wait_for_state(
        generation,
        |state| expected.contains(&state.phase),
        peer_pid,
    )
}

fn start_transaction_without_snapshot() {
    // SAFETY: Called only by a registered background worker before its first
    // SPI command. Deliberately avoids PushActiveSnapshot so the Builder's
    // SET TRANSACTION SNAPSHOT remains the snapshot-establishing command.
    unsafe { pg_sys::StartTransactionCommand() };
}

fn with_transaction_snapshot<T>(body: impl FnOnce() -> T) -> T {
    // SAFETY: The background worker has started a transaction. Pushing one
    // active transaction snapshot per SPI command models portal execution:
    // READ COMMITTED obtains a fresh snapshot after each prior command.
    let snapshot = unsafe { pg_sys::GetTransactionSnapshot() };
    // SAFETY: snapshot is the current transaction's valid snapshot.
    unsafe { pg_sys::PushActiveSnapshot(snapshot) };
    let result = body();
    // SAFETY: On normal return, pop the active snapshot pushed above.
    unsafe { pg_sys::PopActiveSnapshot() };
    result
}

fn import_snapshot_without_query(snapshot: &str) {
    let snapshot = CString::new(snapshot)
        .unwrap_or_else(|_| error!("phase0 snapshot contains an interior NUL"));
    // SAFETY: The Builder calls this immediately after StartTransactionCommand
    // and before any SPI query has called GetTransactionSnapshot(). ImportSnapshot
    // is PostgreSQL's implementation primitive behind SET TRANSACTION SNAPSHOT.
    unsafe { pg_sys::ImportSnapshot(snapshot.as_ptr()) };
}

fn commit_transaction_without_snapshot() {
    // SAFETY: The matching transaction was started by
    // start_transaction_without_snapshot() and completed all SPI work.
    unsafe { pg_sys::CommitTransactionCommand() };
}

#[pg_extern(schema = "pgtrickle", name = "_phase0_bgw_start")]
pub fn phase0_bgw_start(pause_after_discovery: bool, pause_before_pin_commit: bool) -> JsonB {
    require_fixture();
    let database = database_name();
    let prior = *PHASE0_BGW_STATE.share();
    if pid_is_live(prior.helper_pid) || pid_is_live(prior.builder_pid) {
        error!("phase0_bgw prototype workers from the prior generation are still active");
    }
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        let active = matches!(
            state.phase,
            PHASE_STARTING
                | PHASE_DISCOVERED
                | PHASE_EXPORTED
                | PHASE_IMPORTED
                | PHASE_PIN_PENDING
                | PHASE_PIN_COMMITTED
        );
        if active {
            drop(state);
            error!("phase0_bgw prototype is already active");
        }
        *state = Phase0BgwState {
            generation: state.generation.saturating_add(1),
            phase: PHASE_STARTING,
            pause_after_discovery,
            pause_before_pin_commit,
            ..Default::default()
        };
    }

    let helper_result = BackgroundWorkerBuilder::new("pg_trickle phase0 helper")
        .set_type("pg_trickle phase0 helper")
        .set_function("pg_trickle_phase0_helper_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_extra(&database)
        .set_restart_time(None)
        .load_dynamic()
        .map(|_| ());
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.helper_registered = helper_result.is_ok();
        if helper_result.is_err() {
            state.phase = PHASE_FAILED;
        }
    }

    if helper_result.is_err() {
        return state_json(*PHASE0_BGW_STATE.share());
    }

    let builder_result = BackgroundWorkerBuilder::new("pg_trickle phase0 builder")
        .set_type("pg_trickle phase0 builder")
        .set_function("pg_trickle_phase0_builder_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_extra(&database)
        .set_restart_time(None)
        .load_dynamic()
        .map(|_| ());
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.builder_registered = builder_result.is_ok();
        if builder_result.is_err() {
            state.phase = PHASE_FAILED;
            let helper_pid = state.helper_pid;
            // SAFETY: helper_pid is read from the synchronized worker state and
            // wake_pid verifies it before touching the PGPROC entry.
            unsafe { wake_pid(helper_pid) };
        }
    }
    state_json(*PHASE0_BGW_STATE.share())
}

#[pg_extern(schema = "pgtrickle", name = "_phase0_bgw_release_discovery")]
pub fn phase0_bgw_release_discovery() -> bool {
    let helper_pid = {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.discovery_released = true;
        state.helper_pid
    };
    // SAFETY: helper_pid is a synchronized live-worker PID probe.
    unsafe { wake_pid(helper_pid) };
    true
}

#[pg_extern(schema = "pgtrickle", name = "_phase0_bgw_release_pin")]
pub fn phase0_bgw_release_pin() -> bool {
    let helper_pid = {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.pin_release = true;
        state.helper_pid
    };
    // SAFETY: helper_pid is a synchronized live-worker PID probe.
    unsafe { wake_pid(helper_pid) };
    true
}

#[pg_extern(schema = "pgtrickle", name = "_phase0_bgw_status")]
pub fn phase0_bgw_status() -> JsonB {
    state_json(*PHASE0_BGW_STATE.share())
}

#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_phase0_helper_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);
    let database = BackgroundWorker::get_extra().to_owned();
    BackgroundWorker::connect_worker_to_spi(Some(&database), None);
    // SAFETY: PostgreSQL initializes MyProcPid before the worker entrypoint.
    let pid = unsafe { pg_sys::MyProcPid };
    let generation = {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.helper_pid = pid;
        state.generation
    };

    start_transaction_without_snapshot();
    with_transaction_snapshot(|| {
        Spi::run(
            "SELECT 'public.phase0_bgw_source'::regclass::oid, \
             'public.phase0_bgw_changes'::regclass::oid",
        )
        .unwrap_or_else(|error| error!("phase0 helper discovery failed: {error}"));
    });
    {
        let state = *PHASE0_BGW_STATE.share();
        if state.generation != generation {
            return;
        }
        if state.pause_after_discovery {
            mark_phase(generation, PHASE_DISCOVERED);
            let builder_pid = state.builder_pid;
            // SAFETY: builder PID is optional and verified by wake_pid.
            unsafe { wake_pid(builder_pid) };
        }
    }

    if !wait_for_state(
        generation,
        |state| !state.pause_after_discovery || state.discovery_released,
        |state| state.builder_pid,
    ) {
        return;
    }

    with_transaction_snapshot(|| {
        Spi::run("LOCK TABLE public.phase0_bgw_source, public.phase0_bgw_changes IN SHARE MODE")
            .unwrap_or_else(|error| error!("phase0 helper fence failed: {error}"));
    });
    let snapshot = with_transaction_snapshot(|| {
        Spi::get_one::<String>("SELECT pg_export_snapshot()")
            .unwrap_or_else(|error| error!("phase0 helper export failed: {error}"))
            .unwrap_or_else(|| error!("phase0 helper snapshot was NULL"))
    });
    let lsn = with_transaction_snapshot(|| {
        Spi::get_one::<String>("SELECT pg_current_wal_insert_lsn()::text")
            .unwrap_or_else(|error| error!("phase0 helper WAL boundary failed: {error}"))
            .unwrap_or_else(|| error!("phase0 helper WAL boundary was NULL"))
    });
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.snapshot_len = copy_fixed(&snapshot, &mut state.snapshot);
        state.lsn_len = copy_fixed(&lsn, &mut state.lsn);
        state.phase = PHASE_EXPORTED;
        let builder_pid = state.builder_pid;
        // SAFETY: builder PID is a freshly registered background worker PID.
        unsafe { wake_pid(builder_pid) };
    }

    if !wait_for_phase(generation, &[PHASE_IMPORTED], |_| 0) {
        return;
    }
    with_transaction_snapshot(|| {
        Spi::run_with_args(
            "INSERT INTO public.phase0_bgw_pin(pin_frontier) VALUES ($1::pg_lsn)",
            &[lsn.as_str().into()],
        )
        .unwrap_or_else(|error| error!("phase0 helper pin insert failed: {error}"));
    });
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.phase = PHASE_PIN_PENDING;
        let pause = state.pause_before_pin_commit;
        if pause {
            let builder_pid = state.builder_pid;
            // SAFETY: builder PID is a freshly registered worker PID.
            unsafe { wake_pid(builder_pid) };
        }
    }
    if !wait_for_state(
        generation,
        |state| !state.pause_before_pin_commit || state.pin_release,
        |state| state.builder_pid,
    ) {
        return;
    }
    commit_transaction_without_snapshot();
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        if state.generation == generation {
            state.phase = PHASE_PIN_COMMITTED;
            let builder_pid = state.builder_pid;
            // SAFETY: builder PID is a freshly registered worker PID.
            unsafe { wake_pid(builder_pid) };
        }
    }
}

#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_phase0_builder_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);
    let database = BackgroundWorker::get_extra().to_owned();
    BackgroundWorker::connect_worker_to_spi(Some(&database), None);
    BackgroundWorker::transaction(|| {
        Spi::run("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .unwrap_or_else(|error| error!("phase0 builder session isolation failed: {error}"));
    });
    // SAFETY: PostgreSQL initializes MyProcPid before the worker entrypoint.
    let pid = unsafe { pg_sys::MyProcPid };
    let generation = {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.builder_pid = pid;
        let generation = state.generation;
        let helper_pid = state.helper_pid;
        // SAFETY: helper PID is optional and wake_pid verifies it.
        unsafe { wake_pid(helper_pid) };
        generation
    };

    if !wait_for_phase(generation, &[PHASE_EXPORTED], |state| state.helper_pid) {
        return;
    }
    let snapshot = snapshot_value();
    start_transaction_without_snapshot();
    import_snapshot_without_query(&snapshot);
    with_transaction_snapshot(|| {
        Spi::run(
            "LOCK TABLE public.phase0_bgw_source, public.phase0_bgw_changes \
             IN ACCESS SHARE MODE NOWAIT",
        )
        .unwrap_or_else(|error| error!("phase0 builder handoff lock failed: {error}"));
    });
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.phase = PHASE_IMPORTED;
        let helper_pid = state.helper_pid;
        // SAFETY: helper PID is a freshly registered worker PID.
        unsafe { wake_pid(helper_pid) };
    }
    if !wait_for_phase(generation, &[PHASE_PIN_COMMITTED], |state| state.helper_pid) {
        return;
    }
    let count = with_transaction_snapshot(|| {
        Spi::get_one::<i64>("SELECT count(*) FROM public.phase0_bgw_source")
            .unwrap_or_else(|error| error!("phase0 builder scan failed: {error}"))
            .unwrap_or_else(|| error!("phase0 builder scan returned NULL"))
    });
    {
        let mut state = PHASE0_BGW_STATE.exclusive();
        state.imported_count = count;
        state.phase = PHASE_COMPLETE;
    }
    commit_transaction_without_snapshot();
}
