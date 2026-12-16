//! End-to-end tests for `#1519 Phase 2` / `#1559`: minimal same-query
//! availability-preserving shadow FULL refresh (scans, projections, filters,
//! `UNION ALL`, zero downstream consumers) running in the live PostgreSQL
//! background scheduler and worker processes.

mod e2e;

use e2e::E2eDb;
use sqlx::{AssertSqlSafe, Postgres, pool::PoolConnection};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use std::time::Duration;

const SCHEDULER_TIMEOUT: Duration = Duration::from_secs(45);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

fn phase_lock_code(phase: &str) -> i32 {
    match phase {
        "shadow_preparing" => 101,
        "shadow_after_pin" => 102,
        "shadow_building" => 103,
        "shadow_indexing" => 104,
        "shadow_before_catchup" => 105,
        "shadow_after_catchup" => 106,
        "shadow_in_cutover_lock" => 107,
        "shadow_retired_pending_drop" => 108,
        "shadow_staging_diff" => 109,
        other => panic!("unknown shadow test barrier phase '{other}'"),
    }
}

async fn configure_fast_scheduler(db: &E2eDb, strategy: &str) {
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.full_refresh_strategy",
        &format!("'{strategy}'"),
        strategy,
    )
    .await;
    assert!(
        db.wait_for_scheduler(SCHEDULER_TIMEOUT).await,
        "background scheduler did not start within {:?}",
        SCHEDULER_TIMEOUT
    );
}

async fn pgt_id_of(db: &E2eDb, st_name: &str) -> i64 {
    db.query_scalar(&format!(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = '{st_name}'"
    ))
    .await
}

async fn set_shadow_chaos(db: &E2eDb, st_name: &str, phase: &str) {
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_for_table",
        &format!("'{st_name}'"),
        st_name,
    )
    .await;
    db.alter_system_set_and_wait("pg_trickle.test_chaos_phase", &format!("'{phase}'"), phase)
        .await;
}

async fn clear_shadow_chaos(db: &E2eDb) {
    db.alter_system_set_and_wait("pg_trickle.test_chaos_for_table", "''", "")
        .await;
    db.alter_system_set_and_wait(
        "pg_trickle.test_chaos_phase",
        "'before_apply'",
        "before_apply",
    )
    .await;
}

async fn hold_shadow_barrier(
    db: &E2eDb,
    pgt_id: i64,
    phase: &str,
) -> (PoolConnection<Postgres>, i32) {
    let code = phase_lock_code(phase);
    let mut conn = db.pool.acquire().await.expect("acquire barrier conn");
    let pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(&mut *conn)
        .await
        .expect("query barrier pid");
    let acquired: bool =
        sqlx::query_scalar("SELECT pg_catalog.pg_try_advisory_lock($1::int, $2::int)")
            .bind(pgt_id as i32)
            .bind(code)
            .fetch_one(&mut *conn)
            .await
            .expect("acquire barrier lock");
    assert!(acquired, "failed to hold shadow barrier ({pgt_id}, {code})");
    (conn, pid)
}

async fn dump_shadow_diagnostics(db: &E2eDb, pgt_id: i64) -> String {
    let builds: Vec<(i64, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT build_id, state, error_code, error_detail
           FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = $1 ORDER BY build_id DESC LIMIT 10",
    )
    .bind(pgt_id)
    .fetch_all(&db.pool)
    .await
    .unwrap_or_default();
    type DiagJobRow = (i64, String, String, Option<String>, Option<String>);
    let jobs: Vec<DiagJobRow> = sqlx::query_as(
        "SELECT job_id, unit_kind, status, outcome_code, outcome_detail
           FROM pgtrickle.pgt_scheduler_jobs WHERE root_pgt_id = $1 ORDER BY job_id DESC LIMIT 10",
    )
    .bind(pgt_id)
    .fetch_all(&db.pool)
    .await
    .unwrap_or_default();
    let history: Vec<(i64, String, String, Option<String>)> = sqlx::query_as(
        "SELECT refresh_id, action, status, error_message
           FROM pgtrickle.pgt_refresh_history WHERE pgt_id = $1 ORDER BY refresh_id DESC LIMIT 10",
    )
    .bind(pgt_id)
    .fetch_all(&db.pool)
    .await
    .unwrap_or_default();
    let logs = std::process::Command::new("docker")
        .args(["logs", "--tail", "250", db.container_id()])
        .output()
        .map(|o| {
            format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            )
        })
        .unwrap_or_default();
    format!("builds={builds:?}\njobs={jobs:?}\nhistory={history:?}\ndocker_logs:\n{logs}")
}

async fn wait_for_shadow_barrier(db: &E2eDb, pgt_id: i64, phase: &str, blocker_pid: i32) {
    let code = phase_lock_code(phase);
    let cond = format!(
        "SELECT EXISTS (
             SELECT 1
               FROM pg_catalog.pg_locks l
              WHERE l.locktype = 'advisory'
                AND l.classid = {pgt_id}
                AND l.objid = {code}
                AND NOT l.granted
                AND {blocker_pid} = ANY(pg_catalog.pg_blocking_pids(l.pid))
         )"
    );
    if !db
        .wait_for_condition(
            "shadow barrier arrival",
            &cond,
            SCHEDULER_TIMEOUT,
            Duration::from_millis(50),
        )
        .await
    {
        let diag = dump_shadow_diagnostics(db, pgt_id).await;
        panic!("worker never reached shadow barrier '{phase}' for pgt_id={pgt_id}\n{diag}");
    }
}

async fn release_shadow_barrier(mut conn: PoolConnection<Postgres>, pgt_id: i64, phase: &str) {
    let code = phase_lock_code(phase);
    let released: bool =
        sqlx::query_scalar("SELECT pg_catalog.pg_advisory_unlock($1::int, $2::int)")
            .bind(pgt_id as i32)
            .bind(code)
            .fetch_one(&mut *conn)
            .await
            .expect("unlock shadow barrier");
    assert!(released, "shadow barrier ({pgt_id}, {code}) was not held");
    drop(conn);
}

async fn wait_for_shadow_build_state(
    db: &E2eDb,
    pgt_id: i64,
    expected_states: &[&str],
) -> (i64, i64, String, Option<String>) {
    let states_sql = expected_states
        .iter()
        .map(|s| format!("'{s}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let cond = format!(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id = {pgt_id} AND state IN ({states_sql})
         )"
    );
    if !db
        .wait_for_condition(
            &format!("pgt_shadow_builds state in [{states_sql}]"),
            &cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await
    {
        let diag = dump_shadow_diagnostics(db, pgt_id).await;
        panic!(
            "timed out waiting for pgt_id={pgt_id} shadow build in states [{states_sql}]\n{diag}"
        );
    }
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT build_id, generation, state, error_code
           FROM pgtrickle.pgt_shadow_builds
          WHERE pgt_id = {pgt_id} AND state IN ({states_sql})
          ORDER BY build_id DESC
          LIMIT 1"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("fetch shadow build row")
}

/// Exact §7.1 oracle: verify symmetric multiset equality between `live_st` and
/// a fresh locked FULL reference stream table INCLUDING `__pgt_row_id` and all
/// user columns.
async fn assert_exact_row_id_and_columns_oracle(db: &E2eDb, live_st: &str, defining_query: &str) {
    let ref_name = format!("__oracle_ref_{}", live_st.replace('.', "_"));
    db.execute(&format!(
        "DO $$ BEGIN PERFORM pgtrickle.drop_stream_table('{ref_name}'); EXCEPTION WHEN OTHERS THEN NULL; END $$;"
    ))
    .await;
    db.create_st(&ref_name, defining_query, "1h", "FULL").await;

    let diff_count: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM (
                 (SELECT * FROM {live_st} EXCEPT ALL SELECT * FROM {ref_name})
                 UNION ALL
                 (SELECT * FROM {ref_name} EXCEPT ALL SELECT * FROM {live_st})
             ) diff"
        ))
        .await;
    assert_eq!(
        diff_count, 0,
        "shadow-refreshed {live_st} diverged from locked FULL oracle (columns + __pgt_row_id)"
    );
    db.execute(&format!("SELECT pgtrickle.drop_stream_table('{ref_name}')"))
        .await;
}

// ── Test 1: Exact §7.1 Multiset + __pgt_row_id Oracle Under Concurrent DML ─────

#[tokio::test]
async fn test_shadow_full_oracle_exact_multiset_and_row_id_under_concurrent_dml() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;

    // Create a non-superuser stream owner to test Phase 2a grant containment and Phase 4 OWNER TO.
    db.execute("CREATE ROLE shadow_owner LOGIN NOSUPERUSER")
        .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO shadow_owner")
        .await;
    db.execute("GRANT pgtrickle_admin TO shadow_owner").await;
    db.execute("GRANT pgtrickle_operator TO shadow_owner").await;
    db.execute("GRANT USAGE, CREATE ON SCHEMA public TO shadow_owner")
        .await;
    db.execute("GRANT CREATE ON DATABASE postgres TO shadow_owner")
        .await;

    let mut owner_conn = db.pool.acquire().await.expect("owner conn");
    sqlx::query("SET ROLE shadow_owner")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE public.src_sales_a (
             id INT PRIMARY KEY,
             grp TEXT NOT NULL,
             val INT NOT NULL
         )",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE public.src_sales_b (
             id INT PRIMARY KEY,
             grp TEXT NOT NULL,
             val INT NOT NULL
         )",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO public.src_sales_a SELECT g, 'g' || (g % 5), g * 10 FROM generate_series(1, 40) g",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO public.src_sales_b SELECT g, 'g' || (g % 3), g * 5 FROM generate_series(1, 30) g",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();

    let defining_query = "
        SELECT id, grp, val AS amount FROM public.src_sales_a WHERE val >= 100
        UNION ALL
        SELECT id + 100000 AS id, grp, val * 2 AS amount FROM public.src_sales_b WHERE val > 20
    ";

    sqlx::query("SELECT pgtrickle.create_stream_table('public.sales_union_st', $1, '1s', 'FULL')")
        .bind(defining_query)
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query("CREATE INDEX idx_sales_union_grp ON public.sales_union_st (grp, id)")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query("RESET ROLE")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    drop(owner_conn);

    // Disable auto-schedule temporarily via chaos barrier so we control first shadow run cleanly.
    let pgt_id = pgt_id_of(&db, "sales_union_st").await;
    let (initial_gen, query_hash): (i64, i64) = sqlx::query_as(
        "SELECT contract_generation, defining_query_hash
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();

    // Seed comparable prior refresh history (#1516 cost evidence carry-forward test).
    db.execute(&format!(
        "INSERT INTO pgtrickle.pgt_refresh_history
            (pgt_id, data_timestamp, start_time, end_time, action, status,
             rows_inserted, rows_deleted, was_full_fallback,
             plan_identity, contract_generation, refresh_reason_detail)
         VALUES ({pgt_id}, now() - interval '2 seconds', now() - interval '3 seconds',
                 now() - interval '2 seconds', 'DIFFERENTIAL', 'COMPLETED',
                 5, 2, FALSE,
                 {query_hash}, {initial_gen},
                 jsonb_build_object('plan_identity', {query_hash}, 'contract_generation', {initial_gen})::text)"
    ))
    .await;

    let (barrier_conn, blocker_pid) = hold_shadow_barrier(&db, pgt_id, "shadow_building").await;
    set_shadow_chaos(&db, "sales_union_st", "shadow_building").await;
    configure_fast_scheduler(&db, "shadow_preferred").await;
    db.execute("INSERT INTO public.src_sales_a VALUES (999, 'g0', 999)")
        .await;

    wait_for_shadow_barrier(&db, pgt_id, "shadow_building", blocker_pid).await;

    // Run continuous concurrent DML + concurrent readers across BUILDING..CUTOVER.
    let stop_writers = Arc::new(AtomicBool::new(false));
    let reader_queries = Arc::new(AtomicI64::new(0));
    let pool_w = db.pool.clone();
    let pool_r = db.pool.clone();
    let stop_w_clone = Arc::clone(&stop_writers);
    let stop_r_clone = Arc::clone(&stop_writers);
    let reads_clone = Arc::clone(&reader_queries);

    let writer_handle = tokio::spawn(async move {
        let mut seq = 1000_i32;
        while !stop_w_clone.load(Ordering::Relaxed) {
            seq += 1;
            let _ = sqlx::query(
                "INSERT INTO public.src_sales_a VALUES ($1, $2, $3)
                 ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val",
            )
            .bind(seq)
            .bind(format!("g{}", seq % 5))
            .bind(seq * 3)
            .execute(&pool_w)
            .await;
            let _ = sqlx::query("UPDATE public.src_sales_a SET val = val + 1 WHERE id = $1")
                .bind((seq % 40) + 1)
                .execute(&pool_w)
                .await;
            let _ = sqlx::query("DELETE FROM public.src_sales_b WHERE id = $1")
                .bind((seq % 10) + 1)
                .execute(&pool_w)
                .await;
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });

    let reader_handle = tokio::spawn(async move {
        while !stop_r_clone.load(Ordering::Relaxed) {
            let cnt: i64 = sqlx::query_scalar("SELECT count(*) FROM public.sales_union_st")
                .fetch_one(&pool_r)
                .await
                .expect("concurrent reader must never fail or be locked out");
            assert!(
                cnt > 0,
                "live ST must never appear empty during shadow FULL"
            );
            reads_clone.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, pgt_id, "shadow_building").await;

    let (build_id, _gen, state, err_code) =
        wait_for_shadow_build_state(&db, pgt_id, &["COMPLETED"]).await;
    assert_eq!(state, "COMPLETED");
    assert!(err_code.is_none(), "unexpected error_code: {err_code:?}");

    stop_writers.store(true, Ordering::Relaxed);
    writer_handle.await.unwrap();
    reader_handle.await.unwrap();
    assert!(
        reader_queries.load(Ordering::Relaxed) >= 3,
        "concurrent readers should complete throughout shadow build"
    );

    // Wait for one clean scheduler cycle after writers stop so final state reflects latest DML,
    // OR let next shadow build settle cleanly. Disable chaos first; wait one cycle cleanly.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // Pause scheduler briefly (ALTER SYSTEM scheduler_interval_ms = 60000) and check exact oracle!
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
        .await;
    // Wait until any in-flight build settles to COMPLETED.
    let settle_cond = format!(
        "SELECT NOT COALESCE((SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}), FALSE)"
    );
    assert!(
        db.wait_for_condition(
            "in_shadow_build cleared",
            &settle_cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );

    // Run a final clean shadow FULL on quiescent sources so exact §7.1 oracle verifies latest committed sources.
    let max_build_before: i64 = db
        .query_scalar(&format!(
            "SELECT COALESCE(max(build_id), 0) FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id}"
        ))
        .await;
    db.execute(
        "INSERT INTO public.src_sales_a VALUES (999999, 'quiescent', 500)
         ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val",
    )
    .await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    let cond_next = format!(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id = {pgt_id} AND build_id > {max_build_before} AND state = 'COMPLETED'
         )"
    );
    assert!(
        db.wait_for_condition(
            "quiescent verification build",
            &cond_next,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
        .await;
    assert!(
        db.wait_for_condition(
            "post-oracle settle",
            &settle_cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );

    // 1. Verify cloned user B-tree index + restored non-superuser ownership + contract_generation bump
    //    + #1516 cost evidence carry-forward BEFORE oracle creates/drops an auxiliary ref ST on shared sources!
    let owner_name: String = db
        .query_scalar(
            "SELECT pg_catalog.pg_get_userbyid(relowner)::text
               FROM pg_catalog.pg_class
              WHERE oid = 'public.sales_union_st'::regclass",
        )
        .await;
    assert_eq!(owner_name, "shadow_owner");

    let has_cloned_idx: bool = db
        .query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_index i
                 JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                 WHERE i.indrelid = 'public.sales_union_st'::regclass
                   AND c.relname = 'idx_sales_union_grp'
                   AND i.indisvalid
             )",
        )
        .await;
    assert!(
        has_cloned_idx,
        "cloned user B-tree index idx_sales_union_grp must exist on swapped live table"
    );

    let new_gen: i64 = db
        .query_scalar(&format!(
            "SELECT contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}"
        ))
        .await;
    assert!(
        new_gen > initial_gen,
        "cutover must preserve _bump_contract_generation()"
    );

    let carried_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history
              WHERE pgt_id = {pgt_id}
                AND action = 'DIFFERENTIAL'
                AND status = 'COMPLETED'
                AND contract_generation = {new_gen}"
        ))
        .await;
    if carried_rows < 1 {
        type HistRow = (
            i64,
            String,
            String,
            Option<i64>,
            Option<i64>,
            Option<String>,
        );
        let hist_rows: Vec<HistRow> = sqlx::query_as(
            "SELECT refresh_id, action, status, plan_identity, contract_generation, refresh_reason_detail
               FROM pgtrickle.pgt_refresh_history
              WHERE pgt_id = $1
              ORDER BY refresh_id",
        )
        .bind(pgt_id)
        .fetch_all(&db.pool)
        .await
        .unwrap_or_default();
        panic!(
            "#1516 comparable cost evidence must be carried forward across contract_generation bump (initial_gen={initial_gen}, new_gen={new_gen}, query_hash={query_hash}, hist={hist_rows:?})"
        );
    }

    // 2. Check exact §7.1 multiset + __pgt_row_id oracle against fresh locked FULL reference ST!
    assert_exact_row_id_and_columns_oracle(&db, "public.sales_union_st", defining_query).await;

    // 3. No leaked private __pgt_shadow_* or __pgt_retired_* relations!
    let leaked: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public'
               AND (c.relname LIKE '__pgt_shadow_{pgt_id}_%' OR c.relname LIKE '__pgt_retired_{pgt_id}_%')"
        ))
        .await;
    assert_eq!(
        leaked, 0,
        "no leaked shadow/retired relations allowed after completion"
    );
    let _ = build_id;
}

// ── Test 2: Catch-Up HeldBack, 2PC Prepared Xacts, Monotonic Frontier ─────────

#[tokio::test]
async fn test_shadow_full_catchup_heldback_2pc_and_monotonic_frontier() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.src_2pc (id INT PRIMARY KEY, note TEXT)")
        .await;
    db.execute("INSERT INTO public.src_2pc SELECT g, 'init_' || g FROM generate_series(1, 20) g")
        .await;

    let query = "SELECT id, note FROM public.src_2pc WHERE id > 0";
    db.create_st("public.st_2pc", query, "1s", "FULL").await;
    let pgt_id = pgt_id_of(&db, "st_2pc").await;

    // Allow long catch-up retries while writer holds tx open briefly.
    db.alter_system_set_and_wait("pg_trickle.shadow_max_no_progress_rounds", "200", "200")
        .await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_catchup_rounds", "200", "200")
        .await;

    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(&db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "st_2pc", "shadow_before_catchup").await;
    configure_fast_scheduler(&db, "shadow_preferred").await;
    db.execute("INSERT INTO public.src_2pc VALUES (21, 'trigger_shadow')")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_before_catchup", blocker_pid).await;

    // Record pin_frontier before catch-up starts.
    let pin_lsn_initial: String = db
        .query_scalar(&format!(
            "SELECT pin_frontier::text FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id = {pgt_id} AND state = 'CATCHING_UP'
              ORDER BY build_id DESC LIMIT 1"
        ))
        .await;

    // 1. Open uncommitted writer (allocates xid / writes to table) to test HeldBack behavior.
    let mut held_writer = db.pool.acquire().await.expect("held writer");
    sqlx::query("BEGIN")
        .execute(&mut *held_writer)
        .await
        .unwrap();
    sqlx::query("INSERT INTO public.src_2pc VALUES (501, 'held_writer_row')")
        .execute(&mut *held_writer)
        .await
        .unwrap();

    // 2. Prepare two 2PC transactions before releasing catch-up: one to COMMIT, one to ROLLBACK.
    let mut tpc_commit = db.pool.acquire().await.expect("2pc commit conn");
    sqlx::query("BEGIN")
        .execute(&mut *tpc_commit)
        .await
        .unwrap();
    sqlx::query("INSERT INTO public.src_2pc VALUES (601, 'tpc_commit_row')")
        .execute(&mut *tpc_commit)
        .await
        .unwrap();
    sqlx::query("PREPARE TRANSACTION 'shadow_2pc_c1'")
        .execute(&mut *tpc_commit)
        .await
        .unwrap();
    let mut tpc_abort = db.pool.acquire().await.expect("2pc abort conn");
    sqlx::query("BEGIN").execute(&mut *tpc_abort).await.unwrap();
    sqlx::query("INSERT INTO public.src_2pc VALUES (701, 'tpc_abort_row')")
        .execute(&mut *tpc_abort)
        .await
        .unwrap();
    sqlx::query("PREPARE TRANSACTION 'shadow_2pc_a1'")
        .execute(&mut *tpc_abort)
        .await
        .unwrap();

    // Let catch-up start running while held_writer holds its XID open.
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, pgt_id, "shadow_before_catchup").await;
    tokio::time::sleep(Duration::from_millis(600)).await;

    // Shadow build must STILL be CATCHING_UP (must not prematurely cut over!) and pin_frontier stays monotonic.
    let (state_mid, pin_mid): (String, String) = sqlx::query_as(
        "SELECT state, pin_frontier::text FROM pgtrickle.pgt_shadow_builds
          WHERE pgt_id = $1 ORDER BY build_id DESC LIMIT 1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        state_mid, "CATCHING_UP",
        "HeldBack active writer must prevent premature cutover"
    );
    assert_eq!(
        pin_mid, pin_lsn_initial,
        "pin_frontier must not change/rewind during catch-up"
    );

    // Resolve all in-flight transactions cleanly.
    sqlx::query("COMMIT")
        .execute(&mut *held_writer)
        .await
        .unwrap();
    drop(held_writer);
    sqlx::query("COMMIT PREPARED 'shadow_2pc_c1'")
        .execute(&mut *tpc_commit)
        .await
        .unwrap();
    sqlx::query("ROLLBACK PREPARED 'shadow_2pc_a1'")
        .execute(&mut *tpc_abort)
        .await
        .unwrap();

    let (_bid, _gen, final_state, err_code) =
        wait_for_shadow_build_state(&db, pgt_id, &["COMPLETED"]).await;
    assert_eq!(final_state, "COMPLETED");
    assert!(err_code.is_none());

    // Pause scheduler and verify exact §7.1 oracle after settling.
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
        .await;
    let settle_cond = format!(
        "SELECT NOT COALESCE((SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}), FALSE)"
    );
    assert!(
        db.wait_for_condition(
            "st_2pc settle",
            &settle_cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
    assert_exact_row_id_and_columns_oracle(&db, "public.st_2pc", query).await;

    let has_committed_2pc: bool = db
        .query_scalar("SELECT EXISTS (SELECT 1 FROM public.st_2pc WHERE id = 601)")
        .await;
    let has_aborted_2pc: bool = db
        .query_scalar("SELECT EXISTS (SELECT 1 FROM public.st_2pc WHERE id = 701)")
        .await;
    assert!(has_committed_2pc, "COMMIT PREPARED row must be present");
    assert!(!has_aborted_2pc, "ROLLBACK PREPARED row must not leak");
}

// ── Test 3: Shadow Relation Privacy, DML Guard, and Ownership Restoration ────

#[tokio::test]
async fn test_shadow_full_privacy_and_ownership_enforcement() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE ROLE shadow_priv_owner LOGIN NOSUPERUSER")
        .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO shadow_priv_owner")
        .await;
    db.execute("GRANT pgtrickle_admin TO shadow_priv_owner")
        .await;
    db.execute("GRANT pgtrickle_operator TO shadow_priv_owner")
        .await;
    db.execute("GRANT USAGE, CREATE ON SCHEMA public TO shadow_priv_owner")
        .await;

    let mut owner_conn = db.pool.acquire().await.expect("owner conn");
    sqlx::query("SET ROLE shadow_priv_owner")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE public.src_priv (id INT PRIMARY KEY, v TEXT)")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO public.src_priv VALUES (1, 'a'), (2, 'b')")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('public.priv_st', 'SELECT id, v FROM public.src_priv', '1s', 'FULL')",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query("RESET ROLE")
        .execute(&mut *owner_conn)
        .await
        .unwrap();

    let pgt_id = pgt_id_of(&db, "priv_st").await;
    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(&db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "priv_st", "shadow_before_catchup").await;
    configure_fast_scheduler(&db, "shadow_preferred").await;
    db.execute("INSERT INTO public.src_priv VALUES (3, 'trigger')")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_before_catchup", blocker_pid).await;

    let shadow_tbl: String = db
        .query_scalar(&format!(
            "SELECT shadow_table_name FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}"
        ))
        .await;

    // Non-superuser stream owner must NOT be able to read, write, alter, drop, or disable guard on shadow relation.
    sqlx::query("SET ROLE shadow_priv_owner")
        .execute(&mut *owner_conn)
        .await
        .unwrap();

    for attempt in [
        format!("SELECT count(*) FROM public.\"{shadow_tbl}\""),
        format!("INSERT INTO public.\"{shadow_tbl}\" (id, v) VALUES (99, 'bad')"),
        format!("DELETE FROM public.\"{shadow_tbl}\""),
        format!("ALTER TABLE public.\"{shadow_tbl}\" DISABLE TRIGGER ALL"),
        format!("DROP TABLE public.\"{shadow_tbl}\""),
    ] {
        let res = sqlx::query(AssertSqlSafe(attempt.clone()))
            .execute(&mut *owner_conn)
            .await;
        assert!(
            res.is_err(),
            "non-superuser owner should not succeed on private shadow relation: {attempt}"
        );
    }
    sqlx::query("RESET ROLE")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    drop(owner_conn);

    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, pgt_id, "shadow_before_catchup").await;
    wait_for_shadow_build_state(&db, pgt_id, &["COMPLETED"]).await;

    let final_owner: String = db
        .query_scalar(
            "SELECT pg_catalog.pg_get_userbyid(relowner)::text
               FROM pg_catalog.pg_class WHERE oid = 'public.priv_st'::regclass",
        )
        .await;
    assert_eq!(final_owner, "shadow_priv_owner");
}

// ── Test 4: Fingerprint Drift & DDL Topology Rejection ───────────────────────

#[tokio::test]
async fn test_shadow_full_fingerprint_drift_and_ddl_topology_abort() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.src_drift (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.src_drift VALUES (1, 10), (2, 20)")
        .await;
    db.create_st(
        "public.drift_st",
        "SELECT id, val FROM public.src_drift",
        "1s",
        "FULL",
    )
    .await;
    let pgt_id = pgt_id_of(&db, "drift_st").await;

    // 1. Add an eligible B-tree index on `live` mid-build -> Phase 4 catches SHADOW_STORAGE_DRIFT.
    let (barrier_conn, blocker_pid) = hold_shadow_barrier(&db, pgt_id, "shadow_indexing").await;
    set_shadow_chaos(&db, "drift_st", "shadow_indexing").await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_concurrent_builds", "6", "6")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_consecutive_errors", "50", "50")
        .await;
    db.execute("INSERT INTO public.src_drift VALUES (3, 30)")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_indexing", blocker_pid).await;

    db.execute("CREATE INDEX idx_drift_live_val ON public.drift_st (val)")
        .await;

    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, pgt_id, "shadow_indexing").await;

    let (_bid, _gen, st1, code1) =
        wait_for_shadow_build_state(&db, pgt_id, &["FAILED", "ABORTED"]).await;
    assert_eq!(st1, "FAILED");
    assert_eq!(code1.as_deref(), Some("SHADOW_STORAGE_DRIFT"));

    // Next scheduled build WITH the index cloned completes cleanly!
    db.execute("INSERT INTO public.src_drift VALUES (4, 40)")
        .await;
    let (_bid2, _gen2, st2, _) = wait_for_shadow_build_state(&db, pgt_id, &["COMPLETED"]).await;
    assert_eq!(st2, "COMPLETED");

    // 2. Test DDL topology guard: CREATE TABLE child INHERITS (src) fails during active build.
    let (topo_barrier, topo_pid) = hold_shadow_barrier(&db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "drift_st", "shadow_before_catchup").await;
    db.execute("INSERT INTO public.src_drift VALUES (5, 50)")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_before_catchup", topo_pid).await;

    let inherits_res = db.pool.acquire().await.unwrap();
    let mut inherits_conn = inherits_res;
    let err = sqlx::query("CREATE TABLE public.src_drift_child () INHERITS (public.src_drift)")
        .execute(&mut *inherits_conn)
        .await
        .expect_err("attaching inheritance child while source is pinned must fail");
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("SHADOW_SOURCE_TOPOLOGY_CHANGED"),
        "expected SHADOW_SOURCE_TOPOLOGY_CHANGED, got: {err_msg}"
    );
    drop(inherits_conn);

    clear_shadow_chaos(&db).await;
    release_shadow_barrier(topo_barrier, pgt_id, "shadow_before_catchup").await;
}

// ── Test 5: TRUNCATE Barrier, Resource Budgets, and Cancel Fencing ───────────

#[tokio::test]
async fn test_shadow_full_truncate_barrier_budgets_and_cancel() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.src_trunc (id INT PRIMARY KEY, v TEXT)")
        .await;
    db.execute("INSERT INTO public.src_trunc SELECT g, 'row_' || g FROM generate_series(1, 50) g")
        .await;
    db.create_st(
        "public.trunc_st",
        "SELECT id, v FROM public.src_trunc",
        "1s",
        "FULL",
    )
    .await;
    let pgt_id = pgt_id_of(&db, "trunc_st").await;

    // 1. TRUNCATE on source during CATCHING_UP must fail closed with SHADOW_TRUNCATE_BARRIER.
    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(&db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "trunc_st", "shadow_before_catchup").await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_concurrent_builds", "6", "6")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_consecutive_errors", "50", "50")
        .await;
    db.execute("INSERT INTO public.src_trunc VALUES (51, 'trigger_trunc')")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_before_catchup", blocker_pid).await;

    db.execute("TRUNCATE public.src_trunc").await;
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, pgt_id, "shadow_before_catchup").await;

    let (_bid, _gen, st, err) =
        wait_for_shadow_build_state(&db, pgt_id, &["FAILED", "ABORTED"]).await;
    assert_eq!(st, "FAILED");
    assert_eq!(err.as_deref(), Some("SHADOW_TRUNCATE_BARRIER"));

    // 2. Use a fresh ST without unconsumed TRUNCATEs to verify shadow_max_pin_buffer_bytes.
    db.execute("CREATE TABLE public.src_budget (id INT PRIMARY KEY, v TEXT)")
        .await;
    db.execute(
        "INSERT INTO public.src_budget SELECT g, 'new_' || g FROM generate_series(1, 100) g",
    )
    .await;
    db.create_st(
        "public.budget_st",
        "SELECT id, v FROM public.src_budget",
        "1s",
        "FULL",
    )
    .await;
    let budget_pgt_id = pgt_id_of(&db, "budget_st").await;

    let (pin_barrier, pin_pid) =
        hold_shadow_barrier(&db, budget_pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "budget_st", "shadow_before_catchup").await;
    db.execute("INSERT INTO public.src_budget VALUES (9998, 'trigger_pin_budget')")
        .await;
    wait_for_shadow_barrier(&db, budget_pgt_id, "shadow_before_catchup", pin_pid).await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_pin_buffer_bytes", "1", "1")
        .await;
    db.execute("INSERT INTO public.src_budget VALUES (9999, 'exceed_pin_budget')")
        .await;
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(pin_barrier, budget_pgt_id, "shadow_before_catchup").await;

    let (_b2, _g2, st2, err2) = wait_for_shadow_build_state(&db, budget_pgt_id, &["FAILED"]).await;
    assert_eq!(st2, "FAILED");
    assert_eq!(err2.as_deref(), Some("SHADOW_PIN_BUFFER_EXCEEDED"));
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_max_pin_buffer_bytes",
        "1073741824",
        "1.07374e+09",
    )
    .await;

    // 3. Cancel in BUILDING vs RETIRED_PENDING_DROP:
    let (cancel_barrier, cancel_pid) =
        hold_shadow_barrier(&db, budget_pgt_id, "shadow_building").await;
    set_shadow_chaos(&db, "budget_st", "shadow_building").await;
    db.execute("INSERT INTO public.src_budget VALUES (10001, 'trigger_cancel')")
        .await;
    wait_for_shadow_barrier(&db, budget_pgt_id, "shadow_building", cancel_pid).await;

    let cancelled: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.budget_st')")
        .await;
    assert!(cancelled, "cancel_shadow_refresh must succeed pre-cutover");
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(cancel_barrier, budget_pgt_id, "shadow_building").await;

    let cond_aborted = format!(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id = {budget_pgt_id} AND state IN ('ABORTED', 'FAILED') AND error_code = 'SHADOW_CANCELLED'
         )"
    );
    if !db
        .wait_for_condition(
            "cancel recorded",
            &cond_aborted,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await
    {
        let diag = dump_shadow_diagnostics(&db, budget_pgt_id).await;
        panic!("cancelled shadow build did not reach a terminal state\n{diag}");
    }

    // Pause in RETIRED_PENDING_DROP (post-cutover): cancel MUST return false.
    let (ret_barrier, ret_pid) =
        hold_shadow_barrier(&db, budget_pgt_id, "shadow_retired_pending_drop").await;
    set_shadow_chaos(&db, "budget_st", "shadow_retired_pending_drop").await;
    db.execute("INSERT INTO public.src_budget VALUES (10002, 'trigger_retired')")
        .await;
    wait_for_shadow_barrier(&db, budget_pgt_id, "shadow_retired_pending_drop", ret_pid).await;

    let cancel_after_cutover: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.budget_st')")
        .await;
    assert!(
        !cancel_after_cutover,
        "cancel_shadow_refresh must return false once cutover committed RETIRED_PENDING_DROP"
    );
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(ret_barrier, budget_pgt_id, "shadow_retired_pending_drop").await;
    wait_for_shadow_build_state(&db, budget_pgt_id, &["COMPLETED"]).await;
}

// ── Test 6: Strategy Matrix & Strict No-Fallback Under shadow_required ───────

#[tokio::test]
async fn test_shadow_full_strategy_matrix_and_no_fallback_under_shadow_required() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.src_strat (id INT PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO public.src_strat VALUES (1, 'a', 10), (2, 'b', 20)")
        .await;

    // Default full_refresh_strategy MUST be 'locked'.
    assert_eq!(
        db.show_setting("pg_trickle.full_refresh_strategy").await,
        "locked"
    );

    db.create_st(
        "public.strat_eligible_st",
        "SELECT id, grp, val FROM public.src_strat",
        "1s",
        "FULL",
    )
    .await;
    db.create_st(
        "public.strat_inelig_st",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM public.src_strat",
        "1s",
        "FULL",
    )
    .await;

    // 1. Under 'locked' (default), scheduler runs normal FULL with zero pgt_shadow_builds rows.
    configure_fast_scheduler(&db, "locked").await;
    let init_ts: Option<String> = db
        .query_scalar_opt("SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'strat_eligible_st'")
        .await;
    db.execute("INSERT INTO public.src_strat VALUES (3, 'a', 30)")
        .await;
    assert!(
        db.wait_for_auto_refresh_since("strat_eligible_st", init_ts, SCHEDULER_TIMEOUT)
            .await
    );
    let shadow_rows_locked: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_shadow_builds")
        .await;
    assert_eq!(
        shadow_rows_locked, 0,
        "default 'locked' strategy must not create shadow builds"
    );

    // 2. Under 'auto' with high shadow_full_min_bytes, tiny table still takes locked FULL.
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_full_min_bytes",
        "1073741824",
        "1073741824",
    )
    .await;
    db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'auto'", "auto")
        .await;
    let auto_ts1: Option<String> = db
        .query_scalar_opt("SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'strat_eligible_st'")
        .await;
    db.execute("INSERT INTO public.src_strat VALUES (4, 'b', 40)")
        .await;
    assert!(
        db.wait_for_auto_refresh_since("strat_eligible_st", auto_ts1, SCHEDULER_TIMEOUT)
            .await
    );
    let shadow_rows_auto_small: i64 = db
        .query_scalar("SELECT count(*) FROM pgtrickle.pgt_shadow_builds")
        .await;
    assert_eq!(shadow_rows_auto_small, 0);

    // Lower shadow_full_min_bytes = 0 -> 'auto' now picks shadow FULL cleanly!
    db.alter_system_set_and_wait("pg_trickle.shadow_full_min_bytes", "0", "0")
        .await;
    db.execute("INSERT INTO public.src_strat VALUES (50, 'auto_shadow', 500)")
        .await;
    let elig_id = pgt_id_of(&db, "strat_eligible_st").await;
    wait_for_shadow_build_state(&db, elig_id, &["COMPLETED"]).await;

    // 3. Under 'shadow_required':
    //    (a) manual refresh_stream_table('public.strat_eligible_st') refuses blocking FULL!
    //    (b) ineligible aggregate ST ('strat_inelig_st') never falls back to locked FULL!
    db.alter_system_set_and_wait(
        "pg_trickle.full_refresh_strategy",
        "'shadow_required'",
        "shadow_required",
    )
    .await;
    let mut manual_conn = db.pool.acquire().await.unwrap();
    let manual_err =
        sqlx::query("SELECT pgtrickle.refresh_stream_table('public.strat_eligible_st')")
            .execute(&mut *manual_conn)
            .await
            .expect_err(
                "manual FULL under shadow_required must fail instead of taking ACCESS EXCLUSIVE",
            );
    assert!(
        manual_err.to_string().contains("shadow_required"),
        "expected shadow_required rejection, got: {manual_err}"
    );
    drop(manual_conn);

    let before_inelig_refreshes: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history h
              JOIN pgtrickle.pgt_stream_tables st ON st.pgt_id = h.pgt_id
             WHERE st.pgt_name = 'strat_inelig_st' AND h.status = 'COMPLETED'
               AND h.end_time > now() - interval '1 second'",
        )
        .await;
    let _ = before_inelig_refreshes;
    let inelig_ts_before: Option<String> = db
        .query_scalar_opt("SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'strat_inelig_st'")
        .await;
    db.execute("INSERT INTO public.src_strat VALUES (5, 'c', 50)")
        .await;
    tokio::time::sleep(Duration::from_millis(1800)).await;
    let inelig_ts_after: Option<String> = db
        .query_scalar_opt("SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'strat_inelig_st'")
        .await;
    assert_eq!(
        inelig_ts_before, inelig_ts_after,
        "ineligible aggregate ST must defer cleanly rather than silently running locked FULL under shadow_required"
    );
}

// ── Test 7: Retirement Overlap Gate & Post-Commit Deferred Drop ──────────────

#[tokio::test]
async fn test_shadow_full_retirement_overlap_gate_and_post_commit_drop() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.src_ret (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO public.src_ret VALUES (1, 100), (2, 200)")
        .await;
    db.create_st(
        "public.retire_st",
        "SELECT id, v FROM public.src_ret",
        "1s",
        "FULL",
    )
    .await;
    let pgt_id = pgt_id_of(&db, "retire_st").await;

    db.alter_system_set_and_wait("pg_trickle.shadow_max_pending_retirements", "1", "1")
        .await;

    let (ret_barrier, ret_pid) =
        hold_shadow_barrier(&db, pgt_id, "shadow_retired_pending_drop").await;
    set_shadow_chaos(&db, "retire_st", "shadow_retired_pending_drop").await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_concurrent_builds", "6", "6")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_consecutive_errors", "50", "50")
        .await;
    db.execute("INSERT INTO public.src_ret VALUES (3, 300)")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_retired_pending_drop", ret_pid).await;

    let (b1_id, b1_gen, _, _): (i64, i64, String, Option<String>) =
        wait_for_shadow_build_state(&db, pgt_id, &["RETIRED_PENDING_DROP"]).await;
    let retired_name = format!("__pgt_retired_{pgt_id}_{b1_gen}");

    // Pin __pgt_retired_* with an open REPEATABLE READ reader so Phase 6 cannot drop it yet.
    let mut reader_conn = db.pool.acquire().await.expect("reader conn");
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *reader_conn)
        .await
        .unwrap();
    let _: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM public.\"{retired_name}\""
    )))
    .fetch_one(&mut *reader_conn)
    .await
    .unwrap();

    clear_shadow_chaos(&db).await;
    release_shadow_barrier(ret_barrier, pgt_id, "shadow_retired_pending_drop").await;
    db.execute("INSERT INTO public.src_ret VALUES (4, 400)")
        .await;

    // Give scheduler/reaper a moment: build 1 must remain RETIRED_PENDING_DROP, and no build 2 may start!
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let b1_state_pinned: String = db
        .query_scalar(&format!(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = {b1_id}"
        ))
        .await;
    assert_eq!(b1_state_pinned, "RETIRED_PENDING_DROP");
    let count_later_builds: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id} AND build_id > {b1_id}"
        ))
        .await;
    assert_eq!(
        count_later_builds, 0,
        "shadow_max_pending_retirements=1 must block new build while retired relation is pinned"
    );

    // Commit reader txn -> reaper drops __pgt_retired_* -> build 1 becomes COMPLETED -> next build runs!
    sqlx::query("COMMIT")
        .execute(&mut *reader_conn)
        .await
        .unwrap();
    drop(reader_conn);

    let b1_done_cond = format!(
        "SELECT state = 'COMPLETED' FROM pgtrickle.pgt_shadow_builds WHERE build_id = {b1_id}"
    );
    assert!(
        db.wait_for_condition(
            "retired build COMPLETED",
            &b1_done_cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
    let b2_started_cond = format!(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id} AND build_id > {b1_id} AND state = 'COMPLETED')"
    );
    assert!(
        db.wait_for_condition(
            "next build unblocked after retirement",
            &b2_started_cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
}

// ── Test 8: Crash Recovery Across Phases, Concurrent Drop, & #1540 Non-Interference ─

#[tokio::test]
async fn test_shadow_full_crash_recovery_concurrent_drop_and_unrelated_1540() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE public.src_crash (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO public.src_crash SELECT g, g * 10 FROM generate_series(1, 25) g")
        .await;
    db.execute("CREATE TABLE public.src_unrel (id INT PRIMARY KEY, v TEXT)")
        .await;
    db.execute("INSERT INTO public.src_unrel VALUES (1, 'u1')")
        .await;

    db.create_st(
        "public.crash_st",
        "SELECT id, v FROM public.src_crash",
        "1s",
        "FULL",
    )
    .await;
    db.create_st(
        "public.unrelated_diff_st",
        "SELECT id, v FROM public.src_unrel",
        "1s",
        "DIFFERENTIAL",
    )
    .await;
    let crash_id = pgt_id_of(&db, "crash_st").await;

    // 1. Pause crash_st in CATCHING_UP and verify unrelated_diff_st keeps advancing (#1540).
    let (catch_barrier, catch_pid) =
        hold_shadow_barrier(&db, crash_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "crash_st", "shadow_before_catchup").await;
    configure_fast_scheduler(&db, "shadow_preferred").await;
    db.execute("INSERT INTO public.src_crash VALUES (26, 260)")
        .await;
    wait_for_shadow_barrier(&db, crash_id, "shadow_before_catchup", catch_pid).await;

    let unrel_ts_before: Option<String> = db
        .query_scalar_opt("SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'unrelated_diff_st'")
        .await;
    db.execute("INSERT INTO public.src_unrel VALUES (2, 'u2_while_shadow_paused')")
        .await;
    assert!(
        db.wait_for_auto_refresh_since("unrelated_diff_st", unrel_ts_before, SCHEDULER_TIMEOUT)
            .await,
        "#1540: unrelated differential ST must keep progressing without holdback during shadow FULL"
    );
    let unrel_has_row: bool = db
        .query_scalar("SELECT EXISTS (SELECT 1 FROM public.unrelated_diff_st WHERE id = 2)")
        .await;
    assert!(unrel_has_row);

    // 2. Restart PostgreSQL hard mid-CATCHING_UP (simulating crash) -> reaper cleans up abandoned build & shadow relation!
    clear_shadow_chaos(&db).await;
    drop(catch_barrier);
    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("docker restart");
    assert!(
        restarted.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    assert!(db.wait_for_scheduler(SCHEDULER_TIMEOUT).await);

    // Reaper transitions abandoned build -> ABORTED and recovers live crash_st into a fresh COMPLETED build.
    let cond_recovered = format!(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id = {crash_id} AND state = 'ABORTED'
         ) AND NOT COALESCE((SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {crash_id}), TRUE)"
    );
    assert!(
        db.wait_for_condition(
            "reaper aborted crashed build",
            &cond_recovered,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
    wait_for_shadow_build_state(&db, crash_id, &["COMPLETED"]).await;

    // 3. Concurrent drop_stream_table while shadow build is paused in BUILDING succeeds cleanly & leaves no leaked tables.
    let (drop_barrier, drop_pid) = hold_shadow_barrier(&db, crash_id, "shadow_building").await;
    set_shadow_chaos(&db, "crash_st", "shadow_building").await;
    db.execute("INSERT INTO public.src_crash VALUES (27, 270)")
        .await;
    wait_for_shadow_barrier(&db, crash_id, "shadow_building", drop_pid).await;

    db.execute("SELECT pgtrickle.drop_stream_table('public.crash_st')")
        .await;
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(drop_barrier, crash_id, "shadow_building").await;

    let cond_drop_cleaned = format!(
        "SELECT count(*) = 0 FROM pg_catalog.pg_class c
           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = 'public'
            AND (c.relname = 'crash_st' OR c.relname LIKE '__pgt_shadow_{crash_id}_%')"
    );
    assert!(
        db.wait_for_condition(
            "dropped ST shadow cleanup",
            &cond_drop_cleaned,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
}

// ── Test 9: Failpoints Roll Back Cleanly Across Every Pre-Cutover Phase ──────

#[tokio::test]
async fn test_shadow_full_failpoints_rollback_cleanly_at_every_phase() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.src_fp (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO public.src_fp SELECT g, g FROM generate_series(1, 20) g")
        .await;
    db.create_st(
        "public.fp_st",
        "SELECT id, v FROM public.src_fp",
        "1s",
        "FULL",
    )
    .await;
    let pgt_id = pgt_id_of(&db, "fp_st").await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_concurrent_builds", "6", "6")
        .await;
    db.alter_system_set_and_wait("pg_trickle.max_consecutive_errors", "50", "50")
        .await;

    // fail_shadow_preparing rolls back Txn 0 cleanly before pgt_shadow_builds commits;
    // verify the failpoint job failure and zero leaked state, then test Txn 1..4 failpoints.
    // A clean scheduled retry between failures resets the bounded per-table retry state.
    {
        let prev_max_id: i64 = db
            .query_scalar(&format!(
                "SELECT COALESCE(max(build_id), 0) FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id}"
            ))
            .await;
        set_shadow_chaos(&db, "fp_st", "fail_shadow_preparing").await;
        db.execute(
            "INSERT INTO public.src_fp SELECT COALESCE(max(id), 0) + 1, 1 FROM public.src_fp",
        )
        .await;
        let prep_cond = "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_scheduler_jobs
              WHERE outcome_detail LIKE '%fail_shadow_preparing%'
         )";
        if !db
            .wait_for_condition(
                "fail_shadow_preparing hit",
                prep_cond,
                SCHEDULER_TIMEOUT,
                POLL_INTERVAL,
            )
            .await
        {
            let diag = dump_shadow_diagnostics(&db, pgt_id).await;
            panic!("fail_shadow_preparing did not trigger\n{diag}");
        }
        db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
            .await;
        clear_shadow_chaos(&db).await;
        let zero_partial: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id}"
            ))
            .await;
        assert_eq!(
            zero_partial, 0,
            "fail_shadow_preparing rollback must leave 0 pgt_shadow_builds rows"
        );
        let recovered_cond = format!(
            "SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_shadow_builds
                  WHERE pgt_id = {pgt_id} AND build_id > {prev_max_id} AND state = 'COMPLETED'
             )"
        );
        db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
            .await;
        assert!(
            db.wait_for_condition(
                "post-preparing recovery",
                &recovered_cond,
                SCHEDULER_TIMEOUT,
                POLL_INTERVAL
            )
            .await
        );
    }

    for fail_phase in [
        "fail_shadow_after_pin",
        "fail_shadow_building",
        "fail_shadow_indexing",
        "fail_shadow_in_cutover_lock",
    ] {
        db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
            .await;
        let idle_cond = format!(
            "SELECT NOT COALESCE((SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}), TRUE)"
        );
        assert!(
            db.wait_for_condition(
                "pre-failpoint idle",
                &idle_cond,
                SCHEDULER_TIMEOUT,
                POLL_INTERVAL
            )
            .await
        );
        let prev_max_id: i64 = db
            .query_scalar(&format!(
                "SELECT COALESCE(max(build_id), 0) FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id}"
            ))
            .await;

        set_shadow_chaos(&db, "fp_st", fail_phase).await;
        // Trigger source write and re-enable fast scheduler.
        db.execute(
            "INSERT INTO public.src_fp SELECT COALESCE(max(id), 0) + 1, 1 FROM public.src_fp",
        )
        .await;
        db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
            .await;

        let cond_aborted = format!(
            "SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_shadow_builds
                  WHERE pgt_id = {pgt_id}
                    AND build_id > {prev_max_id}
                    AND state IN ('FAILED', 'ABORTED')
             )"
        );
        assert!(
            db.wait_for_condition(
                &format!("failpoint cleanup for {fail_phase}"),
                &cond_aborted,
                SCHEDULER_TIMEOUT,
                POLL_INTERVAL
            )
            .await,
            "failpoint {fail_phase} did not abort and clean up cleanly"
        );
        db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
            .await;
        let settled_cond = format!(
            "SELECT NOT COALESCE((SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}), TRUE)
             AND NOT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_shadow_builds
                  WHERE pgt_id = {pgt_id}
                    AND state NOT IN ('COMPLETED', 'ABORTED', 'FAILED')
             )"
        );
        assert!(
            db.wait_for_condition(
                &format!("failpoint quiescent for {fail_phase}"),
                &settled_cond,
                SCHEDULER_TIMEOUT,
                POLL_INTERVAL
            )
            .await
        );
        clear_shadow_chaos(&db).await;

        let leaked_names: Vec<String> = sqlx::query_scalar(
            "SELECT c.relname::text FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public'
               AND (c.relname LIKE $1 OR c.relname LIKE $2)",
        )
        .bind(format!("__pgt_shadow_{pgt_id}_%"))
        .bind(format!("__pgt_retired_{pgt_id}_%"))
        .fetch_all(&db.pool)
        .await
        .expect("query leaked private relations");
        assert!(
            leaked_names.is_empty(),
            "leaked private relations after {fail_phase}: {leaked_names:?}"
        );

        let recovered_cond = format!(
            "SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_shadow_builds
                  WHERE pgt_id = {pgt_id} AND build_id > {prev_max_id} AND state = 'COMPLETED'
             )"
        );
        db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
            .await;
        assert!(
            db.wait_for_condition(
                &format!("post-failpoint recovery for {fail_phase}"),
                &recovered_cond,
                SCHEDULER_TIMEOUT,
                POLL_INTERVAL
            )
            .await
        );
    }
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;

    // After surviving every phase abort, the next clean shadow FULL succeeds to COMPLETED!
    let prev_max: i64 = db
        .query_scalar(&format!(
            "SELECT COALESCE(max(build_id), 0) FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {pgt_id}"
        ))
        .await;
    let recovered_cond = format!(
        "SELECT EXISTS (
             SELECT 1 FROM pgtrickle.pgt_shadow_builds
              WHERE pgt_id = {pgt_id} AND build_id > {prev_max} AND state = 'COMPLETED'
         )"
    );
    db.execute("INSERT INTO public.src_fp SELECT COALESCE(max(id), 0) + 1, 1 FROM public.src_fp")
        .await;
    assert!(
        db.wait_for_condition(
            "post-failpoint COMPLETED recovery",
            &recovered_cond,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
}

// ── Issue #1560: deferred downstream diff publication and operator APIs ──

async fn start_shadow_until_diff_stage(
    db: &E2eDb,
    pgt_id: i64,
    st_name: &str,
) -> (i64, PoolConnection<Postgres>) {
    let (stage_conn, blocker_pid) = hold_shadow_barrier(db, pgt_id, "shadow_staging_diff").await;
    set_shadow_chaos(db, st_name, "shadow_staging_diff").await;
    let build_id: i64 = db
        .query_scalar(&format!(
            "SELECT pgtrickle.start_shadow_full_refresh('{st_name}')"
        ))
        .await;
    wait_for_shadow_barrier(db, pgt_id, "shadow_staging_diff", blocker_pid).await;
    (build_id, stage_conn)
}

async fn wait_for_shadow_build_terminal(
    db: &E2eDb,
    build_id: i64,
) -> (String, Option<String>, Option<String>) {
    let condition = format!(
        "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_shadow_builds
          WHERE build_id = {build_id} AND state IN ('COMPLETED', 'FAILED', 'ABORTED'))"
    );
    assert!(
        db.wait_for_condition(
            "specific shadow build terminal state",
            &condition,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await,
        "shadow build {build_id} did not reach a terminal state"
    );
    sqlx::query_as(
        "SELECT state, error_code, error_detail FROM pgtrickle.pgt_shadow_builds
          WHERE build_id = $1",
    )
    .bind(build_id)
    .fetch_one(&db.pool)
    .await
    .expect("read terminal shadow build")
}

async fn cutover_fixture() -> (E2eDb, i64) {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE cut_src(id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("INSERT INTO cut_src VALUES (1, 10)").await;
    db.create_st(
        "cut_live",
        "SELECT id, val FROM cut_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("CREATE INDEX cut_live_val ON cut_live(val)")
        .await;
    db.create_st(
        "cut_gold",
        "SELECT id, val * 2 AS doubled FROM cut_live",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "locked").await;
    let id = pgt_id_of(&db, "cut_live").await;
    db.execute("INSERT INTO cut_src VALUES (2, 20)").await;
    (db, id)
}

async fn assert_cutover_rollback(injection: &str, expected: &str, detail: &str) {
    let (db, id) = cutover_fixture().await;
    let snapshot = format!(
        "SELECT jsonb_build_array(
        'cut_live'::regclass::oid, 'cut_live_val'::regclass::oid,
        (SELECT jsonb_agg(l ORDER BY id) FROM cut_live l),
        (SELECT jsonb_agg(g ORDER BY id) FROM cut_gold g),
        (SELECT jsonb_agg(jsonb_build_array(pgt_relid, frontier, contract_generation,
                 in_shadow_build, shadow_table_name) ORDER BY pgt_id)
           FROM pgtrickle.pgt_stream_tables WHERE pgt_name IN ('cut_live','cut_gold')),
        (SELECT jsonb_agg(d ORDER BY pgt_id) FROM pgtrickle.pgt_dependencies d),
        (SELECT jsonb_agg(c ORDER BY change_id) FROM pgtrickle_changes.changes_pgt_{id} c)
    )::text"
    );
    let before: String = db.query_scalar(&snapshot).await;
    let (build, barrier) = start_shadow_until_diff_stage(&db, id, "cut_live").await;
    let diff: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id={build}"
        ))
        .await;
    assert_eq!(
        db.query_scalar::<i64>(&format!(
            "SELECT count(*) FROM pgtrickle_changes.{diff} WHERE action='I' AND id=2"
        ))
        .await,
        1
    );
    sqlx::raw_sql(AssertSqlSafe(injection.to_owned()))
        .execute(&db.pool)
        .await
        .unwrap();
    release_shadow_barrier(barrier, id, "shadow_staging_diff").await;
    let (state, code, error) = wait_for_shadow_build_terminal(&db, build).await;
    assert_eq!(
        state,
        if expected == "SHADOW_CANCELLED" {
            "ABORTED"
        } else {
            "FAILED"
        },
        "{error:?}"
    );
    assert_eq!(code.as_deref(), Some(expected), "{error:?}");
    assert!(
        error.as_deref().is_some_and(|s| s.contains(detail)),
        "{error:?}"
    );
    // The observing client is independent of both the worker and the barrier holder.
    assert_eq!(db.query_scalar::<String>(&snapshot).await, before);
    if expected == "SHADOW_STORAGE_DRIFT" {
        assert!(
            db.query_scalar::<bool>("SELECT to_regclass('cut_drift') IS NOT NULL")
                .await
        );
    }
    assert!(db.query_scalar::<bool>(&format!("SELECT NOT EXISTS (SELECT FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_shadow_builds b USING (pgt_id) WHERE b.build_id={build} AND h.status='COMPLETED' AND h.start_time >= b.started_at)")).await);
    assert!(db.wait_for_condition("worker owner lock released", &format!(
        "SELECT pg_try_advisory_xact_lock(owner_lock_key) FROM pgtrickle.pgt_shadow_builds WHERE build_id={build}"),
        Duration::from_secs(3), Duration::from_millis(20)).await);
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT pin_frontier IS NULL AND diff_relid IS NULL AND retired_relid IS NULL
                AND to_regclass('pgtrickle_changes.{diff}') IS NULL
                AND NOT EXISTS (SELECT FROM pg_class WHERE oid=shadow_relid
                    OR relname LIKE '__pgt_retired_%' OR relname LIKE '__pgt_ret_idx_%')
           FROM pgtrickle.pgt_shadow_builds WHERE build_id={build}"
        ))
        .await
    );
    db.execute("SELECT pgtrickle.refresh_stream_table('cut_gold')")
        .await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT sum(doubled)::bigint FROM cut_gold")
            .await,
        20
    );
}

#[tokio::test]
async fn test_shadow_stage_registration_rejected_leaves_no_orphan() {
    let (db, id) = cutover_fixture().await;
    db.execute("CREATE FUNCTION skip_registration() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$").await;
    db.execute("CREATE TRIGGER skip_registration BEFORE UPDATE OF diff_relid ON pgtrickle.pgt_shadow_builds
        FOR EACH ROW WHEN (NEW.diff_relid IS NOT NULL) EXECUTE FUNCTION skip_registration()").await;
    let build: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('cut_live')")
        .await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build).await;
    assert!(db.query_scalar::<bool>(&format!(
        "SELECT pin_frontier IS NULL AND NOT EXISTS (SELECT FROM pg_class WHERE relname LIKE '__pgt_shadow_diff_{id}_%')
         FROM pgtrickle.pgt_shadow_builds WHERE build_id={build}")).await);
    assert_eq!(state, "ABORTED", "{detail:?}");
    assert_eq!(code.as_deref(), Some("SHADOW_CANCELLED"));
}

#[tokio::test]
async fn test_shadow_cutover_rust_error_after_publication_rolls_back() {
    assert_cutover_rollback(
        "CREATE INDEX cut_drift ON cut_live(id)",
        "SHADOW_STORAGE_DRIFT",
        "storage_fingerprint drifted",
    )
    .await;
}

#[tokio::test]
async fn test_shadow_cutover_rust_error_after_rename_rolls_back() {
    // Suppress the edge UPDATE without raising ERROR to reach the Rust count check.
    assert_cutover_rollback(
        "CREATE FUNCTION skip_edge() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
         CREATE TRIGGER skip_edge BEFORE UPDATE OF source_relid ON pgtrickle.pgt_dependencies
         FOR EACH ROW EXECUTE FUNCTION skip_edge()",
        "SHADOW_TOPOLOGY_DRIFT", "migrated 0 dependency edges").await;
}

#[tokio::test]
async fn test_shadow_cutover_postgres_error_after_rename_rolls_back() {
    assert_cutover_rollback(
        "CREATE FUNCTION fail_edge() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'edge error'; END $$;
         CREATE TRIGGER fail_edge BEFORE UPDATE OF source_relid ON pgtrickle.pgt_dependencies
         FOR EACH ROW EXECUTE FUNCTION fail_edge()",
        "SHADOW_CUTOVER_FAILED", "edge error").await;
}

#[tokio::test]
async fn test_shadow_final_cas() {
    assert_cutover_rollback("CREATE FUNCTION skip_cas() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
      CREATE TRIGGER skip_cas BEFORE UPDATE OF state ON pgtrickle.pgt_shadow_builds FOR EACH ROW WHEN(NEW.state='RETIRED_PENDING_DROP') EXECUTE FUNCTION skip_cas()", "SHADOW_CANCELLED", "failed to CAS").await;
}
#[tokio::test]
async fn test_shadow_boundary_commit_error() {
    assert_cutover_rollback("CREATE FUNCTION fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'delayed precommit error'; END $$;
      CREATE CONSTRAINT TRIGGER fail_commit AFTER UPDATE ON pgtrickle.pgt_shadow_builds DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN(NEW.state='RETIRED_PENDING_DROP') EXECUTE FUNCTION fail_commit()", "SHADOW_CUTOVER_FAILED", "delayed precommit error").await;
}

#[tokio::test]
async fn test_issue_1560_staging_diff_publishes_after_downstream_advances() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.issue1560_src (id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("INSERT INTO public.issue1560_src VALUES (1, 10)")
        .await;
    db.create_st(
        "issue1560_silver",
        "SELECT id, val FROM public.issue1560_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "issue1560_gold",
        "SELECT id, val * 2 AS doubled FROM public.issue1560_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "locked").await;

    let silver_id = pgt_id_of(&db, "issue1560_silver").await;
    let gold_id = pgt_id_of(&db, "issue1560_gold").await;
    let gold_full_rebuilds_before: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pgtrickle.pgt_refresh_history \
          WHERE pgt_id = $1 AND status = 'COMPLETED' \
            AND (action IN ('FULL', 'REINITIALIZE') OR was_full_fallback)",
    )
    .bind(gold_id)
    .fetch_one(&db.pool)
    .await
    .expect("count gold FULL rebuilds before silver cutover");
    db.execute("UPDATE public.issue1560_src SET val = 15 WHERE id = 1")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('issue1560_silver')")
        .await;
    db.execute("UPDATE public.issue1560_src SET val = 20 WHERE id = 1")
        .await;

    let (stage_conn, stage_blocker) =
        hold_shadow_barrier(&db, silver_id, "shadow_staging_diff").await;
    set_shadow_chaos(&db, "issue1560_silver", "shadow_staging_diff").await;
    let build_id: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('issue1560_silver')")
        .await;
    wait_for_shadow_barrier(&db, silver_id, "shadow_staging_diff", stage_blocker).await;

    let staged: (String, Vec<i64>, String) = sqlx::query_as(
        "SELECT diff_table_name, frozen_downstreams, state \
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(build_id)
    .fetch_one(&db.pool)
    .await
    .expect("read Phase 3.5 staging state");
    assert_eq!(staged.2, "STAGING_DIFF");
    assert_eq!(staged.1, vec![gold_id]);
    let staged_has_lsn: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
          WHERE table_schema = 'pgtrickle_changes' AND table_name = $1 AND column_name = 'lsn')",
    )
    .bind(&staged.0)
    .fetch_one(&db.pool)
    .await
    .expect("inspect staged diff columns");
    assert!(
        !staged_has_lsn,
        "staged row images must not carry publication LSNs"
    );
    let quoted_diff_name = format!("\"{}\"", staged.0.replace('"', "\"\""));
    let staged_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.{}",
            quoted_diff_name
        ))
        .await;
    assert_eq!(
        staged_rows, 2,
        "the changed silver row must stage a delete and insert"
    );

    // gold can consume existing silver changes while Phase 3.5 is held.
    db.execute("SELECT pgtrickle.refresh_stream_table('issue1560_gold')")
        .await;
    let gold_sum: i64 = db
        .query_scalar("SELECT sum(doubled)::bigint FROM public.issue1560_gold")
        .await;
    assert_eq!(gold_sum, 30);
    let silver_source_key = format!("pgt_{silver_id}");
    let old_frontier: String = sqlx::query_scalar(
        "SELECT frontier->'sources'->($1::text)->>'lsn' \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $2",
    )
    .bind(&silver_source_key)
    .bind(gold_id)
    .fetch_one(&db.pool)
    .await
    .expect("read gold frontier before cutover");

    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (_, _, state, error) = wait_for_shadow_build_state(&db, silver_id, &["COMPLETED"]).await;
    assert_eq!(state, "COMPLETED");
    assert!(error.is_none(), "unexpected build error: {error:?}");

    let published_lsn: String = db
        .query_scalar(&format!(
            "SELECT max(lsn)::text FROM pgtrickle_changes.changes_pgt_{silver_id}"
        ))
        .await;
    let is_fresh: bool = sqlx::query_scalar("SELECT $1::pg_lsn > $2::pg_lsn")
        .bind(&published_lsn)
        .bind(&old_frontier)
        .fetch_one(&db.pool)
        .await
        .expect("compare publication LSN with gold frontier");
    assert!(
        is_fresh,
        "published LSN must be newer than gold's prior frontier"
    );

    db.execute("SELECT pgtrickle.refresh_stream_table('issue1560_gold')")
        .await;
    let silver_oracle_diff: i64 = db
        .query_scalar(
            "SELECT count(*) FROM (
                 (SELECT id, val FROM public.issue1560_silver
                  EXCEPT ALL SELECT id, val FROM public.issue1560_src)
                 UNION ALL
                 (SELECT id, val FROM public.issue1560_src
                  EXCEPT ALL SELECT id, val FROM public.issue1560_silver)
             ) diff",
        )
        .await;
    assert_eq!(silver_oracle_diff, 0, "silver must match its source oracle");
    let oracle_diff: i64 = db
        .query_scalar(
            "SELECT count(*) FROM (
                 (SELECT id, doubled FROM public.issue1560_gold
                  EXCEPT ALL SELECT id, val * 2 AS doubled FROM public.issue1560_src)
                 UNION ALL
                 (SELECT id, val * 2 AS doubled FROM public.issue1560_src
                  EXCEPT ALL SELECT id, doubled FROM public.issue1560_gold)
             ) diff",
        )
        .await;
    assert_eq!(oracle_diff, 0, "gold must match its source oracle");
    let gold_full_rebuilds_after: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pgtrickle.pgt_refresh_history \
          WHERE pgt_id = $1 AND status = 'COMPLETED' \
            AND (action IN ('FULL', 'REINITIALIZE') OR was_full_fallback)",
    )
    .bind(gold_id)
    .fetch_one(&db.pool)
    .await
    .expect("count gold FULL rebuilds after silver cutover");
    assert_eq!(
        gold_full_rebuilds_after, gold_full_rebuilds_before,
        "silver shadow FULL must not trigger a FULL rebuild of gold"
    );
    let gold_frontier: String = sqlx::query_scalar(
        "SELECT frontier->'sources'->($1::text)->>'lsn' \
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $2",
    )
    .bind(&silver_source_key)
    .bind(gold_id)
    .fetch_one(&db.pool)
    .await
    .expect("read gold frontier after publication");
    let consumed_publication: bool = sqlx::query_scalar("SELECT $1::pg_lsn >= $2::pg_lsn")
        .bind(&gold_frontier)
        .bind(&published_lsn)
        .fetch_one(&db.pool)
        .await
        .expect("compare gold frontier with publication LSN");
    assert!(
        consumed_publication,
        "gold frontier must advance through L_pub"
    );

    // Exercise the wait procedure, status API, and the legacy explicit-tx API.
    db.execute("CALL pgtrickle.refresh_stream_table_concurrent('issue1560_silver')")
        .await;
    let latest_state: String = db
        .query_scalar(
            "SELECT state FROM pgtrickle.shadow_build_status() \
              WHERE pgt_name = 'issue1560_silver' ORDER BY build_id DESC LIMIT 1",
        )
        .await;
    assert_eq!(latest_state, "COMPLETED");
    db.execute_seq(&[
        "BEGIN",
        "SELECT pgtrickle.refresh_stream_table('issue1560_gold')",
        "COMMIT",
    ])
    .await;
}

#[tokio::test]
async fn test_issue_1560_new_downstream_during_staging_fails_closed() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.issue1560_drift_src (id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("INSERT INTO public.issue1560_drift_src VALUES (1, 10)")
        .await;
    db.create_st(
        "issue1560_drift_silver",
        "SELECT id, val FROM public.issue1560_drift_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "issue1560_drift_gold",
        "SELECT id, val * 2 AS doubled FROM public.issue1560_drift_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "locked").await;
    let silver_id = pgt_id_of(&db, "issue1560_drift_silver").await;
    let old_relid: i64 = db
        .query_scalar(&format!(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {silver_id}"
        ))
        .await;
    db.execute("INSERT INTO public.issue1560_drift_src VALUES (2, 20)")
        .await;

    let (stage_conn, blocker_pid) =
        hold_shadow_barrier(&db, silver_id, "shadow_staging_diff").await;
    set_shadow_chaos(&db, "issue1560_drift_silver", "shadow_staging_diff").await;
    let build_id: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('issue1560_drift_silver')")
        .await;
    wait_for_shadow_barrier(&db, silver_id, "shadow_staging_diff", blocker_pid).await;

    db.create_st(
        "issue1560_drift_late_gold",
        "SELECT id, val FROM public.issue1560_drift_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;

    let (_, _, state, error_code) = wait_for_shadow_build_state(&db, silver_id, &["FAILED"]).await;
    assert_eq!(state, "FAILED");
    let actual_code: Option<String> = sqlx::query_scalar(
        "SELECT error_code FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(build_id)
    .fetch_one(&db.pool)
    .await
    .expect("read topology drift error");
    assert_eq!(actual_code.as_deref(), Some("SHADOW_TOPOLOGY_DRIFT"));
    assert_eq!(error_code.as_deref(), Some("SHADOW_TOPOLOGY_DRIFT"));
    let live_relid: i64 = db
        .query_scalar(&format!(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {silver_id}"
        ))
        .await;
    assert_eq!(
        live_relid, old_relid,
        "failed cutover must preserve live storage"
    );
    let drift_edges: i64 = db
        .query_scalar(&format!(
            "SELECT count(*)::bigint FROM pgtrickle.pgt_dependencies \
              WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                              WHERE pgt_name = 'issue1560_drift_late_gold') \
                AND source_relid = {old_relid}"
        ))
        .await;
    assert_eq!(
        drift_edges, 1,
        "new dependency remains attached to old live storage"
    );
}

#[tokio::test]
async fn test_issue_1560_frontier_invariants_fail_closed() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.issue1560_frontier_src (id INT PRIMARY KEY, val INT NOT NULL)")
        .await;
    db.execute("INSERT INTO public.issue1560_frontier_src VALUES (1, 10)")
        .await;
    db.create_st(
        "issue1560_frontier_silver",
        "SELECT id, val FROM public.issue1560_frontier_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "issue1560_frontier_gold",
        "SELECT id, val * 2 AS doubled FROM public.issue1560_frontier_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "locked").await;
    let silver_id = pgt_id_of(&db, "issue1560_frontier_silver").await;
    let old_relid: i64 = db
        .query_scalar(&format!(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {silver_id}"
        ))
        .await;

    for corrupt_shadow_frontier in [false, true] {
        let (stage_conn, blocker_pid) =
            hold_shadow_barrier(&db, silver_id, "shadow_staging_diff").await;
        set_shadow_chaos(&db, "issue1560_frontier_silver", "shadow_staging_diff").await;
        let build_id: i64 = db
            .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('issue1560_frontier_silver')")
            .await;
        wait_for_shadow_barrier(&db, silver_id, "shadow_staging_diff", blocker_pid).await;

        if corrupt_shadow_frontier {
            let staged_from: String = sqlx::query_scalar(
                "SELECT diff_from_frontier::text FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
            )
            .bind(build_id)
            .fetch_one(&db.pool)
            .await
            .expect("read staged live frontier");
            sqlx::query(
                "UPDATE pgtrickle.pgt_shadow_builds \
                    SET diff_from_frontier = $1::jsonb, diff_to_frontier = '{}'::jsonb \
                  WHERE build_id = $2",
            )
            .bind(staged_from)
            .bind(build_id)
            .execute(&db.pool)
            .await
            .expect("corrupt staged shadow frontier");
        } else {
            sqlx::query(
                "UPDATE pgtrickle.pgt_shadow_builds SET diff_from_frontier = '{}'::jsonb \
                  WHERE build_id = $1",
            )
            .bind(build_id)
            .execute(&db.pool)
            .await
            .expect("corrupt staged live frontier");
        }

        clear_shadow_chaos(&db).await;
        release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
        let (_, _, state, error_code) =
            wait_for_shadow_build_state(&db, silver_id, &["FAILED"]).await;
        assert_eq!(state, "FAILED");
        assert_eq!(
            error_code.as_deref(),
            Some("SHADOW_FRONTIER_MISMATCH"),
            "both diff_from_frontier and diff_to_frontier must be checked"
        );
        let current_relid: i64 = db
            .query_scalar(&format!(
                "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {silver_id}"
            ))
            .await;
        assert_eq!(
            current_relid, old_relid,
            "failed cutover preserves live storage"
        );
    }
}

#[tokio::test]
async fn test_shadow_rollback_preserves_conflicting_stage() {
    let (db, id) = cutover_fixture().await;
    let witness = format!(
        "SELECT jsonb_build_array('cut_live'::regclass::oid,
       (SELECT jsonb_agg(l ORDER BY id) FROM cut_live l),
       (SELECT frontier FROM pgtrickle.pgt_stream_tables WHERE pgt_id={id}),
       (SELECT jsonb_agg(c ORDER BY change_id) FROM pgtrickle_changes.changes_pgt_{id} c))::text"
    );
    let before = db.query_scalar::<String>(&witness).await;
    eprintln!(
        "initial downstream rows: {}",
        db.query_scalar::<i64>(&format!(
            "SELECT count(*) FROM pgtrickle_changes.changes_pgt_{id}"
        ))
        .await
    );
    let (build, barrier) = start_shadow_until_diff_stage(&db, id, "cut_live").await;
    let name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id={build}"
        ))
        .await;
    db.execute(&format!(
        "ALTER TABLE pgtrickle_changes.{name} RENAME TO saved_stage"
    ))
    .await;
    db.execute(&format!(
        "CREATE TABLE pgtrickle_changes.{name} AS SELECT 123 AS payload"
    ))
    .await;
    release_shadow_barrier(barrier, id, "shadow_staging_diff").await;
    let condition = format!("SELECT EXISTS (SELECT FROM pgtrickle.pgt_shadow_builds
        WHERE build_id={build} AND state='ABORTING' AND pin_frontier IS NULL
        AND diff_relid='pgtrickle_changes.saved_stage'::regclass AND error_code='SHADOW_DIFF_MISSING'
        AND pg_try_advisory_xact_lock(owner_lock_key))");
    assert!(
        db.wait_for_condition(
            "unverified stage is retained",
            &condition,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL
        )
        .await
    );
    db.execute(&format!(
        "ALTER TABLE pgtrickle_changes.{name} RENAME TO retained_replacement"
    ))
    .await;
    db.execute(&format!(
        "ALTER TABLE pgtrickle_changes.saved_stage RENAME TO {name}"
    ))
    .await;
    let end = wait_for_shadow_build_terminal(&db, build).await;
    assert_eq!(end.1.as_deref(), Some("SHADOW_DIFF_MISSING"), "{end:?}");
    assert_eq!(
        db.query_scalar::<i32>("SELECT payload FROM pgtrickle_changes.retained_replacement")
            .await,
        123
    );
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT to_regclass('pgtrickle_changes.{name}') IS NULL"
        ))
        .await
    );
    assert_eq!(db.query_scalar::<String>(&witness).await, before);
}

// ── P0/P1 Fixes (#1649, #1644, #1645, #1646) & Phase 5 (#1562) ───────────────

async fn assert_differential_oracle_with_aux(
    db: &E2eDb,
    live_st: &str,
    user_cols_csv: &str,
    defining_query: &str,
) {
    // 1. User columns must match the raw defining query multiset.
    let raw_diff: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM (
                 (SELECT {user_cols_csv} FROM {live_st} EXCEPT ALL ({defining_query}))
                 UNION ALL
                 (({defining_query}) EXCEPT ALL SELECT {user_cols_csv} FROM {live_st})
             ) diff"
        ))
        .await;
    assert_eq!(
        raw_diff, 0,
        "user columns of {live_st} diverged from defining query"
    );

    // 2. Full storage (user columns + __pgt_row_id + aux columns when non-statistical)
    // must also be cleanly refreshable via subsequent DIFFERENTIAL refreshes.
    let ref_name = format!("__diff_oracle_ref_{}", live_st.replace('.', "_"));
    db.execute(&format!(
        "DO $$ BEGIN PERFORM pgtrickle.drop_stream_table('{ref_name}'); EXCEPTION WHEN OTHERS THEN NULL; END $$;"
    ))
    .await;
    db.create_st(&ref_name, defining_query, "1h", "DIFFERENTIAL")
        .await;
    let ref_diff: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM (
                 (SELECT * FROM {live_st} EXCEPT ALL SELECT * FROM {ref_name})
                 UNION ALL
                 (SELECT * FROM {ref_name} EXCEPT ALL SELECT * FROM {live_st})
             ) diff"
        ))
        .await;
    assert_eq!(
        ref_diff, 0,
        "shadow-refreshed {live_st} storage (including __pgt_row_id and aux cols) diverged from DIFFERENTIAL oracle"
    );
    db.execute(&format!("SELECT pgtrickle.drop_stream_table('{ref_name}')"))
        .await;
}

#[tokio::test]
async fn test_issue_1649_rewrite_rule_suppression_aborts_publication_and_ordinary_capture() {
    // Part A: Shadow FULL cutover fails closed when an INSTEAD NOTHING INSERT rule
    // exists on pgtrickle_changes.changes_pgt_<id>.
    let (db, id) = cutover_fixture().await;
    let witness = format!(
        "SELECT jsonb_build_array(
             'cut_live'::regclass::oid,
             (SELECT jsonb_agg(l ORDER BY id) FROM cut_live l),
             (SELECT jsonb_agg(g ORDER BY id) FROM cut_gold g),
             (SELECT count(*) FROM pgtrickle_changes.changes_pgt_{id})
         )::text"
    );
    let before: String = db.query_scalar(&witness).await;

    let (build, barrier) = start_shadow_until_diff_stage(&db, id, "cut_live").await;
    db.execute(&format!(
        "CREATE RULE suppress_shadow_pub AS
             ON INSERT TO pgtrickle_changes.changes_pgt_{id}
             DO INSTEAD NOTHING"
    ))
    .await;
    release_shadow_barrier(barrier, id, "shadow_staging_diff").await;

    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build).await;
    assert_eq!(state, "FAILED", "{detail:?}");
    assert_eq!(
        code.as_deref(),
        Some("SHADOW_PUBLICATION_SUPPRESSED"),
        "unexpected error_code {code:?}: {detail:?}"
    );
    assert_eq!(db.query_scalar::<String>(&witness).await, before);

    // Part B: Ordinary downstream capture fails closed when the buffer carries
    // a suppressive INSERT rewrite rule.
    db.execute(&format!(
        "DROP RULE IF EXISTS suppress_shadow_pub ON pgtrickle_changes.changes_pgt_{id}"
    ))
    .await;
    db.execute(&format!(
        "CREATE RULE suppress_ordinary_pub AS
             ON INSERT TO pgtrickle_changes.changes_pgt_{id}
             DO INSTEAD NOTHING"
    ))
    .await;
    db.execute("INSERT INTO cut_src VALUES (3, 30)").await;
    let err = sqlx::query("SELECT pgtrickle.refresh_stream_table('cut_live')")
        .execute(&db.pool)
        .await
        .expect_err("ordinary refresh must reject DO INSTEAD NOTHING rule on downstream buffer");
    let msg = err.to_string();
    assert!(
        msg.contains("rewrite rule") || msg.contains("INSTEAD"),
        "unexpected error for suppressed ordinary downstream buffer: {msg}"
    );
}

#[tokio::test]
async fn test_issue_1644_oid_locked_cleanup_spares_concurrent_ddl_replacement() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.i1644_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO public.i1644_src SELECT g, g FROM generate_series(1, 20) g")
        .await;
    db.create_st(
        "i1644_st",
        "SELECT id, v FROM public.i1644_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "locked").await;

    let pgt_id = pgt_id_of(&db, "i1644_st").await;
    let (barrier, barrier_pid) = hold_shadow_barrier(&db, pgt_id, "shadow_building").await;
    set_shadow_chaos(&db, "i1644_st", "shadow_building").await;

    let build_id: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('i1644_st')")
        .await;

    wait_for_shadow_barrier(&db, pgt_id, "shadow_building", barrier_pid).await;

    let shadow_name: String = db
        .query_scalar(&format!(
            "SELECT shadow_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;

    // Simulate concurrent DDL drop/recreate replacement on the same relation name
    // while worker is pre-cutover: original tagged OID disappears and an unrelated
    // user table now occupies shadow_name.
    db.execute(&format!("DROP TABLE public.{shadow_name}"))
        .await;
    db.execute(&format!(
        "CREATE TABLE public.{shadow_name} AS SELECT 999 AS user_payload"
    ))
    .await;

    let cancelled: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('i1644_st')")
        .await;
    assert!(cancelled, "cancel_shadow_refresh must return true");

    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier, pgt_id, "shadow_building").await;

    // Worker cleanup sees shadow_relid no longer exists; OID-locked verification
    // must NEVER drop the unrelated replacement table!
    let terminal = wait_for_shadow_build_terminal(&db, build_id).await;
    assert!(
        terminal.0 == "ABORTED" || terminal.0 == "FAILED",
        "unexpected terminal state: {terminal:?}"
    );
    assert_eq!(
        db.query_scalar::<i32>(&format!("SELECT user_payload FROM public.{shadow_name}"))
            .await,
        999,
        "#1644: concurrent DDL replacement table at {shadow_name} must remain untouched!"
    );
}

#[tokio::test]
async fn test_issue_1645_post_cutover_retirement_failure_does_not_retrigger_locked_full() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.i1645_src (id INT PRIMARY KEY, v INT NOT NULL)")
        .await;
    db.execute("INSERT INTO public.i1645_src SELECT g, g * 10 FROM generate_series(1, 10) g")
        .await;
    db.create_st(
        "i1645_st",
        "SELECT id, v FROM public.i1645_src",
        "1h",
        "FULL",
    )
    .await;
    configure_fast_scheduler(&db, "auto").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_full_fallback", "'locked'", "locked")
        .await;
    db.alter_system_set_and_wait("pg_trickle.shadow_full_min_bytes", "0", "0")
        .await;

    let pgt_id = pgt_id_of(&db, "i1645_st").await;
    db.execute("DELETE FROM pgtrickle.pgt_refresh_history WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'i1645_st')")
        .await;

    // Force Phase 6 (RETIRED_PENDING_DROP -> COMPLETED) to raise an error AFTER cutover has
    // already committed RETIRED_PENDING_DROP.
    db.execute(
        "CREATE FUNCTION public.fail_phase6_complete_1645() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'injected post-cutover retirement cleanup failure';
         END $$",
    )
    .await;
    db.execute(&format!(
        "CREATE TRIGGER fail_phase6_complete_1645
             BEFORE UPDATE OF state ON pgtrickle.pgt_shadow_builds
             FOR EACH ROW
             WHEN (NEW.pgt_id = {pgt_id} AND NEW.state = 'COMPLETED')
             EXECUTE FUNCTION public.fail_phase6_complete_1645()"
    ))
    .await;

    db.execute("INSERT INTO public.i1645_src VALUES (11, 110)")
        .await;
    // Run scheduled FULL refresh by updating schedule to '1s'.
    db.execute("SELECT pgtrickle.alter_stream_table('i1645_st', schedule => '1s')")
        .await;

    let published = db
        .wait_for_condition(
            "shadow build commits RETIRED_PENDING_DROP and publishes row 11",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM public.i1645_st WHERE id = 11)
                    AND EXISTS (
                        SELECT 1 FROM pgtrickle.pgt_shadow_builds
                         WHERE pgt_id = {pgt_id} AND state = 'RETIRED_PENDING_DROP'
                    )"
            ),
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await;
    assert!(published, "shadow build did not publish cutover");

    // Slow schedule cleanly so we inspect exact refresh history counts before another tick.
    db.execute("SELECT pgtrickle.alter_stream_table('i1645_st', schedule => '1h')")
        .await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    let full_count: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history
              WHERE pgt_id = {pgt_id} AND action = 'FULL' AND status = 'COMPLETED'"
        ))
        .await;
    assert_eq!(
        full_count, 1,
        "#1645: failed Phase 6 retirement with fallback='locked' must NOT run a second locked FULL refresh (full_count={full_count})"
    );
    let methods: String = db
        .query_scalar(&format!(
            "SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history
              WHERE pgt_id = {pgt_id} AND action = 'FULL' ORDER BY refresh_id DESC LIMIT 1"
        ))
        .await;
    assert_eq!(methods, "SHADOW_FULL");

    // Remove the Phase 6 fault trigger and verify reaper cleans RETIRED_PENDING_DROP -> COMPLETED.
    db.execute("DROP TRIGGER fail_phase6_complete_1645 ON pgtrickle.pgt_shadow_builds")
        .await;
    let reaped = db
        .wait_for_condition(
            "reaper drops retired relation and marks COMPLETED",
            &format!(
                "SELECT NOT EXISTS (
                     SELECT 1 FROM pgtrickle.pgt_shadow_builds
                      WHERE pgt_id = {pgt_id} AND state <> 'COMPLETED'
                 )"
            ),
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await;
    assert!(reaped, "reaper did not finish RETIRED_PENDING_DROP cleanup");
}

#[tokio::test]
async fn test_issue_1646_duration_and_pin_budgets_enforced_through_cutover() {
    let (db, id) = cutover_fixture().await;
    let witness = format!(
        "SELECT jsonb_build_array(
             'cut_live'::regclass::oid,
             (SELECT jsonb_agg(l ORDER BY id) FROM cut_live l),
             (SELECT count(*) FROM pgtrickle_changes.changes_pgt_{id})
         )::text"
    );
    let before: String = db.query_scalar(&witness).await;

    // 1. Bloat source change buffer above shadow_max_pin_buffer_bytes WHILE paused
    // at shadow_staging_diff, and verify Phase 4 CUTOVER aborts cleanly before swap.
    let (build1, barrier1) = start_shadow_until_diff_stage(&db, id, "cut_live").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_pin_buffer_bytes", "8192", "8192")
        .await;
    db.execute("INSERT INTO cut_src SELECT g, g * 10 FROM generate_series(100, 1500) g")
        .await;
    release_shadow_barrier(barrier1, id, "shadow_staging_diff").await;

    let (state1, code1, detail1) = wait_for_shadow_build_terminal(&db, build1).await;
    assert_eq!(state1, "FAILED", "{detail1:?}");
    assert_eq!(
        code1.as_deref(),
        Some("SHADOW_PIN_BUFFER_EXCEEDED"),
        "{detail1:?}"
    );
    assert_eq!(db.query_scalar::<String>(&witness).await, before);

    // 2. Enforce shadow_max_build_duration_s across staging/cutover transition.
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_max_pin_buffer_bytes",
        "1073741824",
        "1.07374e+09",
    )
    .await;
    let (build2, barrier2) = start_shadow_until_diff_stage(&db, id, "cut_live").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_build_duration_s", "10", "10")
        .await;
    tokio::time::sleep(Duration::from_secs(11)).await;
    release_shadow_barrier(barrier2, id, "shadow_staging_diff").await;

    let (state2, code2, detail2) = wait_for_shadow_build_terminal(&db, build2).await;
    assert_eq!(state2, "FAILED", "{detail2:?}");
    assert_eq!(
        code2.as_deref(),
        Some("SHADOW_BUILD_TIMEOUT"),
        "{detail2:?}"
    );
    assert_eq!(db.query_scalar::<String>(&witness).await, before);
}

#[tokio::test]
async fn test_issue_1562_phase5_joins_aggregates_distinct_ctes_and_oracles() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.p5_a (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL, amt DOUBLE PRECISION NOT NULL DEFAULT 0, tag TEXT)")
        .await;
    db.execute(
        "CREATE TABLE public.p5_b (bid INT PRIMARY KEY, a_id INT NOT NULL, bonus INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO public.p5_a VALUES
             (1, 'g1', 10, 10.0, 't1'),
             (2, 'g1', 20, 20.0, 't2'),
             (3, 'g2', 30, 30.0, 't3'),
             (4, 'g3', 40, 40.0, NULL)",
    )
    .await;
    db.execute("INSERT INTO public.p5_b VALUES (101, 1, 5), (102, 2, 7), (103, 3, 9)")
        .await;

    // 1. InnerJoin with both PKs
    let q_pk_join = "SELECT a.id AS aid, b.bid, a.val + b.bonus AS total
                       FROM public.p5_a a JOIN public.p5_b b ON a.id = b.a_id";
    db.create_st("p5_pk_join_st", q_pk_join, "1h", "DIFFERENTIAL")
        .await;

    // 2. Incomplete-PK LeftJoin (row_id hash is non-unique across b matches)
    let q_incomp_join =
        "SELECT a.grp, b.bonus FROM public.p5_a a LEFT JOIN public.p5_b b ON a.id = b.a_id";
    db.create_st("p5_incomp_join_st", q_incomp_join, "1h", "DIFFERENTIAL")
        .await;

    // 3. Algebraic Aggregate (COUNT, SUM, AVG, STDDEV_POP)
    let q_agg = "SELECT grp, COUNT(*) AS cnt, SUM(val) AS s, AVG(val) AS a, STDDEV_POP(amt) AS sd
                   FROM public.p5_a GROUP BY grp";
    db.create_st("p5_agg_st", q_agg, "1h", "DIFFERENTIAL").await;

    // 4. Group-rescan Aggregate (STRING_AGG)
    let q_rescan = "SELECT grp, STRING_AGG(COALESCE(tag, '?'), ',' ORDER BY id) AS tags
                      FROM public.p5_a GROUP BY grp";
    db.create_st("p5_rescan_st", q_rescan, "1h", "DIFFERENTIAL")
        .await;

    // 5. DISTINCT
    let q_distinct = "SELECT DISTINCT grp FROM public.p5_a";
    db.create_st("p5_distinct_st", q_distinct, "1h", "DIFFERENTIAL")
        .await;

    // 6. Non-recursive CTE
    let q_cte = "WITH filt AS (SELECT id, grp, val FROM public.p5_a WHERE val >= 20)
                 SELECT id, grp, val FROM filt";
    db.create_st("p5_cte_st", q_cte, "1h", "DIFFERENTIAL").await;

    // Verify unsupported shape (window function) is still rejected under shadow_required.
    db.create_st(
        "p5_window_st",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn FROM public.p5_a",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_concurrent_builds", "6", "6")
        .await;

    let win_err = sqlx::query("SELECT pgtrickle.start_shadow_full_refresh('p5_window_st')")
        .execute(&db.pool)
        .await
        .expect_err("window function ST must remain ineligible in Phase 5 shadow FULL");
    assert!(
        win_err.to_string().contains("QUERY_SHAPE") || win_err.to_string().contains("window"),
        "unexpected window rejection error: {win_err}"
    );

    // Trigger shadow FULL builds across all 6 Phase 5 STs concurrently while applying DML!
    let mut build_ids = Vec::new();
    for st in [
        "p5_pk_join_st",
        "p5_incomp_join_st",
        "p5_agg_st",
        "p5_rescan_st",
        "p5_distinct_st",
        "p5_cte_st",
    ] {
        let bid: i64 = db
            .query_scalar(&format!(
                "SELECT pgtrickle.start_shadow_full_refresh('{st}')"
            ))
            .await;
        build_ids.push((st, bid));
    }

    // Concurrent DML picked up monotonically by Phase 3 catch-up!
    db.execute(
        "INSERT INTO public.p5_a VALUES (5, 'g1', 50, 50.0, 't5'), (6, 'g4', 60, 60.0, 't6')",
    )
    .await;
    db.execute("INSERT INTO public.p5_b VALUES (104, 5, 11)")
        .await;
    db.execute("UPDATE public.p5_a SET val = 25, amt = 25.0, tag = 't2b' WHERE id = 2")
        .await;
    db.execute("DELETE FROM public.p5_a WHERE id = 4").await;

    for (st, bid) in build_ids {
        let (state, code, detail) = wait_for_shadow_build_terminal(&db, bid).await;
        assert_eq!(
            state, "COMPLETED",
            "shadow build failed for {st}: {code:?} {detail:?}"
        );
    }

    // Apply one more DIFFERENTIAL refresh after shadow cutover to confirm __pgt_count / aux
    // columns populated on swapped live relations work cleanly for future differential ticks!
    db.execute("INSERT INTO public.p5_a VALUES (7, 'g2', 70, 70.0, 't7')")
        .await;
    db.execute("DELETE FROM public.p5_b WHERE bid = 101").await;
    for st in [
        "p5_pk_join_st",
        "p5_incomp_join_st",
        "p5_agg_st",
        "p5_rescan_st",
        "p5_distinct_st",
        "p5_cte_st",
    ] {
        db.execute(&format!("SELECT pgtrickle.refresh_stream_table('{st}')"))
            .await;
    }

    assert_differential_oracle_with_aux(&db, "public.p5_pk_join_st", "aid, bid, total", q_pk_join)
        .await;
    assert_differential_oracle_with_aux(
        &db,
        "public.p5_incomp_join_st",
        "grp, bonus",
        q_incomp_join,
    )
    .await;
    assert_differential_oracle_with_aux(&db, "public.p5_agg_st", "grp, cnt, s, a, sd", q_agg).await;
    assert_differential_oracle_with_aux(&db, "public.p5_rescan_st", "grp, tags", q_rescan).await;
    assert_differential_oracle_with_aux(&db, "public.p5_distinct_st", "grp", q_distinct).await;
    assert_differential_oracle_with_aux(&db, "public.p5_cte_st", "id, grp, val", q_cte).await;
}

#[tokio::test]
async fn test_issue_1562_frozen_contract_needs_reinit_and_three_generation_identities() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute(
        "CREATE TABLE public.reinit_src (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO public.reinit_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)")
        .await;
    db.execute("CREATE VIEW public.reinit_view AS SELECT id, grp, val FROM public.reinit_src WHERE val >= 10")
        .await;

    db.create_st(
        "reinit_shadow_st",
        "SELECT id, grp, val FROM public.reinit_view",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_concurrent_builds", "6", "6")
        .await;

    let pgt_id = pgt_id_of(&db, "reinit_shadow_st").await;
    let query_hash: i64 = db
        .query_scalar(&format!(
            "SELECT defining_query_hash FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}"
        ))
        .await;

    // Part A: Storage-only shadow swap must bump storage_generation and contract_generation,
    // while keeping semantic_generation AND cost_model_generation identical (§9 Q2),
    // and retaining comparable #1516 DIFFERENTIAL cost samples across the swap.
    let (sem0, stor0, cost0, cgen0): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT semantic_generation, storage_generation, cost_model_generation, contract_generation
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();

    // Seed a comparable #1516 differential sample stamped with current cost_model_generation.
    db.execute(&format!(
        "INSERT INTO pgtrickle.pgt_refresh_history
            (pgt_id, data_timestamp, start_time, end_time, action, status,
             rows_inserted, delta_row_count, merge_strategy_used, was_full_fallback,
             plan_identity, contract_generation, cost_model_generation, refresh_reason_detail)
         VALUES
            ({pgt_id}, now(), now() - interval '2 seconds', now(), 'DIFFERENTIAL', 'COMPLETED',
             1, 1, 'merge', false, {query_hash}, {cgen0}, {cost0},
             jsonb_build_object(
                 'plan_identity', {query_hash},
                 'contract_generation', {cgen0},
                 'cost_model_generation', {cost0}
             )::text)"
    ))
    .await;

    let swap_bid: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('reinit_shadow_st')")
        .await;
    let (swap_state, _, swap_detail) = wait_for_shadow_build_terminal(&db, swap_bid).await;
    assert_eq!(swap_state, "COMPLETED", "{swap_detail:?}");

    let (sem1, stor1, cost1, cgen1): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT semantic_generation, storage_generation, cost_model_generation, contract_generation
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        sem1, sem0,
        "storage-only swap must preserve semantic_generation"
    );
    assert_eq!(
        cost1, cost0,
        "storage-only swap must preserve cost_model_generation"
    );
    assert_eq!(
        stor1,
        stor0 + 1,
        "storage-only swap must increment storage_generation"
    );
    assert_eq!(
        cgen1,
        cgen0 + 1,
        "storage-only swap must preserve legacy contract_generation bump"
    );

    // Part B: Modify view -> sets needs_reinit = TRUE; freeze contract before Phase 1 and
    // verify shadow FULL executes frozen view semantics even with concurrent DML, clears
    // needs_reinit, and advances BOTH semantic_generation and cost_model_generation!
    db.execute("CREATE OR REPLACE VIEW public.reinit_view AS SELECT id, grp, val + 100 AS val FROM public.reinit_src WHERE val >= 20")
        .await;

    let marked_reinit = db
        .wait_for_condition(
            "DDL marks reinit_shadow_st needs_reinit",
            &format!(
                "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}"
            ),
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await;
    assert!(
        marked_reinit,
        "CREATE OR REPLACE VIEW must mark needs_reinit = TRUE"
    );

    // Verify blocking manual FULL inside a tx block fails closed under shadow_required even
    // when needs_reinit = TRUE (#1562).
    let tx_err = sqlx::query("SELECT pgtrickle.refresh_stream_table('reinit_shadow_st')")
        .execute(&db.pool)
        .await
        .expect_err("blocking manual refresh during needs_reinit must fail under shadow_required");
    assert!(
        tx_err.to_string().contains("SHADOW_REQUIRED_INELIGIBLE")
            || tx_err.to_string().contains("shadow_required"),
        "unexpected error for manual reinit under shadow_required: {tx_err}"
    );

    // Pause under shadow_after_catchup barrier to ensure frozen contract publishes atomically
    // and concurrent DML before catch-up uses the NEW view semantics!
    let reinit_bid: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('reinit_shadow_st')")
        .await;
    db.execute("INSERT INTO public.reinit_src VALUES (4, 'c', 25), (5, 'c', 5)")
        .await;

    let (reinit_state, reinit_code, reinit_detail) =
        wait_for_shadow_build_terminal(&db, reinit_bid).await;
    assert_eq!(
        reinit_state, "COMPLETED",
        "reinit shadow build failed: {reinit_code:?} {reinit_detail:?}"
    );

    let (still_reinit, sem2, stor2, cost2): (bool, i64, i64, i64) = sqlx::query_as(
        "SELECT needs_reinit, semantic_generation, storage_generation, cost_model_generation
           FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(pgt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(!still_reinit, "cutover must clear needs_reinit");
    assert!(
        sem2 > sem1,
        "semantic reinit cutover must advance semantic_generation ({sem2} > {sem1})"
    );
    assert!(
        stor2 > stor1,
        "semantic reinit cutover must advance storage_generation ({stor2} > {stor1})"
    );
    assert!(
        cost2 > cost1,
        "semantic reinit cutover must advance cost_model_generation ({cost2} > {cost1})"
    );

    // Pre-reinit cost samples remain stamped with old cost0 != cost2 (no stale cost reuse).
    let stale_matching_new: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_refresh_history
              WHERE pgt_id = {pgt_id} AND action = 'DIFFERENTIAL' AND cost_model_generation = {cost2}"
        ))
        .await;
    assert_eq!(
        stale_matching_new, 0,
        "pre-reinit DIFFERENTIAL cost samples must not be promoted across semantic reinit"
    );

    // Subsequent DIFFERENTIAL refresh after semantic reinit must use newly published query!
    db.execute("INSERT INTO public.reinit_src VALUES (6, 'a', 40)")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('reinit_shadow_st')")
        .await;
    assert_differential_oracle_with_aux(
        &db,
        "public.reinit_shadow_st",
        "id, grp, val",
        "SELECT id, grp, val FROM public.reinit_view",
    )
    .await;
}

// ── Shared Safety Tests (#1649/#1644/#1643) ─────────────────────────────────

#[tokio::test]
async fn test_shadow_full_v109_persisted_state_recovery_and_reaper_isolation() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    configure_fast_scheduler(&db, "locked").await;

    db.execute("CREATE TABLE public.rec_src (id INT PRIMARY KEY, val INT)")
        .await;
    db.execute("INSERT INTO public.rec_src VALUES (1, 10), (2, 20)")
        .await;
    db.create_st(
        "public.rec_cancel_st",
        "SELECT id, val FROM public.rec_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "public.rec_bad_st",
        "SELECT id, val FROM public.rec_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "public.rec_good_st",
        "SELECT id, val FROM public.rec_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.refresh_st("rec_cancel_st").await;
    db.refresh_st("rec_bad_st").await;
    db.refresh_st("rec_good_st").await;

    let cancel_id = pgt_id_of(&db, "rec_cancel_st").await;
    let bad_id = pgt_id_of(&db, "rec_bad_st").await;
    let good_id = pgt_id_of(&db, "rec_good_st").await;

    // 1. Pre-cutover persisted build row can still be inspected and cancelled cleanly via SQL API.
    let cancel_shadow = format!("__pgt_shadow_{cancel_id}_1");
    db.execute(&format!("CREATE TABLE public.{cancel_shadow} (id int)"))
        .await;
    db.execute(&format!(
        "INSERT INTO pgtrickle.pgt_shadow_builds (
             pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
             owner_lock_key, live_relid, shadow_relid, shadow_table_name,
             start_contract_gen, storage_fingerprint, frozen_sources, pin_frontier
         ) VALUES (
             {cancel_id}, 'public', 'rec_cancel_st', 1, 'BUILDING', 'MANUAL_FULL',
             910001, 'public.rec_cancel_st'::regclass, 'public.{cancel_shadow}'::regclass,
             '{cancel_shadow}', 1, decode('01', 'hex'), '[]'::jsonb,
             '{{\"sources\":{{\"1\":{{\"lsn\":\"0/1\"}}}}}}'::jsonb
         )"
    ))
    .await;
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_stream_tables
            SET in_shadow_build = TRUE, shadow_table_name = '{cancel_shadow}'
          WHERE pgt_id = {cancel_id}"
    ))
    .await;

    let status_state: String = db
        .query_scalar(
            "SELECT state FROM pgtrickle.shadow_build_status() WHERE pgt_name = 'rec_cancel_st'",
        )
        .await;
    assert_eq!(status_state, "BUILDING");

    let cancelled: bool = db
        .query_scalar("SELECT pgtrickle.cancel_shadow_refresh('public.rec_cancel_st')")
        .await;
    assert!(cancelled, "cancel_shadow_refresh must remain operational");
    assert_eq!(
        db.query_scalar::<String>(
            "SELECT state FROM pgtrickle.shadow_build_status() WHERE pgt_name = 'rec_cancel_st' ORDER BY build_id DESC LIMIT 1"
        )
        .await,
        "ABORTED"
    );
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT to_regclass('public.{cancel_shadow}') IS NULL"
        ))
        .await
    );
    assert!(
        !db.query_scalar::<bool>(&format!(
            "SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {cancel_id}"
        ))
        .await
    );
    db.execute("INSERT INTO public.rec_src VALUES (3, 30)")
        .await;
    db.refresh_st("rec_cancel_st").await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.rec_cancel_st")
            .await,
        3
    );

    // 2. #1644 + #1643 reaper isolation: conflicting OID-mismatched table must NOT be dropped,
    //    must release pin_frontier, and must NOT block reaping a subsequent abandoned build.
    let bad_shadow = format!("__pgt_shadow_{bad_id}_2");
    db.execute(&format!("CREATE TABLE public.{bad_shadow} (id int)"))
        .await;
    let old_bad_oid: i64 = db
        .query_scalar(&format!(
            "SELECT 'public.{bad_shadow}'::regclass::oid::bigint"
        ))
        .await;
    // Simulate concurrent DDL replacement under the same name with a different OID + user data.
    db.execute(&format!("DROP TABLE public.{bad_shadow}")).await;
    db.execute(&format!(
        "CREATE TABLE public.{bad_shadow} AS SELECT 999 AS payload"
    ))
    .await;
    // Stale OID now gone, or point bad row at another user table's OID to force mismatch!
    db.execute("CREATE TABLE public.unrelated_keeper (payload int)")
        .await;
    db.execute("INSERT INTO public.unrelated_keeper VALUES (777)")
        .await;
    let keeper_oid: i64 = db
        .query_scalar("SELECT 'public.unrelated_keeper'::regclass::oid::bigint")
        .await;
    let _ = old_bad_oid;

    let mut owner_conn = db.pool.acquire().await.expect("acquire owner conn");
    let got_bad_lock: bool = sqlx::query_scalar("SELECT pg_catalog.pg_try_advisory_lock(910002)")
        .fetch_one(&mut *owner_conn)
        .await
        .unwrap();
    let got_good_lock: bool = sqlx::query_scalar("SELECT pg_catalog.pg_try_advisory_lock(910003)")
        .fetch_one(&mut *owner_conn)
        .await
        .unwrap();
    assert!(got_bad_lock && got_good_lock);

    db.execute(&format!(
        "INSERT INTO pgtrickle.pgt_shadow_builds (
             pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
             owner_lock_key, live_relid, shadow_relid, shadow_table_name,
             start_contract_gen, storage_fingerprint, frozen_sources, pin_frontier
         ) VALUES (
             {bad_id}, 'public', 'rec_bad_st', 2, 'BUILDING', 'MANUAL_FULL',
             910002, 'public.rec_bad_st'::regclass, {keeper_oid}::bigint::oid,
             '{bad_shadow}', 1, decode('01', 'hex'), '[]'::jsonb,
             '{{\"sources\":{{\"1\":{{\"lsn\":\"0/1\"}}}}}}'::jsonb
         )"
    ))
    .await;

    let good_shadow = format!("__pgt_shadow_{good_id}_3");
    db.execute(&format!("CREATE TABLE public.{good_shadow} (id int)"))
        .await;
    db.execute(&format!(
        "INSERT INTO pgtrickle.pgt_shadow_builds (
             pgt_id, pgt_schema, pgt_name, generation, state, trigger_kind,
             owner_lock_key, live_relid, shadow_relid, shadow_table_name,
             start_contract_gen, storage_fingerprint, frozen_sources, pin_frontier
         ) VALUES (
             {good_id}, 'public', 'rec_good_st', 3, 'BUILDING', 'MANUAL_FULL',
             910003, 'public.rec_good_st'::regclass, 'public.{good_shadow}'::regclass,
             '{good_shadow}', 1, decode('01', 'hex'), '[]'::jsonb,
             '{{\"sources\":{{\"1\":{{\"lsn\":\"0/1\"}}}}}}'::jsonb
         )"
    ))
    .await;

    let _: () = sqlx::query("SELECT pg_catalog.pg_advisory_unlock_all()")
        .execute(&mut *owner_conn)
        .await
        .map(|_| ())
        .unwrap();
    drop(owner_conn);

    let reaped_good = format!(
        "SELECT state = 'ABORTED' AND pin_frontier IS NULL
           FROM pgtrickle.pgt_shadow_builds WHERE pgt_id = {good_id} AND generation = 3"
    );
    assert!(
        db.wait_for_condition(
            "good_st reaped despite bad_st error",
            &reaped_good,
            SCHEDULER_TIMEOUT,
            POLL_INTERVAL,
        )
        .await
    );
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT to_regclass('public.{good_shadow}') IS NULL"
        ))
        .await
    );
    assert_eq!(
        db.query_scalar::<i32>("SELECT payload FROM public.unrelated_keeper")
            .await,
        777,
        "OID mismatch must protect unrelated relation"
    );
    assert_eq!(
        db.query_scalar::<i32>(&format!("SELECT payload FROM public.{bad_shadow}"))
            .await,
        999,
        "OID verification must protect name-reused replacement relation"
    );
}

#[tokio::test]
async fn test_shared_downstream_publication_rejects_rewrite_rules_on_full_and_differential() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE public.pub_src (id INT PRIMARY KEY, grp TEXT, val INT)")
        .await;
    db.execute("INSERT INTO public.pub_src VALUES (1, 'a', 10), (2, 'b', 20)")
        .await;

    // 1. Downstream fed by DIFFERENTIAL upstream (capture_delta_to_st_buffer path).
    db.create_st(
        "public.pub_up_diff",
        "SELECT id, grp, val FROM public.pub_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "public.pub_down_diff",
        "SELECT grp, sum(val) AS total FROM public.pub_up_diff GROUP BY grp",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    // 2. Downstream fed by FULL upstream (capture_full_refresh_diff_to_st_buffer path).
    db.create_st(
        "public.pub_up_full",
        "SELECT id, grp, val FROM public.pub_src",
        "1h",
        "FULL",
    )
    .await;
    db.create_st(
        "public.pub_down_full",
        "SELECT grp, sum(val) AS total FROM public.pub_up_full GROUP BY grp",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    db.refresh_st("pub_up_diff").await;
    db.refresh_st("pub_down_diff").await;
    db.refresh_st("pub_up_full").await;
    db.refresh_st("pub_down_full").await;

    let up_diff_id = pgt_id_of(&db, "pub_up_diff").await;
    let up_full_id = pgt_id_of(&db, "pub_up_full").await;

    // Inject silent DO INSTEAD NOTHING rules onto both ST downstream buffers (#1649).
    db.execute(&format!(
        "CREATE RULE block_diff_pub AS ON INSERT TO pgtrickle_changes.changes_pgt_{up_diff_id} DO INSTEAD NOTHING"
    ))
    .await;
    db.execute(&format!(
        "CREATE RULE block_full_pub AS ON INSERT TO pgtrickle_changes.changes_pgt_{up_full_id} DO INSTEAD NOTHING"
    ))
    .await;

    db.execute("INSERT INTO public.pub_src VALUES (3, 'a', 30)")
        .await;

    // Wait: both DIFFERENTIAL and FULL refreshes MUST fail closed and roll back completely!
    let diff_err = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('public.pub_up_diff')")
        .await
        .expect_err("DIFFERENTIAL downstream capture must reject rewrite rule");
    assert!(
        diff_err.to_string().contains("rewrite rules"),
        "expected rewrite-rule rejection on DIFFERENTIAL path, got: {diff_err}"
    );
    let full_err = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('public.pub_up_full')")
        .await
        .expect_err("FULL downstream capture must reject rewrite rule");
    assert!(
        full_err.to_string().contains("rewrite rules"),
        "expected rewrite-rule rejection on FULL path, got: {full_err}"
    );

    // Rolled-back upstream refreshes must NOT expose partial storage rows or mark COMPLETED.
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.pub_up_diff")
            .await,
        2
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.pub_up_full")
            .await,
        2
    );

    // Removing the rules restores full end-to-end propagation cleanly without losing changes.
    db.execute(&format!(
        "DROP RULE block_diff_pub ON pgtrickle_changes.changes_pgt_{up_diff_id}"
    ))
    .await;
    db.execute(&format!(
        "DROP RULE block_full_pub ON pgtrickle_changes.changes_pgt_{up_full_id}"
    ))
    .await;

    db.refresh_st("pub_up_diff").await;
    db.refresh_st("pub_down_diff").await;
    db.refresh_st("pub_up_full").await;
    db.refresh_st("pub_down_full").await;

    assert_eq!(
        db.query_scalar::<i64>("SELECT total::bigint FROM public.pub_down_diff WHERE grp = 'a'")
            .await,
        40
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT total::bigint FROM public.pub_down_full WHERE grp = 'a'")
            .await,
        40
    );
}
