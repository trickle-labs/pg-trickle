//! End-to-end tests for `#1519 Phase 2` / `#1559`: minimal same-query
//! availability-preserving shadow FULL refresh (scans, projections, filters,
//! `UNION ALL`, zero downstream consumers) running in the live PostgreSQL
//! background scheduler and worker processes.

mod e2e;

use e2e::E2eDb;
use sqlx::{AssertSqlSafe, Postgres, pool::PoolConnection};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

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
        "shadow_diff_insert" => 110,
        "shadow_after_direct_append" => 111,
        other => panic!("unknown shadow test barrier phase '{other}'"),
    }
}

fn plan_summary(plan: &serde_json::Value, staged_rows: i64) -> serde_json::Value {
    fn visit(node: &serde_json::Value, nodes: &mut Vec<serde_json::Value>) {
        if let Some(object) = node.as_object() {
            if let Some(node_type) = object.get("Node Type").and_then(|v| v.as_str()) {
                nodes.push(serde_json::json!({
                    "node": node_type,
                    "width": object.get("Plan Width"),
                    "actual_rows": object.get("Actual Rows"),
                    "relation": object.get("Relation Name"),
                    "index": object.get("Index Name"),
                    "sort_method": object.get("Sort Method"),
                    "sort_space_kb": object.get("Sort Space Used"),
                    "peak_memory_kb": object.get("Peak Memory Usage"),
                }));
            }
            if let Some(children) = object.get("Plans").and_then(|v| v.as_array()) {
                for child in children {
                    visit(child, nodes);
                }
            }
        }
    }

    let root = &plan[0];
    let plan_root = &root["Plan"];
    let mut nodes = Vec::new();
    visit(plan_root, &mut nodes);
    let max_width = nodes
        .iter()
        .filter_map(|node| node["width"].as_u64())
        .max()
        .unwrap_or_default();
    let peak_memory_kb = nodes
        .iter()
        .filter_map(|node| node["peak_memory_kb"].as_u64())
        .max()
        .unwrap_or_default();
    let sort_space_kb = nodes
        .iter()
        .filter_map(|node| node["sort_space_kb"].as_u64())
        .sum::<u64>();
    let temp_read = plan_root["Temp Read Blocks"].as_u64().unwrap_or_default();
    let temp_written = plan_root["Temp Written Blocks"]
        .as_u64()
        .unwrap_or_default();
    serde_json::json!({
        "execution_ms": root["Execution Time"],
        "staged_rows": staged_rows,
        "max_plan_width_bytes": max_width,
        "peak_node_memory_kb": peak_memory_kb,
        "sort_space_kb": sort_space_kb,
        "planning": root.get("Planning"),
        "wal_records": plan_root.get("WAL Records"),
        "wal_fpi": plan_root.get("WAL FPI"),
        "wal_bytes": plan_root.get("WAL Bytes"),
        "shared_hit_blocks": plan_root["Shared Hit Blocks"],
        "shared_read_blocks": plan_root["Shared Read Blocks"],
        "temp_read_blocks": temp_read,
        "temp_written_blocks": temp_written,
        "temp_io_bytes": (temp_read + temp_written) * 8192,
        "node_types": nodes
            .iter()
            .filter_map(|node| node["node"].as_str())
            .collect::<Vec<_>>(),
    })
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

fn docker_memory_bytes(container_id: &str) -> Option<u64> {
    let output = std::process::Command::new("docker")
        .args([
            "stats",
            "--no-stream",
            "--format",
            "{{.MemUsage}}",
            container_id,
        ])
        .output()
        .ok()?;
    let usage = String::from_utf8(output.stdout).ok()?;
    let used = usage.trim().split('/').next()?.trim();
    let split = used
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(used.len());
    let amount = used[..split].parse::<f64>().ok()?;
    let unit = used[split..].trim().to_ascii_lowercase();
    let multiplier = match unit.as_str() {
        "b" => 1.0,
        "kb" | "kib" => 1024.0,
        "mb" | "mib" => 1024.0_f64.powi(2),
        "gb" | "gib" => 1024.0_f64.powi(3),
        _ => return None,
    };
    Some((amount * multiplier) as u64)
}

async fn run_sparse_worker_trial(
    db: &E2eDb,
    st_name: &str,
    source_names: &[&str],
    enabled: bool,
    change_sql: &str,
    expected_path: &str,
) -> serde_json::Value {
    let pgt_id = pgt_id_of(db, st_name).await;
    let value = if enabled { "on" } else { "off" };
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_experimental_sparse_catchup",
        value,
        value,
    )
    .await;
    assert_eq!(
        db.show_setting("pg_trickle.shadow_experimental_sparse_catchup")
            .await,
        value,
        "experimental dispatch GUC must bind to this worker"
    );
    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(db, st_name, "shadow_before_catchup").await;
    let build_id: i64 = db
        .query_scalar(&format!(
            "SELECT pgtrickle.start_shadow_full_refresh('{st_name}')"
        ))
        .await;
    wait_for_shadow_barrier(db, pgt_id, "shadow_before_catchup", blocker_pid).await;
    db.execute(change_sql).await;
    let mut captured_changes = 0;
    for source_name in source_names {
        let source_oid = db.table_oid(source_name).await;
        let change_buffer = db.change_buffer_table(source_oid as i64).await;
        captured_changes += db.count(&change_buffer).await;
    }
    assert!(
        captured_changes > 0,
        "worker comparison must stage source changes from {source_names:?}"
    );
    let (temp_before, wal_before): (i64, i64) = sqlx::query_as(
        "SELECT d.temp_bytes, w.wal_bytes::bigint
           FROM pg_catalog.pg_stat_database d CROSS JOIN pg_catalog.pg_stat_wal w
          WHERE d.datname = pg_catalog.current_database()",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read worker I/O counters before catch-up");

    let container_id = db.container_id().to_string();
    let sampling = Arc::new(AtomicBool::new(true));
    let peak_memory = Arc::new(AtomicU64::new(
        docker_memory_bytes(&container_id).unwrap_or_default(),
    ));
    let sampling_task = {
        let sampling = Arc::clone(&sampling);
        let peak_memory = Arc::clone(&peak_memory);
        let container_id = container_id.clone();
        tokio::spawn(async move {
            while sampling.load(Ordering::Relaxed) {
                if let Some(bytes) = docker_memory_bytes(&container_id) {
                    peak_memory.fetch_max(bytes, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    let wall_start = Instant::now();
    release_shadow_barrier(barrier_conn, pgt_id, "shadow_before_catchup").await;
    let (state, code, detail) = wait_for_shadow_build_terminal(db, build_id).await;
    let wall_ms = wall_start.elapsed().as_millis() as u64;
    sampling.store(false, Ordering::Relaxed);
    sampling_task.await.expect("join memory sampler");
    clear_shadow_chaos(db).await;
    assert_eq!(state, "COMPLETED", "{code:?} {detail:?}");

    let (temp_after, wal_after): (i64, i64) = sqlx::query_as(
        "SELECT d.temp_bytes, w.wal_bytes::bigint
           FROM pg_catalog.pg_stat_database d CROSS JOIN pg_catalog.pg_stat_wal w
          WHERE d.datname = pg_catalog.current_database()",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read worker I/O counters after catch-up");
    let logs = std::process::Command::new("docker")
        .args(["logs", "--tail", "2000", &container_id])
        .output()
        .expect("read worker logs");
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    let round_lines: Vec<_> = logs
        .lines()
        .filter(|line| {
            line.contains("SHADOW_CATCHUP_ROUND") && line.contains(&format!("build_id={build_id}"))
        })
        .collect();
    let sum_field = |field: &str| {
        round_lines
            .iter()
            .filter_map(|line| {
                line.split_whitespace()
                    .find_map(|part| part.strip_prefix(&format!("{field}=")))
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .sum::<u64>()
    };
    serde_json::json!({
        "build_id": build_id,
        "mode": if enabled { "experimental" } else { "general" },
        "expected_path": expected_path,
        "observed_paths": round_lines.iter().filter_map(|line| {
            line.split_whitespace().find_map(|part| part.strip_prefix("delta_apply_path="))
        }).collect::<Vec<_>>(),
        "rounds": round_lines.len(),
        "captured_changes": captured_changes,
        "round_ms": sum_field("round_ms"),
        "wall_to_terminal_ms": wall_ms,
        "cdc_input_rows": sum_field("cdc_input_rows_estimate"),
        "delta_rows": sum_field("delta_materialized_rows"),
        "applied_rows": sum_field("applied_delta_rows"),
        "cdc_staging_ms": sum_field("cdc_staging_ms"),
        "dvm_generation_ms": sum_field("dvm_generation_ms"),
        "delta_materialization_ms": sum_field("delta_materialization_ms"),
        "shadow_apply_ms": sum_field("shadow_apply_ms"),
        "temp_bytes": temp_after.saturating_sub(temp_before),
        "wal_bytes": wal_after.saturating_sub(wal_before),
        "peak_container_memory_bytes": peak_memory.load(Ordering::Relaxed),
    })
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

async fn set_direct_append_worker_setting(db: &E2eDb, enabled: bool) {
    let value = if enabled { "on" } else { "off" };
    db.alter_system_set_and_wait("pg_trickle.shadow_direct_append_experimental", value, value)
        .await;
}

async fn set_mixed_direct_append_worker_setting(db: &E2eDb, enabled: bool) {
    let value = if enabled { "on" } else { "off" };
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_direct_append_mixed_experimental",
        value,
        value,
    )
    .await;
}

async fn set_shadow_plan_logging(db: &E2eDb, enabled: bool) {
    let database: String = db.query_scalar("SELECT current_database()").await;
    db.execute(&format!(
        "ALTER DATABASE \"{}\" SET pg_trickle.log_delta_sql = {}",
        database.replace('"', "\"\""),
        enabled
    ))
    .await;
}

fn shadow_delta_plan(container_id: &str, st_name: &str) -> String {
    let path = format!("/tmp/delta_plans/public_{st_name}.json");
    let output = std::process::Command::new("docker")
        .args(["exec", container_id, "cat", &path])
        .output()
        .expect("read generated catch-up plan");
    assert!(
        output.status.success(),
        "could not read catch-up plan {path}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

type ShadowRelationSizes = (i64, i64, i64, i64, i64);

async fn shadow_relation_sizes(db: &E2eDb, build_id: i64) -> ShadowRelationSizes {
    sqlx::query_as(
        "SELECT pg_catalog.pg_relation_size(live_relid), \
                pg_catalog.pg_total_relation_size(live_relid), \
                pg_catalog.pg_relation_size(shadow_relid), \
                pg_catalog.pg_total_relation_size(shadow_relid), \
                pg_catalog.pg_indexes_size(shadow_relid) \
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(build_id)
    .fetch_one(&db.pool)
    .await
    .expect("read pre-catch-up relation sizes")
}

async fn start_shadow_at_catchup(
    db: &E2eDb,
    pgt_id: i64,
    st_name: &str,
    direct_append: bool,
) -> (i64, PoolConnection<Postgres>) {
    start_shadow_with_direct_append_modes(db, pgt_id, st_name, direct_append, false).await
}

async fn start_shadow_with_direct_append_modes(
    db: &E2eDb,
    pgt_id: i64,
    st_name: &str,
    direct_append: bool,
    mixed_direct_append: bool,
) -> (i64, PoolConnection<Postgres>) {
    set_direct_append_worker_setting(db, direct_append).await;
    set_mixed_direct_append_worker_setting(db, mixed_direct_append).await;
    let (barrier, blocker_pid) = hold_shadow_barrier(db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(db, st_name, "shadow_before_catchup").await;
    let build_id: i64 = db
        .query_scalar(&format!(
            "SELECT pgtrickle.start_shadow_full_refresh('public.{st_name}')"
        ))
        .await;
    wait_for_shadow_barrier(db, pgt_id, "shadow_before_catchup", blocker_pid).await;
    (build_id, barrier)
}

fn shadow_catchup_log(container_id: &str, build_id: i64) -> String {
    let output = std::process::Command::new("docker")
        .args(["logs", "--tail", "4000", container_id])
        .output()
        .expect("read worker catch-up metrics");
    assert!(
        output.status.success(),
        "docker logs failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    logs.lines()
        .find(|line| {
            line.contains(&format!("build_id={build_id}")) && line.contains("SHADOW_CATCHUP_ROUND")
        })
        .unwrap_or_else(|| panic!("missing catch-up telemetry for build {build_id}\n{logs}"))
        .to_string()
}

fn shadow_round_metric(round: &str, name: &str) -> i64 {
    let prefix = format!("{name}=");
    round
        .split_whitespace()
        .find_map(|field| field.strip_prefix(&prefix)?.parse().ok())
        .unwrap_or_else(|| panic!("missing {name} in catch-up telemetry: {round}"))
}

async fn backend_wal_bytes(db: &E2eDb, pid: i32) -> Option<i64> {
    sqlx::query_scalar(
        "SELECT wal_bytes::bigint
           FROM pg_catalog.pg_stat_get_backend_wal($1) AS w(
               wal_records bigint, wal_fpi bigint, wal_bytes numeric,
               wal_buffers_full bigint, stats_reset timestamptz)",
    )
    .bind(pid)
    .fetch_optional(&db.pool)
    .await
    .ok()
    .flatten()
}

async fn finish_shadow_benchmark_path(
    db: &E2eDb,
    is_direct: bool,
    pgt_id: i64,
    build_id: i64,
    barrier: PoolConnection<Postgres>,
) -> serde_json::Value {
    let relation_sizes = shadow_relation_sizes(db, build_id).await;
    let work_mem: String = db.query_scalar("SHOW work_mem").await;
    db.execute("SELECT pg_catalog.pg_sleep(1.1)").await;
    db.execute("SELECT pg_catalog.pg_stat_clear_snapshot()")
        .await;
    let before: (i64, i64, i64, String) = sqlx::query_as(
        "SELECT d.temp_bytes::bigint, d.blks_read, d.blks_hit,
                pg_catalog.pg_current_wal_insert_lsn()::text
           FROM pg_catalog.pg_stat_database d
          WHERE d.datname = current_database()",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read pre-catch-up I/O counters");
    let worker_pid: Option<i32> = sqlx::query_scalar(
        "SELECT worker_pid FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(build_id)
    .fetch_one(&db.pool)
    .await
    .expect("read shadow worker PID");
    let worker_wal_before = match worker_pid {
        Some(pid) => backend_wal_bytes(db, pid).await,
        None => None,
    };
    let sampling = Arc::new(AtomicBool::new(true));
    let sampled_worker_wal = Arc::new(AtomicI64::new(worker_wal_before.unwrap_or_default()));
    let sampling_task = if let Some(pid) = worker_pid {
        let pool = db.pool.clone();
        let sampling = Arc::clone(&sampling);
        let sampled_worker_wal = Arc::clone(&sampled_worker_wal);
        Some(tokio::spawn(async move {
            while sampling.load(Ordering::Relaxed) {
                let wal_bytes = sqlx::query_scalar::<_, Option<i64>>(
                    "SELECT wal_bytes::bigint
                       FROM pg_catalog.pg_stat_get_backend_wal($1) AS w(
                           wal_records bigint, wal_fpi bigint, wal_bytes numeric,
                           wal_buffers_full bigint, stats_reset timestamptz)",
                )
                .bind(pid)
                .fetch_optional(&pool)
                .await
                .unwrap_or_default()
                .flatten();
                if let Some(wal_bytes) = wal_bytes {
                    sampled_worker_wal.fetch_max(wal_bytes, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }))
    } else {
        None
    };
    let wall_start = std::time::Instant::now();
    release_shadow_barrier(barrier, pgt_id, "shadow_before_catchup").await;
    let (state, code, detail) = wait_for_shadow_build_terminal(db, build_id).await;
    sampling.store(false, Ordering::Relaxed);
    if let Some(task) = sampling_task {
        task.await.expect("join worker WAL sampler");
    }
    assert_eq!(state, "COMPLETED", "worker failed: {code:?} {detail:?}");
    let wall_ms = wall_start.elapsed().as_millis() as u64;
    let after_wal_lsn: String = db
        .query_scalar("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .await;
    db.execute("SELECT pg_catalog.pg_sleep(1.1)").await;
    db.execute("SELECT pg_catalog.pg_stat_clear_snapshot()")
        .await;
    let after: (i64, i64, i64) = sqlx::query_as(
        "SELECT d.temp_bytes::bigint, d.blks_read, d.blks_hit
           FROM pg_catalog.pg_stat_database d
          WHERE d.datname = current_database()",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read post-catch-up I/O counters");
    let wal_lsn_bytes: i64 =
        sqlx::query_scalar("SELECT pg_catalog.pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)::bigint")
            .bind(&after_wal_lsn)
            .bind(&before.3)
            .fetch_one(&db.pool)
            .await
            .expect("measure WAL LSN distance");
    let worker_wal_after = match worker_pid {
        Some(pid) => backend_wal_bytes(db, pid).await,
        None => None,
    };
    if let Some(wal_bytes) = worker_wal_after {
        sampled_worker_wal.fetch_max(wal_bytes, Ordering::Relaxed);
    }
    let worker_wal_since_release = worker_wal_before.map(|before| {
        sampled_worker_wal
            .load(Ordering::Relaxed)
            .saturating_sub(before)
    });
    let round = shadow_catchup_log(db.container_id(), build_id);
    let complete_round_ms = shadow_round_metric(&round, "round_ms");
    let applied_rows = shadow_round_metric(&round, "applied_delta_rows");
    let worker_delta_work_mem_mb = shadow_round_metric(&round, "delta_work_mem_mb");
    let metric = |name| shadow_round_metric(&round, name);
    let path = round
        .split_whitespace()
        .find_map(|field| field.strip_prefix("delta_apply_path="))
        .expect("worker catch-up path telemetry");
    assert_eq!(
        path == "direct_append",
        is_direct,
        "worker dispatch did not match requested path: {round}"
    );
    serde_json::json!({
        "path": path,
        "build_id": build_id,
        "worker_wall_ms": wall_ms,
        "complete_round_ms": complete_round_ms,
        "round_throughput_rows_per_second": if complete_round_ms > 0 { applied_rows as f64 * 1000.0 / complete_round_ms as f64 } else { 0.0 },
        "cdc_input_rows_estimate": metric("cdc_input_rows_estimate"),
        "cdc_stage_bytes": metric("cdc_stage_bytes"),
        "cdc_stage_temp_read_bytes": metric("cdc_stage_temp_read_bytes"),
        "cdc_stage_temp_write_bytes": metric("cdc_stage_temp_write_bytes"),
        "cdc_staging_ms": metric("cdc_staging_ms"),
        "direct_append_classification_ms": metric("direct_append_classification_ms"),
        "direct_class_temp_read_bytes": metric("direct_class_temp_read_bytes"),
        "direct_class_temp_write_bytes": metric("direct_class_temp_write_bytes"),
        "dvm_generation_ms": metric("dvm_generation_ms"),
        "delta_materialized_rows": metric("delta_materialized_rows"),
        "delta_materialized_bytes": metric("delta_materialized_bytes"),
        "delta_materialization_ms": metric("delta_materialization_ms"),
        "delta_temp_read_bytes": metric("delta_temp_read_bytes"),
        "delta_temp_write_bytes": metric("delta_temp_write_bytes"),
        "shadow_apply_ms": metric("shadow_apply_ms"),
        "shadow_apply_temp_read_bytes": metric("shadow_apply_temp_read_bytes"),
        "shadow_apply_temp_write_bytes": metric("shadow_apply_temp_write_bytes"),
        "worker_delta_work_mem_mb": worker_delta_work_mem_mb,
        "client_session_work_mem": work_mem,
        "live_heap_bytes": relation_sizes.0,
        "live_total_bytes": relation_sizes.1,
        "shadow_heap_bytes": relation_sizes.2,
        "shadow_total_bytes": relation_sizes.3,
        "shadow_index_bytes": relation_sizes.4,
        "database_executor_temp_bytes": after.0.saturating_sub(before.0),
        "database_shared_blks_read": after.1.saturating_sub(before.1),
        "database_shared_blks_hit": after.2.saturating_sub(before.2),
        "wal_lsn_bytes": wal_lsn_bytes,
        "worker_wal_since_catchup_release_bytes": worker_wal_since_release,
        "worker_pid": worker_pid,
        "round": round,
    })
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

#[tokio::test]
async fn test_shadow_full_experimental_sparse_keyed_catchup_worker() {
    const ROWS: i32 = 20_000;
    const CHANGED_ROWS: i32 = 1_000;
    const INSERTED_ROWS: i32 = 200;
    const SOURCE_NAMES: [&str; 1] = ["sparse_worker_source"];
    let general_db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let sparse_db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let query = "SELECT id, value FROM public.sparse_worker_source WHERE active";
    for db in [&general_db, &sparse_db] {
        db.execute(
            "CREATE TABLE public.sparse_worker_source (
                 id INT PRIMARY KEY,
                 value INT NOT NULL,
                 active BOOLEAN NOT NULL
             )",
        )
        .await;
        db.execute(&format!(
            "INSERT INTO public.sparse_worker_source
             SELECT g, 0, TRUE FROM generate_series(1, {ROWS}) AS rows(g)"
        ))
        .await;
        db.create_st("sparse_worker_st", query, "1h", "FULL").await;
        db.execute("SELECT pgtrickle.refresh_stream_table('sparse_worker_st')")
            .await;
        assert_eq!(
            db.query_scalar::<i64>("SELECT count(*) FROM sparse_worker_st")
                .await,
            i64::from(ROWS),
            "seed each matched fixture before worker experiment"
        );
    }
    configure_fast_scheduler(&general_db, "shadow_required").await;
    configure_fast_scheduler(&sparse_db, "shadow_required").await;

    let update_sql = format!(
        "UPDATE public.sparse_worker_source SET value = value + 1 WHERE id <= {CHANGED_ROWS}"
    );
    let general_update = run_sparse_worker_trial(
        &general_db,
        "sparse_worker_st",
        &SOURCE_NAMES,
        false,
        &update_sql,
        "merge",
    )
    .await;
    assert_exact_row_id_and_columns_oracle(&general_db, "public.sparse_worker_st", query).await;
    assert_eq!(
        general_update["rounds"], 1,
        "general update must log one catch-up round: {general_update}"
    );
    assert_eq!(
        general_update["observed_paths"][0], "merge",
        "general update path: {general_update}"
    );
    let sparse_update = run_sparse_worker_trial(
        &sparse_db,
        "sparse_worker_st",
        &SOURCE_NAMES,
        true,
        &update_sql,
        "merge_fallback",
    )
    .await;
    assert_exact_row_id_and_columns_oracle(&sparse_db, "public.sparse_worker_st", query).await;
    assert_eq!(
        sparse_update["rounds"], 1,
        "update fallback must log one catch-up round: {sparse_update}"
    );
    assert_eq!(
        sparse_update["observed_paths"][0], "merge_fallback",
        "update fallback path: {sparse_update}"
    );

    let insert_sql = format!(
        "INSERT INTO public.sparse_worker_source
         SELECT g, 1, TRUE FROM generate_series({first}, {last}) AS rows(g)",
        first = ROWS + 1,
        last = ROWS + INSERTED_ROWS,
    );
    let general_insert = run_sparse_worker_trial(
        &general_db,
        "sparse_worker_st",
        &SOURCE_NAMES,
        false,
        &insert_sql,
        "merge",
    )
    .await;
    assert_exact_row_id_and_columns_oracle(&general_db, "public.sparse_worker_st", query).await;
    assert_eq!(
        general_insert["rounds"], 1,
        "general insert must log one catch-up round: {general_insert}"
    );
    assert_eq!(
        general_insert["observed_paths"][0], "merge",
        "general insert path: {general_insert}"
    );
    let sparse_insert = run_sparse_worker_trial(
        &sparse_db,
        "sparse_worker_st",
        &SOURCE_NAMES,
        true,
        &insert_sql,
        "sparse_keyed_insert",
    )
    .await;
    assert_exact_row_id_and_columns_oracle(&sparse_db, "public.sparse_worker_st", query).await;
    assert_eq!(
        sparse_insert["rounds"], 1,
        "sparse insert must log one catch-up round: {sparse_insert}"
    );
    assert_eq!(
        sparse_insert["observed_paths"][0], "sparse_keyed_insert",
        "sparse insert path: {sparse_insert}"
    );

    println!(
        "shadow_sparse_worker_comparison {}",
        serde_json::json!({
            "rows": ROWS,
            "update_density_percent": CHANGED_ROWS * 100 / ROWS,
            "insert_density_percent": INSERTED_ROWS * 100 / ROWS,
            "general_update": general_update,
            "sparse_update": sparse_update,
            "general_insert": general_insert,
            "sparse_insert": sparse_insert,
            "qualification_note": "bounded fixture; does not establish the 11,000 rows/s full-scale target",
        })
    );
}

#[tokio::test]
async fn test_shadow_full_experimental_keyed_union_identity_split_worker() {
    const ROWS: i32 = 10_000;
    const INSERTS_PER_ROUND: i32 = 4_000;
    const UPDATES_PER_ROUND: i32 = 100;
    const DELETES_PER_ROUND: i32 = 50;
    const PAYLOAD_BYTES: i32 = 4_096;
    const SOURCE_NAMES: [&str; 2] = ["sparse_union_source_a", "sparse_union_source_b"];
    let general_db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let sparse_db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let query = "SELECT id, payload FROM public.sparse_union_source_a WHERE active
                 UNION ALL
                 SELECT id, payload FROM public.sparse_union_source_b WHERE active";
    for db in [&general_db, &sparse_db] {
        for source_name in SOURCE_NAMES {
            db.execute(&format!(
                "CREATE TABLE public.{source_name} (
                     id INT PRIMARY KEY,
                     payload TEXT NOT NULL,
                     active BOOLEAN NOT NULL
                 )"
            ))
            .await;
            db.execute(&format!(
                "INSERT INTO public.{source_name}
                 SELECT g, repeat('x', {PAYLOAD_BYTES}), TRUE
                   FROM generate_series(1, {ROWS}) AS rows(g)"
            ))
            .await;
        }
        db.create_st("sparse_union_st", query, "1h", "FULL").await;
        db.execute("SELECT pgtrickle.refresh_stream_table('sparse_union_st')")
            .await;
        assert_eq!(
            db.query_scalar::<i64>("SELECT count(*) FROM sparse_union_st")
                .await,
            i64::from(ROWS * SOURCE_NAMES.len() as i32),
            "seed each matched UNION ALL fixture before worker experiment"
        );
    }
    configure_fast_scheduler(&general_db, "shadow_required").await;
    configure_fast_scheduler(&sparse_db, "shadow_required").await;

    let mut comparisons = Vec::new();
    for repetition in 0..3 {
        let insert_first = ROWS + repetition * INSERTS_PER_ROUND + 1;
        let insert_last = insert_first + INSERTS_PER_ROUND - 1;
        let update_first = repetition * UPDATES_PER_ROUND + 1_000;
        let update_last = update_first + UPDATES_PER_ROUND - 1;
        let delete_first = repetition * DELETES_PER_ROUND + 3_000;
        let delete_last = delete_first + DELETES_PER_ROUND - 1;
        let mixed_sql = format!(
            "WITH inserted AS (
                 INSERT INTO public.sparse_union_source_a
                 SELECT g, repeat('m', {PAYLOAD_BYTES}), TRUE
                   FROM generate_series({insert_first}, {insert_last}) AS rows(g)
                 RETURNING id
             ), updated AS (
                 UPDATE public.sparse_union_source_b
                    SET payload = payload || 'u'
                  WHERE id BETWEEN {update_first} AND {update_last}
                 RETURNING id
             ), deleted AS (
                 DELETE FROM public.sparse_union_source_a
                  WHERE id BETWEEN {delete_first} AND {delete_last}
                 RETURNING id
             )
             SELECT (SELECT count(*) FROM inserted)
                  + (SELECT count(*) FROM updated)
                  + (SELECT count(*) FROM deleted)"
        );
        let general;
        let experimental;
        if repetition % 2 == 0 {
            general = run_sparse_worker_trial(
                &general_db,
                "sparse_union_st",
                &SOURCE_NAMES,
                false,
                &mixed_sql,
                "keyless",
            )
            .await;
            experimental = run_sparse_worker_trial(
                &sparse_db,
                "sparse_union_st",
                &SOURCE_NAMES,
                true,
                &mixed_sql,
                "sparse_keyed_union_id_split",
            )
            .await;
        } else {
            experimental = run_sparse_worker_trial(
                &sparse_db,
                "sparse_union_st",
                &SOURCE_NAMES,
                true,
                &mixed_sql,
                "sparse_keyed_union_id_split",
            )
            .await;
            general = run_sparse_worker_trial(
                &general_db,
                "sparse_union_st",
                &SOURCE_NAMES,
                false,
                &mixed_sql,
                "keyless",
            )
            .await;
        }
        assert_eq!(general["rounds"], 1, "general mixed worker: {general}");
        assert_eq!(
            experimental["rounds"], 1,
            "experimental mixed worker: {experimental}"
        );
        assert_eq!(
            experimental["observed_paths"][0], "sparse_keyed_union_id_split",
            "experimental mixed path: {experimental}"
        );
        assert_exact_row_id_and_columns_oracle(&general_db, "public.sparse_union_st", query).await;
        assert_exact_row_id_and_columns_oracle(&sparse_db, "public.sparse_union_st", query).await;
        comparisons.push(serde_json::json!({
            "repetition": repetition + 1,
            "general": general,
            "experimental": experimental,
        }));
    }
    println!(
        "shadow_keyed_union_identity_split_comparison {}",
        serde_json::json!({
            "rows_per_source": ROWS,
            "payload_bytes": PAYLOAD_BYTES,
            "inserts_per_round": INSERTS_PER_ROUND,
            "updates_per_round": UPDATES_PER_ROUND,
            "deletes_per_round": DELETES_PER_ROUND,
            "comparisons": comparisons,
            "qualification_note": "bounded matched worker experiment; does not establish full-scale throughput",
        })
    );
}

// ── Test 2: Catch-Up HeldBack, 2PC Prepared Xacts, Monotonic Frontier ─────────

#[tokio::test]
async fn test_shadow_full_catchup_heldback_2pc_and_monotonic_frontier() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_max_pin_buffer_bytes",
        "17179869185",
        "1.71799e+10",
    )
    .await;
    let over_limit_pin_bytes: i64 = db
        .query_scalar("SELECT pgtrickle._shadow_max_pin_buffer_bytes()")
        .await;
    assert_eq!(over_limit_pin_bytes, 17_179_869_185);
    db.alter_system_set_and_wait(
        "pg_trickle.shadow_max_pin_buffer_bytes",
        "17179869184",
        "1.71799e+10",
    )
    .await;
    let effective_pin_bytes: i64 = db
        .query_scalar("SELECT pgtrickle._shadow_max_pin_buffer_bytes()")
        .await;
    assert_eq!(effective_pin_bytes, 17_179_869_184);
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
    db.alter_system_set_and_wait("pg_trickle.shadow_max_catchup_rounds", "20", "20")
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
    let diagnostics = dump_shadow_diagnostics(&db, pgt_id).await;
    assert!(
        diagnostics.contains("SHADOW_CATCHUP_START")
            && diagnostics.contains("max_rounds=20")
            && diagnostics.contains("max_pin_buffer_bytes=17179869184"),
        "shadow background worker must observe the exact pin limit and 20-round cap\n{diagnostics}"
    );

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

#[tokio::test]
async fn test_shadow_full_direct_append_failure_rolls_back_before_frontier_advance() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE ROLE direct_rollback_owner LOGIN NOSUPERUSER")
        .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO direct_rollback_owner")
        .await;
    db.execute("GRANT pgtrickle_admin TO direct_rollback_owner")
        .await;
    db.execute("GRANT pgtrickle_operator TO direct_rollback_owner")
        .await;
    db.execute("GRANT USAGE, CREATE ON SCHEMA public TO direct_rollback_owner")
        .await;
    let mut owner_conn = db.pool.acquire().await.expect("owner conn");
    sqlx::query("SET ROLE direct_rollback_owner")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE public.direct_rollback_source_a (id INT PRIMARY KEY, v TEXT NOT NULL)",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE public.direct_rollback_source_b (id INT PRIMARY KEY, v TEXT NOT NULL)",
    )
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query("INSERT INTO public.direct_rollback_source_a VALUES (1, 'a')")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO public.direct_rollback_source_b VALUES (2, 'b')")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    let query = "SELECT id, v FROM public.direct_rollback_source_a \
                 UNION ALL \
                 SELECT id, v FROM public.direct_rollback_source_b";
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('public.direct_rollback_st', $1, '1h', 'FULL')",
    )
    .bind(query)
    .execute(&mut *owner_conn)
    .await
    .unwrap();
    sqlx::query("RESET ROLE")
        .execute(&mut *owner_conn)
        .await
        .unwrap();
    drop(owner_conn);
    db.execute("SELECT pgtrickle.refresh_stream_table('direct_rollback_st')")
        .await;
    configure_fast_scheduler(&db, "shadow_required").await;
    let pgt_id = pgt_id_of(&db, "direct_rollback_st").await;
    set_direct_append_worker_setting(&db, true).await;
    set_mixed_direct_append_worker_setting(&db, false).await;
    db.alter_system_set_and_wait("pg_trickle.shadow_catchup_cutover_rows", "0", "0")
        .await;
    let (indexing_barrier, indexing_pid) =
        hold_shadow_barrier(&db, pgt_id, "shadow_indexing").await;
    let (catchup_barrier, catchup_pid) =
        hold_shadow_barrier(&db, pgt_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "direct_rollback_st", "fail_shadow_after_direct_append").await;
    let failed_build: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('public.direct_rollback_st')")
        .await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_indexing", indexing_pid).await;
    let (shadow_table, shadow_relid): (String, i64) = sqlx::query_as(
        "SELECT shadow_table_name, shadow_relid::bigint
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(failed_build)
    .fetch_one(&db.pool)
    .await
    .expect("read failure-test shadow relation");
    let initial_frontiers: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT shadow_frontier::text, pin_frontier::text
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(failed_build)
    .fetch_one(&db.pool)
    .await
    .expect("read pre-apply frontiers");
    let quoted_shadow = format!("public.\"{}\"", shadow_table.replace('"', "\"\""));
    db.execute("INSERT INTO public.direct_rollback_source_a SELECT g, 'retry_a' FROM generate_series(3, 52) AS rows(g)")
        .await;
    db.execute("INSERT INTO public.direct_rollback_source_b SELECT g, 'retry_b' FROM generate_series(3, 52) AS rows(g)")
        .await;
    let buffer_a: String = db
        .query_scalar(
            "SELECT 'changes_' || COALESCE(source_stable_name, source_relid::text)
               FROM pgtrickle.pgt_change_tracking
              WHERE source_relid = 'public.direct_rollback_source_a'::regclass",
        )
        .await;
    let buffer_b: String = db
        .query_scalar(
            "SELECT 'changes_' || COALESCE(source_stable_name, source_relid::text)
               FROM pgtrickle.pgt_change_tracking
              WHERE source_relid = 'public.direct_rollback_source_b'::regclass",
        )
        .await;
    let buffered_changes_a: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.\"{buffer_a}\""
        ))
        .await;
    let buffered_changes_b: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.\"{buffer_b}\""
        ))
        .await;
    assert!(
        buffered_changes_a + buffered_changes_b >= 100,
        "post-snapshot rows from both UNION ALL branches must be captured before catch-up"
    );
    release_shadow_barrier(indexing_barrier, pgt_id, "shadow_indexing").await;
    wait_for_shadow_barrier(&db, pgt_id, "shadow_before_catchup", catchup_pid).await;
    release_shadow_barrier(catchup_barrier, pgt_id, "shadow_before_catchup").await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, failed_build).await;
    assert_eq!(
        state, "FAILED",
        "injected post-INSERT failure: {code:?} {detail:?}"
    );
    assert!(
        detail
            .as_deref()
            .is_some_and(|value| value.contains("PGT_TEST_FAILPOINT_REACHED")
                && value.contains("fail_shadow_after_direct_append")),
        "failure must occur after the direct INSERT: {detail:?}"
    );
    let final_frontiers: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT shadow_frontier::text, pin_frontier::text
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(failed_build)
    .fetch_one(&db.pool)
    .await
    .expect("read post-failure frontiers");
    assert_eq!(
        final_frontiers.0, initial_frontiers.0,
        "failed apply must preserve the original shadow frontier"
    );
    assert_eq!(
        final_frontiers.1, None,
        "failure cleanup must release the build's CDC pin"
    );
    assert_eq!(
        db.query_scalar::<String>(
            "SELECT pg_catalog.pg_get_userbyid(c.relowner)::text
               FROM pg_catalog.pg_class c
               WHERE c.oid = 'public.direct_rollback_st'::regclass",
        )
        .await,
        "direct_rollback_owner",
        "the direct path must run for the non-superuser stream owner"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.direct_rollback_st")
            .await,
        2,
        "failed private-shadow append must not leak into the live stream"
    );
    assert_exact_row_id_and_columns_oracle(
        &db,
        "public.direct_rollback_st",
        "SELECT id, v FROM public.direct_rollback_source_a WHERE id = 1 \
         UNION ALL \
         SELECT id, v FROM public.direct_rollback_source_b WHERE id = 2",
    )
    .await;
    let shadow_survived: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_catalog.pg_class WHERE oid = $1::oid)")
            .bind(shadow_relid)
            .fetch_one(&db.pool)
            .await
            .expect("check whether failed shadow storage remains");
    if shadow_survived {
        let retained_rows: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM {quoted_shadow}"))
            .await;
        assert_eq!(
            retained_rows, 2,
            "failed direct append must leave the baseline shadow intact"
        );
    }

    clear_shadow_chaos(&db).await;
    let (retry_build, retry_barrier) =
        start_shadow_at_catchup(&db, pgt_id, "direct_rollback_st", true).await;
    release_shadow_barrier(retry_barrier, pgt_id, "shadow_before_catchup").await;
    let (retry_state, retry_code, retry_detail) =
        wait_for_shadow_build_terminal(&db, retry_build).await;
    assert_eq!(
        retry_state, "COMPLETED",
        "retry must complete cleanly: {retry_code:?} {retry_detail:?}"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM public.direct_rollback_st")
            .await,
        102,
        "retry must include each source row exactly once"
    );
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(DISTINCT __pgt_row_id) FROM public.direct_rollback_st"
        )
        .await,
        102,
        "retry must not duplicate row identities"
    );
    assert_exact_row_id_and_columns_oracle(&db, "public.direct_rollback_st", query).await;
}

#[tokio::test]
async fn test_shadow_full_direct_append_partitioned_sparse_mixed_worker() {
    const ROWS_PER_SOURCE: i32 = 41_000;
    const INSERTS_A: i32 = 49_999;
    const INSERTS_B: i32 = 50_000;
    const REPETITIONS: usize = 2;
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    assert_eq!(
        db.query_scalar::<String>("SHOW pg_trickle.shadow_direct_append_mixed_experimental")
            .await,
        "off",
        "mixed direct append must remain default-off"
    );
    db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
        .await;
    const MODES: [(&str, bool, bool); 3] = [
        ("general", false, false),
        ("whole", true, false),
        ("partitioned", true, true),
    ];
    let mut workloads = Vec::new();
    for repetition in 0..REPETITIONS {
        for (mode, direct_append, mixed_append) in MODES {
            let source_a = format!("part_{mode}_a_{repetition}");
            let source_b = format!("part_{mode}_b_{repetition}");
            let st_name = format!("part_{mode}_st_{repetition}");
            for source in [&source_a, &source_b] {
                db.execute(&format!(
                    "CREATE TABLE public.{source} (id integer PRIMARY KEY, payload text NOT NULL)"
                ))
                .await;
                db.execute(&format!(
                    "INSERT INTO public.{source}
                     SELECT g, payload.value FROM generate_series(1, {ROWS_PER_SOURCE}) AS rows(g)
                     CROSS JOIN LATERAL (
                         SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS value
                           FROM generate_series(1, 32) AS parts(part)
                     ) payload"
                ))
                .await;
            }
            let query = format!(
                "SELECT id, payload FROM public.{source_a}
                 UNION ALL
                 SELECT id, payload FROM public.{source_b}"
            );
            let qualified_st = format!("public.{st_name}");
            db.create_st(&qualified_st, &query, "1h", "FULL").await;
            db.refresh_st_with_retry(&qualified_st).await;
            workloads.push((
                source_a,
                source_b,
                st_name,
                query,
                direct_append,
                mixed_append,
                repetition,
                mode,
            ));
        }
    }
    configure_fast_scheduler(&db, "shadow_required").await;
    for repetition in 0..REPETITIONS {
        let order = ["general", "whole", "partitioned"];
        let first_mode = if repetition == 0 { 0 } else { 2 };
        let indices = (0..3)
            .map(|offset| {
                let mode = order[(first_mode + offset) % order.len()];
                workloads
                    .iter()
                    .position(|workload| workload.6 == repetition && workload.7 == mode)
                    .expect("matched worker workload")
            })
            .collect::<Vec<_>>();
        let mut results = Vec::new();
        for index in indices {
            let (source_a, source_b, st_name, query, direct, mixed, _, mode) = &workloads[index];
            let pgt_id = pgt_id_of(&db, st_name).await;
            let (build_id, barrier) =
                start_shadow_with_direct_append_modes(&db, pgt_id, st_name, *direct, *mixed).await;
            db.execute(&format!(
                "INSERT INTO public.{source_a}
                 SELECT g, payload.value FROM generate_series({}, {}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':new:' || part::text), '' ORDER BY part) AS value
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload",
                ROWS_PER_SOURCE + 1,
                ROWS_PER_SOURCE + INSERTS_A,
            ))
            .await;
            db.execute(&format!(
                "INSERT INTO public.{source_b}
                 SELECT g, payload.value FROM generate_series({}, {}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':new:' || part::text), '' ORDER BY part) AS value
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload",
                ROWS_PER_SOURCE + 1,
                ROWS_PER_SOURCE + INSERTS_B,
            ))
            .await;
            db.execute(&format!("DELETE FROM public.{source_a} WHERE id = 1"))
                .await;
            clear_shadow_chaos(&db).await;
            let result = finish_shadow_benchmark_path(&db, false, pgt_id, build_id, barrier).await;
            if *mixed {
                assert_eq!(
                    result["path"], "direct_append_partitioned",
                    "sparse mixed window must dispatch the partitioned path: {result}"
                );
                assert_eq!(
                    shadow_round_metric(
                        result["round"].as_str().unwrap(),
                        "direct_append_insert_events"
                    ),
                    99_999,
                    "all independent insert events must be assigned to direct append"
                );
                assert_eq!(
                    shadow_round_metric(
                        result["round"].as_str().unwrap(),
                        "direct_append_complex_events"
                    ),
                    1,
                    "the exceptional delete must remain in general reconstruction"
                );
            } else {
                assert_ne!(
                    result["path"], "direct_append_partitioned",
                    "the whole-window path must preserve its mixed-window fallback: {result}"
                );
            }
            let qualified_st = format!("public.{st_name}");
            assert_eq!(
                db.query_scalar::<i64>(&format!("SELECT count(*) FROM {qualified_st}"))
                    .await,
                i64::from(ROWS_PER_SOURCE * 2 + INSERTS_A + INSERTS_B - 1),
                "one delete and 99,999 insertions must be applied exactly once"
            );
            assert_eq!(
                db.query_scalar::<i64>(&format!(
                    "SELECT count(DISTINCT __pgt_row_id) FROM {qualified_st}"
                ))
                .await,
                i64::from(ROWS_PER_SOURCE * 2 + INSERTS_A + INSERTS_B - 1),
                "partitioned output row identities must remain unique"
            );
            assert_exact_row_id_and_columns_oracle(&db, &qualified_st, query).await;
            let mut result = result;
            result["mode"] = serde_json::json!(*mode);
            result["repetition"] = serde_json::json!(repetition + 1);
            result["cdc_insert_identities"] = serde_json::json!(INSERTS_A + INSERTS_B);
            result["cdc_exceptional_delete_identities"] = serde_json::json!(1);
            result["exact_row_id_and_columns_oracle"] = serde_json::json!("passed");
            println!("shadow_partitioned_sparse_mixed_worker {result}");
            results.push((*mode, qualified_st, result));
        }
        let general = results
            .iter()
            .find(|(mode, _, _)| *mode == "general")
            .expect("general result");
        for (_, compared_st, _) in &results {
            let difference: i64 = db
                .query_scalar(&format!(
                    "SELECT count(*) FROM (
                         (SELECT * FROM {} EXCEPT ALL SELECT * FROM {compared_st})
                         UNION ALL
                         (SELECT * FROM {compared_st} EXCEPT ALL SELECT * FROM {})
                     ) diff",
                    general.1, general.1
                ))
                .await;
            assert_eq!(
                difference, 0,
                "all matched paths must produce the same multiset"
            );
        }

        let mut small_mixed_results = Vec::new();
        for mode in order {
            let index = workloads
                .iter()
                .position(|workload| workload.6 == repetition && workload.7 == mode)
                .expect("small mixed workload");
            let (source_a, source_b, st_name, query, direct, mixed, _, _) = &workloads[index];
            let pgt_id = pgt_id_of(&db, st_name).await;
            let (build_id, barrier) =
                start_shadow_with_direct_append_modes(&db, pgt_id, st_name, *direct, *mixed).await;
            db.execute(&format!(
                "INSERT INTO public.{source_a}
                 SELECT g, payload.value FROM generate_series(100001, 148980) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':small:' || part::text), '' ORDER BY part) AS value
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
            db.execute(&format!(
                "INSERT INTO public.{source_b}
                 SELECT g, payload.value FROM generate_series(100001, 150000) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':small:' || part::text), '' ORDER BY part) AS value
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
            db.execute(&format!(
                "UPDATE public.{source_a} AS t SET payload = (
                     SELECT string_agg(md5(t.id::text || ':updated:' || part::text), '' ORDER BY part)
                       FROM generate_series(1, 32) AS parts(part)
                 ) WHERE t.id BETWEEN 1001 AND 1250"
            ))
            .await;
            db.execute(&format!(
                "DELETE FROM public.{source_b} WHERE id BETWEEN 1001 AND 1500"
            ))
            .await;
            db.execute(&format!(
                "UPDATE public.{source_a}
                    SET id = id + 1000000, payload = payload || ':key-change'
                  WHERE id BETWEEN 2001 AND 2010"
            ))
            .await;
            clear_shadow_chaos(&db).await;
            let result = finish_shadow_benchmark_path(&db, false, pgt_id, build_id, barrier).await;
            if *mixed {
                assert_eq!(
                    result["path"], "direct_append_partitioned",
                    "sparse updates and deletes must preserve the independent append portion: {result}"
                );
                assert_eq!(
                    shadow_round_metric(
                        result["round"].as_str().unwrap(),
                        "direct_append_insert_events"
                    ),
                    98_990,
                    "standalone inserts and new primary-key identities must use direct append"
                );
                assert_eq!(
                    shadow_round_metric(
                        result["round"].as_str().unwrap(),
                        "direct_append_complex_events"
                    ),
                    1_010,
                    "updates, deletes, and old primary-key identities must use DVM"
                );
            } else {
                assert_ne!(
                    result["path"], "direct_append_partitioned",
                    "whole-window path must retain its fallback semantics: {result}"
                );
            }
            let qualified_st = format!("public.{st_name}");
            assert_eq!(
                db.query_scalar::<i64>(&format!("SELECT count(*) FROM {qualified_st}"))
                    .await,
                i64::from(ROWS_PER_SOURCE * 2 + INSERTS_A + INSERTS_B - 1 + 98_980 - 500),
                "small mixed window must preserve update/delete multiplicity"
            );
            assert_exact_row_id_and_columns_oracle(&db, &qualified_st, query).await;
            let mut result = result;
            result["mode"] = serde_json::json!(mode);
            result["repetition"] = serde_json::json!(repetition + 1);
            result["cdc_input_rows_expected"] = serde_json::json!(100_000);
            result["cdc_insert_identities"] = serde_json::json!(98_980);
            result["cdc_update_identities"] = serde_json::json!(250);
            result["cdc_key_update_identities"] = serde_json::json!(10);
            result["cdc_delete_identities"] = serde_json::json!(500);
            result["exact_row_id_and_columns_oracle"] = serde_json::json!("passed");
            println!("shadow_partitioned_small_mixed_worker {result}");
            small_mixed_results.push((mode, qualified_st, result));
        }
        let small_general = small_mixed_results
            .iter()
            .find(|(mode, _, _)| *mode == "general")
            .expect("general small-mixed result");
        for (_, compared_st, _) in &small_mixed_results {
            let difference: i64 = db
                .query_scalar(&format!(
                    "SELECT count(*) FROM (
                         (SELECT * FROM {} EXCEPT ALL SELECT * FROM {compared_st})
                         UNION ALL
                         (SELECT * FROM {compared_st} EXCEPT ALL SELECT * FROM {})
                     ) diff",
                    small_general.1, small_general.1
                ))
                .await;
            assert_eq!(
                difference, 0,
                "small mixed paths must have exact multiset equality"
            );
        }
    }
}

#[tokio::test]
async fn test_shadow_full_direct_append_matches_1612_source_and_index_topology() {
    const PAYLOADS: usize = 52;
    const BASE_ROWS: i32 = 200_000;
    const SOURCE_ROWS_A: i32 = 184_000;
    const REPETITIONS: usize = 2;
    const MODES: [(&str, bool, bool); 3] = [
        ("general", false, false),
        ("whole", true, false),
        ("partitioned", true, true),
    ];
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    assert_eq!(
        db.query_scalar::<String>("SHOW pg_trickle.shadow_direct_append_experimental")
            .await,
        "off",
        "direct append must remain default-off"
    );
    assert_eq!(
        db.query_scalar::<String>("SHOW pg_trickle.shadow_direct_append_mixed_experimental")
            .await,
        "off",
        "mixed direct append must remain default-off"
    );
    let payload_columns = (1..=PAYLOADS)
        .map(|index| format!("payload_{index:03}"))
        .collect::<Vec<_>>();
    let columns = [
        "fa_nr_src",
        "satz_id",
        "erst_ae_dat",
        "satz_art",
        "kto_nr",
        "stat_menge",
        "ges_wert",
        "konto_roh",
        "ingested_at",
    ]
    .into_iter()
    .map(str::to_string)
    .chain(payload_columns.iter().cloned())
    .collect::<Vec<_>>();
    assert_eq!(columns.len(), 61);
    let column_sql = columns.join(", ");
    let definitions = columns
        .iter()
        .map(|column| match column.as_str() {
            "fa_nr_src" => format!("{column} integer NOT NULL"),
            "satz_id" => format!("{column} bigint NOT NULL"),
            "erst_ae_dat" | "kto_nr" => format!("{column} integer NOT NULL"),
            "satz_art" => format!("{column} smallint NOT NULL"),
            "stat_menge" => format!("{column} numeric(12,2) NOT NULL"),
            "ges_wert" => format!("{column} numeric(14,2) NOT NULL"),
            "ingested_at" => format!("{column} timestamptz NOT NULL"),
            _ => format!("{column} text NOT NULL"),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let project = |alias: &str| {
        let mut expressions = vec![
            format!("{alias}.fa_nr_src::bigint AS fa_nr_src"),
            format!("{alias}.satz_id"),
            format!("{alias}.erst_ae_dat::bigint AS erst_ae_dat"),
            format!("{alias}.satz_art"),
            format!("{alias}.kto_nr"),
            format!("{alias}.stat_menge"),
            format!("{alias}.ges_wert"),
            format!("rtrim(translate({alias}.konto_roh, E'\\t\\n\\r', '   ')) AS konto_roh"),
            format!("{alias}.ingested_at"),
        ];
        expressions.extend(payload_columns.iter().map(|column| {
            format!("rtrim(translate({alias}.{column}, E'\\t\\n\\r', '   ')) AS {column}")
        }));
        expressions.join(", ")
    };
    let source_values = |start: i32, end: i32| {
        let mut values = vec![
            "1 + (g % 500)".to_string(),
            "g::bigint".to_string(),
            "20200101 + (g % 365)".to_string(),
            "(g % 8)::smallint".to_string(),
            "g % 200000".to_string(),
            "(g % 100000)::numeric / 100".to_string(),
            "(g % 1000000)::numeric / 100".to_string(),
            "lpad((g % 1000)::text, 3, '0') || E'\\t '".to_string(),
            "TIMESTAMPTZ '2026-01-01 00:00:00+00'".to_string(),
        ];
        values.extend(
            (1..=PAYLOADS).map(|index| format!("lpad(((g + {index}) % 1000)::text, 3, '0')")),
        );
        format!(
            "SELECT {} FROM generate_series({start}, {end}) AS rows(g)",
            values.join(", ")
        )
    };
    db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
        .await;

    for workload in ["insert", "single_delete", "mixed", "dense_mixed"] {
        db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
            .await;
        let mut stream_names = Vec::new();
        for (mode, _, _) in MODES {
            let source_a = format!("top1612_{workload}_{mode}_a");
            let source_b = format!("top1612_{workload}_{mode}_b");
            let query = format!(
                "SELECT {} FROM public.{source_a} a UNION ALL SELECT {} FROM public.{source_b} b",
                project("a"),
                project("b")
            );
            for (source, start, end) in [
                (&source_a, 1, SOURCE_ROWS_A),
                (&source_b, SOURCE_ROWS_A + 1, BASE_ROWS),
            ] {
                db.execute(&format!(
                    "CREATE TABLE public.{source} ({definitions}, PRIMARY KEY (satz_id))"
                ))
                .await;
                db.execute(&format!(
                    "INSERT INTO public.{source} ({column_sql}) {}",
                    source_values(start, end)
                ))
                .await;
                db.execute(&format!(
                    "CREATE INDEX {source}_freshness ON public.{source} (ingested_at)"
                ))
                .await;
            }
            let st_name = format!("i1612_{workload}_{mode}");
            let qualified_st = format!("public.{st_name}");
            db.create_st(&qualified_st, &query, "1h", "FULL").await;
            db.refresh_st_with_retry(&qualified_st).await;
            for (suffix, columns_sql) in [
                ("row", "(satz_id)"),
                ("company_date", "(fa_nr_src, erst_ae_dat)"),
                ("account", "(kto_nr, satz_art)"),
                ("freshness", "(ingested_at)"),
            ] {
                db.execute(&format!(
                    "CREATE INDEX i1612_{workload}_{mode}_{suffix} ON {qualified_st} {columns_sql}"
                ))
                .await;
            }
            assert!(
                db.query_scalar::<bool>(&format!(
                    "SELECT has_keyless_source FROM pgtrickle.pgt_stream_tables \
                      WHERE pgt_name = '{st_name}'"
                ))
                .await,
                "UNION ALL output must retain branch-tagged keyed identities"
            );
            stream_names.push((mode, st_name, source_a, source_b, query));
        }

        configure_fast_scheduler(&db, "shadow_required").await;
        for repetition in 0..REPETITIONS {
            let path_order = if repetition == 0 {
                ["general", "whole", "partitioned"]
            } else {
                ["partitioned", "general", "whole"]
            };
            let first_id = BASE_ROWS + 1 + repetition as i32 * 100_000;
            let (inserts_a, inserts_b) = match workload {
                "single_delete" => (91_999, 8_000),
                "mixed" => (91_062, 7_918),
                "dense_mixed" => (23_000, 2_000),
                _ => (92_000, 8_000),
            };
            let mut measurements = Vec::new();
            for mode in path_order {
                let (_, direct, mixed) = MODES
                    .iter()
                    .find(|(candidate, _, _)| *candidate == mode)
                    .copied()
                    .expect("configured 1612 dispatch mode");
                let (_, st_name, source_a, source_b, query) = stream_names
                    .iter()
                    .find(|(candidate, _, _, _, _)| *candidate == mode)
                    .map(|(mode, name, source_a, source_b, query)| {
                        (
                            *mode,
                            name.as_str(),
                            source_a.as_str(),
                            source_b.as_str(),
                            query.as_str(),
                        )
                    })
                    .expect("matched 1612 stream table");
                let pgt_id = pgt_id_of(&db, st_name).await;
                let frontier_before: String = db
                    .query_scalar(&format!(
                        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}"
                    ))
                    .await;
                let (build_id, barrier) =
                    start_shadow_with_direct_append_modes(&db, pgt_id, st_name, direct, mixed)
                        .await;
                let (shadow_table, shadow_relid): (String, i64) = sqlx::query_as(
                    "SELECT shadow_table_name, shadow_relid::bigint \
                       FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
                )
                .bind(build_id)
                .fetch_one(&db.pool)
                .await
                .expect("read #1612 shadow storage");
                let indexes: Vec<(String, bool, bool, String)> = sqlx::query_as(
                    "SELECT idx.relname::text, i.indisunique, i.indisready, \
                            pg_catalog.pg_get_indexdef(idx.oid) \
                       FROM pg_catalog.pg_index i \
                       JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid \
                      WHERE i.indrelid = $1::oid AND i.indisvalid \
                      ORDER BY idx.relname",
                )
                .bind(shadow_relid)
                .fetch_all(&db.pool)
                .await
                .expect("inspect shadow index topology");
                let row_id_index = format!("{shadow_table}_row_id_idx");
                let engine_index = indexes
                    .iter()
                    .find(|index| index.0 == row_id_index)
                    .expect("engine-owned row identity index");
                assert!(engine_index.2 && !engine_index.1);
                assert!(engine_index.3.contains("row_probe_v1(__pgt_row_id)"));
                assert_eq!(indexes.len(), 5, "keep all four reporting indexes");
                assert_eq!(
                    indexes
                        .iter()
                        .filter(|index| index.0 != row_id_index && index.2)
                        .count(),
                    4
                );
                for (source, start, count) in [
                    (source_a, first_id, inserts_a),
                    (source_b, first_id + inserts_a, inserts_b),
                ] {
                    db.execute(&format!(
                        "INSERT INTO public.{source} ({column_sql}) {}",
                        source_values(start, start + count - 1)
                    ))
                    .await;
                }
                if workload == "single_delete" {
                    db.execute(&format!(
                        "DELETE FROM public.{source_a} WHERE satz_id = {}",
                        repetition + 1
                    ))
                    .await;
                } else if workload == "mixed" {
                    let update_start = 1_001 + repetition as i32 * 250;
                    let delete_start = SOURCE_ROWS_A + 1_001 + repetition as i32 * 500;
                    let key_start = 2_001 + repetition as i32 * 10;
                    db.execute(&format!(
                        "UPDATE public.{source_a} SET payload_001 = payload_001 || 'U' \
                          WHERE satz_id BETWEEN {update_start} AND {}",
                        update_start + 249
                    ))
                    .await;
                    db.execute(&format!(
                        "DELETE FROM public.{source_b} WHERE satz_id BETWEEN {delete_start} AND {}",
                        delete_start + 499
                    ))
                    .await;
                    db.execute(&format!(
                        "UPDATE public.{source_a} SET satz_id = satz_id + 1000000, \
                                 payload_001 = payload_001 || 'K' \
                          WHERE satz_id BETWEEN {key_start} AND {}",
                        key_start + 9
                    ))
                    .await;
                } else if workload == "dense_mixed" {
                    let update_start = 1_001 + repetition as i32 * 25_000;
                    let delete_start = 50_001 + repetition as i32 * 25_000;
                    db.execute(&format!(
                        "UPDATE public.{source_a} SET payload_001 = payload_001 || 'D' \
                          WHERE satz_id BETWEEN {update_start} AND {}",
                        update_start + 24_999
                    ))
                    .await;
                    db.execute(&format!(
                        "DELETE FROM public.{source_a} WHERE satz_id BETWEEN {delete_start} AND {}",
                        delete_start + 24_999
                    ))
                    .await;
                }
                let mut result = finish_shadow_benchmark_path(
                    &db,
                    workload == "insert" && mode != "general",
                    pgt_id,
                    build_id,
                    barrier,
                )
                .await;
                let expected_path = match (workload, mode) {
                    ("insert", "whole" | "partitioned") => "direct_append",
                    ("single_delete" | "mixed", "partitioned") => "direct_append_partitioned",
                    _ => "keyless",
                };
                assert_eq!(result["path"], expected_path, "#1612 dispatch: {result}");
                let expected_images = match workload {
                    "single_delete" => 100_000,
                    "mixed" => 100_000,
                    _ => 100_000,
                };
                result["cdc_input_rows_expected"] = serde_json::Value::from(expected_images);
                if expected_path == "direct_append_partitioned" {
                    let expected_append_events = if workload == "single_delete" {
                        99_999
                    } else {
                        98_990
                    };
                    let expected_complex_events = expected_images - expected_append_events;
                    assert_eq!(
                        shadow_round_metric(
                            result["round"].as_str().unwrap(),
                            "direct_append_insert_events"
                        ),
                        expected_append_events
                    );
                    assert_eq!(
                        shadow_round_metric(
                            result["round"].as_str().unwrap(),
                            "direct_append_complex_events"
                        ),
                        expected_complex_events
                    );
                }

                let frontier_after: String = db
                    .query_scalar(&format!(
                        "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {pgt_id}"
                    ))
                    .await;
                assert_ne!(
                    frontier_after, frontier_before,
                    "frontier must advance once"
                );
                let qualified_st = format!("public.{st_name}");
                let expected_rows = match workload {
                    "single_delete" => i64::from(BASE_ROWS) + (repetition as i64 + 1) * 99_998,
                    "mixed" => i64::from(BASE_ROWS) + (repetition as i64 + 1) * 98_480,
                    "dense_mixed" => i64::from(BASE_ROWS),
                    _ => i64::from(BASE_ROWS) + (repetition as i64 + 1) * 100_000,
                };
                assert_eq!(
                    db.query_scalar::<i64>(&format!("SELECT count(*) FROM {qualified_st}"))
                        .await,
                    expected_rows,
                    "exact source identities and multiplicities after catch-up"
                );
                assert_exact_row_id_and_columns_oracle(&db, &qualified_st, query).await;
                result["workload"] = serde_json::json!(workload);
                result["mode"] = serde_json::json!(mode);
                result["repetition"] = serde_json::json!(repetition + 1);
                result["source_columns"] = serde_json::json!(columns.len());
                result["payload_columns"] = serde_json::json!(PAYLOADS);
                result["shadow_indexes"] = serde_json::json!(indexes);
                result["worker_wal_scope"] = serde_json::json!(
                    "pg_stat_get_backend_wal returned no numeric sample for the worker PID; per-worker attribution unavailable"
                );
                result["database_wal_scope"] = serde_json::json!(
                    "pg_current_wal_insert_lsn delta; cluster-wide and not attributable to this backend"
                );
                result["exact_row_id_and_columns_oracle"] = serde_json::json!("passed");
                println!("shadow_direct_append_1612_worker {result}");
                measurements.push((mode, qualified_st, result));
            }

            let general = measurements
                .iter()
                .find(|(mode, _, _)| *mode == "general")
                .expect("general #1612 result");
            for (_, compared_st, _) in &measurements {
                let difference: i64 = db
                    .query_scalar(&format!(
                        "SELECT count(*) FROM ( \
                             (SELECT * FROM {} EXCEPT ALL SELECT * FROM {compared_st}) \
                             UNION ALL \
                             (SELECT * FROM {compared_st} EXCEPT ALL SELECT * FROM {}) \
                         ) diff",
                        general.1, general.1
                    ))
                    .await;
                assert_eq!(difference, 0, "#1612 paths must match as exact multisets");
            }
        }
    }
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
    db.alter_system_set_and_wait("pg_trickle.shadow_max_pin_buffer_bytes", "1", "1")
        .await;
    db.execute("INSERT INTO public.src_budget VALUES (9998, 'trigger_pin_budget')")
        .await;
    wait_for_shadow_barrier(&db, budget_pgt_id, "shadow_before_catchup", pin_pid).await;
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

    let live_rows_before_cancel: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, v FROM public.budget_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let live_relid_before_cancel: i64 = db
        .query_scalar("SELECT 'public.budget_st'::regclass::oid::bigint")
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

    let live_rows_after_cancel: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, v FROM public.budget_st ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(live_rows_after_cancel, live_rows_before_cancel);
    let live_relid_after_cancel: i64 = db
        .query_scalar("SELECT 'public.budget_st'::regclass::oid::bigint")
        .await;
    assert_eq!(live_relid_after_cancel, live_relid_before_cancel);
    let (pin_cleared, private_storage_exists): (bool, bool) = sqlx::query_as(
        "SELECT b.pin_frontier IS NULL,
                EXISTS (SELECT 1 FROM pg_catalog.pg_class c
                         WHERE c.oid IN (b.shadow_relid, b.diff_relid))
           FROM pgtrickle.pgt_shadow_builds b
          WHERE b.pgt_id = $1 AND b.error_code = 'SHADOW_CANCELLED'
          ORDER BY b.build_id DESC LIMIT 1",
    )
    .bind(budget_pgt_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        pin_cleared,
        "cancelled build must release its CDC retention pin"
    );
    assert!(
        !private_storage_exists,
        "cancelled build must drop private shadow and diff storage"
    );
    let build_metadata_cleared: bool = db
        .query_scalar(&format!(
            "SELECT NOT in_shadow_build AND shadow_table_name IS NULL
               FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {budget_pgt_id}"
        ))
        .await;
    assert!(
        build_metadata_cleared,
        "cancelled build must clear the live stream table's shadow metadata"
    );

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
        "SELECT grp, sum(val) AS total FROM public.src_strat GROUP BY grp",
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

async fn publication_cost_fixture() -> (E2eDb, i64) {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.pub_src (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)")
        .await;
    db.execute(
        "INSERT INTO public.pub_src SELECT i, repeat('a', 128) FROM generate_series(1, 10000) i",
    )
    .await;
    db.create_st(
        "pub_live",
        "SELECT id, payload FROM public.pub_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "pub_gold",
        "SELECT id, length(payload)::BIGINT AS payload_len FROM public.pub_live",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "locked").await;
    let pgt_id = pgt_id_of(&db, "pub_live").await;
    (db, pgt_id)
}

fn cutover_log_metric(line: &str, name: &str) -> Option<u64> {
    line.split_whitespace()
        .find_map(|part| part.strip_prefix(&format!("{name}=")))
        .and_then(|value| value.parse().ok())
}

fn cutover_log_line(container_id: &str, build_id: i64) -> String {
    let output = std::process::Command::new("docker")
        .args(["logs", "--tail", "4000", container_id])
        .output()
        .expect("read cutover timing log");
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    logs.lines()
        .find(|line| {
            line.contains("shadow cutover") && line.contains(&format!("build_id={build_id}"))
        })
        .unwrap_or_else(|| panic!("cutover timing log missing for build_id={build_id}\n{logs}"))
        .to_owned()
}

async fn run_publication_copy_case(
    db: &E2eDb,
    pgt_id: i64,
    changed_rows: i64,
    payload_bytes: i32,
    marker: &str,
) -> serde_json::Value {
    if changed_rows > 0 {
        sqlx::query(
            "UPDATE public.pub_src AS s
                SET payload = (
                    SELECT left(string_agg(md5($2 || s.id::text || g.i::text), '' ORDER BY g.i), $3)
                      FROM generate_series(1, ($3 + 31) / 32) AS g(i)
                )
              WHERE s.id <= $1",
        )
        .bind(changed_rows)
        .bind(marker)
        .bind(payload_bytes)
        .execute(&db.pool)
        .await
        .expect("prepare changed source rows");
    }
    let (build_id, barrier) = start_shadow_until_diff_stage(db, pgt_id, "pub_live").await;
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let staged_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.{}",
            quote_test_identifier(&diff_name)
        ))
        .await;
    assert_eq!(
        staged_rows,
        changed_rows * 2,
        "each changed identity emits D/I"
    );
    let staged_bytes: i64 = sqlx::query_scalar(
        "SELECT pg_catalog.pg_total_relation_size(pg_catalog.format('%I.%I', 'pgtrickle_changes', $1)::regclass)",
    )
    .bind(&diff_name)
    .fetch_one(&db.pool)
    .await
    .expect("measure staged signed-image relation");
    let lsn_before: String = db
        .query_scalar("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")
        .await;

    release_shadow_barrier(barrier, pgt_id, "shadow_staging_diff").await;
    clear_shadow_chaos(db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(db, build_id).await;
    assert_eq!(state, "COMPLETED", "{code:?} {detail:?}");
    let lsn_delta: i64 = sqlx::query_scalar(
        "SELECT pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), $1::pg_lsn)::bigint",
    )
    .bind(&lsn_before)
    .fetch_one(&db.pool)
    .await
    .expect("measure cluster-wide publication WAL interval");
    db.execute("SELECT pgtrickle.refresh_stream_table('pub_gold')")
        .await;
    assert_exact_row_id_and_columns_oracle(
        db,
        "public.pub_live",
        "SELECT id, payload FROM public.pub_src",
    )
    .await;
    assert_exact_row_id_and_columns_oracle(
        db,
        "public.pub_gold",
        "SELECT id, length(payload)::BIGINT AS payload_len FROM public.pub_live",
    )
    .await;

    let timing = cutover_log_line(db.container_id(), build_id);
    serde_json::json!({
        "build_id": build_id,
        "changed_source_rows": changed_rows,
        "signed_images": staged_rows,
        "payload_bytes_per_source_row": payload_bytes,
        "staged_relation_bytes": staged_bytes,
        "publication_copy_us": cutover_log_metric(&timing, "publication_us"),
        "live_lock_acquire_us": cutover_log_metric(&timing, "live_acquire_us"),
        "exclusive_hold_before_commit_us": cutover_log_metric(&timing, "hold_before_commit_us"),
        "rename_swap_us": cutover_log_metric(&timing, "rename_swap_us"),
        "catalog_publish_us": cutover_log_metric(&timing, "catalog_publish_us"),
        "commit_us": cutover_log_metric(&timing, "commit_us"),
        "cutover_phase_us": cutover_log_metric(&timing, "phase_us"),
        "cluster_wal_lsn_delta_bytes": lsn_delta,
        "exact_parent_and_downstream_oracles": true
    })
}

fn quote_test_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

struct CutoverAvailabilityProbe {
    stop: Arc<AtomicBool>,
    reader: tokio::task::JoinHandle<()>,
    writer: tokio::task::JoinHandle<()>,
    lock_sampler: tokio::task::JoinHandle<()>,
    latencies_us: Arc<Mutex<Vec<u64>>>,
    read_count: Arc<AtomicU64>,
    read_errors: Arc<AtomicU64>,
    writes: Arc<AtomicU64>,
    write_errors: Arc<AtomicU64>,
    write_error_samples: Arc<Mutex<Vec<String>>>,
    pending_lock_samples: Arc<AtomicU64>,
    pending_lock_bursts: Arc<AtomicU64>,
}

fn start_cutover_availability_probe(db: &E2eDb, first_source_id: i64) -> CutoverAvailabilityProbe {
    let stop = Arc::new(AtomicBool::new(false));
    let latencies_us = Arc::new(Mutex::new(Vec::new()));
    let read_count = Arc::new(AtomicU64::new(0));
    let read_errors = Arc::new(AtomicU64::new(0));
    let writes = Arc::new(AtomicU64::new(0));
    let write_errors = Arc::new(AtomicU64::new(0));
    let write_error_samples = Arc::new(Mutex::new(Vec::new()));
    let pending_lock_samples = Arc::new(AtomicU64::new(0));
    let pending_lock_bursts = Arc::new(AtomicU64::new(0));

    let reader = {
        let pool = db.pool.clone();
        let stop = Arc::clone(&stop);
        let latencies = Arc::clone(&latencies_us);
        let read_count = Arc::clone(&read_count);
        let read_errors = Arc::clone(&read_errors);
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let started = Instant::now();
                match sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.pub_live")
                    .fetch_one(&pool)
                    .await
                {
                    Ok(rows) if rows > 0 => {
                        read_count.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        read_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if let Ok(mut samples) = latencies.lock() {
                    samples.push(started.elapsed().as_micros() as u64);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let writer = {
        let pool = db.pool.clone();
        let stop = Arc::clone(&stop);
        let writes = Arc::clone(&writes);
        let write_errors = Arc::clone(&write_errors);
        let write_error_samples = Arc::clone(&write_error_samples);
        tokio::spawn(async move {
            let mut id = first_source_id;
            while !stop.load(Ordering::Relaxed) {
                id += 1;
                match sqlx::query("INSERT INTO public.pub_src VALUES ($1, 'writer')")
                    .bind(id)
                    .execute(&pool)
                    .await
                {
                    Ok(_) => {
                        writes.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(error) => {
                        write_errors.fetch_add(1, Ordering::Relaxed);
                        if let Ok(mut samples) = write_error_samples.lock()
                            && samples.len() < 5
                        {
                            samples.push(error.to_string());
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let lock_sampler = {
        let pool = db.pool.clone();
        let stop = Arc::clone(&stop);
        let pending_lock_samples = Arc::clone(&pending_lock_samples);
        let pending_lock_bursts = Arc::clone(&pending_lock_bursts);
        tokio::spawn(async move {
            let mut was_pending = false;
            while !stop.load(Ordering::Relaxed) {
                let pending = sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM pg_catalog.pg_locks
                      WHERE locktype = 'relation'
                        AND relation = 'public.pub_live'::regclass
                        AND mode = 'AccessExclusiveLock' AND NOT granted",
                )
                .fetch_one(&pool)
                .await
                .unwrap_or_default()
                    > 0;
                if pending {
                    pending_lock_samples.fetch_add(1, Ordering::Relaxed);
                    if !was_pending {
                        pending_lock_bursts.fetch_add(1, Ordering::Relaxed);
                    }
                }
                was_pending = pending;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
    };

    CutoverAvailabilityProbe {
        stop,
        reader,
        writer,
        lock_sampler,
        latencies_us,
        read_count,
        read_errors,
        writes,
        write_errors,
        write_error_samples,
        pending_lock_samples,
        pending_lock_bursts,
    }
}

async fn finish_cutover_availability_probe(probe: CutoverAvailabilityProbe) -> serde_json::Value {
    probe.stop.store(true, Ordering::Relaxed);
    probe.reader.await.expect("join cutover reader");
    probe.writer.await.expect("join cutover source writer");
    probe.lock_sampler.await.expect("join cutover lock sampler");
    let write_error_samples = probe
        .write_error_samples
        .lock()
        .map(|samples| samples.clone())
        .unwrap_or_default();
    let mut latencies = probe
        .latencies_us
        .lock()
        .map(|samples| samples.clone())
        .unwrap_or_default();
    latencies.sort_unstable();
    let percentile = |p: usize| {
        latencies
            .get((latencies.len().saturating_sub(1) * p) / 100)
            .copied()
            .unwrap_or_default()
    };
    serde_json::json!({
        "read_queries": probe.read_count.load(Ordering::Relaxed),
        "reader_errors_or_empty_results": probe.read_errors.load(Ordering::Relaxed),
        "source_writes": probe.writes.load(Ordering::Relaxed),
        "source_write_errors": probe.write_errors.load(Ordering::Relaxed),
        "source_write_error_samples": write_error_samples,
        "pending_access_exclusive_lock_samples": probe.pending_lock_samples.load(Ordering::Relaxed),
        "observed_lock_wait_bursts": probe.pending_lock_bursts.load(Ordering::Relaxed),
        "reader_latency_us": {
            "p50": percentile(50), "p95": percentile(95), "p99": percentile(99),
            "max": latencies.last().copied().unwrap_or_default()
        }
    })
}

#[tokio::test]
async fn test_shadow_publication_copy_cost_by_bounded_signed_image_size() {
    let (db, pgt_id) = publication_cost_fixture().await;
    let cases = [
        (0, 128, "z"),
        (0, 128, "z"),
        (1_000, 128, "b"),
        (1_000, 128, "c"),
        (1_000, 1_024, "d"),
        (1_000, 1_024, "e"),
        (10_000, 1_024, "f"),
        (10_000, 1_024, "g"),
    ];
    let mut results = Vec::with_capacity(cases.len());
    for (changed_rows, payload_bytes, marker) in cases {
        results.push(
            run_publication_copy_case(&db, pgt_id, changed_rows, payload_bytes, marker).await,
        );
    }
    println!(
        "SHADOW_PUBLICATION_COPY_RESULTS={}",
        serde_json::Value::Array(results)
    );
}

#[tokio::test]
async fn test_shadow_cutover_reader_availability_and_deadline_under_overlap() {
    let (db, pgt_id) = publication_cost_fixture().await;
    let (build_id, barrier) = start_shadow_until_diff_stage(&db, pgt_id, "pub_live").await;
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let empty_diff_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle_changes.{}",
            quote_test_identifier(&diff_name)
        ))
        .await;
    assert_eq!(
        empty_diff_rows, 0,
        "minimum-payload probe requires an empty signed diff"
    );
    let probe = start_cutover_availability_probe(&db, 1_000_000);
    tokio::time::timeout(Duration::from_secs(2), async {
        while probe.read_count.load(Ordering::Relaxed) < 5
            || probe.writes.load(Ordering::Relaxed) == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("reader and source writer probes became active before cutover");
    release_shadow_barrier(barrier, pgt_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(state, "COMPLETED", "{code:?} {detail:?}");
    let empty_diff_probe = finish_cutover_availability_probe(probe).await;
    assert_eq!(empty_diff_probe["reader_errors_or_empty_results"], 0);
    assert_eq!(empty_diff_probe["source_write_errors"], 0);
    db.execute("SELECT pgtrickle.refresh_stream_table('pub_live')")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('pub_gold')")
        .await;
    assert_exact_row_id_and_columns_oracle(
        &db,
        "public.pub_live",
        "SELECT id, payload FROM public.pub_src",
    )
    .await;
    let empty_timing = cutover_log_line(db.container_id(), build_id);

    // A long reader holds AccessShareLock while Phase 4 retries its bounded
    // AccessExclusive request. New reader statements and source writes remain active.
    let mut blocker = db
        .pool
        .acquire()
        .await
        .expect("acquire long-reader connection");
    sqlx::query("BEGIN")
        .execute(&mut *blocker)
        .await
        .expect("begin long-reader transaction");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .expect("read long-reader pid");
    let _: i64 = sqlx::query_scalar("SELECT count(*) FROM public.pub_live")
        .fetch_one(&mut *blocker)
        .await
        .expect("acquire and retain AccessShareLock");
    let lock_held: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM pg_catalog.pg_locks
          WHERE pid = $1 AND relation = 'public.pub_live'::regclass
            AND mode = 'AccessShareLock' AND granted)",
    )
    .bind(blocker_pid)
    .fetch_one(&db.pool)
    .await
    .expect("verify long-reader lock");
    assert!(lock_held);
    assert_eq!(
        db.show_setting("pg_trickle.shadow_cutover_lock_wait_ms")
            .await,
        "25"
    );
    assert_eq!(
        db.show_setting("pg_trickle.shadow_cutover_deadline_ms")
            .await,
        "10000"
    );

    let (blocked_build, blocked_barrier) =
        start_shadow_until_diff_stage(&db, pgt_id, "pub_live").await;
    let probe = start_cutover_availability_probe(&db, 2_000_000);
    tokio::time::timeout(Duration::from_secs(2), async {
        while probe.read_count.load(Ordering::Relaxed) < 5
            || probe.writes.load(Ordering::Relaxed) == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("reader and source writer probes became active during lock retry");
    let blocked_readers_before = probe.read_count.load(Ordering::Relaxed);
    let cutover_start = Instant::now();
    release_shadow_barrier(blocked_barrier, pgt_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (blocked_state, blocked_code, blocked_detail) =
        wait_for_shadow_build_terminal(&db, blocked_build).await;
    let deadline_elapsed_ms = cutover_start.elapsed().as_millis() as u64;
    let blocked_probe = finish_cutover_availability_probe(probe).await;
    sqlx::query("COMMIT")
        .execute(&mut *blocker)
        .await
        .expect("release long-reader transaction");
    assert_eq!(blocked_state, "FAILED", "{blocked_detail:?}");
    assert_eq!(blocked_code.as_deref(), Some("SHADOW_CUTOVER_TIMEOUT"));
    assert!(
        (8_000..20_000).contains(&deadline_elapsed_ms),
        "10-second cutover deadline elapsed in {deadline_elapsed_ms} ms"
    );
    assert!(blocked_probe["read_queries"].as_u64().unwrap_or_default() >= blocked_readers_before);
    assert_eq!(blocked_probe["reader_errors_or_empty_results"], 0);
    assert!(blocked_probe["source_writes"].as_u64().unwrap_or_default() > 0);
    assert!(
        blocked_probe["observed_lock_wait_bursts"]
            .as_u64()
            .unwrap_or_default()
            > 0
    );

    let retry_build: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('pub_live')")
        .await;
    let (retry_state, retry_code, retry_detail) =
        wait_for_shadow_build_terminal(&db, retry_build).await;
    assert_eq!(retry_state, "COMPLETED", "{retry_code:?} {retry_detail:?}");
    db.execute("SELECT pgtrickle.refresh_stream_table('pub_live')")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('pub_gold')")
        .await;
    assert_exact_row_id_and_columns_oracle(
        &db,
        "public.pub_live",
        "SELECT id, payload FROM public.pub_src",
    )
    .await;
    assert_exact_row_id_and_columns_oracle(
        &db,
        "public.pub_gold",
        "SELECT id, length(payload)::BIGINT AS payload_len FROM public.pub_live",
    )
    .await;
    println!(
        "SHADOW_CUTOVER_AVAILABILITY_RESULT={}",
        serde_json::json!({
            "empty_diff_cutover": {
                "timings": {
                    "publication_copy_us": cutover_log_metric(&empty_timing, "publication_us"),
                    "live_lock_acquire_us": cutover_log_metric(&empty_timing, "live_acquire_us"),
                    "exclusive_hold_before_commit_us": cutover_log_metric(&empty_timing, "hold_before_commit_us"),
                    "rename_swap_us": cutover_log_metric(&empty_timing, "rename_swap_us"),
                    "catalog_publish_us": cutover_log_metric(&empty_timing, "catalog_publish_us"),
                    "commit_us": cutover_log_metric(&empty_timing, "commit_us"),
                    "cutover_phase_us": cutover_log_metric(&empty_timing, "phase_us")
                },
                "probe": empty_diff_probe
            },
            "blocked_cutover": {
                "state": blocked_state,
                "error_code": blocked_code,
                "deadline_elapsed_ms": deadline_elapsed_ms,
                "reader_queries_completed_before_retry_release": blocked_readers_before,
                "reader_queries_completed_total": blocked_probe["read_queries"],
                "probe": blocked_probe
            },
            "retry": {"state": retry_state, "exact_parent_and_downstream_oracles": true}
        })
    );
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
        let (state, error_code, _) = wait_for_shadow_build_terminal(&db, build_id).await;
        assert_eq!(state, "FAILED");
        assert_eq!(
            error_code.as_deref(),
            Some("SHADOW_FRONTIER_MISMATCH"),
            "both diff_from_frontier and diff_to_frontier must be checked"
        );
        let orphaned_diff_relation: bool = db
            .query_scalar(&format!(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_class c
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = 'pgtrickle_changes'
                        AND pg_catalog.starts_with(c.relname, '__pgt_shadow_diff_{silver_id}_')
                 )"
            ))
            .await;
        assert!(
            !orphaned_diff_relation,
            "failed cutover must remove the registered staged diff"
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
async fn test_shadow_diff_wide_rows_limit_and_five_downstream_cycles() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let mut definitions = vec!["id INT PRIMARY KEY".to_string()];
    for column in 1..=60 {
        let nullable = if column == 1 { "" } else { " NOT NULL" };
        definitions.push(format!("payload_{column:02} TEXT{nullable}"));
    }
    db.execute(&format!(
        "CREATE TABLE public.shadow_wide_src ({})",
        definitions.join(", ")
    ))
    .await;
    let row = |id: i32, first: &str| {
        let mut values = vec![id.to_string(), first.to_string()];
        values.extend((2..=60).map(|_| "'base'".to_string()));
        values.join(", ")
    };
    db.execute(&format!(
        "INSERT INTO public.shadow_wide_src VALUES ({}), ({})",
        row(1, "NULL"),
        row(2, "'x'")
    ))
    .await;
    let defining_query = "SELECT * FROM public.shadow_wide_src";
    db.create_st("wide_silver", defining_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "wide_gold",
        "SELECT coalesce(sum(length(payload_01)), 0)::bigint AS total FROM public.wide_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_diff_rows", "2", "2")
        .await;
    let silver_id = pgt_id_of(&db, "wide_silver").await;

    let (build_id, stage_conn) = start_shadow_until_diff_stage(&db, silver_id, "wide_silver").await;
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let diff_relation = format!("pgtrickle_changes.\"{}\"", diff_name.replace('"', "\"\""));
    assert_eq!(
        db.count(&diff_relation).await,
        0,
        "identical wide rows produce no diff"
    );
    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(
        state, "COMPLETED",
        "baseline shadow build: {code:?} {detail:?}"
    );

    db.execute("UPDATE public.shadow_wide_src SET payload_01 = 'changed' WHERE id = 1")
        .await;
    let (build_id, stage_conn) = start_shadow_until_diff_stage(&db, silver_id, "wide_silver").await;
    let unique_row_id_indexes: bool = db
        .query_scalar(&format!(
            "SELECT count(DISTINCT i.indrelid) = 2
               FROM pg_catalog.pg_index i
               JOIN pg_catalog.pg_attribute a
                 ON a.attrelid = i.indrelid AND a.attname = '__pgt_row_id'
               JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
               JOIN pg_catalog.pg_am am ON am.oid = ix.relam
               JOIN pg_catalog.pg_opclass opc ON opc.oid = i.indclass[0]
               JOIN pg_catalog.pg_namespace opn ON opn.oid = opc.opcnamespace
              WHERE i.indrelid IN (
                        SELECT live_relid FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}
                        UNION ALL
                        SELECT shadow_relid FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}
                    )
                AND i.indisunique AND i.indisvalid AND i.indisready AND i.indimmediate
                AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts = 1
                AND i.indkey[0] = a.attnum AND a.attnotnull
                AND am.amname = 'btree' AND opn.nspname = 'pg_catalog'
                AND opc.opcname = 'bytea_ops' AND opc.opcintype = 'pg_catalog.bytea'::regtype
                AND opc.opcdefault"
        ))
        .await;
    assert!(
        unique_row_id_indexes,
        "wide fixture must exercise the narrow unique-row Phase 3.5 path"
    );
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let diff_relation = format!("pgtrickle_changes.\"{}\"", diff_name.replace('"', "\"\""));
    let staged_images: Vec<(String, i32, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT action, id, payload_01 FROM {diff_relation} ORDER BY action"
    )))
    .fetch_all(&db.pool)
    .await
    .expect("read wide staged row images");
    assert_eq!(
        staged_images,
        vec![
            ("D".to_string(), 1, None),
            ("I".to_string(), 1, Some("changed".to_string())),
        ]
    );
    let staged_has_lsn: bool = db.query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'pgtrickle_changes' AND table_name = '{diff_name}' AND column_name = 'lsn')"
    )).await;
    assert!(!staged_has_lsn, "staged row images must not publish an LSN");
    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(state, "COMPLETED", "wide shadow build: {code:?} {detail:?}");
    assert_exact_row_id_and_columns_oracle(&db, "public.wide_silver", defining_query).await;
    db.execute("SELECT pgtrickle.refresh_stream_table('public.wide_gold')")
        .await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT total FROM public.wide_gold")
            .await,
        8
    );

    for cycle in 1..=5 {
        let value = format!("cycle-{cycle}-{}", "x".repeat(cycle));
        db.execute(&format!(
            "UPDATE public.shadow_wide_src SET payload_01 = '{value}' WHERE id = 1"
        ))
        .await;
        db.execute("SELECT pgtrickle.refresh_stream_table('public.wide_silver')")
            .await;
        db.execute("SELECT pgtrickle.refresh_stream_table('public.wide_gold')")
            .await;
        assert_exact_row_id_and_columns_oracle(&db, "public.wide_silver", defining_query).await;
        assert_eq!(
            db.query_scalar::<i64>("SELECT total FROM public.wide_gold")
                .await,
            value.len() as i64 + 1,
            "gold must consume downstream cycle {cycle}"
        );
    }

    let published_lsn: String = db
        .query_scalar(&format!(
            "SELECT max(lsn)::text FROM pgtrickle_changes.changes_pgt_{silver_id}"
        ))
        .await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_diff_rows", "1", "1")
        .await;
    db.execute("UPDATE public.shadow_wide_src SET payload_01 = NULL WHERE id = 1")
        .await;
    let failed_build: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('wide_silver')")
        .await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, failed_build).await;
    assert_eq!(state, "FAILED");
    assert_eq!(code.as_deref(), Some("SHADOW_DIFF_TOO_LARGE"));
    assert!(
        detail
            .as_deref()
            .unwrap_or_default()
            .contains("at least 2 row images"),
        "failure must stop after the cap plus one image: {detail:?}"
    );
    assert!(
        detail
            .as_deref()
            .unwrap_or_default()
            .contains("pg_trickle.shadow_max_diff_rows (1)"),
        "the worker must report the exact effective aggregate cap: {detail:?}"
    );
    let private_relations_dropped: bool = db
        .query_scalar(&format!(
            "SELECT to_regclass(format('%I.%I', pgt_schema, shadow_table_name)) IS NULL
                    AND (diff_table_name IS NULL OR
                         to_regclass(format('%I.%I', 'pgtrickle_changes', diff_table_name)) IS NULL)
               FROM pgtrickle.pgt_shadow_builds WHERE build_id = {failed_build}"
        ))
        .await;
    assert!(
        private_relations_dropped,
        "failed build must drop its private relations"
    );
    let orphaned_diff_relation: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = 'pgtrickle_changes'
                    AND pg_catalog.starts_with(c.relname, '__pgt_shadow_diff_{silver_id}_')
             )"
        ))
        .await;
    assert!(
        !orphaned_diff_relation,
        "over-limit build must not leave an unregistered staging relation"
    );
    let shadow_flag_cleared: bool = db
        .query_scalar(&format!(
            "SELECT NOT in_shadow_build AND shadow_table_name IS NULL
               FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {silver_id}"
        ))
        .await;
    assert!(
        shadow_flag_cleared,
        "failed build must clear the active shadow marker"
    );
    assert_eq!(
        db.query_scalar::<Option<String>>("SELECT payload_01 FROM public.wide_silver WHERE id = 1")
            .await
            .as_deref(),
        Some("cycle-5-xxxxx")
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT total FROM public.wide_gold")
            .await,
        14
    );
    assert_eq!(
        db.query_scalar::<String>(&format!(
            "SELECT max(lsn)::text FROM pgtrickle_changes.changes_pgt_{silver_id}"
        ))
        .await,
        published_lsn,
        "failed oversized staging cannot publish downstream changes"
    );
}

#[tokio::test]
async fn test_shadow_staging_deadline_cancels_statement_and_cleans_private_relations() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.staging_timeout_src (id INT PRIMARY KEY, value TEXT)")
        .await;
    db.execute("INSERT INTO public.staging_timeout_src VALUES (1, 'before')")
        .await;
    let query = "SELECT id, value FROM public.staging_timeout_src";
    db.create_st("staging_timeout_silver", query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "staging_timeout_gold",
        "SELECT count(*)::bigint AS n FROM public.staging_timeout_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.shadow_max_build_duration_s", "10", "10")
        .await;
    let silver_id = pgt_id_of(&db, "staging_timeout_silver").await;
    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(&db, silver_id, "shadow_diff_insert").await;
    set_shadow_chaos(&db, "staging_timeout_silver", "shadow_diff_insert").await;
    let build_id: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('staging_timeout_silver')")
        .await;
    wait_for_shadow_barrier(&db, silver_id, "shadow_diff_insert", blocker_pid).await;
    tokio::time::sleep(Duration::from_secs(11)).await;
    release_shadow_barrier(barrier_conn, silver_id, "shadow_diff_insert").await;
    clear_shadow_chaos(&db).await;

    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(state, "FAILED", "timed-out stage: {code:?} {detail:?}");
    assert_eq!(code.as_deref(), Some("SHADOW_BUILD_TIMEOUT"));
    let cleaned: bool = db
        .query_scalar(&format!(
            "SELECT NOT in_shadow_build AND shadow_table_name IS NULL
                    AND NOT EXISTS (
                        SELECT 1 FROM pg_catalog.pg_class c
                        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = pgt_schema
                          AND c.relname LIKE '__pgt_shadow_' || pgt_id || '_%'
                    )
               FROM pgtrickle.pgt_stream_tables WHERE pgt_id = {silver_id}"
        ))
        .await;
    assert!(
        cleaned,
        "timed-out Phase 3.5 staging must clean its private table"
    );
    assert_eq!(
        db.query_scalar::<String>("SELECT value FROM public.staging_timeout_silver WHERE id = 1")
            .await,
        "before",
        "timeout must preserve the live relation"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT n FROM public.staging_timeout_gold")
            .await,
        1,
        "timeout must not publish partial downstream changes"
    );
}

#[tokio::test]
async fn test_shadow_diff_bounded_explain_compare_wide_unique_row_ids() {
    const ROWS: i32 = 20_000;
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    let payloads = (1..=60)
        .map(|index| format!("payload_{index:02}"))
        .collect::<Vec<_>>();
    let columns = std::iter::once("id".to_string())
        .chain(payloads.iter().cloned())
        .collect::<Vec<_>>();
    let column_defs = columns
        .iter()
        .map(|column| {
            format!(
                "{column} {}",
                if column == "id" {
                    "INT NOT NULL"
                } else {
                    "TEXT"
                }
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    db.execute(&format!(
        "CREATE TABLE public.shadow_plan_live (
             __pgt_row_id BYTEA NOT NULL, {column_defs}
         )"
    ))
    .await;
    db.execute("CREATE TABLE public.shadow_plan_new (LIKE public.shadow_plan_live)")
        .await;
    db.execute(&format!(
        "INSERT INTO public.shadow_plan_live
         SELECT pg_catalog.int8send(g::bigint), g, {}
           FROM generate_series(1, {ROWS}) AS rows(g)",
        (1..=60)
            .map(|index| format!(
                "CASE WHEN (g + {index}) % 7 = 0 THEN NULL ELSE pg_catalog.repeat('x', 32) || g::text END"
            ))
            .collect::<Vec<_>>()
            .join(", ")
    ))
    .await;
    db.execute(
        "CREATE UNIQUE INDEX shadow_plan_new_row_id ON public.shadow_plan_new (__pgt_row_id)",
    )
    .await;
    db.execute("INSERT INTO public.shadow_plan_new SELECT * FROM public.shadow_plan_live")
        .await;
    let signed_cols = columns.join(", ");
    for table in ["shadow_plan_occurrence", "shadow_plan_narrow"] {
        db.execute(&format!(
            "CREATE TABLE public.{table} AS
             SELECT 'D'::character(1) AS action, __pgt_row_id, {signed_cols}
               FROM public.shadow_plan_live WITH NO DATA"
        ))
        .await;
    }
    let old_cols = columns
        .iter()
        .map(|column| format!("old.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let new_cols = columns
        .iter()
        .map(|column| format!("new.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let changed = columns
        .iter()
        .map(|column| format!("old.{column} IS DISTINCT FROM new.{column}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let old_query = format!(
        "WITH old_rows AS (
             SELECT old.*, row_number() OVER
                    (PARTITION BY old.__pgt_row_id ORDER BY old.tableoid, old.ctid) AS __pgt_occurrence
               FROM public.shadow_plan_live old
         ), new_rows AS (
             SELECT new.*, row_number() OVER
                    (PARTITION BY new.__pgt_row_id ORDER BY new.tableoid, new.ctid) AS __pgt_occurrence
               FROM public.shadow_plan_new new
         ), changes AS (
             SELECT 'D'::character(1) AS action, old.__pgt_row_id, {old_cols}
               FROM old_rows old LEFT JOIN new_rows new
                 ON old.__pgt_row_id = new.__pgt_row_id
                AND old.__pgt_occurrence = new.__pgt_occurrence
              WHERE new.__pgt_occurrence IS NULL OR ({changed})
             UNION ALL
             SELECT 'I'::character(1) AS action, new.__pgt_row_id, {new_cols}
               FROM new_rows new LEFT JOIN old_rows old
                 ON new.__pgt_row_id = old.__pgt_row_id
                AND new.__pgt_occurrence = old.__pgt_occurrence
              WHERE old.__pgt_occurrence IS NULL OR ({changed})
         )
         INSERT INTO public.shadow_plan_occurrence
         SELECT action, __pgt_row_id, {signed_cols} FROM changes"
    );
    let narrow_old_cols = columns
        .iter()
        .map(|column| format!("old.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let narrow_new_cols = columns
        .iter()
        .map(|column| format!("new.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let signed_projection = columns
        .iter()
        .map(|column| format!("signed.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let narrow_query = format!(
        "WITH pairs AS (
             SELECT old.__pgt_row_id AS old_row_id, old.ctid AS old_tid,
                    new.__pgt_row_id AS new_row_id, new.ctid AS new_tid
               FROM (SELECT __pgt_row_id, ctid FROM public.shadow_plan_live) old
               FULL JOIN (SELECT __pgt_row_id, ctid FROM public.shadow_plan_new) new
                 ON old.__pgt_row_id = new.__pgt_row_id
         ), changes AS (
             SELECT signed.action, signed.__pgt_row_id, {signed_projection}
               FROM pairs
               LEFT JOIN public.shadow_plan_live old ON old.ctid = pairs.old_tid
               LEFT JOIN public.shadow_plan_new new ON new.ctid = pairs.new_tid
               CROSS JOIN LATERAL (
                   SELECT 'D'::character(1) AS action, pairs.old_row_id AS __pgt_row_id, {narrow_old_cols}
                    WHERE pairs.old_tid IS NOT NULL
                      AND (pairs.new_tid IS NULL OR ({changed}))
                   UNION ALL
                   SELECT 'I'::character(1) AS action, pairs.new_row_id AS __pgt_row_id, {narrow_new_cols}
                    WHERE pairs.new_tid IS NOT NULL
                      AND (pairs.old_tid IS NULL OR ({changed}))
               ) signed
         )
         INSERT INTO public.shadow_plan_narrow
         SELECT action, __pgt_row_id, {signed_cols} FROM changes"
    );
    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("acquire plan comparison connection");
    sqlx::query("SET work_mem = '64MB'")
        .execute(&mut *conn)
        .await
        .expect("set bounded comparison work_mem");
    for (label, changed_rows) in [("sparse", 200), ("moderate", 5_000), ("dense", ROWS)] {
        sqlx::query("TRUNCATE public.shadow_plan_new")
            .execute(&mut *conn)
            .await
            .expect("reset comparison shadow");
        sqlx::query("INSERT INTO public.shadow_plan_new SELECT * FROM public.shadow_plan_live")
            .execute(&mut *conn)
            .await
            .expect("copy comparison shadow");
        if changed_rows > 0 {
            let updates = payloads
                .iter()
                .enumerate()
                .map(|(index, column)| format!(
                    "{column} = CASE WHEN {column} IS NULL THEN 'changed_{index}' ELSE {column} || 'y' END"
                ))
                .collect::<Vec<_>>()
                .join(", ");
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE public.shadow_plan_new SET {updates} WHERE id <= $1"
            )))
            .bind(changed_rows)
            .execute(&mut *conn)
            .await
            .expect("apply deterministic comparison changes");
        }
        sqlx::query("ANALYZE public.shadow_plan_live")
            .execute(&mut *conn)
            .await
            .expect("analyze comparison inputs");
        sqlx::query("ANALYZE public.shadow_plan_new")
            .execute(&mut *conn)
            .await
            .expect("analyze comparison shadow");
        sqlx::query("TRUNCATE public.shadow_plan_occurrence, public.shadow_plan_narrow")
            .execute(&mut *conn)
            .await
            .expect("clear signed-image staging tables");
        let old_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, WAL, MEMORY, FORMAT JSON) {old_query}"
        )))
        .fetch_one(&mut *conn)
        .await
        .expect("explain occurrence-matching path");
        let old_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM public.shadow_plan_occurrence")
                .fetch_one(&mut *conn)
                .await
                .expect("count occurrence signed images");
        let new_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, WAL, MEMORY, FORMAT JSON) {narrow_query}"
        )))
        .fetch_one(&mut *conn)
        .await
        .expect("explain narrow unique-row-ID path");
        let new_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM public.shadow_plan_narrow")
            .fetch_one(&mut *conn)
            .await
            .expect("count narrow signed images");
        let unequal: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 (SELECT * FROM public.shadow_plan_occurrence
                  EXCEPT ALL SELECT * FROM public.shadow_plan_narrow)
                 UNION ALL
                 (SELECT * FROM public.shadow_plan_narrow
                  EXCEPT ALL SELECT * FROM public.shadow_plan_occurrence)
             ) exact_diff",
        )
        .fetch_one(&mut *conn)
        .await
        .expect("compare exact signed-image multisets");
        assert_eq!(
            old_rows,
            i64::from(changed_rows) * 2,
            "{label} occurrence output"
        );
        assert_eq!(new_rows, old_rows, "{label} narrow output");
        assert_eq!(unequal, 0, "{label} signed multisets must be identical");
        println!(
            "shadow_diff_plan_comparison {}",
            serde_json::json!({
                "density": label,
                "rows_per_relation": ROWS,
                "changed_rows": changed_rows,
                "occurrence": plan_summary(&old_plan, old_rows),
                "narrow_unique_row_id": plan_summary(&new_plan, new_rows),
            })
        );
    }

    sqlx::query("DROP INDEX public.shadow_plan_new_row_id")
        .execute(&mut *conn)
        .await
        .expect("allow repeated row IDs in bounded duplicate experiments");
    let payload_updates = payloads
        .iter()
        .enumerate()
        .map(|(index, column)| format!(
            "{column} = CASE WHEN {column} IS NULL THEN 'changed_{index}' ELSE {column} || 'y' END"
        ))
        .collect::<Vec<_>>()
        .join(", ");
    let logical_diff_count_sql = format!(
        "SELECT count(*) FROM (
             (SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_live
              EXCEPT ALL SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_new)
             UNION ALL
             (SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_new
              EXCEPT ALL SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_live)
         ) logical_diff"
    );
    let applied_diff_count_sql = format!(
        "WITH remaining AS (
             (SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_live)
             EXCEPT ALL
             (SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_occurrence
               WHERE action = 'D')
         ), applied AS (
             SELECT * FROM remaining
             UNION ALL
             SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_occurrence
              WHERE action = 'I'
         )
         SELECT count(*) FROM (
             (SELECT * FROM applied EXCEPT ALL
              SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_new)
             UNION ALL
             (SELECT __pgt_row_id, {signed_cols} FROM public.shadow_plan_new
              EXCEPT ALL SELECT * FROM applied)
         ) exact_multiset_diff"
    );
    for (label, rows, percent_changed) in [
        ("duplicate_images_sparse_4k", 4_000, 1),
        ("duplicate_images_moderate_10k", 10_000, 25),
        ("duplicate_images_dense_20k", ROWS, 100),
    ] {
        let groups = rows / 4;
        let changed_groups = (groups * percent_changed + 99) / 100;
        let changed_rows = changed_groups * 4;
        sqlx::query(
            "TRUNCATE public.shadow_plan_live, public.shadow_plan_new,
                      public.shadow_plan_occurrence, public.shadow_plan_narrow",
        )
        .execute(&mut *conn)
        .await
        .expect("reset duplicate-image workload");
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO public.shadow_plan_live
             SELECT pg_catalog.int8send(group_id::bigint), group_id, {}
               FROM (SELECT ((g - 1) / 4 + 1)::int AS group_id
                       FROM generate_series(1, {rows}) AS rows(g)) grouped",
            (1..=60)
                .map(|index| format!(
                    "CASE WHEN (group_id + {index}) % 7 = 0 THEN NULL ELSE pg_catalog.repeat('x', 32) || group_id::text END"
                ))
                .collect::<Vec<_>>()
                .join(", ")
        )))
        .execute(&mut *conn)
        .await
        .expect("load repeated identical signed images");
        sqlx::query("INSERT INTO public.shadow_plan_new SELECT * FROM public.shadow_plan_live")
            .execute(&mut *conn)
            .await
            .expect("copy duplicate-image baseline");
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE public.shadow_plan_new SET {payload_updates} WHERE id <= $1"
        )))
        .bind(changed_groups)
        .execute(&mut *conn)
        .await
        .expect("change complete duplicate groups");
        sqlx::query("ANALYZE public.shadow_plan_live")
            .execute(&mut *conn)
            .await
            .expect("analyze duplicate-image live table");
        sqlx::query("ANALYZE public.shadow_plan_new")
            .execute(&mut *conn)
            .await
            .expect("analyze duplicate-image shadow table");

        let occurrence_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, WAL, MEMORY, FORMAT JSON) {old_query}"
        )))
        .fetch_one(&mut *conn)
        .await
        .expect("explain duplicate-image occurrence matching");
        let staged_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM public.shadow_plan_occurrence")
                .fetch_one(&mut *conn)
                .await
                .expect("count duplicate-image signed images");
        let logical_rows: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(logical_diff_count_sql.as_str()))
                .fetch_one(&mut *conn)
                .await
                .expect("count exact duplicate-image multiset difference");
        let exact_mismatch: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(applied_diff_count_sql.as_str()))
                .fetch_one(&mut *conn)
                .await
                .expect("apply duplicate-image signed images as a multiset");
        assert_eq!(staged_rows, i64::from(changed_rows) * 2, "{label} staging");
        assert_eq!(logical_rows, staged_rows, "{label} logical image count");
        assert_eq!(
            exact_mismatch, 0,
            "{label} must reconstruct the exact multiset"
        );
        println!(
            "shadow_diff_cardinality_scaling {}",
            serde_json::json!({
                "distribution": label,
                "rows_per_relation": rows,
                "duplicate_group_size": 4,
                "change_density_percent": percent_changed,
                "changed_rows": changed_rows,
                "staged_signed_images": staged_rows,
                "logical_signed_images": logical_rows,
                "algorithmic_amplification": staged_rows - logical_rows,
                "exact_multiset_mismatches": exact_mismatch,
                "occurrence": plan_summary(&occurrence_plan, staged_rows),
            })
        );
    }

    // Force repeated row IDs with different row images and reverse their physical
    // order in the shadow to bound the fallback's collision amplification.
    const COLLISION_ROWS: i32 = 4_000;
    sqlx::query(
        "TRUNCATE public.shadow_plan_live, public.shadow_plan_new,
                  public.shadow_plan_occurrence, public.shadow_plan_narrow",
    )
    .execute(&mut *conn)
    .await
    .expect("reset row-ID collision workload");
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO public.shadow_plan_live
         SELECT pg_catalog.int8send((((g - 1) / 4 + 1)::int)::bigint), g, {}
           FROM generate_series(1, {COLLISION_ROWS}) AS rows(g)",
        (1..=60)
            .map(|index| format!(
                "CASE WHEN (g + {index}) % 7 = 0 THEN NULL ELSE pg_catalog.repeat('x', 32) || g::text END"
            ))
            .collect::<Vec<_>>()
            .join(", ")
    )))
    .execute(&mut *conn)
    .await
    .expect("load mixed-image duplicate row IDs");
    sqlx::query(
        "INSERT INTO public.shadow_plan_new SELECT * FROM public.shadow_plan_live ORDER BY id DESC",
    )
    .execute(&mut *conn)
    .await
    .expect("reverse physical order within repeated row IDs");
    sqlx::query("ANALYZE public.shadow_plan_live")
        .execute(&mut *conn)
        .await
        .expect("analyze collision live table");
    sqlx::query("ANALYZE public.shadow_plan_new")
        .execute(&mut *conn)
        .await
        .expect("analyze collision shadow table");
    let collision_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, WAL, MEMORY, FORMAT JSON) {old_query}"
    )))
    .fetch_one(&mut *conn)
    .await
    .expect("explain reordered duplicate row-ID fallback");
    let collision_staged: i64 =
        sqlx::query_scalar("SELECT count(*) FROM public.shadow_plan_occurrence")
            .fetch_one(&mut *conn)
            .await
            .expect("count collision signed images");
    let collision_logical: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(logical_diff_count_sql.as_str()))
            .fetch_one(&mut *conn)
            .await
            .expect("count collision logical difference");
    let collision_mismatch: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(applied_diff_count_sql.as_str()))
            .fetch_one(&mut *conn)
            .await
            .expect("apply collision signed images as a multiset");
    assert_eq!(
        collision_logical, 0,
        "reordering must preserve the exact multiset"
    );
    assert_eq!(collision_staged, i64::from(COLLISION_ROWS) * 2);
    assert_eq!(
        collision_mismatch, 0,
        "collision fallback must reconstruct the exact multiset"
    );
    println!(
        "shadow_diff_cardinality_scaling {}",
        serde_json::json!({
            "distribution": "synthetic_duplicate_row_id_reordered_images",
            "rows_per_relation": COLLISION_ROWS,
            "change_density_percent": 0,
            "staged_signed_images": collision_staged,
            "logical_signed_images": collision_logical,
            "algorithmic_amplification": collision_staged - collision_logical,
            "exact_multiset_mismatches": collision_mismatch,
            "occurrence": plan_summary(&collision_plan, collision_staged),
        })
    );

    sqlx::query(AssertSqlSafe(format!(
        "CREATE TABLE public.shadow_plan_delta AS
         SELECT 'I'::character(1) AS __pgt_action, __pgt_row_id, {signed_cols}
           FROM public.shadow_plan_live WITH NO DATA"
    )))
    .execute(&mut *conn)
    .await
    .expect("create bounded keyless delta workload");
    for table in ["shadow_plan_weight_legacy", "shadow_plan_weight_fast"] {
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE public.{table} AS
             SELECT __pgt_row_id, 'D'::character(1) AS __pgt_action, {signed_cols}
               FROM public.shadow_plan_live WITH NO DATA"
        )))
        .execute(&mut *conn)
        .await
        .expect("create keyless weighting result table");
    }
    let legacy_weighted = format!(
        "(SELECT __pgt_row_id, CASE WHEN __pgt_weight > 0 THEN 'I' ELSE 'D' END AS __pgt_action,
                {signed_cols}
           FROM (SELECT __pgt_images.*,
                        SUM(CASE WHEN __pgt_action = 'I' THEN 1 ELSE -1 END)
                          OVER (PARTITION BY __pgt_row_id, __pgt_image) AS __pgt_weight,
                        ROW_NUMBER() OVER (PARTITION BY __pgt_row_id, __pgt_image)
                          AS __pgt_occurrence
                   FROM (SELECT __pgt_raw.*,
                                dense_rank() OVER (PARTITION BY __pgt_row_id
                                  ORDER BY ROW({signed_cols}) USING OPERATOR(pg_catalog.*<))
                                  AS __pgt_image
                           FROM (SELECT * FROM public.shadow_plan_delta) __pgt_raw
                        ) __pgt_images
                ) __pgt_weighted
           CROSS JOIN LATERAL generate_series(1, ABS(__pgt_weight)) __pgt_expansion
          WHERE __pgt_occurrence = 1 AND __pgt_weight <> 0)"
    );
    let fast_weighted = format!(
        "(WITH __pgt_raw AS MATERIALIZED (SELECT * FROM public.shadow_plan_delta),
              __pgt_duplicate_ids AS MATERIALIZED (
                  SELECT 1 FROM __pgt_raw GROUP BY __pgt_row_id
                   HAVING count(*) > 1 LIMIT 1
              )
         SELECT __pgt_row_id, __pgt_action, {signed_cols} FROM __pgt_raw
          WHERE NOT EXISTS (SELECT 1 FROM __pgt_duplicate_ids)
         UNION ALL
         SELECT * FROM {legacy_fallback}
          WHERE EXISTS (SELECT 1 FROM __pgt_duplicate_ids))",
        legacy_fallback = legacy_weighted.replace(
            "(SELECT * FROM public.shadow_plan_delta)",
            "(SELECT * FROM __pgt_raw)",
        ),
    );
    for (rows, density) in [
        (4_000_i32, 1_i32),
        (4_000, 25),
        (4_000, 100),
        (10_000, 1),
        (10_000, 25),
        (10_000, 100),
        (20_000, 1),
        (20_000, 25),
        (20_000, 100),
    ] {
        let changed_rows = (rows * density + 99) / 100;
        sqlx::query(
            "TRUNCATE public.shadow_plan_delta,
                      public.shadow_plan_weight_legacy, public.shadow_plan_weight_fast",
        )
        .execute(&mut *conn)
        .await
        .expect("reset unique-ID weighting workload");
        let delta_payloads = (1..=60)
            .map(|_| "pg_catalog.repeat('x', 32) || g::text || signed.side::text".to_string())
            .collect::<Vec<_>>()
            .join(", ");
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO public.shadow_plan_delta
             SELECT signed.action::character(1),
                    pg_catalog.int8send((g::bigint * 2 + signed.side)::bigint),
                    g, {delta_payloads}
               FROM generate_series(1, {changed_rows}) AS rows(g)
               CROSS JOIN (VALUES ('D', 0), ('I', 1)) AS signed(action, side)"
        )))
        .execute(&mut *conn)
        .await
        .expect("load unique row-ID signed delta images");
        sqlx::query("ANALYZE public.shadow_plan_delta")
            .execute(&mut *conn)
            .await
            .expect("analyze unique-ID weighting workload");
        for (name, target, query) in [
            ("legacy", "shadow_plan_weight_legacy", &legacy_weighted),
            (
                "unique_fast_path",
                "shadow_plan_weight_fast",
                &fast_weighted,
            ),
        ] {
            let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, BUFFERS, WAL, MEMORY, FORMAT JSON)
                 INSERT INTO public.{target}
                 SELECT __pgt_row_id, __pgt_action, {signed_cols} FROM {query}"
            )))
            .fetch_one(&mut *conn)
            .await
            .expect("explain keyless signed-image weighting");
            let output_rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT count(*) FROM public.{target}"
            )))
            .fetch_one(&mut *conn)
            .await
            .expect("count keyless weighted images");
            assert_eq!(output_rows, i64::from(changed_rows) * 2);
            println!(
                "shadow_keyless_weight_scaling {}",
                serde_json::json!({
                    "distribution": "unique_row_ids",
                    "algorithm": name,
                    "source_rows": rows,
                    "change_density_percent": density,
                    "changed_rows": changed_rows,
                    "input_signed_images": changed_rows * 2,
                    "output_signed_images": output_rows,
                    "plan": plan_summary(&plan, output_rows),
                })
            );
        }
        let unequal: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 (SELECT * FROM public.shadow_plan_weight_legacy
                  EXCEPT ALL SELECT * FROM public.shadow_plan_weight_fast)
                 UNION ALL
                 (SELECT * FROM public.shadow_plan_weight_fast
                  EXCEPT ALL SELECT * FROM public.shadow_plan_weight_legacy)
             ) exact_diff",
        )
        .fetch_one(&mut *conn)
        .await
        .expect("compare keyless weighted signed-image multisets");
        assert_eq!(unequal, 0, "unique-ID weighting paths must be equivalent");
    }

    for (distribution, rows, image_expr, action_expr) in [
        (
            "duplicate_same_image_group4",
            20_000_i32,
            "g",
            "CASE WHEN occurrence < 4 THEN 'I' ELSE 'D' END",
        ),
        (
            "duplicate_mixed_image_group4",
            4_000_i32,
            "g * 10 + occurrence",
            "CASE WHEN occurrence % 2 = 0 THEN 'I' ELSE 'D' END",
        ),
    ] {
        sqlx::query(
            "TRUNCATE public.shadow_plan_delta,
                      public.shadow_plan_weight_legacy, public.shadow_plan_weight_fast",
        )
        .execute(&mut *conn)
        .await
        .expect("reset duplicate-ID weighting workload");
        let delta_payloads = (1..=60)
            .map(|_| format!("pg_catalog.repeat('x', 32) || ({image_expr})::text"))
            .collect::<Vec<_>>()
            .join(", ");
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO public.shadow_plan_delta
             SELECT ({action_expr})::character(1), pg_catalog.int8send(g::bigint),
                    ({image_expr})::int, {delta_payloads}
               FROM generate_series(1, {}) AS groups(g)
               CROSS JOIN generate_series(1, 4) AS images(occurrence)",
            rows / 4
        )))
        .execute(&mut *conn)
        .await
        .expect("load duplicate row-ID weighting workload");
        sqlx::query("ANALYZE public.shadow_plan_delta")
            .execute(&mut *conn)
            .await
            .expect("analyze duplicate-ID weighting workload");
        for (name, target, query) in [
            ("legacy", "shadow_plan_weight_legacy", &legacy_weighted),
            (
                "unique_fast_path_fallback",
                "shadow_plan_weight_fast",
                &fast_weighted,
            ),
        ] {
            let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, BUFFERS, WAL, MEMORY, FORMAT JSON)
                 INSERT INTO public.{target}
                 SELECT __pgt_row_id, __pgt_action, {signed_cols} FROM {query}"
            )))
            .fetch_one(&mut *conn)
            .await
            .expect("explain duplicate-ID keyless weighting");
            let output_rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT count(*) FROM public.{target}"
            )))
            .fetch_one(&mut *conn)
            .await
            .expect("count duplicate-ID weighted images");
            println!(
                "shadow_keyless_weight_scaling {}",
                serde_json::json!({
                    "distribution": distribution,
                    "algorithm": name,
                    "source_rows": rows,
                    "input_signed_images": rows,
                    "output_signed_images": output_rows,
                    "plan": plan_summary(&plan, output_rows),
                })
            );
        }
        let unequal: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 (SELECT * FROM public.shadow_plan_weight_legacy
                  EXCEPT ALL SELECT * FROM public.shadow_plan_weight_fast)
                 UNION ALL
                 (SELECT * FROM public.shadow_plan_weight_fast
                  EXCEPT ALL SELECT * FROM public.shadow_plan_weight_legacy)
             ) exact_diff",
        )
        .fetch_one(&mut *conn)
        .await
        .expect("compare duplicate-ID signed-image multisets");
        assert_eq!(unequal, 0, "duplicate-ID weighting fallback must be exact");
    }

    sqlx::query(
        "DROP TABLE public.shadow_plan_weight_legacy, public.shadow_plan_weight_fast,
                    public.shadow_plan_delta,
                    public.shadow_plan_occurrence, public.shadow_plan_narrow,
                    public.shadow_plan_new, public.shadow_plan_live",
    )
    .execute(&mut *conn)
    .await
    .expect("drop bounded comparison tables");
}

#[tokio::test]
async fn test_shadow_diff_empty_relation_duplicate_multiplicity_and_nulls() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE public.shadow_dupe_src (value TEXT)")
        .await;
    let defining_query = "SELECT value FROM public.shadow_dupe_src";
    db.create_st("dupe_silver", defining_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "dupe_gold",
        "SELECT count(*)::bigint AS row_count FROM public.dupe_silver",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    configure_fast_scheduler(&db, "shadow_required").await;
    let silver_id = pgt_id_of(&db, "dupe_silver").await;

    let (build_id, stage_conn) = start_shadow_until_diff_stage(&db, silver_id, "dupe_silver").await;
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let diff_relation = format!("pgtrickle_changes.\"{}\"", diff_name.replace('"', "\"\""));
    assert_eq!(
        db.count(&diff_relation).await,
        0,
        "empty relations produce no diff"
    );
    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(
        state, "COMPLETED",
        "empty shadow build: {code:?} {detail:?}"
    );

    db.execute("INSERT INTO public.shadow_dupe_src VALUES (NULL), (NULL), ('x'), ('x')")
        .await;
    let (build_id, stage_conn) = start_shadow_until_diff_stage(&db, silver_id, "dupe_silver").await;
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let diff_relation = format!("pgtrickle_changes.\"{}\"", diff_name.replace('"', "\"\""));
    assert_eq!(db.count(&diff_relation).await, 4);
    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(
        state, "COMPLETED",
        "duplicate shadow build: {code:?} {detail:?}"
    );
    assert_exact_row_id_and_columns_oracle(&db, "public.dupe_silver", defining_query).await;

    // Exercise the unique-row-ID catch-up shortcut, then its exact duplicate fallback.
    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(&db, silver_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "dupe_silver", "shadow_before_catchup").await;
    let build_id: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('dupe_silver')")
        .await;
    wait_for_shadow_barrier(&db, silver_id, "shadow_before_catchup", blocker_pid).await;
    db.execute(
        "INSERT INTO public.shadow_dupe_src
         SELECT 'unique_catchup_' || g::text FROM generate_series(1, 20000) AS rows(g)",
    )
    .await;
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, silver_id, "shadow_before_catchup").await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(state, "COMPLETED", "unique catch-up: {code:?} {detail:?}");
    assert_exact_row_id_and_columns_oracle(&db, "public.dupe_silver", defining_query).await;
    let container_logs = std::process::Command::new("docker")
        .args(["logs", "--tail", "500", db.container_id()])
        .output()
        .expect("read keyless catch-up round telemetry");
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&container_logs.stdout),
        String::from_utf8_lossy(&container_logs.stderr)
    );
    let catchup_round = logs
        .lines()
        .find(|line| {
            line.contains(&format!("build_id={build_id}")) && line.contains("SHADOW_CATCHUP_ROUND")
        })
        .unwrap_or("missing SHADOW_CATCHUP_ROUND telemetry");
    println!("shadow_keyless_catchup_round {catchup_round}");

    let (barrier_conn, blocker_pid) =
        hold_shadow_barrier(&db, silver_id, "shadow_before_catchup").await;
    set_shadow_chaos(&db, "dupe_silver", "shadow_before_catchup").await;
    let build_id: i64 = db
        .query_scalar("SELECT pgtrickle.start_shadow_full_refresh('dupe_silver')")
        .await;
    wait_for_shadow_barrier(&db, silver_id, "shadow_before_catchup", blocker_pid).await;
    db.execute("INSERT INTO public.shadow_dupe_src VALUES (NULL), (NULL), ('x'), ('x')")
        .await;
    clear_shadow_chaos(&db).await;
    release_shadow_barrier(barrier_conn, silver_id, "shadow_before_catchup").await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(
        state, "COMPLETED",
        "duplicate catch-up: {code:?} {detail:?}"
    );
    assert_exact_row_id_and_columns_oracle(&db, "public.dupe_silver", defining_query).await;

    db.execute("INSERT INTO public.shadow_dupe_src VALUES (NULL), ('x')")
        .await;
    let (build_id, stage_conn) = start_shadow_until_diff_stage(&db, silver_id, "dupe_silver").await;
    let diff_name: String = db
        .query_scalar(&format!(
            "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds WHERE build_id = {build_id}"
        ))
        .await;
    let diff_relation = format!("pgtrickle_changes.\"{}\"", diff_name.replace('"', "\"\""));
    let staged_inserts: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {diff_relation} WHERE action = 'I'"
        ))
        .await;
    assert_eq!(
        staged_inserts, 2,
        "one extra NULL and one extra x must remain distinct"
    );
    release_shadow_barrier(stage_conn, silver_id, "shadow_staging_diff").await;
    clear_shadow_chaos(&db).await;
    let (state, code, detail) = wait_for_shadow_build_terminal(&db, build_id).await;
    assert_eq!(
        state, "COMPLETED",
        "duplicate multiplicity build: {code:?} {detail:?}"
    );
    assert_exact_row_id_and_columns_oracle(&db, "public.dupe_silver", defining_query).await;
    db.execute("SELECT pgtrickle.refresh_stream_table('public.dupe_gold')")
        .await;
    let expected_rows: i64 = db
        .query_scalar("SELECT count(*) FROM public.shadow_dupe_src")
        .await;
    assert_eq!(
        db.query_scalar::<i64>("SELECT row_count FROM public.dupe_gold")
            .await,
        expected_rows
    );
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

#[tokio::test]
async fn test_shadow_full_direct_append_worker_matched_wide_union_all() {
    const ROWS_PER_SOURCE: i32 = 50_000;
    const INSERTS_PER_SOURCE: i32 = 50_000;
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    assert_eq!(
        db.query_scalar::<String>("SHOW pg_trickle.shadow_direct_append_experimental")
            .await,
        "off",
        "the direct worker path must remain default-off"
    );
    assert_eq!(
        db.query_scalar::<String>("SHOW pg_trickle.shadow_direct_append_mixed_experimental")
            .await,
        "off",
        "mixed worker path must remain default-off"
    );
    set_direct_append_worker_setting(&db, false).await;

    let workloads = [
        ("direct_a_0", "direct_b_0", "direct_st_0", true),
        ("general_a_0", "general_b_0", "general_st_0", false),
        ("direct_a_1", "direct_b_1", "direct_st_1", true),
        ("general_a_1", "general_b_1", "general_st_1", false),
    ];
    let mut pgt_ids = Vec::with_capacity(workloads.len());
    let mut defining_queries = Vec::with_capacity(workloads.len());
    for (source_a, source_b, st_name, _) in workloads {
        for source in [source_a, source_b] {
            db.execute(&format!(
                "CREATE TABLE public.{source} (id integer PRIMARY KEY, payload text NOT NULL)"
            ))
            .await;
            db.execute(&format!(
                "INSERT INTO public.{source}
                 SELECT g, payload.payload FROM generate_series(1, {ROWS_PER_SOURCE}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS payload
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
        }
        let defining_query = format!(
            "SELECT id, payload FROM public.{source_a} \
             UNION ALL \
             SELECT id, payload FROM public.{source_b}"
        );
        let st_name = format!("public.{st_name}");
        db.create_st(&st_name, &defining_query, "1h", "FULL").await;
        db.refresh_st_with_retry(&st_name).await;
        pgt_ids.push(pgt_id_of(&db, st_name.rsplit('.').next().unwrap()).await);
        defining_queries.push(defining_query);
    }
    configure_fast_scheduler(&db, "shadow_required").await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "60000", "60000")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "3600", "3600")
        .await;
    for repetition in 0..2 {
        db.alter_system_set_and_wait("pg_trickle.delta_work_mem", "4", "4")
            .await;
        let direct_first = repetition == 0;
        let first_index = repetition * 2 + usize::from(!direct_first);
        let second_index = repetition * 2 + usize::from(direct_first);
        let mut path_results = Vec::with_capacity(2);
        for index in [first_index, second_index] {
            let (source_a, source_b, st_name, is_direct) = workloads[index];
            let qualified_st_name = format!("public.{st_name}");
            let pgt_id = pgt_ids[index];
            let has_keyless_source: bool = sqlx::query_scalar(
                "SELECT has_keyless_source FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
            )
            .bind(pgt_id)
            .fetch_one(&db.pool)
            .await
            .expect("read keyed UNION ALL identity metadata");
            let (build_id, barrier) =
                start_shadow_at_catchup(&db, pgt_id, st_name, is_direct).await;
            let start_id = ROWS_PER_SOURCE + 1 + repetition as i32 * INSERTS_PER_SOURCE;
            let end_id = start_id + INSERTS_PER_SOURCE - 1;
            for source in [source_a, source_b] {
                db.execute(&format!(
                "INSERT INTO public.{source}
                 SELECT g, payload.payload FROM generate_series({start_id}, {end_id}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS payload
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
            }
            clear_shadow_chaos(&db).await;
            let direct_expected = is_direct;
            let mut path_result =
                finish_shadow_benchmark_path(&db, direct_expected, pgt_id, build_id, barrier).await;
            path_result["source_payload_avg_bytes"] =
                serde_json::json!(db
                .query_scalar::<f64>(&format!(
                    "SELECT avg(pg_catalog.pg_column_size(payload))::float8 FROM public.{source_a}"
                ))
                .await);
            path_result["has_keyless_source"] = serde_json::json!(has_keyless_source);
            let round = path_result["round"].as_str().unwrap_or_default();
            assert!(
                round.contains("applied_delta_rows=100000"),
                "wrong applied rows: {round}"
            );
            let expected_rows = i64::from(ROWS_PER_SOURCE * 2 + INSERTS_PER_SOURCE * 2);
            let row_count: i64 = db
                .query_scalar(&format!("SELECT count(*) FROM {qualified_st_name}"))
                .await;
            let unique_id_count: i64 = db
                .query_scalar(&format!(
                    "SELECT count(DISTINCT __pgt_row_id) FROM {qualified_st_name}"
                ))
                .await;
            assert_eq!(
                row_count, expected_rows,
                "insert multiplicity must be exact"
            );
            assert_eq!(
                unique_id_count, row_count,
                "branch-tagged keys must remain unique"
            );
            db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
                .await;
            assert_exact_row_id_and_columns_oracle(
                &db,
                &qualified_st_name,
                &defining_queries[index],
            )
            .await;
            path_result["exact_row_id_and_columns_oracle"] = serde_json::json!("passed");
            println!("shadow_direct_append_worker_path {}", path_result);
            db.alter_system_set_and_wait(
                "pg_trickle.full_refresh_strategy",
                "'shadow_required'",
                "shadow_required",
            )
            .await;
            path_results.push(path_result);
        }
        let direct_st = format!("public.{}", workloads[repetition * 2].2);
        let general_st = format!("public.{}", workloads[repetition * 2 + 1].2);
        let direct_vs_general_diff: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                     (SELECT * FROM {direct_st} EXCEPT ALL SELECT * FROM {general_st})
                     UNION ALL
                     (SELECT * FROM {general_st} EXCEPT ALL SELECT * FROM {direct_st})
                 ) diff"
            ))
            .await;
        assert_eq!(
            direct_vs_general_diff, 0,
            "direct append must exactly match the general worker, including row IDs and multiplicity"
        );
        println!(
            "shadow_direct_append_worker_comparison {}",
            serde_json::json!({
                "base_rows_per_case": ROWS_PER_SOURCE * 2,
                "cdc_changes": INSERTS_PER_SOURCE * 2,
                "payload_bytes_requested": 1024,
                "repetition": repetition,
                "first_path": if direct_first { "direct_append" } else { "general" },
                "exact_row_id_multiset_difference": direct_vs_general_diff,
                "result_rows_per_path": ROWS_PER_SOURCE * 2 + INSERTS_PER_SOURCE * 2,
                "paths": path_results,
            })
        );
    }

    // Re-check the indexed-target gate on a matched pair. The opt-in worker
    // must use the general path once a cloned user index makes direct append
    // materially slower.
    for index in [2, 3] {
        let st_name = workloads[index].2;
        db.execute(&format!(
            "CREATE INDEX {st_name}_payload_idx ON public.{st_name} (payload)"
        ))
        .await;
    }
    let indexed_start_id = ROWS_PER_SOURCE + INSERTS_PER_SOURCE * 2 + 1;
    let indexed_end_id = indexed_start_id + INSERTS_PER_SOURCE - 1;
    let mut indexed_paths = Vec::with_capacity(2);
    for index in [2, 3] {
        let (source_a, source_b, st_name, is_direct_requested) = workloads[index];
        let pgt_id = pgt_ids[index];
        let (build_id, barrier) =
            start_shadow_at_catchup(&db, pgt_id, st_name, is_direct_requested).await;
        for source in [source_a, source_b] {
            db.execute(&format!(
                "INSERT INTO public.{source}
                 SELECT g, payload.payload FROM generate_series({indexed_start_id}, {indexed_end_id}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS payload
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
        }
        clear_shadow_chaos(&db).await;
        let result = finish_shadow_benchmark_path(&db, false, pgt_id, build_id, barrier).await;
        assert!(
            result["round"]
                .as_str()
                .is_some_and(|round| !round.contains("delta_apply_path=direct_append")),
            "an indexed target must use the general path: {result}"
        );
        let qualified_name = format!("public.{st_name}");
        let expected_rows = i64::from(ROWS_PER_SOURCE * 2 + INSERTS_PER_SOURCE * 4);
        let row_count: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM {qualified_name}"))
            .await;
        assert_eq!(row_count, expected_rows);
        db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
            .await;
        assert_exact_row_id_and_columns_oracle(&db, &qualified_name, &defining_queries[index])
            .await;
        db.alter_system_set_and_wait(
            "pg_trickle.full_refresh_strategy",
            "'shadow_required'",
            "shadow_required",
        )
        .await;
        let mut measured = result;
        measured["secondary_payload_index"] = serde_json::json!(true);
        measured["exact_row_id_and_columns_oracle"] = serde_json::json!("passed");
        println!("shadow_direct_append_index_gate {measured}");
        indexed_paths.push(measured);
    }
    let indexed_direct = format!("public.{}", workloads[2].2);
    let indexed_general = format!("public.{}", workloads[3].2);
    let indexed_diff: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM (
                 (SELECT * FROM {indexed_direct} EXCEPT ALL SELECT * FROM {indexed_general})
                 UNION ALL
                 (SELECT * FROM {indexed_general} EXCEPT ALL SELECT * FROM {indexed_direct})
             ) diff"
        ))
        .await;
    assert_eq!(
        indexed_diff, 0,
        "indexed fallback must match general execution"
    );
    println!(
        "shadow_direct_append_index_comparison {}",
        serde_json::json!({
            "exact_row_id_multiset_difference": indexed_diff,
            "secondary_payload_index": true,
            "paths": indexed_paths,
        })
    );

    // Capture planner plans on a separate matched pair so EXPLAIN planning
    // work does not enter the repeated timing measurements above.
    db.alter_system_set_and_wait("pg_trickle.delta_work_mem", "64", "64")
        .await;
    set_shadow_plan_logging(&db, true).await;
    for index in [0, 1] {
        let (source_a, source_b, st_name, is_direct) = workloads[index];
        let pgt_id = pgt_ids[index];
        let (build_id, barrier) = start_shadow_at_catchup(&db, pgt_id, st_name, is_direct).await;
        let start_id = ROWS_PER_SOURCE + INSERTS_PER_SOURCE + 1;
        let end_id = start_id + INSERTS_PER_SOURCE - 1;
        for source in [source_a, source_b] {
            db.execute(&format!(
                "INSERT INTO public.{source}
                 SELECT g, payload.payload FROM generate_series({start_id}, {end_id}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS payload
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
        }
        clear_shadow_chaos(&db).await;
        let result = finish_shadow_benchmark_path(&db, is_direct, pgt_id, build_id, barrier).await;
        db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
            .await;
        assert_exact_row_id_and_columns_oracle(
            &db,
            &format!("public.{st_name}"),
            &defining_queries[index],
        )
        .await;
        db.alter_system_set_and_wait(
            "pg_trickle.full_refresh_strategy",
            "'shadow_required'",
            "shadow_required",
        )
        .await;
        let plan = shadow_delta_plan(db.container_id(), st_name);
        let parsed_plan: serde_json::Value =
            serde_json::from_str(&plan).expect("generated EXPLAIN plan is valid JSON");
        assert!(
            parsed_plan[0]["Plan"]["Node Type"].is_string(),
            "EXPLAIN plan has no root node: {plan}"
        );
        let summary = plan_summary(&parsed_plan, i64::from(INSERTS_PER_SOURCE * 2));
        let nodes = summary["node_types"]
            .as_array()
            .expect("EXPLAIN summary has node types");
        if is_direct {
            assert!(
                !nodes
                    .iter()
                    .any(|node| node == "Sort" || node == "WindowAgg"),
                "direct append plan should not rank or sort wide row images: {summary}"
            );
        } else {
            assert!(
                nodes.iter().any(|node| node == "Sort")
                    && nodes.iter().any(|node| node == "WindowAgg"),
                "general path should expose wide image normalization nodes: {summary}"
            );
        }
        println!(
            "shadow_direct_append_worker_plan {}",
            serde_json::json!({
                "path": if is_direct { "direct_append" } else { "general" },
                "base_rows": ROWS_PER_SOURCE * 4,
                "cdc_changes": INSERTS_PER_SOURCE * 2,
                "exact_row_id_and_columns_oracle": "passed",
                "worker": result,
                "explain_plan": summary,
            })
        );
    }
    set_shadow_plan_logging(&db, false).await;

    // Matched mixed windows verify that enabled experimental dispatch falls
    // back before mutation for real insert/update/delete/key-update histories.
    const MIXED_ROWS_PER_SOURCE: i32 = 8_000;
    let mixed_workloads = [
        ("mixed_exp_a_0", "mixed_exp_b_0", "mixed_exp_st_0", true),
        ("mixed_gen_a_0", "mixed_gen_b_0", "mixed_gen_st_0", false),
        ("mixed_exp_a_1", "mixed_exp_b_1", "mixed_exp_st_1", true),
        ("mixed_gen_a_1", "mixed_gen_b_1", "mixed_gen_st_1", false),
    ];
    db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
        .await;
    let mut mixed_pgt_ids = Vec::with_capacity(mixed_workloads.len());
    let mut mixed_queries = Vec::with_capacity(mixed_workloads.len());
    for (source_a, source_b, st_name, _) in mixed_workloads {
        for source in [source_a, source_b] {
            db.execute(&format!(
                "CREATE TABLE public.{source} (id integer PRIMARY KEY, payload text NOT NULL)"
            ))
            .await;
            db.execute(&format!(
                "INSERT INTO public.{source}
                 SELECT g, payload.payload FROM generate_series(1, {ROWS_PER_SOURCE}) AS rows(g)
                 CROSS JOIN LATERAL (
                     SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS payload
                       FROM generate_series(1, 32) AS parts(part)
                 ) payload"
            ))
            .await;
        }
        let query = format!(
            "SELECT id, payload FROM public.{source_a} \
             UNION ALL \
             SELECT id, payload FROM public.{source_b}"
        );
        let qualified_name = format!("public.{st_name}");
        db.create_st(&qualified_name, &query, "1h", "FULL").await;
        db.refresh_st_with_retry(&qualified_name).await;
        mixed_pgt_ids.push(pgt_id_of(&db, st_name).await);
        mixed_queries.push(query);
    }
    configure_fast_scheduler(&db, "shadow_required").await;
    for repetition in 0..2 {
        let experimental_first = repetition == 0;
        let first_index = repetition * 2 + usize::from(!experimental_first);
        let second_index = repetition * 2 + usize::from(experimental_first);
        let mut paths = Vec::with_capacity(2);
        for index in [first_index, second_index] {
            let (source_a, source_b, st_name, experimental_enabled) = mixed_workloads[index];
            let (build_id, barrier) = start_shadow_with_direct_append_modes(
                &db,
                mixed_pgt_ids[index],
                st_name,
                experimental_enabled,
                experimental_enabled,
            )
            .await;
            let insert_first = ROWS_PER_SOURCE + 1;
            let insert_last = insert_first + MIXED_ROWS_PER_SOURCE - 1;
            let update_last = MIXED_ROWS_PER_SOURCE;
            let delete_first = MIXED_ROWS_PER_SOURCE + 1;
            let delete_last = MIXED_ROWS_PER_SOURCE * 2;
            let key_update_first = MIXED_ROWS_PER_SOURCE * 2 + 1;
            let key_update_last = MIXED_ROWS_PER_SOURCE * 3;
            let mut statements = vec!["BEGIN".to_string()];
            for source in [source_a, source_b] {
                statements.push(format!(
                    "INSERT INTO public.{source}
                     SELECT g, payload.payload FROM generate_series({insert_first}, {insert_last}) AS rows(g)
                     CROSS JOIN LATERAL (
                         SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) AS payload
                           FROM generate_series(1, 32) AS parts(part)
                     ) payload"
                ));
                statements.push(format!(
                    "UPDATE public.{source} AS t SET payload = (
                         SELECT string_agg(md5(t.id::text || ':updated:' || part::text), '' ORDER BY part)
                           FROM generate_series(1, 32) AS parts(part)
                     )
                     WHERE t.id BETWEEN 1 AND {update_last}"
                ));
                statements.push(format!(
                    "DELETE FROM public.{source} WHERE id BETWEEN {delete_first} AND {delete_last}"
                ));
                statements.push(format!(
                    "UPDATE public.{source} SET id = id + 1000000 \
                      WHERE id BETWEEN {key_update_first} AND {key_update_last}"
                ));
            }
            statements.push("COMMIT".to_string());
            let statement_refs = statements.iter().map(String::as_str).collect::<Vec<_>>();
            db.execute_seq(&statement_refs).await;
            clear_shadow_chaos(&db).await;
            let result =
                finish_shadow_benchmark_path(&db, false, mixed_pgt_ids[index], build_id, barrier)
                    .await;
            assert!(
                result["round"]
                    .as_str()
                    .is_some_and(|round| !round.contains("delta_apply_path=direct_append")),
                "mixed window must use general DVM: {result}"
            );
            let expected_rows = i64::from(ROWS_PER_SOURCE * 2);
            let qualified_name = format!("public.{st_name}");
            let row_count: i64 = db
                .query_scalar(&format!("SELECT count(*) FROM {qualified_name}"))
                .await;
            let unique_id_count: i64 = db
                .query_scalar(&format!(
                    "SELECT count(DISTINCT __pgt_row_id) FROM {qualified_name}"
                ))
                .await;
            assert_eq!(row_count, expected_rows, "mixed history row count changed");
            assert_eq!(unique_id_count, row_count, "mixed row identities collided");
            db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
                .await;
            assert_exact_row_id_and_columns_oracle(&db, &qualified_name, &mixed_queries[index])
                .await;
            db.alter_system_set_and_wait(
                "pg_trickle.full_refresh_strategy",
                "'shadow_required'",
                "shadow_required",
            )
            .await;
            let mut measured = result;
            measured["experimental_dispatch_enabled"] = serde_json::json!(experimental_enabled);
            measured["mixed_action_kinds"] =
                serde_json::json!(["insert", "value_update", "delete", "key_update"]);
            measured["exact_row_id_and_columns_oracle"] = serde_json::json!("passed");
            println!("shadow_direct_append_worker_mixed_path {measured}");
            paths.push(measured);
        }
        let enabled_st = format!("public.{}", mixed_workloads[repetition * 2].2);
        let disabled_st = format!("public.{}", mixed_workloads[repetition * 2 + 1].2);
        let mixed_diff: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM (
                     (SELECT * FROM {enabled_st} EXCEPT ALL SELECT * FROM {disabled_st})
                     UNION ALL
                     (SELECT * FROM {disabled_st} EXCEPT ALL SELECT * FROM {enabled_st})
                 ) diff"
            ))
            .await;
        assert_eq!(mixed_diff, 0, "mixed fallback must match general execution");
        println!(
            "shadow_direct_append_worker_mixed_comparison {}",
            serde_json::json!({
                "base_rows_per_case": ROWS_PER_SOURCE * 2,
                "cdc_changes_per_case": MIXED_ROWS_PER_SOURCE * 12,
                "experimental_enabled_selected_path": "general",
                "exact_row_id_multiset_difference": mixed_diff,
                "repetition": repetition,
                "paths": paths,
            })
        );
    }

    let conflict_source = "direct_conflict_src";
    let conflict_st = "direct_conflict_st";
    db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
        .await;
    db.execute(&format!(
        "CREATE TABLE public.{conflict_source} (id integer PRIMARY KEY, payload text NOT NULL)"
    ))
    .await;
    db.execute(&format!(
        "INSERT INTO public.{conflict_source} VALUES (1, 'baseline')"
    ))
    .await;
    let conflict_query = format!("SELECT id, payload FROM public.{conflict_source}");
    let conflict_st_name = format!("public.{conflict_st}");
    db.create_st(&conflict_st_name, &conflict_query, "1h", "FULL")
        .await;
    db.refresh_st_with_retry(&conflict_st_name).await;
    let conflict_pgt_id = pgt_id_of(&db, conflict_st).await;
    db.alter_system_set_and_wait(
        "pg_trickle.full_refresh_strategy",
        "'shadow_required'",
        "shadow_required",
    )
    .await;
    let (build_id, barrier) =
        start_shadow_at_catchup(&db, conflict_pgt_id, conflict_st, true).await;
    let shadow_relation: String = sqlx::query_scalar(
        "SELECT pg_catalog.format('%I.%I', pgt_schema, shadow_table_name) \
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1",
    )
    .bind(build_id)
    .fetch_one(&db.pool)
    .await
    .expect("read private shadow relation name");
    let conflict_id = 2_i32;
    let seed_shadow_sql = format!(
        "INSERT INTO {shadow_relation} (__pgt_row_id, id, payload) \
         VALUES (pgtrickle.encode_row_id_v3('SCAN_KEY', ROW({conflict_id}::int4)), \
                 {conflict_id}, 'stale shadow image')"
    );
    db.execute_seq(&[
        "BEGIN",
        "SET LOCAL pg_trickle.internal_refresh = 'true'",
        &seed_shadow_sql,
        "COMMIT",
    ])
    .await;
    db.execute(&format!(
        "INSERT INTO public.{conflict_source} VALUES ({conflict_id}, 'current source image')"
    ))
    .await;
    clear_shadow_chaos(&db).await;
    let result = finish_shadow_benchmark_path(&db, false, conflict_pgt_id, build_id, barrier).await;
    assert!(
        result["round"]
            .as_str()
            .is_some_and(|round| !round.contains("delta_apply_path=direct_append")),
        "a pre-existing row-ID must reject direct append before mutation: {result}"
    );
    db.alter_system_set_and_wait("pg_trickle.full_refresh_strategy", "'locked'", "locked")
        .await;
    assert_exact_row_id_and_columns_oracle(&db, &conflict_st_name, &conflict_query).await;
    db.alter_system_set_and_wait(
        "pg_trickle.full_refresh_strategy",
        "'shadow_required'",
        "shadow_required",
    )
    .await;
    println!("shadow_direct_append_conflict_fallback {result}");
}
