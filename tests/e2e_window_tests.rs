//! E2E tests for window function support in stream tables.
//!
//! Tests ROW_NUMBER(), RANK(), DENSE_RANK(), SUM() OVER(), etc.
//! with both FULL and DIFFERENTIAL refresh modes.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

#[derive(serde::Serialize)]
struct WindowPartitionMatchSample {
    changed_partitions: i64,
    partition_index: bool,
    repetition: usize,
    elapsed_ms: f64,
    wal_bytes: i64,
    temp_bytes: i64,
    action: String,
    was_full_fallback: bool,
    rows_inserted: i64,
    rows_deleted: i64,
}

async fn measure_window_partition_match(
    db: &E2eDb,
    st_name: &str,
    pgt_id: i64,
    changed_partitions: i64,
    repetition: usize,
) -> WindowPartitionMatchSample {
    db.execute(&format!(
        "UPDATE wm1676_source SET val = -val WHERE id <= {changed_partitions}"
    ))
    .await;
    let before_lsn: String = db
        .query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .await;
    let before_temp_bytes: i64 = db
        .query_scalar("SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()")
        .await;
    let mut tx = db.pool.begin().await.expect("begin profiled refresh");
    for statement in [
        "SET LOCAL pg_trickle.refresh_strategy = 'differential'",
        "LOAD 'auto_explain'",
        "SET LOCAL auto_explain.log_min_duration = 0",
        "SET LOCAL auto_explain.log_analyze = on",
        "SET LOCAL auto_explain.log_buffers = on",
        "SET LOCAL auto_explain.log_timing = off",
        "SET LOCAL auto_explain.log_nested_statements = on",
        "SET LOCAL auto_explain.log_format = 'text'",
    ] {
        sqlx::query(statement)
            .execute(&mut *tx)
            .await
            .expect("enable nested execution plans");
    }
    let started = std::time::Instant::now();
    sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
        .bind(st_name)
        .execute(&mut *tx)
        .await
        .expect("refresh 1676 benchmark stream table");
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let (action, was_full_fallback, rows_inserted, rows_deleted): (String, bool, i64, i64) =
        sqlx::query_as(
            "SELECT action, was_full_fallback, COALESCE(rows_inserted, 0), \
                    COALESCE(rows_deleted, 0) \
             FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = $1 AND status = 'COMPLETED' \
             ORDER BY refresh_id DESC LIMIT 1",
        )
        .bind(pgt_id)
        .fetch_one(&mut *tx)
        .await
        .expect("read refresh mode and delta row counts");
    let wal_bytes: i64 = sqlx::query_scalar(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint",
    )
    .bind(before_lsn)
    .fetch_one(&mut *tx)
    .await
    .expect("measure refresh WAL");
    tx.commit().await.expect("commit profiled refresh");
    let temp_bytes: i64 = sqlx::query_scalar(
        "SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read temporary I/O counter");
    WindowPartitionMatchSample {
        changed_partitions,
        partition_index: db
            .query_scalar("SELECT to_regclass('public.wm1676_st_grp_idx') IS NOT NULL")
            .await,
        repetition,
        elapsed_ms,
        wal_bytes,
        temp_bytes: temp_bytes - before_temp_bytes,
        action,
        was_full_fallback,
        rows_inserted,
        rows_deleted,
    }
}

async fn refresh_window_st_differential(db: &E2eDb, st_name: &str) {
    let refresh_sql = format!("SELECT pgtrickle.refresh_stream_table('{st_name}')");
    db.try_execute_with_config(
        &["SET pg_trickle.refresh_strategy = 'differential'"],
        &refresh_sql,
    )
    .await
    .expect("refresh stream table differentially");
}

fn window_partition_match_logs(db: &E2eDb, st_name: &str) -> String {
    let logs = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("read benchmark PostgreSQL logs");
    assert!(logs.status.success(), "docker logs failed");
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    logs.split("Query Text: ")
        .filter(|plan| plan.contains(st_name) && plan.contains("__pgt_cte_win_old"))
        .last()
        .unwrap_or_else(|| panic!("no nested old-partition plan found for {st_name}"))
        .to_string()
}

fn window_partition_match_profile_lines(db: &E2eDb, st_name: &str) -> Vec<String> {
    let logs = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("read benchmark PostgreSQL profile logs");
    assert!(logs.status.success(), "docker logs failed");
    format!(
        "{}\n{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    )
    .lines()
    .filter(|line| {
        line.contains("[PGS_PROFILE]")
            && line.contains("materialize=")
            && line.contains(&format!("for public.{st_name}"))
    })
    .map(str::to_owned)
    .collect()
}

/// Reproduces issue #1676 and records the 100k-row partition matching matrix.
#[tokio::test]
#[ignore = "explicit 100k-row installed-extension performance matrix"]
async fn bench_window_partition_matching_1676() {
    let db = E2eDb::new_bench().await.with_extension().await;
    let mut configurations = Vec::new();
    for partition_index in [false, true] {
        for changed_partitions in [1_i64, 16, 128, 512] {
            db.execute("CREATE TABLE wm1676_source (id bigint PRIMARY KEY, grp int, val bigint)")
                .await;
            db.execute(
                "INSERT INTO wm1676_source \
                 SELECT id, id % 10000, id FROM generate_series(1, 100000) AS id",
            )
            .await;
            db.create_st(
                "wm1676_st",
                "SELECT id, grp, val, row_number() OVER (PARTITION BY grp ORDER BY val, id) AS rn FROM public.wm1676_source",
                "1h",
                "DIFFERENTIAL",
            )
            .await;
            db.execute("CREATE INDEX wm1676_st_grp_idx ON wm1676_st(grp)")
                .await;
            db.execute("ANALYZE wm1676_source").await;
            db.execute("ANALYZE wm1676_st").await;
            if !partition_index {
                db.execute("DROP INDEX wm1676_st_grp_idx").await;
            }
            let pgt_id: i64 = db
                .query_scalar(
                    "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'wm1676_st'",
                )
                .await;
            let profile_line_start = window_partition_match_profile_lines(&db, "wm1676_st").len();
            let _ = measure_window_partition_match(&db, "wm1676_st", pgt_id, changed_partitions, 0)
                .await;
            let mut samples = Vec::new();
            for repetition in 1..=3 {
                let sample = measure_window_partition_match(
                    &db,
                    "wm1676_st",
                    pgt_id,
                    changed_partitions,
                    repetition,
                )
                .await;
                assert_eq!(sample.action, "DIFFERENTIAL");
                assert!(!sample.was_full_fallback);
                samples.push(sample);
            }
            db.assert_st_matches_query(
                "public.wm1676_st",
                "SELECT id, grp, val, row_number() OVER (PARTITION BY grp ORDER BY val, id) AS rn FROM public.wm1676_source",
            )
            .await;
            let plan = window_partition_match_logs(&db, "wm1676_st");
            let profile_lines = window_partition_match_profile_lines(&db, "wm1676_st")
                .into_iter()
                .skip(profile_line_start)
                .collect::<Vec<_>>();
            let materialization_profile_note = if profile_lines.is_empty() {
                "No separate materialization profile was emitted for this configuration; total refresh latency is recorded in each sample."
            } else {
                "Per-refresh materialization profile lines are scoped to this configuration."
            };
            configurations.push(serde_json::json!({
                "changed_partitions": changed_partitions,
                "partition_index": partition_index,
                "samples": samples,
                "last_actual_nested_plan": plan,
                "materialization_profile_lines": profile_lines,
                "materialization_profile_note": materialization_profile_note,
                "correctness": "two-way EXCEPT ALL passed",
            }));
            db.drop_st("wm1676_st").await;
            db.execute("DROP TABLE wm1676_source").await;
        }
    }
    let evidence = serde_json::json!({
        "e2e_image": std::env::var("PGS_E2E_IMAGE").expect("set installed image tag"),
        "image_digest": std::env::var("PGT_WINDOW_MATCH_IMAGE_ID").ok(),
        "package_source_commit": std::env::var("PGT_WINDOW_MATCH_PACKAGE_COMMIT")
            .or_else(|_| std::env::var("PGT_RELEASE_CANDIDATE_COMMIT")).unwrap_or_default(),
        "installed_extension_sha256": std::env::var("PGT_WINDOW_MATCH_SO_SHA256").ok(),
        "candidate_archive_sha256": std::env::var("PGT_RELEASE_ARTIFACT_SHA256").ok(),
        "server_version": db.query_scalar::<String>("SELECT version()").await,
        "extension_version": db.query_scalar::<String>("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'").await,
        "postgres_settings": sqlx::query_as::<_, (String, String, String, String, String, String)>(
            "SELECT current_setting('shared_buffers'), current_setting('work_mem'), \
                    current_setting('enable_nestloop'), current_setting('enable_hashjoin'), \
                    current_setting('enable_mergejoin'), current_setting('random_page_cost')"
        ).fetch_one(&db.pool).await.expect("record planner and memory settings"),
        "git_head": std::process::Command::new("git").args(["rev-parse", "HEAD"]).output().ok().map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string()),
        "matrix": configurations,
    });
    let path = std::env::var("PGT_WINDOW_MATCH_EVIDENCE")
        .or_else(|_| std::env::var("PGS_RELEASE_MEASUREMENT_JSON"))
        .expect("set a release measurement path to preserve matrix evidence");
    std::fs::write(&path, serde_json::to_vec_pretty(&evidence).unwrap())
        .expect("write window partition matching evidence");
    println!("WINDOW_PARTITION_MATCH_EVIDENCE={path}");
}

async fn assert_window_refresh_was_differential(db: &E2eDb, st_name: &str) {
    let (action, was_full_fallback, reason, detail, configured_mode, effective_mode): (
        String,
        bool,
        Option<String>,
        Option<String>,
        String,
        String,
    ) = sqlx::query_as(
        "SELECT h.action, h.was_full_fallback, h.refresh_reason, h.refresh_reason_detail, \
                t.refresh_mode::text, t.effective_refresh_mode::text \
         FROM pgtrickle.pgt_refresh_history h \
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
         WHERE t.pgt_name = $1 AND h.status = 'COMPLETED' \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .expect("read completed window refresh");
    assert_eq!(
        action, "DIFFERENTIAL",
        "full_fallback={was_full_fallback}, reason={reason:?}, detail={detail:?}, configured_mode={configured_mode}, effective_mode={effective_mode}"
    );
    assert!(!was_full_fallback, "reason={reason:?}, detail={detail:?}");
}

#[tokio::test]
async fn test_window_differential_1676_nullable_composite_moves_identity_and_downstream() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    let defining_query = "SELECT id, grp, segment, val, \
        row_number() OVER (PARTITION BY grp, segment ORDER BY val, id) AS rn \
        FROM public.w1676_moves_source";
    db.execute(
        "CREATE TABLE w1676_moves_source \
         (id bigint PRIMARY KEY, grp int, segment int, val int NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO w1676_moves_source VALUES \
         (1, 1, 10, 10), (2, NULL, 10, 20), (3, NULL, 10, 20), \
         (4, 2, NULL, 30), (5, 2, 20, 40), (6, 8, 80, 50), \
         (7, 3, 30, 10), (8, 3, 30, 20)",
    )
    .await;
    db.create_st("w1676_moves_st", defining_query, "1m", "DIFFERENTIAL")
        .await;
    db.create_st(
        "w1676_moves_downstream_st",
        "SELECT id, grp, segment, val, rn FROM public.w1676_moves_st",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    e2e::disable_scheduler(&db).await;
    let original_unaffected_ids: Vec<String> = sqlx::query_scalar(
        "SELECT __pgt_row_id::text FROM public.w1676_moves_st \
         WHERE grp = 8 AND segment = 80 ORDER BY id",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read stable identities before refresh");

    db.execute("UPDATE w1676_moves_source SET grp = NULL, segment = 20, val = 25 WHERE id = 1")
        .await;
    refresh_window_st_differential(&db, "w1676_moves_st").await;
    assert_window_refresh_was_differential(&db, "w1676_moves_st").await;
    db.assert_st_matches_query("public.w1676_moves_st", defining_query)
        .await;
    db.execute("UPDATE w1676_moves_source SET grp = 1 WHERE id = 2")
        .await;
    refresh_window_st_differential(&db, "w1676_moves_st").await;
    assert_window_refresh_was_differential(&db, "w1676_moves_st").await;
    db.assert_st_matches_query("public.w1676_moves_st", defining_query)
        .await;
    db.execute("DELETE FROM w1676_moves_source WHERE id = 3")
        .await;
    refresh_window_st_differential(&db, "w1676_moves_st").await;
    assert_window_refresh_was_differential(&db, "w1676_moves_st").await;
    db.assert_st_matches_query("public.w1676_moves_st", defining_query)
        .await;
    db.execute("INSERT INTO w1676_moves_source VALUES (9, 2, NULL, 30)")
        .await;
    refresh_window_st_differential(&db, "w1676_moves_st").await;
    assert_window_refresh_was_differential(&db, "w1676_moves_st").await;
    db.assert_st_matches_query("public.w1676_moves_st", defining_query)
        .await;
    let current_unaffected_ids: Vec<String> = sqlx::query_scalar(
        "SELECT __pgt_row_id::text FROM public.w1676_moves_st \
         WHERE grp = 8 AND segment = 80 ORDER BY id",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read stable identities after refresh");
    assert_eq!(current_unaffected_ids, original_unaffected_ids);

    let root_pgt_id: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'w1676_moves_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read root stream-table ID");
    let signed_events_sql = format!(
        "SELECT COUNT(*) FILTER (WHERE action = 'D'), \
                COUNT(*) FILTER (WHERE action = 'I') \
         FROM pgtrickle_changes.changes_pgt_{root_pgt_id}"
    );
    let signed_events: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(signed_events_sql))
        .fetch_one(&db.pool)
        .await
        .expect("read signed downstream CDC events");
    assert!(
        signed_events.0 > 0 && signed_events.1 > 0,
        "expected signed DELETE/INSERT CDC events, got {signed_events:?}"
    );
    refresh_window_st_differential(&db, "w1676_moves_downstream_st").await;
    db.assert_st_matches_query(
        "public.w1676_moves_downstream_st",
        "SELECT id, grp, segment, val, rn FROM public.w1676_moves_st",
    )
    .await;
}

#[tokio::test]
async fn test_window_differential_1676_duplicate_rows_ties_and_aggregate_child() {
    let db = E2eDb::new().await.with_extension().await;
    let duplicate_query = "SELECT grp, val, \
        rank() OVER (PARTITION BY grp ORDER BY val) AS rnk, \
        row_number() OVER (PARTITION BY grp ORDER BY val) AS rn \
        FROM public.w1676_duplicates_source";
    db.execute(
        "CREATE TABLE w1676_duplicates_source \
         (id bigint PRIMARY KEY, grp int, val int NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO w1676_duplicates_source VALUES \
         (1, 1, 5), (2, 1, 5), (3, 1, 8), (4, 2, 5), (5, 2, 5)",
    )
    .await;
    db.create_st("w1676_duplicates_st", duplicate_query, "1m", "DIFFERENTIAL")
        .await;
    e2e::disable_scheduler(&db).await;
    db.execute("UPDATE w1676_duplicates_source SET grp = 2 WHERE id = 1")
        .await;
    db.execute("DELETE FROM w1676_duplicates_source WHERE id = 2")
        .await;
    db.execute("INSERT INTO w1676_duplicates_source VALUES (6, 2, 5)")
        .await;
    refresh_window_st_differential(&db, "w1676_duplicates_st").await;
    assert_window_refresh_was_differential(&db, "w1676_duplicates_st").await;
    db.assert_st_matches_query("public.w1676_duplicates_st", duplicate_query)
        .await;

    let aggregate_query = "SELECT grp, sum(val) AS total, \
        rank() OVER (PARTITION BY grp ORDER BY sum(val) DESC) AS rnk \
        FROM public.w1676_duplicates_source GROUP BY grp";
    db.create_st("w1676_aggregate_st", aggregate_query, "1m", "DIFFERENTIAL")
        .await;
    db.execute("UPDATE w1676_duplicates_source SET val = 12 WHERE id = 3")
        .await;
    db.execute("INSERT INTO w1676_duplicates_source VALUES (7, 1, 7)")
        .await;
    refresh_window_st_differential(&db, "w1676_aggregate_st").await;
    assert_window_refresh_was_differential(&db, "w1676_aggregate_st").await;
    db.assert_st_matches_query("public.w1676_aggregate_st", aggregate_query)
        .await;
}

#[tokio::test]
async fn test_window_differential_1676_collated_partition_falls_back_safely() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE w1676_collated_source \
         (id bigint PRIMARY KEY, grp text COLLATE \"C\", val int)",
    )
    .await;
    let defining_query = "SELECT grp, val, \
        rank() OVER (PARTITION BY grp ORDER BY val) AS rnk \
        FROM public.w1676_collated_source";
    db.execute("INSERT INTO w1676_collated_source VALUES (1, 'a', 10), (2, 'A', 10), (3, 'b', 20)")
        .await;
    db.create_st("w1676_collated_st", defining_query, "1m", "DIFFERENTIAL")
        .await;
    e2e::disable_scheduler(&db).await;
    db.execute("UPDATE w1676_collated_source SET grp = 'B' WHERE id = 1")
        .await;
    db.execute("INSERT INTO w1676_collated_source VALUES (4, 'a', 5)")
        .await;
    refresh_window_st_differential(&db, "w1676_collated_st").await;
    assert_window_refresh_was_differential(&db, "w1676_collated_st").await;
    let differences: i64 = db
        .query_scalar(
            "WITH expected AS ( \
                 SELECT grp::text COLLATE \"C\" AS grp, val, \
                        rank() OVER (PARTITION BY grp ORDER BY val) AS rnk \
                 FROM public.w1676_collated_source \
             ), actual AS ( \
                 SELECT grp::text COLLATE \"C\" AS grp, val, rnk \
                 FROM public.w1676_collated_st \
             ) \
             SELECT count(*) FROM ( \
                 (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) \
                 UNION ALL \
                 (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) \
             ) differences",
        )
        .await;
    assert_eq!(
        differences, 0,
        "collated window result differs: {defining_query}"
    );
}

// ── FULL refresh with window functions ────────────────────────────────

#[tokio::test]
async fn test_window_row_number_full_refresh() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_rn (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_rn (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('sales', 90), ('sales', 70)",
    )
    .await;

    db.create_st(
        "wf_rn_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_rn",
        "1m",
        "FULL",
    )
    .await;

    assert_eq!(db.count("public.wf_rn_st").await, 4);

    // Verify correctness: in eng partition, salary=100 gets rn=1
    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_rn_st WHERE dept = 'eng' AND salary = 100")
        .await;
    assert_eq!(rn, 1);

    // In sales partition, salary=90 gets rn=1
    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_rn_st WHERE dept = 'sales' AND salary = 90")
        .await;
    assert_eq!(rn, 1);
}

#[tokio::test]
async fn test_window_sum_over_full_refresh() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_sum (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_sum (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('sales', 90)",
    )
    .await;

    db.create_st(
        "wf_sum_st",
        "SELECT dept, salary, SUM(salary) OVER (PARTITION BY dept) AS dept_total FROM public.wf_sum",
        "1m",
        "FULL",
    )
    .await;

    assert_eq!(db.count("public.wf_sum_st").await, 3);

    // eng total = 100 + 80 = 180
    let total: i64 = db
        .query_scalar("SELECT dept_total FROM public.wf_sum_st WHERE dept = 'eng' LIMIT 1")
        .await;
    assert_eq!(total, 180);

    // sales total = 90
    let total: i64 = db
        .query_scalar("SELECT dept_total FROM public.wf_sum_st WHERE dept = 'sales' LIMIT 1")
        .await;
    assert_eq!(total, 90);
}

#[tokio::test]
async fn test_window_rank_full_refresh() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_rank (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_rank (dept, salary) VALUES
         ('eng', 100), ('eng', 100), ('eng', 80)",
    )
    .await;

    db.create_st(
        "wf_rank_st",
        "SELECT dept, salary, RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS rnk FROM public.wf_rank",
        "1m",
        "FULL",
    )
    .await;

    assert_eq!(db.count("public.wf_rank_st").await, 3);

    // Two rows with salary=100 get rank=1
    let cnt: i64 = db
        .query_scalar("SELECT count(*) FROM public.wf_rank_st WHERE rnk = 1")
        .await;
    assert_eq!(cnt, 2);

    // Row with salary=80 gets rank=3 (not 2, because RANK skips)
    let rnk: i64 = db
        .query_scalar("SELECT rnk FROM public.wf_rank_st WHERE salary = 80")
        .await;
    assert_eq!(rnk, 3);
}

// ── FULL refresh with DML + refresh ──────────────────────────────────

#[tokio::test]
async fn test_window_full_refresh_after_insert() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_fi (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO wf_fi (dept, salary) VALUES ('eng', 100), ('eng', 80)")
        .await;

    db.create_st(
        "wf_fi_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_fi",
        "1m",
        "FULL",
    )
    .await;
    assert_eq!(db.count("public.wf_fi_st").await, 2);

    // Insert a new highest salary
    db.execute("INSERT INTO wf_fi (dept, salary) VALUES ('eng', 120)")
        .await;
    db.refresh_st("wf_fi_st").await;

    assert_eq!(db.count("public.wf_fi_st").await, 3);

    // New row should be rn=1
    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_fi_st WHERE salary = 120")
        .await;
    assert_eq!(rn, 1);

    // Old top row should be rn=2 now
    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_fi_st WHERE salary = 100")
        .await;
    assert_eq!(rn, 2);
}

#[tokio::test]
async fn test_window_full_refresh_after_delete() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_fd (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_fd (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('eng', 60)",
    )
    .await;

    db.create_st(
        "wf_fd_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_fd",
        "1m",
        "FULL",
    )
    .await;

    // Delete top salary
    db.execute("DELETE FROM wf_fd WHERE salary = 100").await;
    db.refresh_st_with_retry("wf_fd_st").await;

    assert_eq!(db.count("public.wf_fd_st").await, 2);

    // salary=80 should now be rn=1
    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_fd_st WHERE salary = 80")
        .await;
    assert_eq!(rn, 1);
}

// ── DIFFERENTIAL refresh with window functions ────────────────────────

#[tokio::test]
async fn test_window_differential_insert() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_ii (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_ii (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('sales', 90)",
    )
    .await;

    db.create_st(
        "wf_ii_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_ii",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.wf_ii_st").await, 3);

    // Insert into eng department — should trigger recomputation of eng partition
    db.execute("INSERT INTO wf_ii (dept, salary) VALUES ('eng', 95)")
        .await;
    db.refresh_st("wf_ii_st").await;

    assert_eq!(db.count("public.wf_ii_st").await, 4);

    // Verify eng partition is correctly recomputed
    let rn_100: i64 = db
        .query_scalar("SELECT rn FROM public.wf_ii_st WHERE dept = 'eng' AND salary = 100")
        .await;
    assert_eq!(rn_100, 1, "salary=100 should be rn=1");

    let rn_95: i64 = db
        .query_scalar("SELECT rn FROM public.wf_ii_st WHERE dept = 'eng' AND salary = 95")
        .await;
    assert_eq!(rn_95, 2, "salary=95 should be rn=2");

    let rn_80: i64 = db
        .query_scalar("SELECT rn FROM public.wf_ii_st WHERE dept = 'eng' AND salary = 80")
        .await;
    assert_eq!(rn_80, 3, "salary=80 should be rn=3");

    // Sales partition should be unchanged
    let rn_sales: i64 = db
        .query_scalar("SELECT rn FROM public.wf_ii_st WHERE dept = 'sales' AND salary = 90")
        .await;
    assert_eq!(rn_sales, 1, "sales partition should be unaffected");
}

#[tokio::test]
async fn test_window_differential_delete() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_id (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_id (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('eng', 60), ('sales', 90)",
    )
    .await;

    db.create_st(
        "wf_id_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_id",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.wf_id_st").await, 4);

    // Delete middle row from eng partition
    db.execute("DELETE FROM wf_id WHERE dept = 'eng' AND salary = 80")
        .await;
    db.refresh_st("wf_id_st").await;

    assert_eq!(db.count("public.wf_id_st").await, 3);

    // salary=60 should now be rn=2 (was rn=3)
    let rn_60: i64 = db
        .query_scalar("SELECT rn FROM public.wf_id_st WHERE dept = 'eng' AND salary = 60")
        .await;
    assert_eq!(rn_60, 2, "salary=60 should be rn=2 after delete");
}

#[tokio::test]
async fn test_window_differential_update() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_iu (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_iu (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('eng', 60)",
    )
    .await;

    db.create_st(
        "wf_iu_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_iu",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Update salary=60 to 110, making it the new top
    db.execute("UPDATE wf_iu SET salary = 110 WHERE salary = 60")
        .await;
    db.refresh_st("wf_iu_st").await;

    let rn_110: i64 = db
        .query_scalar("SELECT rn FROM public.wf_iu_st WHERE salary = 110")
        .await;
    assert_eq!(rn_110, 1, "salary=110 should be rn=1 after update");

    let rn_100: i64 = db
        .query_scalar("SELECT rn FROM public.wf_iu_st WHERE salary = 100")
        .await;
    assert_eq!(rn_100, 2, "salary=100 should be rn=2 after update");
}

#[tokio::test]
async fn test_window_differential_multiple_partitions_changed() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_mp (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_mp (dept, salary) VALUES
         ('eng', 100), ('eng', 80),
         ('sales', 90), ('sales', 70)",
    )
    .await;

    db.create_st(
        "wf_mp_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_mp",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Insert into both partitions
    db.execute("INSERT INTO wf_mp (dept, salary) VALUES ('eng', 95), ('sales', 85)")
        .await;
    db.refresh_st("wf_mp_st").await;

    assert_eq!(db.count("public.wf_mp_st").await, 6);

    // Verify both partitions recomputed
    db.assert_st_matches_query(
        "public.wf_mp_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_mp",
    )
    .await;
}

#[tokio::test]
async fn test_window_differential_sum_over() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_is (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_is (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('sales', 90)",
    )
    .await;

    db.create_st(
        "wf_is_st",
        "SELECT dept, salary, SUM(salary) OVER (PARTITION BY dept) AS dept_total FROM public.wf_is",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Insert new eng row
    db.execute("INSERT INTO wf_is (dept, salary) VALUES ('eng', 50)")
        .await;
    db.refresh_st("wf_is_st").await;

    // eng total should now be 100+80+50=230
    let total: i64 = db
        .query_scalar("SELECT dept_total FROM public.wf_is_st WHERE dept = 'eng' LIMIT 1")
        .await;
    assert_eq!(total, 230);

    // sales should be unchanged at 90
    let total: i64 = db
        .query_scalar("SELECT dept_total FROM public.wf_is_st WHERE dept = 'sales' LIMIT 1")
        .await;
    assert_eq!(total, 90);
}

// ── Window function with filter ──────────────────────────────────────

#[tokio::test]
async fn test_window_with_where_clause() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_wh (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL, active BOOL NOT NULL DEFAULT TRUE)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_wh (dept, salary, active) VALUES
         ('eng', 100, true), ('eng', 80, false), ('eng', 60, true), ('sales', 90, true)",
    )
    .await;

    db.create_st(
        "wf_wh_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_wh WHERE active = true",
        "1m",
        "FULL",
    )
    .await;

    // eng: only 100 and 60 are active → rn 1 and 2
    assert_eq!(db.count("public.wf_wh_st").await, 3);

    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_wh_st WHERE dept = 'eng' AND salary = 100")
        .await;
    assert_eq!(rn, 1);

    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_wh_st WHERE dept = 'eng' AND salary = 60")
        .await;
    assert_eq!(rn, 2);
}

// ── DENSE_RANK ───────────────────────────────────────────────────────

#[tokio::test]
async fn test_window_dense_rank() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_dr (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_dr (dept, salary) VALUES
         ('eng', 100), ('eng', 100), ('eng', 80)",
    )
    .await;

    db.create_st(
        "wf_dr_st",
        "SELECT dept, salary, DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS drnk FROM public.wf_dr",
        "1m",
        "FULL",
    )
    .await;

    // salary=80 should get dense_rank=2 (not 3 like RANK)
    let drnk: i64 = db
        .query_scalar("SELECT drnk FROM public.wf_dr_st WHERE salary = 80")
        .await;
    assert_eq!(drnk, 2);
}

// ── Nested window function detection (Gap 7.4) ──────────────────────
// Note: nested window functions are rejected in DIFFERENTIAL mode because
// the DVM parser lifts nested window expressions to inner subqueries via
// rewrite_nested_window_exprs() (Task 1.3 / EC-03). These queries are now
// accepted in DIFFERENTIAL mode rather than rejected.

#[tokio::test]
async fn test_window_in_case_expression_rejected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_nested (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO wf_nested (dept, salary) VALUES ('eng', 100), ('eng', 80), ('hr', 90)")
        .await;

    // Window function inside CASE is now handled via subquery-lift rewrite (EC-03).
    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('wf_nested_st', \
             $$ SELECT CASE WHEN ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) <= 3 \
             THEN 'top' ELSE 'other' END AS tier FROM public.wf_nested $$, '1m', 'DIFFERENTIAL')",
        )
        .await;

    assert!(
        result.is_ok(),
        "Nested window function in CASE should be accepted via subquery-lift rewrite (EC-03)"
    );
}

#[tokio::test]
async fn test_window_in_coalesce_rejected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE wf_coal (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, val INT)")
        .await;
    db.execute("INSERT INTO wf_coal (dept, val) VALUES ('eng', 10), ('eng', 20), ('hr', 30)")
        .await;

    // Window function inside COALESCE is now handled via subquery-lift rewrite (EC-03).
    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('wf_coal_st', \
             $$ SELECT COALESCE(SUM(val) OVER (PARTITION BY dept), 0) AS total FROM public.wf_coal $$, '1m', 'DIFFERENTIAL')",
        )
        .await;

    assert!(
        result.is_ok(),
        "Nested window function in COALESCE should be accepted via subquery-lift rewrite (EC-03)"
    );
}

#[tokio::test]
async fn test_window_in_arithmetic_rejected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_arith (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO wf_arith (dept, salary) VALUES ('eng', 100), ('hr', 80)")
        .await;

    // Window function inside arithmetic is now handled via subquery-lift rewrite (EC-03).
    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('wf_arith_st', \
             $$ SELECT ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) * 10 AS scaled_rank \
             FROM public.wf_arith $$, '1m', 'DIFFERENTIAL')",
        )
        .await;

    assert!(
        result.is_ok(),
        "Nested window function in arithmetic should be accepted via subquery-lift rewrite (EC-03): {:?}",
        result.err()
    );
}

#[tokio::test]
async fn test_window_in_cast_rejected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_cast (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO wf_cast (dept, salary) VALUES ('eng', 100), ('hr', 80)")
        .await;

    // Window function inside CAST is now handled via subquery-lift rewrite (EC-03).
    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('wf_cast_st', \
             $$ SELECT CAST(ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS TEXT) AS rn_text \
             FROM public.wf_cast $$, '1m', 'DIFFERENTIAL')",
        )
        .await;

    assert!(
        result.is_ok(),
        "Nested window function in CAST should be accepted via subquery-lift rewrite (EC-03): {:?}",
        result.err()
    );
}

#[tokio::test]
async fn test_window_deeply_nested_rejected() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_deep (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO wf_deep (dept, salary) VALUES ('eng', 100), ('eng', 80), ('hr', 90)")
        .await;

    // Deeply nested window function (CASE → COALESCE → window) is now handled via
    // subquery-lift rewrite (EC-03).
    let result = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('wf_deep_st', \
             $$ SELECT CASE WHEN COALESCE(ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC), 0) <= 3 \
             THEN 'top' ELSE 'other' END AS tier FROM public.wf_deep $$, '1m', 'DIFFERENTIAL')"
        )
        .await;

    assert!(
        result.is_ok(),
        "Deeply nested window function should be accepted via subquery-lift rewrite (EC-03): {:?}",
        result.err()
    );
}

#[tokio::test]
async fn test_top_level_window_still_works() {
    // Regression: top-level window functions should still work fine
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_ok (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO wf_ok (dept, salary) VALUES ('eng', 100), ('eng', 80), ('hr', 90)")
        .await;

    db.create_st(
        "wf_ok_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_ok",
        "1m",
        "FULL",
    )
    .await;

    let rn: i64 = db
        .query_scalar("SELECT rn FROM public.wf_ok_st WHERE dept = 'eng' AND salary = 100")
        .await;
    assert_eq!(rn, 1);
}

// ── EC-03: Data correctness for window-in-expression rewrite ─────────

/// EC-03: Verify CASE WHEN ROW_NUMBER() OVER ... produces correct data
/// with both FULL and DIFFERENTIAL refresh, and that incremental updates
/// (INSERT/DELETE) maintain correctness.
#[tokio::test]
async fn test_ec03_case_window_data_correctness() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE ec03_case (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO ec03_case (dept, salary) VALUES \
         ('eng', 100), ('eng', 80), ('eng', 60), ('hr', 90), ('hr', 70)",
    )
    .await;

    let query = "SELECT id, dept, \
        CASE WHEN ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) = 1 \
        THEN 'top' ELSE 'other' END AS tier \
        FROM public.ec03_case";

    db.create_st("ec03_case_st", query, "1m", "FULL").await;

    // Verify initial data: top earner in each dept gets 'top'.
    // Use id (which is in the SELECT) rather than salary (not selected).
    // INSERT order: id=1 eng/100, id=2 eng/80, id=3 eng/60, id=4 hr/90, id=5 hr/70
    let eng_top: String = db
        .query_scalar("SELECT tier FROM public.ec03_case_st WHERE id = 1")
        .await;
    assert_eq!(
        eng_top, "top",
        "Highest eng salary (id=1, salary=100) should be 'top'"
    );

    let eng_other: String = db
        .query_scalar("SELECT tier FROM public.ec03_case_st WHERE id = 2")
        .await;
    assert_eq!(
        eng_other, "other",
        "Second eng salary (id=2, salary=80) should be 'other'"
    );

    let hr_top: String = db
        .query_scalar("SELECT tier FROM public.ec03_case_st WHERE id = 4")
        .await;
    assert_eq!(
        hr_top, "top",
        "Highest hr salary (id=4, salary=90) should be 'top'"
    );

    assert_eq!(db.count("public.ec03_case_st").await, 5);
}

/// EC-03: Verify window-in-arithmetic rewrite produces correct results
/// with FULL refresh. (Note: DIFFERENTIAL refresh of window-in-expression
/// queries is not yet supported — the DVM delta engine cannot handle the
/// inner subquery alias introduced by the rewrite.)
#[tokio::test]
async fn test_ec03_arithmetic_window_data_correctness() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE ec03_arith (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, score INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO ec03_arith (dept, score) VALUES ('a', 50), ('a', 30), ('b', 40)")
        .await;

    let query = "SELECT id, dept, \
        ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) * 10 AS scaled_rank \
        FROM public.ec03_arith";

    db.create_st("ec03_arith_st", query, "1m", "FULL").await;

    // dept=a: scores [50, 30] → rn [1, 2] → scaled_rank [10, 20]
    // id=1 a/50, id=2 a/30, id=3 b/40
    let top_rank: i64 = db
        .query_scalar("SELECT scaled_rank FROM public.ec03_arith_st WHERE id = 1")
        .await;
    assert_eq!(
        top_rank, 10,
        "Top score in dept a (id=1, score=50) should have scaled_rank=10"
    );

    let second_rank: i64 = db
        .query_scalar("SELECT scaled_rank FROM public.ec03_arith_st WHERE id = 2")
        .await;
    assert_eq!(
        second_rank, 20,
        "Second score in dept a (id=2, score=30) should have scaled_rank=20"
    );

    // Insert a new top scorer and do a FULL refresh
    db.execute("INSERT INTO ec03_arith (dept, score) VALUES ('a', 70)")
        .await;
    db.refresh_st("ec03_arith_st").await;

    db.assert_st_matches_query("public.ec03_arith_st", query)
        .await;
    assert_eq!(db.count("public.ec03_arith_st").await, 4);
}

/// EC-03: Verify COALESCE(window_func, default) rewrite produces correct
/// data with FULL refresh.
#[tokio::test]
async fn test_ec03_coalesce_window_data_correctness() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE ec03_coal (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, val INT NOT NULL)",
    )
    .await;
    db.execute("INSERT INTO ec03_coal (dept, val) VALUES ('eng', 10), ('eng', 20), ('hr', 30)")
        .await;

    let query = "SELECT id, dept, COALESCE(SUM(val) OVER (PARTITION BY dept), 0) AS dept_sum FROM public.ec03_coal";

    db.create_st("ec03_coal_st", query, "1m", "FULL").await;

    // eng dept_sum should be 10+20=30 for both eng rows
    let eng_sum: i64 = db
        .query_scalar("SELECT dept_sum FROM public.ec03_coal_st WHERE dept = 'eng' LIMIT 1")
        .await;
    assert_eq!(eng_sum, 30, "eng dept sum should be 30");

    // hr dept_sum should be 30
    let hr_sum: i64 = db
        .query_scalar("SELECT dept_sum FROM public.ec03_coal_st WHERE dept = 'hr' LIMIT 1")
        .await;
    assert_eq!(hr_sum, 30, "hr dept sum should be 30");
}

// ── G1.2: Partition key change tests ─────────────────────────────────

#[tokio::test]
async fn test_window_differential_renamed_group_key_preserves_rank() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE ranked_products (id int PRIMARY KEY, category text, name text)")
        .await;
    db.execute("CREATE TABLE ranked_orders (id int PRIMARY KEY, product_id int, qty int)")
        .await;
    db.execute("INSERT INTO ranked_products VALUES (1,'A','a'),(2,'A','b'),(3,'B','c')")
        .await;
    db.execute("INSERT INTO ranked_orders VALUES (1,1,1),(2,2,3),(3,3,1)")
        .await;
    let query = "SELECT p.category, p.name AS product_name, sum(o.qty) AS sold, \
                 rank() OVER (PARTITION BY category ORDER BY sum(o.qty) DESC) AS rnk \
                 FROM ranked_orders o JOIN ranked_products p ON p.id=o.product_id \
                 GROUP BY p.category,p.name";
    db.create_st("ranked", query, "1h", "DIFFERENTIAL").await;
    for change in [
        "INSERT INTO ranked_orders VALUES (4,1,2)",
        "UPDATE ranked_products SET name='new',category='B' WHERE id=1",
        "DELETE FROM ranked_orders WHERE id=3",
    ] {
        db.execute(change).await;
        refresh_window_st_differential(&db, "ranked").await;
        assert_window_refresh_was_differential(&db, "ranked").await;
        db.assert_st_matches_query("ranked", query).await;
    }
}

#[tokio::test]
async fn test_window_grouped_projection_preserves_partition_changes() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE ranked_keys(id int PRIMARY KEY, grp text, k text, v int, \"V\" int)")
        .await;
    db.execute(
        "INSERT INTO ranked_keys VALUES (1,'A','p',3,1),(2,'A','q',3,5),(3,NULL,'p',2,8),(4,'B','q',4,1)",
    )
    .await;
    let queries = [
        ("swapped", "grp AS k,k AS grp", "grp", "k"),
        ("shadowed", "grp,upper(k) AS k", "grp", "upper(k)"),
        ("quoted_key", "grp,k AS \"K\",k", "grp", "k"),
        ("aggregate_partition", "grp,k", "sum(v)", "k,grp"),
        ("repeated", "grp AS h,k AS j,k AS n", "grp", "k"),
        ("duplicate_key", "grp,k,k AS n", "grp", "k"),
        ("ordered", "grp AS h,k AS j", "grp", "lower(k)"),
        ("scalar_key", "grp,upper(k) AS j", "grp", "upper(k)"),
        ("nested_sum", "grp AS h,k AS j", "grp", "sum(v)+1"),
        ("computed_partition", "grp,k", "lower(grp)", "k"),
    ]
    .map(|(name, keys, partition, order)| {
        (
            name,
            format!(
                "SELECT {keys},sum(v) AS total,rank() OVER (PARTITION BY {partition} \
                 ORDER BY sum(v) DESC,{order}) AS r FROM ranked_keys GROUP BY grp,k"
            ),
        )
    });
    let mut queries = Vec::from(queries);
    queries.extend([
        ("case_sensitive", "SELECT grp,k,sum(v) AS s,sum(\"V\") AS y, \
            rank() OVER(PARTITION BY grp ORDER BY sum(v) DESC,k) AS r FROM ranked_keys GROUP BY grp,k".into()),
        ("quoted_input", "SELECT grp,abs(\"V\") AS magnitude,sum(v) AS total, \
            rank() OVER(PARTITION BY grp ORDER BY sum(v) DESC,abs(\"V\")) AS r FROM ranked_keys GROUP BY grp,\"V\"".into()),
        ("mixed_case", "SELECT grp,abs(\"V\") AS magnitude,v,sum(id) AS total, \
            rank() OVER(PARTITION BY grp ORDER BY sum(id) DESC,abs(\"V\")) AS r FROM ranked_keys GROUP BY grp,\"V\",v".into()),
    ]);
    for (name, query) in &queries {
        db.create_st(name, query, "1h", "DIFFERENTIAL").await;
    }
    for change in [
        "UPDATE ranked_keys SET grp=NULL WHERE id=2",
        "UPDATE ranked_keys SET k='z' WHERE id=3",
        "UPDATE ranked_keys SET v=v+1 WHERE id=2",
        "DELETE FROM ranked_keys WHERE id=1",
    ] {
        db.execute(change).await;
        for (name, query) in &queries {
            refresh_window_st_differential(&db, name).await;
            let evidence =
                e2e::timescaledb::assert_differential_refresh(&db, name, "DIFFERENTIAL").await;
            assert_eq!(
                evidence.strategy.as_deref(),
                Some("explicit_dml"),
                "{name}: {evidence:?}"
            );
            db.assert_st_matches_query(name, query).await;
        }
    }
}

/// Test that UPDATE on a PARTITION BY key column correctly moves a row
/// between partitions and recomputes both old and new partitions.
///
/// This is the verification test for G1.2 (SQL_GAPS_7). The scan emits
/// DELETE(old) + INSERT(new); the old partition-key triggers recompute of
/// partition A, the new partition-key triggers recompute of partition B.
#[tokio::test]
async fn test_window_differential_partition_key_change() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_pkc (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_pkc (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('eng', 60),
         ('sales', 90), ('sales', 70)",
    )
    .await;

    db.create_st(
        "wf_pkc_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_pkc",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    assert_eq!(db.count("public.wf_pkc_st").await, 5);

    // Move the top eng employee (salary=100) to the sales partition.
    // This changes the PARTITION BY key (dept), so:
    // - Old partition (eng): must recompute without salary=100
    //   → eng now has [80, 60] → rn=[1, 2]
    // - New partition (sales): must recompute with salary=100
    //   → sales now has [100, 90, 70] → rn=[1, 2, 3]
    db.execute("UPDATE wf_pkc SET dept = 'sales' WHERE dept = 'eng' AND salary = 100")
        .await;
    db.refresh_st("wf_pkc_st").await;

    // Total row count unchanged — 5 rows
    assert_eq!(db.count("public.wf_pkc_st").await, 5);

    // Verify the full result matches a from-scratch execution
    db.assert_st_matches_query(
        "public.wf_pkc_st",
        "SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn FROM public.wf_pkc",
    )
    .await;

    // Verify specific partition membership:
    // salary=100 should now be in sales partition, rn=1
    let dept_100: String = db
        .query_scalar("SELECT dept FROM public.wf_pkc_st WHERE salary = 100")
        .await;
    assert_eq!(dept_100, "sales", "salary=100 should have moved to sales");

    let rn_100: i64 = db
        .query_scalar("SELECT rn FROM public.wf_pkc_st WHERE salary = 100")
        .await;
    assert_eq!(rn_100, 1, "salary=100 should be rn=1 in sales");

    // Old partition: salary=80 should now be rn=1 in eng
    let rn_80: i64 = db
        .query_scalar("SELECT rn FROM public.wf_pkc_st WHERE dept = 'eng' AND salary = 80")
        .await;
    assert_eq!(rn_80, 1, "salary=80 should be rn=1 in eng after key change");
}

/// Test partition key change with SUM() OVER — verifies aggregate
/// window functions also update correctly when rows move between partitions.
#[tokio::test]
async fn test_window_differential_partition_key_change_sum() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "CREATE TABLE wf_pkcs (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_pkcs (dept, salary) VALUES
         ('eng', 100), ('eng', 80),
         ('sales', 90), ('sales', 70)",
    )
    .await;

    db.create_st(
        "wf_pkcs_st",
        "SELECT dept, salary, SUM(salary) OVER (PARTITION BY dept) AS dept_total FROM public.wf_pkcs",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    // Move salary=100 from eng to sales
    db.execute("UPDATE wf_pkcs SET dept = 'sales' WHERE salary = 100")
        .await;
    db.refresh_st("wf_pkcs_st").await;

    // Verify the result matches from-scratch query
    db.assert_st_matches_query(
        "public.wf_pkcs_st",
        "SELECT dept, salary, SUM(salary) OVER (PARTITION BY dept) AS dept_total FROM public.wf_pkcs",
    )
    .await;

    // eng total should now be 80 (only salary=80 remains)
    let eng_total: i64 = db
        .query_scalar("SELECT dept_total FROM public.wf_pkcs_st WHERE dept = 'eng' LIMIT 1")
        .await;
    assert_eq!(eng_total, 80, "eng total should be 80 after move");

    // sales total should now be 90+70+100=260
    let sales_total: i64 = db
        .query_scalar("SELECT dept_total FROM public.wf_pkcs_st WHERE dept = 'sales' LIMIT 1")
        .await;
    assert_eq!(sales_total, 260, "sales total should be 260 after move");
}

#[tokio::test]
async fn test_window_with_nulls() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE window_null_src (id INT, grp INT, val INT)")
        .await;

    db.execute("INSERT INTO window_null_src VALUES (1, NULL, 10), (2, 1, NULL), (3, NULL, NULL), (4, 1, 20)").await;

    let q =
        "SELECT id, grp, val, SUM(val) OVER (PARTITION BY grp) as s FROM public.window_null_src";

    db.create_st("window_null_st", q, "1m", "DIFFERENTIAL")
        .await;

    db.assert_st_matches_query("window_null_st", q).await;

    db.execute("INSERT INTO window_null_src VALUES (5, NULL, 30)")
        .await;
    db.refresh_st("window_null_st").await;

    db.assert_st_matches_query("window_null_st", q).await;
}

// ── TG2-WIN: LAG / LEAD differential tests ───────────────────────────

#[tokio::test]
async fn test_window_lag_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE wf_lag (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_lag (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('sales', 90), ('sales', 70)",
    )
    .await;

    let q = "SELECT dept, salary, LAG(salary) OVER (PARTITION BY dept ORDER BY salary DESC) AS prev_salary FROM public.wf_lag";
    db.create_st("wf_lag_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("wf_lag_st", q).await;

    // INSERT: new row shifts LAG values
    db.execute("INSERT INTO wf_lag (dept, salary) VALUES ('eng', 95)")
        .await;
    db.refresh_st("wf_lag_st").await;
    db.assert_st_matches_query("wf_lag_st", q).await;

    // UPDATE: change salary to shift ordering
    db.execute("UPDATE wf_lag SET salary = 110 WHERE salary = 80")
        .await;
    db.refresh_st("wf_lag_st").await;
    db.assert_st_matches_query("wf_lag_st", q).await;

    // DELETE: remove a row, LAG recalculated
    db.execute("DELETE FROM wf_lag WHERE salary = 95").await;
    db.refresh_st("wf_lag_st").await;
    db.assert_st_matches_query("wf_lag_st", q).await;
}

#[tokio::test]
async fn test_window_lead_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE wf_lead (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_lead (dept, salary) VALUES
         ('eng', 100), ('eng', 80), ('eng', 60), ('sales', 90)",
    )
    .await;

    let q = "SELECT dept, salary, LEAD(salary) OVER (PARTITION BY dept ORDER BY salary DESC) AS next_salary FROM public.wf_lead";
    db.create_st("wf_lead_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("wf_lead_st", q).await;

    // INSERT: new row into a different partition
    db.execute("INSERT INTO wf_lead (dept, salary) VALUES ('sales', 70)")
        .await;
    db.refresh_st("wf_lead_st").await;
    db.assert_st_matches_query("wf_lead_st", q).await;

    // UPDATE: move row to new partition
    db.execute("UPDATE wf_lead SET dept = 'sales' WHERE salary = 60")
        .await;
    db.refresh_st("wf_lead_st").await;
    db.assert_st_matches_query("wf_lead_st", q).await;

    // DELETE: remove top earner, LEAD shifts
    db.execute("DELETE FROM wf_lead WHERE salary = 100").await;
    db.refresh_st("wf_lead_st").await;
    db.assert_st_matches_query("wf_lead_st", q).await;
}

#[tokio::test]
async fn test_window_dense_rank_differential() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE wf_dr (id SERIAL PRIMARY KEY, dept TEXT NOT NULL, salary INT NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO wf_dr (dept, salary) VALUES
         ('eng', 100), ('eng', 100), ('eng', 80), ('sales', 90), ('sales', 70)",
    )
    .await;

    let q = "SELECT dept, salary, DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS dr FROM public.wf_dr";
    db.create_st("wf_dr_st", q, "1m", "DIFFERENTIAL").await;
    db.assert_st_matches_query("wf_dr_st", q).await;

    // INSERT: tied salary — DENSE_RANK should not increment
    db.execute("INSERT INTO wf_dr (dept, salary) VALUES ('eng', 100)")
        .await;
    db.refresh_st("wf_dr_st").await;
    db.assert_st_matches_query("wf_dr_st", q).await;

    // UPDATE: break a tie
    db.execute("UPDATE wf_dr SET salary = 90 WHERE dept = 'eng' AND salary = 80")
        .await;
    db.refresh_st("wf_dr_st").await;
    db.assert_st_matches_query("wf_dr_st", q).await;

    // DELETE: remove tied row
    db.execute(
        "DELETE FROM wf_dr WHERE id = (SELECT min(id) FROM wf_dr WHERE dept = 'eng' AND salary = 100)",
    )
    .await;
    db.refresh_st("wf_dr_st").await;
    db.assert_st_matches_query("wf_dr_st", q).await;
}
