//! Installed-extension restart and consumer-frontier recovery coverage for
//! TimescaleDB hypertable sources.

#![cfg(not(feature = "light-e2e"))]

mod e2e;

use e2e::E2eDb;

async fn setup_timescaledb(db: &E2eDb) {
    e2e::timescaledb::setup(db).await;
}

async fn switch_pg_trickle_package(db: &mut E2eDb, library: &str, extension_dir: &str) {
    db.pool.close().await;
    let container = db.container_id().to_owned();
    let library_destination = format!("{container}:/usr/lib/postgresql/18/lib/pg_trickle.so");
    let extension_source = format!("{extension_dir}/.");
    let extension_destination = format!("{container}:/usr/share/postgresql/18/extension/");
    for args in [
        vec!["stop", container.as_str()],
        vec!["cp", library, library_destination.as_str()],
        vec![
            "cp",
            extension_source.as_str(),
            extension_destination.as_str(),
        ],
        vec!["start", container.as_str()],
    ] {
        let status = tokio::process::Command::new("docker")
            .args(&args)
            .status()
            .await
            .expect("execute pg_trickle package switch");
        assert!(
            status.success(),
            "pg_trickle package switch failed: {args:?}"
        );
    }
    db.pool = db.reconnect_after_restart().await;
}

async fn refresh_action(db: &E2eDb, name: &str) -> (String, String) {
    sqlx::query_as(
        "SELECT h.action, h.status
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_schema || '.' || st.pgt_name = $1 OR st.pgt_name = $1
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("read latest refresh for {name}: {error}"))
}

async fn stream_state(db: &E2eDb, name: &str) -> (String, bool, Option<String>) {
    sqlx::query_as(
        "SELECT status, needs_reinit, frontier::text
         FROM pgtrickle.pgt_stream_tables
         WHERE pgt_schema || '.' || pgt_name = $1 OR pgt_name = $1",
    )
    .bind(name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("read stream state for {name}: {error}"))
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with TimescaleDB and Docker access"]
#[tokio::test]
async fn test_timescaledb_independent_frontiers_survive_recovery_and_restart() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA tsr",
        "CREATE TABLE tsr.h (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v INT NOT NULL, PRIMARY KEY (id, ts))",
        "SELECT create_hypertable('tsr.h', by_range('ts', INTERVAL '30 days'))",
        "INSERT INTO tsr.h VALUES (1, '2026-01-05', 10), (2, '2026-02-05', 20)",
    ])
    .await;

    let query = "SELECT id, ts, v FROM tsr.h";
    db.create_st("tsr.fast", query, "1h", "DIFFERENTIAL").await;
    db.create_st("tsr.slow", query, "1h", "DIFFERENTIAL").await;
    for stream in ["tsr.fast", "tsr.slow"] {
        db.assert_st_matches_query(stream, query).await;
    }

    // Advance only the fast consumer and leave committed CDC for the slow one.
    db.execute("INSERT INTO tsr.h VALUES (3, '2026-02-10', 30)")
        .await;
    db.refresh_st("tsr.fast").await;
    assert_eq!(
        refresh_action(&db, "tsr.fast").await,
        ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "tsr.h").await > 0,
        "fast refresh must retain committed CDC required by the slow consumer"
    );

    // A split changes logical topology without ordinary root DML. Both
    // consumers must establish protected baselines independently.
    db.execute(
        "DO $$ DECLARE c regclass; BEGIN
             SELECT format('%I.%I', chunk_schema, chunk_name)::regclass INTO c
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'tsr' AND hypertable_name = 'h'
               AND range_start <= timestamptz '2026-01-10'
               AND range_end > timestamptz '2026-01-10';
             CALL split_chunk(c, timestamptz '2026-01-15');
         END $$",
    )
    .await;

    db.refresh_st("tsr.fast").await;
    assert_eq!(
        refresh_action(&db, "tsr.fast").await,
        ("REINITIALIZE".to_owned(), "COMPLETED".to_owned())
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "tsr.h").await > 0,
        "fast topology recovery must preserve CDC for the slower consumer"
    );
    db.refresh_st("tsr.slow").await;
    for stream in ["tsr.fast", "tsr.slow"] {
        assert_eq!(
            refresh_action(&db, stream).await,
            ("REINITIALIZE".to_owned(), "COMPLETED".to_owned()),
            "topology uncertainty must recover each consumer"
        );
        let (status, needs_reinit, frontier) = stream_state(&db, stream).await;
        assert_eq!(status, "ACTIVE");
        assert!(!needs_reinit);
        assert!(
            frontier.as_deref().is_some_and(|value| !value.is_empty()),
            "protected recovery must promote a source frontier for {stream}"
        );
        db.assert_st_matches_query(stream, query).await;
    }

    // Leave another independently required CDC record pending across restart.
    db.execute("INSERT INTO tsr.h VALUES (4, '2026-02-11', 40)")
        .await;
    db.refresh_st("tsr.fast").await;
    assert_eq!(
        refresh_action(&db, "tsr.fast").await,
        ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "tsr.h").await > 0,
        "the slow consumer must retain a committed change before restart"
    );
    let fast_frontier_before = stream_state(&db, "tsr.fast").await.2;
    let slow_frontier_before = stream_state(&db, "tsr.slow").await.2;
    assert!(
        fast_frontier_before.is_some() && slow_frontier_before.is_some(),
        "both consumers must retain durable frontiers before abrupt restart"
    );
    assert_ne!(fast_frontier_before, slow_frontier_before);

    let source_rows_before_rollback: i64 = db.query_scalar("SELECT count(*) FROM tsr.h").await;
    let pending_before_rollback = e2e::timescaledb::pending_buffer_rows(&db, "tsr.h").await;
    let mut rolled_back = db
        .pool
        .begin()
        .await
        .expect("begin source rollback witness");
    sqlx::query("INSERT INTO tsr.h VALUES (5, '2026-02-12', 50)")
        .execute(&mut *rolled_back)
        .await
        .expect("capture uncommitted source transaction");
    rolled_back
        .rollback()
        .await
        .expect("roll back source transaction and captured CDC");

    let mut savepoint_tx = db
        .pool
        .begin()
        .await
        .expect("begin source savepoint witness");
    sqlx::query("SAVEPOINT rollback_capture")
        .execute(&mut *savepoint_tx)
        .await
        .expect("create source savepoint");
    sqlx::query("INSERT INTO tsr.h VALUES (6, '2026-02-13', 60)")
        .execute(&mut *savepoint_tx)
        .await
        .expect("capture source write inside savepoint");
    sqlx::query("ROLLBACK TO SAVEPOINT rollback_capture")
        .execute(&mut *savepoint_tx)
        .await
        .expect("roll back savepoint and captured CDC");
    savepoint_tx
        .commit()
        .await
        .expect("commit outer transaction after savepoint rollback");
    let source_rows_after_rollback: i64 = db.query_scalar("SELECT count(*) FROM tsr.h").await;
    assert_eq!(source_rows_after_rollback, source_rows_before_rollback);
    assert_eq!(
        e2e::timescaledb::pending_buffer_rows(&db, "tsr.h").await,
        pending_before_rollback,
        "rolled-back source work must not publish CDC"
    );

    // Kill PostgreSQL without a graceful shutdown; the committed CDC and
    // consumer frontiers must survive crash recovery from durable storage.
    let killed = tokio::process::Command::new("docker")
        .args(["kill", "--signal", "KILL", db.container_id()])
        .output()
        .await
        .expect("abruptly stop PostgreSQL with committed CDC pending");
    assert!(
        killed.status.success(),
        "docker kill failed: {}",
        String::from_utf8_lossy(&killed.stderr)
    );
    let started = tokio::process::Command::new("docker")
        .args(["start", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL after abrupt termination");
    assert!(
        started.status.success(),
        "docker start failed: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    db.pool = db.reconnect_after_restart().await;

    assert_eq!(stream_state(&db, "tsr.fast").await.2, fast_frontier_before);
    assert_eq!(stream_state(&db, "tsr.slow").await.2, slow_frontier_before);
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "tsr.h").await > 0,
        "restart must preserve committed CDC required by the slow consumer"
    );
    db.assert_st_matches_query("tsr.fast", query).await;

    db.refresh_st("tsr.slow").await;
    assert_eq!(
        refresh_action(&db, "tsr.slow").await,
        ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned()),
        "the lagging consumer should consume retained CDC after restart"
    );
    for stream in ["tsr.fast", "tsr.slow"] {
        db.assert_st_matches_query(stream, query).await;
    }

    db.execute("UPDATE tsr.h SET v = 45 WHERE id = 4").await;
    db.refresh_st("tsr.fast").await;
    assert_eq!(
        refresh_action(&db, "tsr.fast").await,
        ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned()),
        "ordinary post-restart DML must remain differential"
    );
    db.refresh_st("tsr.slow").await;
    assert_eq!(
        refresh_action(&db, "tsr.slow").await,
        ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
    );
    for stream in ["tsr.fast", "tsr.slow"] {
        let (status, needs_reinit, _) = stream_state(&db, stream).await;
        assert_eq!(status, "ACTIVE");
        assert!(!needs_reinit);
        db.assert_st_matches_query(stream, query).await;
    }
}

async fn timescaledb_metadata_observations(
    db: &E2eDb,
    instrument_metadata: bool,
) -> Vec<serde_json::Value> {
    if !instrument_metadata {
        return Vec::new();
    }
    let queries: Vec<(String, i64, f64)> = sqlx::query_as(
        "SELECT query, calls::bigint, total_exec_time::float8
         FROM pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND (query ILIKE '%pg_inherits%'
             OR query ILIKE '%pg_class%'
             OR query ILIKE '%timescaledb_information.chunks%'
             OR query ILIKE '%pg_trigger%'
             OR query ILIKE '%pg_proc%'
             OR query ILIKE '%pg_extension%'
             OR query ILIKE '%pgt_dependencies%'
             OR query ILIKE '%pgt_stream_tables%')
         ORDER BY total_exec_time DESC, query",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read topology and capture validation statements");
    queries
        .into_iter()
        .map(|(query, calls, execution_ms)| {
            let lower = query.to_ascii_lowercase();
            let category = if lower.contains("pg_trigger") && lower.contains("pg_proc") {
                "capture_function_and_trigger_validation"
            } else if lower.contains("timescaledb_information.chunks") {
                "logical_membership"
            } else if lower.contains("pg_trigger") {
                "capture_trigger_inventory"
            } else if lower.contains("pg_proc") {
                "capture_function_validation"
            } else if lower.contains("pg_extension") {
                "source_classification"
            } else if lower.contains("pgt_dependencies") || lower.contains("pgt_stream_tables") {
                "dependency_frontier"
            } else if lower.contains("pg_inherits") || lower.contains("pg_class") {
                "relation_identity"
            } else {
                "other_filtered"
            };
            serde_json::json!({
                "category": category,
                "query": query,
                "calls": calls,
                "execution_ms": execution_ms
            })
        })
        .collect()
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with TimescaleDB and Docker access"]
#[tokio::test]
async fn test_timescaledb_scheduler_resumes_after_restart_with_pending_cdc() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA ts_sched",
        "CREATE TABLE ts_sched.h (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v INT NOT NULL, PRIMARY KEY (id, ts))",
        "SELECT create_hypertable('ts_sched.h', by_range('ts', INTERVAL '30 days'))",
        "INSERT INTO ts_sched.h VALUES (1, '2026-01-05', 10), (2, '2026-02-05', 20)",
    ])
    .await;

    let rollup_query = "SELECT time_bucket(interval '1 day', ts) AS bucket,
        count(*) AS samples, sum(v) AS total, min(v) AS lo, max(v) AS hi
        FROM ts_sched.h GROUP BY 1";
    let rows_query = "SELECT id, ts, v FROM ts_sched.h";
    let downstream_query = "SELECT bucket, total FROM ts_sched.fast";
    db.create_st("ts_sched.fast", rollup_query, "1s", "DIFFERENTIAL")
        .await;
    db.create_st("ts_sched.slow", rows_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "ts_sched.downstream",
        downstream_query,
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.fast", rollup_query).await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.slow", rows_query).await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.downstream", downstream_query).await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "the TimescaleDB test database must have a running pg_trickle scheduler"
    );

    // A scheduler pause is shared-memory state; restart must clear it and
    // make the already-due stream eligible again.
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['ts_sched.fast', 'ts_sched.slow'])")
        .await;
    db.execute("INSERT INTO ts_sched.h VALUES (3, '2026-02-10', 30)")
        .await;
    db.refresh_st("ts_sched.fast").await;
    e2e::timescaledb::assert_refresh(
        &db,
        "ts_sched.fast",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.fast", rollup_query).await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['ts_sched.fast'])")
        .await;
    let fast_frontier_before = stream_state(&db, "ts_sched.fast").await.2;
    let slow_frontier_before = stream_state(&db, "ts_sched.slow").await.2;
    assert!(
        fast_frontier_before.is_some() && slow_frontier_before.is_some(),
        "both scheduler consumers must have durable frontiers before restart"
    );
    assert_ne!(fast_frontier_before, slow_frontier_before);

    db.execute("INSERT INTO ts_sched.h VALUES (4, '2026-02-11', 40)")
        .await;
    let fast_refresh_id: i64 = db
        .query_scalar(
            "SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
             WHERE s.pgt_schema = 'ts_sched' AND s.pgt_name = 'fast'",
        )
        .await;
    assert!(e2e::timescaledb::pending_buffer_rows(&db, "ts_sched.h").await > 0);
    assert!(
        db.wait_for_condition(
            "paused fast stream becomes due before restart",
            "SELECT data_timestamp < clock_timestamp() - interval '1 second'
             FROM pgtrickle.pgt_stream_tables
             WHERE pgt_schema = 'ts_sched' AND pgt_name = 'fast'",
            std::time::Duration::from_secs(10),
            std::time::Duration::from_millis(100),
        )
        .await,
        "the fast stream must be observably due while its scheduler is paused"
    );
    let fast_refresh_id_before_restart: i64 = db
        .query_scalar(
            "SELECT max(h.refresh_id) FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
             WHERE s.pgt_schema = 'ts_sched' AND s.pgt_name = 'fast'",
        )
        .await;
    assert_eq!(
        fast_refresh_id_before_restart, fast_refresh_id,
        "paused stream must not refresh before restart and satisfy the post-restart witness"
    );

    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL with committed CDC and paused scheduler nodes");
    assert!(
        restarted.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "the scheduler must start again after PostgreSQL restart"
    );
    assert!(
        db.wait_for_condition(
            "scheduler refreshes pending hypertable CDC after restart",
            &format!(
                "SELECT EXISTS (
                    SELECT 1 FROM pgtrickle.pgt_refresh_history h
                    JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
                    WHERE s.pgt_schema = 'ts_sched' AND s.pgt_name = 'fast'
                      AND h.refresh_id > {fast_refresh_id}
                      AND h.initiated_by = 'SCHEDULER'
                      AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED'
                )"
            ),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(100),
        )
        .await,
        "scheduled refresh must resume without a manual refresh after restart"
    );
    let scheduled: (String, String, Option<String>, bool, String, Option<String>) = sqlx::query_as(
        "SELECT h.action, h.status, h.merge_strategy_used, h.was_full_fallback,
                s.requested_refresh_mode, s.effective_refresh_mode
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
         WHERE s.pgt_schema = 'ts_sched' AND s.pgt_name = 'fast'
           AND h.refresh_id > $1 AND h.initiated_by = 'SCHEDULER'
           AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(fast_refresh_id)
    .fetch_one(&db.pool)
    .await
    .expect("read the post-restart scheduler refresh evidence");
    assert_eq!(scheduled.0, "DIFFERENTIAL");
    assert_eq!(scheduled.1, "COMPLETED");
    assert!(
        e2e::timescaledb::is_incremental_strategy(scheduled.2.as_deref(), scheduled.5.as_deref(),)
            && !scheduled.3,
        "scheduler refresh must apply differentially without a FULL fallback: {scheduled:?}"
    );
    assert_eq!(scheduled.4, "DIFFERENTIAL");
    assert!(
        matches!(scheduled.5.as_deref(), Some("DIFFERENTIAL" | "APPEND_ONLY")),
        "scheduler selected an unexpected effective mode: {scheduled:?}"
    );
    let fast_frontier_after = stream_state(&db, "ts_sched.fast").await.2;
    assert!(
        fast_frontier_after.is_some(),
        "scheduled recovery must promote a durable fast-consumer frontier"
    );
    assert_ne!(fast_frontier_after, fast_frontier_before);
    assert_eq!(
        stream_state(&db, "ts_sched.slow").await.2,
        slow_frontier_before
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "ts_sched.h").await > 0,
        "the slow consumer must retain committed CDC after the fast scheduled refresh"
    );
    e2e::timescaledb::assert_refresh(
        &db,
        "ts_sched.fast",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.fast", rollup_query).await;
    db.refresh_st("ts_sched.downstream").await;
    e2e::timescaledb::assert_refresh(
        &db,
        "ts_sched.downstream",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.downstream", downstream_query).await;

    db.refresh_st("ts_sched.slow").await;
    e2e::timescaledb::assert_refresh(
        &db,
        "ts_sched.slow",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await;
    for (stream, query) in [
        ("ts_sched.fast", rollup_query),
        ("ts_sched.slow", rows_query),
        ("ts_sched.downstream", downstream_query),
    ] {
        e2e::timescaledb::assert_matches_query(&db, stream, query).await;
    }

    // Late data and an update after restart must still use supported
    // differential maintenance and propagate to the downstream consumer.
    db.execute_seq(&[
        "INSERT INTO ts_sched.h VALUES (5, '2026-01-06', 50)",
        "UPDATE ts_sched.h SET v = 41 WHERE id = 4",
    ])
    .await;
    for (stream, query) in [
        ("ts_sched.fast", rollup_query),
        ("ts_sched.slow", rows_query),
    ] {
        db.refresh_st(stream).await;
        e2e::timescaledb::assert_refresh(
            &db,
            stream,
            "DIFFERENTIAL",
            "DIFFERENTIAL",
            "DIFFERENTIAL",
            None,
        )
        .await;
        e2e::timescaledb::assert_matches_query(&db, stream, query).await;
    }
    db.refresh_st("ts_sched.downstream").await;
    e2e::timescaledb::assert_refresh(
        &db,
        "ts_sched.downstream",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        "DIFFERENTIAL",
        None,
    )
    .await;
    e2e::timescaledb::assert_matches_query(&db, "ts_sched.downstream", downstream_query).await;
}

#[ignore = "requires verified v0.110.0 package, candidate package, TimescaleDB image, and Docker access"]
#[tokio::test]
async fn test_timescaledb_pg_trickle_upgrade_from_v01100_preserves_pending_cdc() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "the dedicated upgrade database must have a running scheduler before extension replacement"
    );
    let timescaledb_version: String = db
        .query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
        .await;
    let historical_dir = std::env::var("PGS_UPGRADE_HISTORICAL_DIR")
        .expect("release suite must stage the verified v0.110.0 package");
    // The E2E image bootstraps pg_trickle in POSTGRES_DB; replace that empty
    // bootstrap install with the package whose upgrade is under qualification.
    let quiesced: bool = db.query_scalar("SELECT pgtrickle.quiesce(60)").await;
    assert!(
        quiesced,
        "quiesce the bootstrap scheduler before package replacement"
    );
    db.execute("DROP EXTENSION pg_trickle CASCADE").await;
    switch_pg_trickle_package(
        &mut db,
        &format!("{historical_dir}/lib/pg_trickle.so"),
        &format!("{historical_dir}/extension"),
    )
    .await;
    db.execute("CREATE EXTENSION pg_trickle VERSION '0.110.0'")
        .await;
    assert_eq!(
        db.query_scalar::<String>(
            "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'"
        )
        .await,
        "0.110.0"
    );
    db.execute_seq(&[
        "CREATE SCHEMA ts_upgrade",
        "CREATE TABLE ts_upgrade.h (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v INT NOT NULL, PRIMARY KEY (id, ts))",
        "SELECT create_hypertable('ts_upgrade.h', by_range('ts', INTERVAL '30 days'))",
        "INSERT INTO ts_upgrade.h VALUES (1, '2026-01-05', 10), (2, '2026-02-05', 20), (3, '2026-03-05', 30)",
        "ALTER TABLE ts_upgrade.h SET (timescaledb.enable_columnstore, timescaledb.orderby = 'ts, id')",
    ])
    .await;

    let query =
        "SELECT time_bucket('1 day', ts) AS bucket, sum(v) AS total FROM ts_upgrade.h GROUP BY 1";
    let rows_query = "SELECT id, ts, v FROM ts_upgrade.h";
    db.create_st("ts_upgrade.fast", query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("ts_upgrade.slow", rows_query, "1h", "DIFFERENTIAL")
        .await;
    for (stream, defining_query) in [("ts_upgrade.fast", query), ("ts_upgrade.slow", rows_query)] {
        db.assert_st_matches_query(stream, defining_query).await;
    }
    let chunk: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name)
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'ts_upgrade' AND hypertable_name = 'h'
               AND range_start <= timestamptz '2026-01-15'
               AND range_end > timestamptz '2026-01-15'",
        )
        .await;
    sqlx::query("CALL convert_to_columnstore($1::regclass)")
        .bind(&chunk)
        .execute(&db.pool)
        .await
        .expect("compress a logical chunk before pg_trickle upgrade");

    db.execute("INSERT INTO ts_upgrade.h VALUES (4, '2026-03-06', 40)")
        .await;
    db.refresh_st("ts_upgrade.fast").await;
    assert_eq!(
        refresh_action(&db, "ts_upgrade.fast").await,
        ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
    );
    db.execute("INSERT INTO ts_upgrade.h VALUES (5, '2026-03-07', 50)")
        .await;
    let (fast_frontier_before, slow_frontier_before) = (
        stream_state(&db, "ts_upgrade.fast").await.2,
        stream_state(&db, "ts_upgrade.slow").await.2,
    );
    assert!(
        fast_frontier_before.is_some() && slow_frontier_before.is_some(),
        "both consumers must have durable frontiers before package upgrade"
    );
    assert_ne!(fast_frontier_before, slow_frontier_before);
    let pending_before_upgrade = e2e::timescaledb::pending_buffer_rows(&db, "ts_upgrade.h").await;
    assert!(pending_before_upgrade > 0);
    let quiesced: bool = db.query_scalar("SELECT pgtrickle.quiesce(60)").await;
    assert!(
        quiesced,
        "quiesce the capture instance before package replacement"
    );

    let candidate_dir = std::env::var("PGT_EXTENSION_DIR")
        .expect("release suite must provide the candidate package directory");
    let target_version = env!("CARGO_PKG_VERSION");
    switch_pg_trickle_package(
        &mut db,
        &format!("{candidate_dir}/usr/lib/postgresql/18/lib/pg_trickle.so"),
        &format!("{candidate_dir}/usr/share/postgresql/18/extension"),
    )
    .await;
    db.execute(&format!(
        "ALTER EXTENSION pg_trickle UPDATE TO '{target_version}'"
    ))
    .await;
    let (installed_pg_trickle, installed_timescaledb): (String, String) = sqlx::query_as(
        "SELECT pg.extversion, ts.extversion
         FROM pg_extension pg CROSS JOIN pg_extension ts
         WHERE pg.extname = 'pg_trickle' AND ts.extname = 'timescaledb'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("verify both installed extension identities after pg_trickle upgrade");
    assert_eq!(installed_pg_trickle, target_version);
    assert_eq!(installed_timescaledb, timescaledb_version);
    assert_eq!(
        db.query_scalar::<String>("SELECT pgtrickle.version()")
            .await,
        target_version,
        "the restarted backend must load the candidate package"
    );
    // The released package procedure rebuilds capture objects after the
    // library/catalog switch; old change-buffer rows are not assigned a new
    // relation identity by assumption.
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    let pending_after_upgrade = e2e::timescaledb::pending_buffer_rows(&db, "ts_upgrade.h").await;
    assert_eq!(pending_after_upgrade, pending_before_upgrade);
    let (fast_frontier_after_upgrade, slow_frontier_after_upgrade) = (
        stream_state(&db, "ts_upgrade.fast").await.2,
        stream_state(&db, "ts_upgrade.slow").await.2,
    );
    assert_eq!(fast_frontier_after_upgrade, fast_frontier_before);
    assert_eq!(slow_frontier_after_upgrade, slow_frontier_before);

    for (stream, defining_query) in [("ts_upgrade.fast", query), ("ts_upgrade.slow", rows_query)] {
        db.refresh_st(stream).await;
        let (action, status) = refresh_action(&db, stream).await;
        assert_eq!(
            status, "COMPLETED",
            "upgraded consumer must complete a safe catch-up or protected recovery"
        );
        assert_ne!(
            action, "NO_DATA",
            "pending CDC must not be falsely certified as empty"
        );
        let (status, needs_reinit, _) = stream_state(&db, stream).await;
        assert_eq!(status, "ACTIVE");
        assert!(!needs_reinit);
        db.assert_st_matches_query(stream, defining_query).await;
    }
    let (fast_frontier_after, slow_frontier_after) = (
        stream_state(&db, "ts_upgrade.fast").await.2,
        stream_state(&db, "ts_upgrade.slow").await.2,
    );
    assert!(
        fast_frontier_after.is_some() && slow_frontier_after.is_some(),
        "both recovered consumers must have durable frontiers after package upgrade"
    );
    assert_ne!(fast_frontier_after, fast_frontier_before);
    assert_ne!(slow_frontier_after, slow_frontier_before);

    db.execute("INSERT INTO ts_upgrade.h VALUES (6, '2026-03-07 12:00:00+00', 60)")
        .await;
    for (stream, defining_query) in [("ts_upgrade.fast", query), ("ts_upgrade.slow", rows_query)] {
        db.refresh_st(stream).await;
        assert_eq!(
            refresh_action(&db, stream).await,
            ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
        );
        db.assert_st_matches_query(stream, defining_query).await;
    }
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with TimescaleDB and Docker access"]
#[tokio::test]
async fn test_timescaledb_topology_metadata_scales_with_chunks_and_consumers() {
    let instrument_metadata = match std::env::var("PGT_TIMESCALEDB_SCALE_INSTRUMENT") {
        Ok(value) => value != "0",
        Err(_) => true,
    };
    let postgres_args = if instrument_metadata {
        [
            "postgres",
            "-c",
            "shared_preload_libraries=timescaledb,pg_trickle,pg_stat_statements",
        ]
    } else {
        [
            "postgres",
            "-c",
            "shared_preload_libraries=timescaledb,pg_trickle",
        ]
    };
    let db = E2eDb::new_dedicated_instance_with_postgres_args(&postgres_args)
        .await
        .with_extension()
        .await;
    setup_timescaledb(&db).await;
    if instrument_metadata {
        db.execute("CREATE EXTENSION pg_stat_statements").await;
        db.execute("ALTER SYSTEM SET pg_stat_statements.track = 'all'")
            .await;
        db.execute("SELECT pg_reload_conf()").await;
    }

    db.execute("CREATE SCHEMA tscale").await;
    let mut measurements = Vec::new();
    let scenarios = [
        ("chunk_count", 2_i32, 1_i32),
        ("chunk_count", 10, 1),
        ("chunk_count", 30, 1),
        ("consumer_count", 10, 2),
        ("consumer_count", 10, 4),
    ];
    for (axis, chunks, consumer_count) in scenarios {
        let source = format!("h_{axis}_{chunks}_{consumer_count}");
        db.execute(&format!(
            "CREATE TABLE tscale.{source} (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v INT NOT NULL, PRIMARY KEY (id, ts))"
        ))
        .await;
        db.execute(&format!(
            "SELECT create_hypertable('tscale.{source}', by_range('ts', INTERVAL '1 day'))"
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO tscale.{source}
             SELECT g + 1,
                    timestamptz '2025-01-01 00:00+00'
                      + (g % {chunks}) * INTERVAL '1 day'
                      + (g / {chunks}) * INTERVAL '1 second',
                    g
             FROM generate_series(0, 5499) g"
        ))
        .await;
        let source_rows: i64 = db
            .query_scalar(&format!("SELECT count(*) FROM tscale.{source}"))
            .await;
        assert_eq!(
            source_rows, 5_500,
            "keep source size fixed across scaling points"
        );
        let observed_chunks: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM timescaledb_information.chunks
                 WHERE hypertable_schema = 'tscale' AND hypertable_name = '{source}'"
            ))
            .await;
        assert_eq!(observed_chunks, i64::from(chunks));

        let defining_query = format!(
            "SELECT time_bucket(INTERVAL '1 hour', ts) AS bucket, sum(v)::bigint AS total FROM tscale.{source} GROUP BY 1"
        );
        let streams: Vec<String> = (1..=consumer_count)
            .map(|consumer| format!("tscale.st_{axis}_{chunks}_{consumer_count}_{consumer}"))
            .collect();
        for stream in &streams {
            db.create_st(stream, &defining_query, "1h", "DIFFERENTIAL")
                .await;
            db.assert_st_matches_query(stream, &defining_query).await;
        }

        // Discard one warmup per consumer; retain five raw observations per point.
        for stream in &streams {
            db.refresh_st(stream).await;
            assert_eq!(refresh_action(&db, stream).await.0, "NO_DATA");
        }
        let mut no_data = Vec::new();
        for repetition in 0..5 {
            for stream in &streams {
                if instrument_metadata {
                    db.execute("SELECT pg_stat_statements_reset()").await;
                }
                let started = std::time::Instant::now();
                db.refresh_st(stream).await;
                let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
                let metadata_queries =
                    timescaledb_metadata_observations(&db, instrument_metadata).await;
                let action = refresh_action(&db, stream).await;
                assert_eq!(action.0, "NO_DATA");
                no_data.push(serde_json::json!({
                    "repetition": repetition + 1,
                    "consumer": stream,
                    "duration_ms": duration_ms,
                    "action": action.0,
                    "status": action.1,
                    "metadata_queries": metadata_queries
                }));
            }
        }

        let mut differential = Vec::new();
        let mut peak_buffer_rows = 0_i64;
        for repetition in 0..5 {
            db.execute(&format!(
                "INSERT INTO tscale.{source} VALUES
                 ({}, timestamptz '2025-01-01 00:00+00' + {} * INTERVAL '1 day' + INTERVAL '{} seconds', 99)",
                100_000 + repetition,
                chunks - 1,
                5_500 + repetition
            ))
            .await;
            peak_buffer_rows = peak_buffer_rows
                .max(e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await);
            for stream in &streams {
                if instrument_metadata {
                    db.execute("SELECT pg_stat_statements_reset()").await;
                }
                let started = std::time::Instant::now();
                db.refresh_st(stream).await;
                let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
                let metadata_queries =
                    timescaledb_metadata_observations(&db, instrument_metadata).await;
                let action = refresh_action(&db, stream).await;
                assert_eq!(
                    action,
                    ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned()),
                    "stable topology and one-row DML must remain differential"
                );
                db.assert_st_matches_query(stream, &defining_query).await;
                differential.push(serde_json::json!({
                    "repetition": repetition + 1,
                    "consumer": stream,
                    "changed_rows": 1,
                    "duration_ms": duration_ms,
                    "action": action.0,
                    "status": action.1,
                    "metadata_queries": metadata_queries
                }));
            }
        }
        let mut final_buffer_rows =
            e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await;

        let slow_consumer_backlog = if consumer_count == 4 {
            let fast = &streams[0];
            let mut backlog = Vec::new();
            for repetition in 0..5 {
                db.execute(&format!(
                    "INSERT INTO tscale.{source} VALUES
                     ({}, timestamptz '2025-01-01 00:00+00' + INTERVAL '9 days' + INTERVAL '{} seconds', 101)",
                    200_000 + repetition,
                    10_000 + repetition
                ))
                .await;
                let started = std::time::Instant::now();
                db.refresh_st(fast).await;
                let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(
                    refresh_action(&db, fast).await,
                    ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
                );
                let buffer_rows =
                    e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await;
                peak_buffer_rows = peak_buffer_rows.max(buffer_rows);
                backlog.push(serde_json::json!({
                    "committed_batch": repetition + 1,
                    "fast_refresh_duration_ms": duration_ms,
                    "buffer_rows_after_fast_refresh": buffer_rows,
                }));
            }
            let mut slow_catchup = Vec::new();
            for stream in streams.iter().skip(1) {
                let started = std::time::Instant::now();
                db.refresh_st(stream).await;
                let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(
                    refresh_action(&db, stream).await,
                    ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
                );
                db.assert_st_matches_query(stream, &defining_query).await;
                slow_catchup.push(serde_json::json!({
                    "consumer": stream,
                    "refresh_duration_ms": duration_ms,
                    "buffer_rows_after_refresh": e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await,
                }));
            }
            final_buffer_rows =
                e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await;
            serde_json::json!({
                "lag_batches": backlog,
                "slow_consumer_catchup": slow_catchup,
                "final_buffer_rows": final_buffer_rows
            })
        } else {
            serde_json::Value::Null
        };
        measurements.push(serde_json::json!({
            "axis": axis,
            "logical_chunks": chunks,
            "consumers": consumer_count,
            "source_rows": source_rows,
            "metadata_instrumentation_enabled": instrument_metadata,
            "repetitions": 5,
            "warmup_refreshes_per_consumer": 1,
            "no_data_samples": no_data,
            "differential": differential,
            "change_buffer_rows_peak": peak_buffer_rows,
            "change_buffer_rows_final": final_buffer_rows,
            "slow_consumer_backlog": slow_consumer_backlog
        }));
    }

    let report = serde_json::json!({
        "timescaledb_version": db.query_scalar::<String>("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'").await,
        "postgres_version": db.query_scalar::<String>("SELECT current_setting('server_version')").await,
        "metadata_instrumentation_enabled": instrument_metadata,
        "measurements": measurements
    });
    eprintln!("TIMESCALEDB_SCALE_JSON {report}");
    if let Ok(path) = std::env::var("PGT_TIMESCALEDB_SCALE_PATH") {
        use std::io::Write;
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap_or_else(|error| panic!("create TimescaleDB scaling report {path}: {error}"));
        serde_json::to_writer_pretty(&mut output, &report)
            .expect("serialize TimescaleDB scaling report");
        output
            .write_all(b"\n")
            .expect("finish TimescaleDB scaling report");
    }
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
mod b14_helpers {
    use super::E2eDb;
    use pg_trickle::dvm::retention::RetentionBound;
    use serde_json::{Value, json};

    pub const DAY_US: i64 = 86_400_000_000;

    pub async fn json_rows(db: &E2eDb, sql: &str) -> Value {
        sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(sql.to_string()))
            .fetch_one(&db.pool)
            .await
            .unwrap_or_else(|e| panic!("json_rows failed for {sql}: {e}"))
    }

    pub async fn st_id(db: &E2eDb, schema: &str, name: &str) -> i64 {
        db.query_scalar(&format!(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = '{schema}' AND pgt_name = '{name}'"
        ))
        .await
    }

    pub async fn baseline_of(db: &E2eDb, pgt_id: i64) -> Option<Value> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT column_snapshot->'hypertable_trim_baseline' \
             FROM pgtrickle.pgt_dependencies WHERE pgt_id = {pgt_id}"
        )))
        .fetch_one(&db.pool)
        .await
        .unwrap_or_else(|e| panic!("read baseline for pgt_id={pgt_id}: {e}"))
    }

    pub async fn set_baseline(db: &E2eDb, pgt_id: i64, cutoff: RetentionBound) -> String {
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_baseline_test($1, $2)")
            .bind(pgt_id)
            .bind(json!(cutoff))
            .fetch_one(&db.pool)
            .await
            .unwrap_or_else(|e| panic!("set_baseline failed for pgt_id={pgt_id}: {e}"))
    }

    pub async fn reconcile_hook(db: &E2eDb, pgt_id: i64) -> Value {
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_id)
            .fetch_one(&db.pool)
            .await
            .unwrap_or_else(|e| panic!("reconcile_hook failed for pgt_id={pgt_id}: {e}"))
    }

    pub async fn try_reconcile_hook(db: &E2eDb, pgt_id: i64) -> Result<Value, sqlx::Error> {
        sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(pgt_id)
            .fetch_one(&db.pool)
            .await
    }

    pub async fn latest_refresh_id(db: &E2eDb, pgt_id: i64) -> i64 {
        db.query_scalar(&format!(
            "SELECT COALESCE(MAX(refresh_id), 0) FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = {pgt_id}"
        ))
        .await
    }

    pub async fn st_rows_by_bucket(db: &E2eDb, qualified_name: &str) -> Value {
        json_rows(
            db,
            &format!(
                "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket), '[]'::jsonb) \
                 FROM (SELECT bucket, cnt, cnt_v, sum_v, avg_v, min_v, max_v FROM {qualified_name}) r"
            ),
        )
        .await
    }

    pub async fn assert_public_retention_disabled(db: &E2eDb, qualified_name: &str) {
        let err = db
            .try_execute(&format!(
                "SELECT pgtrickle.set_stream_table_partition_retention('{qualified_name}', 'TRIM', 'ts', '2024-03-03')"
            ))
            .await
            .expect_err("public hypertable retention must remain disabled");
        assert!(
            err.to_string().contains("hypertable retention is disabled"),
            "unexpected retention gate error for {qualified_name}: {err}"
        );
    }

    pub async fn restart_container(db: &mut E2eDb) {
        db.pool.close().await;
        let container = db.container_id().to_owned();
        let out = tokio::process::Command::new("docker")
            .args(["restart", &container])
            .output()
            .await
            .expect("restart container");
        assert!(
            out.status.success(),
            "docker restart failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        db.pool = db.reconnect_after_restart().await;
    }
}

/// Stage B1.4 O2: Retention-specific restart and scheduler resumption qualification (R01-R12).
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_b14_restart_and_scheduler() {
    use b14_helpers::*;
    use pg_trickle::dvm::retention::RetentionBound as Bound;
    use serde_json::{Value, json};

    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    let ts_version = e2e::timescaledb::setup(&db).await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "scheduler must be running before restart qualification"
    );

    db.execute_seq(&[
        "CREATE SCHEMA b14r",
        "CREATE TABLE b14r.events (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v NUMERIC(12,2))",
        "SELECT create_hypertable('b14r.events', by_range('ts', INTERVAL '1 day'))",
        "ALTER TABLE b14r.events SET (timescaledb.enable_columnstore, timescaledb.orderby = 'ts, id')",
        "INSERT INTO b14r.events VALUES \
            (1, '2024-03-01 01:00:00+00', 10.00),\
            (2, '2024-03-01 02:00:00+00', NULL),\
            (3, '2024-03-02 01:00:00+00', 20.50),\
            (4, '2024-03-03 01:00:00+00', 30.25),\
            (5, '2024-03-04 01:00:00+00', 40.00)",
    ])
    .await;

    let agg_q = "SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                        count(*) AS cnt, count(v) AS cnt_v, \
                        sum(v) AS sum_v, avg(v) AS avg_v, \
                        min(v) AS min_v, max(v) AS max_v \
                 FROM b14r.events GROUP BY 1";
    let downstream_q = "SELECT bucket, cnt, sum_v FROM b14r.cons_a";

    db.create_st("b14r.cons_a", agg_q, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("b14r.cons_b", agg_q, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("b14r.cons_missing", agg_q, "1s", "DIFFERENTIAL")
        .await;
    db.create_st("b14r.downstream", downstream_q, "1h", "DIFFERENTIAL")
        .await;

    let raw_q = "SELECT ts, count(*) AS cnt FROM b14r.events GROUP BY ts";
    db.create_st("b14r.raw_guard", raw_q, "1h", "DIFFERENTIAL")
        .await;
    assert_public_retention_disabled(&db, "b14r.raw_guard").await;

    let a_id = st_id(&db, "b14r", "cons_a").await;
    let b_id = st_id(&db, "b14r", "cons_b").await;
    let missing_id = st_id(&db, "b14r", "cons_missing").await;
    let ds_id = st_id(&db, "b14r", "downstream").await;

    // Pause scheduler on all streams for controlled pre-restart state capture.
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['b14r.cons_a', 'b14r.cons_b', 'b14r.cons_missing', 'b14r.downstream', 'b14r.raw_guard'])",
    )
    .await;

    // R09: Compress the 2024-03-01 chunk before installing baselines so we exercise columnstore continuity across restart.
    let mar01_chunk: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name) \
             FROM timescaledb_information.chunks \
             WHERE hypertable_schema = 'b14r' AND hypertable_name = 'events' \
               AND range_start <= TIMESTAMPTZ '2024-03-01 12:00:00+00' \
               AND range_end > TIMESTAMPTZ '2024-03-01 12:00:00+00'",
        )
        .await;
    sqlx::query("CALL convert_to_columnstore($1::regclass)")
        .bind(&mar01_chunk)
        .execute(&db.pool)
        .await
        .expect("compress 2024-03-01 chunk");
    // Reconcile consumers after compression so baselines capture clean current topology.
    for st in ["b14r.cons_a", "b14r.cons_b", "b14r.cons_missing"] {
        db.refresh_st(st).await;
    }

    // Install consumer-specific baselines: A at 2024-03-03, B at 2024-03-04 (R01, R05).
    // cons_missing intentionally has NO baseline (R02).
    let cut_mar03 = Bound::Timestamptz(8828 * DAY_US);
    let cut_mar04 = Bound::Timestamptz(8829 * DAY_US);
    let base_a_res = set_baseline(&db, a_id, cut_mar03).await;
    assert!(base_a_res.starts_with("baseline "), "base_a={base_a_res}");
    let base_b_res = set_baseline(&db, b_id, cut_mar04).await;
    assert!(base_b_res.starts_with("baseline "), "base_b={base_b_res}");

    // R04 & R05: Advance A only with a new row so B retains pending committed CDC at a different frontier.
    // Re-capture A's baseline after advancing so R03 produces exact ExpiredRangeRemains (not ContradictoryMetadata from added chunk).
    db.execute("INSERT INTO b14r.events VALUES (6, '2024-03-05 01:00:00+00', 50.00)")
        .await;
    let advance_a = reconcile_hook(&db, a_id).await;
    assert_eq!(advance_a["action"], "DIFFERENTIAL", "advance_a={advance_a}");
    let base_a_res = set_baseline(&db, a_id, cut_mar03).await;
    assert!(base_a_res.starts_with("baseline "), "base_a={base_a_res}");
    let pending_before = e2e::timescaledb::pending_buffer_rows(&db, "b14r.events").await;
    assert!(pending_before > 0, "expected pending committed CDC for B");

    let base_a_before = baseline_of(&db, a_id).await.expect("baseline A exists");
    let base_b_before = baseline_of(&db, b_id).await.expect("baseline B exists");
    assert!(
        baseline_of(&db, missing_id).await.is_none(),
        "R02: missing baseline must be absent"
    );
    let frontier_a_before = stream_state(&db, "b14r.cons_a").await.2;
    let frontier_b_before = stream_state(&db, "b14r.cons_b").await.2;
    assert_ne!(
        frontier_a_before, frontier_b_before,
        "R05: consumer frontiers must differ before restart"
    );
    let refresh_id_missing_before = latest_refresh_id(&db, missing_id).await;

    // R08: Aborted reconciliation (savepoint rollback) after dropping 2024-03-01 chunk?
    // First test rollback of a trial reconciliation with no committed state change.
    {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("SAVEPOINT r08_sp")
            .execute(&mut *tx)
            .await
            .unwrap();
        let _ =
            sqlx::query_scalar::<_, Value>("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
                .bind(a_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        sqlx::query("ROLLBACK TO SAVEPOINT r08_sp")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    assert_eq!(baseline_of(&db, a_id).await.unwrap(), base_a_before);

    // R07: Transient historical chunk created and dropped while scheduler is paused.
    db.execute("INSERT INTO b14r.events VALUES (99, '2020-01-01 01:00:00+00', 999.00)")
        .await;
    db.execute(
        "SELECT drop_chunks('b14r.events', older_than => TIMESTAMPTZ '2021-01-01 00:00:00+00')",
    )
    .await;

    // R06: Real source chunk removal (2024-03-01) before restart, leaving 2024-03-02 present
    // so B (cutoff 2024-03-04) and A (cutoff 2024-03-03) experience ExpiredRangeRemains (R03).
    db.execute(
        "SELECT drop_chunks('b14r.events', older_than => TIMESTAMPTZ '2024-03-02 00:00:00+00')",
    )
    .await;

    // Record exact independent oracles pre-restart (source already reflects drop).
    let oracle_a = json_rows(
        &db,
        &format!(
            "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket), '[]'::jsonb) FROM ({agg_q}) r"
        ),
    )
    .await;
    let oracle_b_mar03 = json_rows(
        &db,
        "SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.bucket), '[]'::jsonb) FROM (\
         SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                count(*) AS cnt, count(v) AS cnt_v, sum(v) AS sum_v, avg(v) AS avg_v, \
                min(v) AS min_v, max(v) AS max_v \
         FROM b14r.events WHERE ts >= TIMESTAMPTZ '2024-03-03 00:00:00+00' GROUP BY 1) r",
    )
    .await;
    assert_ne!(
        oracle_a, oracle_b_mar03,
        "ExpiredRangeRemains counterexample must distinguish Oracle A from Oracle B"
    );

    // ── Real PostgreSQL restart (same container & durable data directory) ──
    restart_container(&mut db).await;

    // Verify durable state immediately after restart (R01, R02, R04, R05, R08).
    assert_eq!(
        db.query_scalar::<String>(
            "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
        )
        .await,
        ts_version
    );
    assert_eq!(
        baseline_of(&db, a_id).await.unwrap(),
        base_a_before,
        "R01/R08: baseline A must survive restart identically"
    );
    assert_eq!(
        baseline_of(&db, b_id).await.unwrap(),
        base_b_before,
        "R01/R05: baseline B must survive restart identically"
    );
    assert!(
        baseline_of(&db, missing_id).await.is_none(),
        "R02: missing baseline must remain absent after restart"
    );
    assert_eq!(
        stream_state(&db, "b14r.cons_a").await.2,
        frontier_a_before,
        "R05: frontier A must survive restart"
    );
    assert_eq!(
        stream_state(&db, "b14r.cons_b").await.2,
        frontier_b_before,
        "R05: frontier B must survive restart"
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "b14r.events").await >= pending_before,
        "R04: pending committed CDC must survive restart"
    );

    // Scheduler resumption (R07): restart cleared shared-memory pause; cons_missing (1s schedule)
    // must be picked up autonomously by the scheduler and run protected recovery with zero ghost rows.
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "scheduler must restart after PostgreSQL restart"
    );
    assert!(
        db.wait_for_condition(
            "scheduler recovers cons_missing after restart with transient chunk removed",
            &format!(
                "SELECT EXISTS (\
                    SELECT 1 FROM pgtrickle.pgt_refresh_history \
                    WHERE pgt_id = {missing_id} \
                      AND refresh_id > {refresh_id_missing_before} \
                      AND initiated_by = 'SCHEDULER' \
                      AND status = 'COMPLETED' \
                      AND action IN ('REINITIALIZE', 'FULL')\
                )"
            ),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(100),
        )
        .await,
        "R07: scheduler must autonomously execute protected recovery for cons_missing"
    );
    assert_eq!(
        st_rows_by_bucket(&db, "b14r.cons_missing").await,
        oracle_a,
        "R07/R10: cons_missing must match live source with zero ghost rows after scheduler recovery"
    );
    assert!(
        baseline_of(&db, missing_id).await.is_none(),
        "R02: ordinary scheduler recovery must not fabricate a retention baseline"
    );

    // R03/R06: Reconcile consumer A (cutoff 2024-03-03, surviving 2024-03-02 => ExpiredRangeRemains).
    let res_a = reconcile_hook(&db, a_id).await;
    assert_eq!(
        res_a["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "R03: consumer A must reject retention certification: {res_a}"
    );
    assert!(
        res_a["trim_reconciliation"]["group_proof"]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("ExpiredRangeRemains"),
        "R03: expected ExpiredRangeRemains: {res_a}"
    );
    assert_eq!(
        st_rows_by_bucket(&db, "b14r.cons_a").await,
        oracle_a,
        "R06: consumer A must match Oracle A after protected recovery"
    );
    assert_eq!(
        baseline_of(&db, a_id).await.unwrap(),
        base_a_before,
        "R03: baseline A must NOT be promoted on ExpiredRangeRemains"
    );
    // Peer B baseline must remain untouched while A recovers (R05).
    assert_eq!(baseline_of(&db, b_id).await.unwrap(), base_b_before);

    // Reconcile peer B: also matches Oracle A, rejects certification, baseline B unchanged.
    let res_b = reconcile_hook(&db, b_id).await;
    assert_eq!(
        res_b["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "R05: consumer B must reject retention certification: {res_b}"
    );
    assert_eq!(st_rows_by_bucket(&db, "b14r.cons_b").await, oracle_a);
    assert_eq!(baseline_of(&db, b_id).await.unwrap(), base_b_before);

    // R11: Downstream stream table propagates committed upstream reconstruction accurately.
    db.refresh_st("b14r.downstream").await;
    e2e::timescaledb::assert_matches_query(&db, "b14r.downstream", downstream_q).await;
    let _ = ds_id;

    // R12: Subsequent healthy differential maintenance resumes cleanly.
    db.execute("INSERT INTO b14r.events VALUES (7, '2024-03-06 01:00:00+00', 60.00)")
        .await;
    let diff_a = reconcile_hook(&db, a_id).await;
    assert_eq!(
        diff_a["action"], "DIFFERENTIAL",
        "R12: differential maintenance must resume for A: {diff_a}"
    );
    let diff_b = reconcile_hook(&db, b_id).await;
    assert_eq!(
        diff_b["action"], "DIFFERENTIAL",
        "R12: differential maintenance must resume for B: {diff_b}"
    );
    e2e::timescaledb::assert_matches_query(&db, "b14r.cons_a", agg_q).await;
    e2e::timescaledb::assert_matches_query(&db, "b14r.cons_b", agg_q).await;
    db.refresh_st("b14r.downstream").await;
    e2e::timescaledb::assert_matches_query(&db, "b14r.downstream", downstream_q).await;

    let witnesses = json!([
        "R01-healthy-baseline",
        "R02-missing-baseline",
        "R03-stale-baseline-expired-remains",
        "R04-pending-cdc",
        "R05-divergent-consumers",
        "R06-source-removal-before-restart",
        "R07-transient-chunk-scheduler-resume",
        "R08-aborted-reconciliation-before-restart",
        "R09-compressed-source-restart",
        "R10-persisted-time-bucket-sql",
        "R11-downstream-propagation",
        "R12-post-restart-differential",
    ]);
    println!(
        "B1.4-RESTART-RESULT ts={ts_version} witnesses={} status=passed",
        witnesses.as_array().unwrap().len()
    );
}

/// Stage B1.4 O3: Retention-specific logical backup and OID-shifted restore qualification (B01-B14).
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_b14_logical_backup_restore() {
    use b14_helpers::*;
    use pg_trickle::dvm::retention::RetentionBound as Bound;
    use std::process::Command;

    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    let ts_version = e2e::timescaledb::setup(&db).await;
    e2e::disable_scheduler(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA b14b",
        "CREATE TABLE b14b.events (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v NUMERIC(12,2))",
        "SELECT create_hypertable('b14b.events', by_range('ts', INTERVAL '1 day'))",
        "ALTER TABLE b14b.events SET (timescaledb.enable_columnstore, timescaledb.orderby = 'ts, id')",
        "INSERT INTO b14b.events VALUES \
            (1, '2024-03-01 01:00:00+00', 10.00),\
            (2, '2024-03-02 01:00:00+00', 20.00),\
            (3, '2024-03-03 01:00:00+00', 30.00),\
            (4, '2024-03-04 01:00:00+00', 40.00)",
    ])
    .await;

    let agg_q = "SELECT time_bucket(interval '1 day', ts) AS bucket, \
                        count(*) AS cnt, count(v) AS cnt_v, \
                        sum(v) AS sum_v, avg(v) AS avg_v, \
                        min(v) AS min_v, max(v) AS max_v \
                 FROM b14b.events GROUP BY 1";
    let downstream_q = "SELECT bucket, cnt, sum_v FROM b14b.cons_a";

    // B10: Create cons_a under a non-default search_path to exercise persisted SQL identity resolution.
    {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_catalog.set_config('search_path', 'pg_catalog, public', true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT pgtrickle.create_stream_table($1, $2, $3, $4)")
            .bind("b14b.cons_a")
            .bind(agg_q)
            .bind("1h")
            .bind("DIFFERENTIAL")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    db.create_st("b14b.cons_b", agg_q, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("b14b.cons_missing", agg_q, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("b14b.downstream", downstream_q, "1h", "DIFFERENTIAL")
        .await;

    // B09: Compress 2024-03-01 chunk before backup.
    let mar01_chunk: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name) \
             FROM timescaledb_information.chunks \
             WHERE hypertable_schema = 'b14b' AND hypertable_name = 'events' \
               AND range_start <= TIMESTAMPTZ '2024-03-01 12:00:00+00' \
               AND range_end > TIMESTAMPTZ '2024-03-01 12:00:00+00'",
        )
        .await;
    sqlx::query("CALL convert_to_columnstore($1::regclass)")
        .bind(&mar01_chunk)
        .execute(&db.pool)
        .await
        .expect("compress 2024-03-01 chunk before backup");
    for st in ["b14b.cons_a", "b14b.cons_b", "b14b.cons_missing"] {
        db.refresh_st(st).await;
    }

    let a_id = st_id(&db, "b14b", "cons_a").await;
    let b_id = st_id(&db, "b14b", "cons_b").await;
    let missing_id = st_id(&db, "b14b", "cons_missing").await;
    let cut_mar03 = Bound::Timestamptz(8828 * DAY_US);
    let cut_mar04 = Bound::Timestamptz(8829 * DAY_US);
    assert!(
        set_baseline(&db, a_id, cut_mar03)
            .await
            .starts_with("baseline ")
    );
    assert!(
        set_baseline(&db, b_id, cut_mar04)
            .await
            .starts_with("baseline ")
    );
    assert!(baseline_of(&db, missing_id).await.is_none());

    // B07/B08: Advance cons_a only so cons_b has pending committed CDC at backup time.
    db.execute("INSERT INTO b14b.events VALUES (5, '2024-03-05 01:00:00+00', 50.00)")
        .await;
    db.refresh_st("b14b.cons_a").await;
    let source_oid_before = db.table_oid("b14b.events").await as i64;
    let chunk_oids_before: Vec<i64> = sqlx::query_scalar(
        "SELECT c.oid::bigint FROM timescaledb_information.chunks ic \
         JOIN pg_class c ON c.relname = ic.chunk_name \
         JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = ic.chunk_schema \
         WHERE ic.hypertable_schema = 'b14b' AND ic.hypertable_name = 'events' \
         ORDER BY ic.range_start",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let base_a_before = baseline_of(&db, a_id).await.expect("baseline A at backup");
    let container_id = db.container_id().to_owned();
    let source_db: String = db.query_scalar("SELECT current_database()").await;

    // ── Take logical backup ──
    let dump = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_dump",
            "-U",
            "postgres",
            "-d",
            &source_db,
            "-Fc",
            "-f",
            "/tmp/b14-retention.backup",
        ])
        .output()
        .expect("pg_dump");
    assert!(
        dump.status.success(),
        "pg_dump failed: {}",
        String::from_utf8_lossy(&dump.stderr)
    );

    // Create target DB and perform supported TimescaleDB restore with pg_trickle disabled.
    let create_db = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-c",
            "CREATE DATABASE b14_restore",
        ])
        .output()
        .expect("CREATE DATABASE b14_restore");
    assert!(
        create_db.status.success(),
        "CREATE DATABASE failed: {}",
        String::from_utf8_lossy(&create_db.stderr)
    );

    db.execute("ALTER SYSTEM SET shared_preload_libraries = 'timescaledb'")
        .await;
    restart_container(&mut db).await;

    let disable_pgt = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-c",
            "ALTER DATABASE b14_restore SET pg_trickle.enabled = off",
        ])
        .output()
        .expect("disable pg_trickle on restore db");
    assert!(disable_pgt.status.success());

    // Shift OIDs in the destination DB before restore (B02, B03).
    let pre_restore = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "b14_restore",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "CREATE TABLE public.b14_oid_filler_1 (id bigint); \
             CREATE TABLE public.b14_oid_filler_2 (id bigint); \
             CREATE TABLE public.b14_oid_filler_3 (id bigint); \
             CREATE EXTENSION IF NOT EXISTS timescaledb; \
             SELECT timescaledb_pre_restore();",
        ])
        .output()
        .expect("timescaledb_pre_restore");
    assert!(
        pre_restore.status.success(),
        "pre_restore failed: {}",
        String::from_utf8_lossy(&pre_restore.stderr)
    );

    let restore = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_restore",
            "-U",
            "postgres",
            "-d",
            "b14_restore",
            "--exit-on-error",
            "/tmp/b14-retention.backup",
        ])
        .output()
        .expect("pg_restore");
    assert!(
        restore.status.success(),
        "pg_restore failed: {}",
        String::from_utf8_lossy(&restore.stderr)
    );

    let post_restore = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "b14_restore",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "SELECT timescaledb_post_restore();",
        ])
        .output()
        .expect("timescaledb_post_restore");
    assert!(
        post_restore.status.success(),
        "post_restore failed: {}",
        String::from_utf8_lossy(&post_restore.stderr)
    );

    // Re-enable pg_trickle shared_preload_libraries and connect to b14_restore.
    db.execute("ALTER SYSTEM RESET shared_preload_libraries")
        .await;
    restart_container(&mut db).await;

    let restored_options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .database("b14_restore");
    let rpool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .connect_with(restored_options)
        .await
        .expect("connect to b14_restore");
    db.pool = rpool;
    let rdb = &db;

    // Supported logical restore quarantine: validate_recovery() MUST detect clone identity.
    let recovery_report: String = rdb
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        recovery_report.contains("CDC_CLONE_DETECTED")
            && recovery_report.contains("OPERATOR_INTERVENTION_REQUIRED"),
        "restored capture must remain quarantined until explicit adoption: {recovery_report}"
    );
    // Explicitly adopt restored capture instance: cloned frontiers are invalidated (NULL)
    // and consumers are suspended with needs_reinit=true.
    rdb.execute("SELECT pgtrickle.recover_capture_instance()")
        .await;
    let invalidated: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE frontier IS NULL), \
                count(*) FILTER (WHERE status = 'SUSPENDED' AND needs_reinit) \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'b14b'",
    )
    .fetch_one(&rdb.pool)
    .await
    .unwrap();
    assert_eq!(
        invalidated,
        (4, 4),
        "B07/B08: cloned frontiers must be invalidated before protected recovery"
    );

    // B10: Verify persisted time_bucket SQL and search_path survive restore.
    let restored_ddl: String = rdb
        .query_scalar("SELECT pgtrickle.export_definition('b14b.cons_a')")
        .await;
    assert!(
        restored_ddl.contains("time_bucket"),
        "B10: exported definition must retain time_bucket SQL: {restored_ddl}"
    );
    let persisted_sp: String = rdb
        .query_scalar(
            "SELECT defining_search_path FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'b14b' AND pgt_name = 'cons_a'",
        )
        .await;
    assert!(
        persisted_sp.split(',').any(|s| s.trim() == "public"),
        "B10: defining_search_path must preserve public: {persisted_sp}"
    );

    // Re-adopt / rebuild capture objects after logical restore.
    rdb.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;

    // B02, B03: Verify relation & chunk OIDs actually shifted in b14_restore.
    let source_oid_after: i64 = rdb
        .query_scalar("SELECT 'b14b.events'::regclass::oid::bigint")
        .await;
    assert_ne!(
        source_oid_after, source_oid_before,
        "B02: restored hypertable OID must have shifted"
    );
    let chunk_oids_after: Vec<i64> = sqlx::query_scalar(
        "SELECT c.oid::bigint FROM timescaledb_information.chunks ic \
         JOIN pg_class c ON c.relname = ic.chunk_name \
         JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = ic.chunk_schema \
         WHERE ic.hypertable_schema = 'b14b' AND ic.hypertable_name = 'events' \
         ORDER BY ic.range_start",
    )
    .fetch_all(&rdb.pool)
    .await
    .unwrap();
    assert_eq!(chunk_oids_after.len(), chunk_oids_before.len());
    assert_ne!(
        chunk_oids_after, chunk_oids_before,
        "B03: restored chunk OIDs must have shifted"
    );

    // B01, B04: Verify restored baseline metadata copied by pg_dump still references old source_oid
    // and missing legacy metadata remains NULL.
    let ra_id = st_id(rdb, "b14b", "cons_a").await;
    let rm_id = st_id(rdb, "b14b", "cons_missing").await;
    let restored_base_a = baseline_of(rdb, ra_id)
        .await
        .expect("B01: baseline A copied by pg_dump");
    assert_eq!(restored_base_a, base_a_before);
    assert!(
        baseline_of(rdb, rm_id).await.is_none(),
        "B04: missing legacy metadata must remain NULL after restore"
    );

    // B02, B05: Attempting reconciliation on restored pre-OID-remap catalog MUST fail closed.
    let stale_err = try_reconcile_hook(rdb, ra_id)
        .await
        .expect_err("B02/B05: stale restored source_relid must fail closed");
    assert!(
        stale_err.to_string().contains("disappeared")
            || stale_err
                .to_string()
                .contains("hypertable TRIM source or grouping query changed"),
        "unexpected B02/B05 error: {stale_err}"
    );
    assert_eq!(
        baseline_of(rdb, ra_id).await.unwrap(),
        base_a_before,
        "failed restore identity check must not mutate baseline"
    );

    // Recreate stream tables from persisted SQL against the live OID-shifted restored hypertable
    // (the supported logical-restore recovery contract).
    rdb.execute("SELECT pgtrickle.drop_stream_table('b14b.downstream')")
        .await;
    for st in ["b14b.cons_a", "b14b.cons_b", "b14b.cons_missing"] {
        rdb.execute(&format!("SELECT pgtrickle.drop_stream_table('{st}')"))
            .await;
    }
    rdb.create_st("b14b.cons_a", agg_q, "1h", "DIFFERENTIAL")
        .await;
    rdb.create_st("b14b.cons_b", agg_q, "1h", "DIFFERENTIAL")
        .await;
    rdb.create_st("b14b.cons_missing", agg_q, "1h", "DIFFERENTIAL")
        .await;
    rdb.create_st("b14b.downstream", downstream_q, "1h", "DIFFERENTIAL")
        .await;

    let ra_id = st_id(rdb, "b14b", "cons_a").await;
    let rb_id = st_id(rdb, "b14b", "cons_b").await;
    let rm_id = st_id(rdb, "b14b", "cons_missing").await;

    // B04: Freshly recreated consumers start with unknown (NULL) retention baseline.
    assert!(baseline_of(rdb, ra_id).await.is_none());
    assert!(baseline_of(rdb, rm_id).await.is_none());

    // B09/B10: Verify compressed chunk survived restore and missing-baseline consumer matches Oracle A.
    let compressed_chunks_after: i64 = rdb
        .query_scalar(
            "SELECT count(*) FILTER (WHERE is_compressed) \
             FROM timescaledb_information.chunks \
             WHERE hypertable_schema = 'b14b' AND hypertable_name = 'events'",
        )
        .await;
    assert!(
        compressed_chunks_after > 0,
        "B09: compressed chunk must remain compressed after restore"
    );
    let rm_res = reconcile_hook(rdb, rm_id).await;
    assert!(
        rm_res["trim_reconciliation"].is_null(),
        "B04: missing baseline must not fabricate certification: {rm_res}"
    );
    e2e::timescaledb::assert_matches_query(rdb, "b14b.cons_missing", agg_q).await;

    // B02 (copied stale source_oid) & B06 (stale query_hash) on live source_relid both fail closed.
    assert!(
        set_baseline(rdb, rb_id, cut_mar04)
            .await
            .starts_with("baseline ")
    );
    let valid_b = baseline_of(rdb, rb_id).await.unwrap();
    rdb.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = jsonb_set(column_snapshot, '{{hypertable_trim_baseline,source_oid}}', to_jsonb({source_oid_before}::bigint)) \
         WHERE pgt_id = {rb_id}"
    ))
    .await;
    rdb.execute(
        "SELECT drop_chunks('b14b.events', older_than => TIMESTAMPTZ '2024-03-02 00:00:00+00')",
    )
    .await;
    let oid_err = try_reconcile_hook(rdb, rb_id)
        .await
        .expect_err("B02: stale copied source_oid must fail closed during protected recovery");
    assert!(
        oid_err
            .to_string()
            .contains("hypertable TRIM source or grouping query changed"),
        "unexpected B02 error: {oid_err}"
    );
    rdb.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = jsonb_set(jsonb_set(column_snapshot, '{{hypertable_trim_baseline}}', $j${valid_b}$j$::jsonb), '{{hypertable_trim_baseline,query_hash}}', '0'::jsonb) \
         WHERE pgt_id = {rb_id}"
    ))
    .await;
    let qhash_err = try_reconcile_hook(rdb, rb_id)
        .await
        .expect_err("B06: stale query_hash must fail closed after restore");
    assert!(
        qhash_err
            .to_string()
            .contains("hypertable TRIM source or grouping query changed"),
        "unexpected B06 error: {qhash_err}"
    );

    // Clear stale metadata on B and recover cleanly (B01, B12, B13, B14).
    rdb.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = column_snapshot - 'hypertable_trim_baseline' \
         WHERE pgt_id = {rb_id}"
    ))
    .await;
    rdb.execute("INSERT INTO b14b.events VALUES (9, '2024-02-28 01:00:00+00', 5.00)")
        .await;
    rdb.refresh_st("b14b.cons_a").await;
    rdb.refresh_st("b14b.cons_b").await;
    assert!(
        set_baseline(rdb, ra_id, cut_mar03)
            .await
            .starts_with("baseline ")
    );
    assert!(
        set_baseline(rdb, rb_id, cut_mar04)
            .await
            .starts_with("baseline ")
    );

    // B12: Drop 2024-02-28 only so 2024-03-02 remains (ExpiredRangeRemains for both A and B).
    rdb.execute(
        "SELECT drop_chunks('b14b.events', older_than => TIMESTAMPTZ '2024-03-01 00:00:00+00')",
    )
    .await;
    let post_restore_a = reconcile_hook(&rdb, ra_id).await;
    assert_eq!(
        post_restore_a["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "B12: surviving expired range must not certify: {post_restore_a}"
    );
    e2e::timescaledb::assert_matches_query(&rdb, "b14b.cons_a", agg_q).await;

    // B11: Downstream propagation after restore recovery.
    rdb.refresh_st("b14b.downstream").await;
    e2e::timescaledb::assert_matches_query(&rdb, "b14b.downstream", downstream_q).await;

    // B13/B14: Late data + subsequent healthy differential maintenance.
    rdb.execute("INSERT INTO b14b.events VALUES (6, '2024-03-06 01:00:00+00', 60.00)")
        .await;
    let diff_a = reconcile_hook(&rdb, ra_id).await;
    assert_eq!(diff_a["action"], "DIFFERENTIAL", "B14: {diff_a}");
    e2e::timescaledb::assert_matches_query(&rdb, "b14b.cons_a", agg_q).await;
    rdb.refresh_st("b14b.downstream").await;
    e2e::timescaledb::assert_matches_query(&rdb, "b14b.downstream", downstream_q).await;

    println!(
        "B1.4-RESTORE-RESULT ts={ts_version} oid_before={source_oid_before} oid_after={source_oid_after} status=passed"
    );
}

/// Stage B1.4 O4/O7: Legacy/malformed metadata compatibility and operational failure boundaries.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires a separate TimescaleDB test-hook build"]
#[tokio::test]
async fn test_timescaledb_b14_metadata_and_failures() {
    use b14_helpers::*;
    use pg_trickle::dvm::retention::RetentionBound as Bound;

    let db = E2eDb::new().await.with_extension().await;
    let ts_version = e2e::timescaledb::setup(&db).await;
    e2e::disable_scheduler(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA b14m",
        "CREATE TABLE b14m.events (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v NUMERIC(12,2))",
        "SELECT create_hypertable('b14m.events', by_range('ts', INTERVAL '1 day'))",
        "INSERT INTO b14m.events VALUES \
            (1, '2024-03-01 01:00:00+00', 10.00),\
            (2, '2024-03-02 01:00:00+00', 20.00),\
            (3, '2024-03-03 01:00:00+00', 30.00)",
    ])
    .await;

    let agg_q = "SELECT public.time_bucket(interval '1 day', ts) AS bucket, \
                        count(*) AS cnt, count(v) AS cnt_v, \
                        sum(v) AS sum_v, avg(v) AS avg_v, \
                        min(v) AS min_v, max(v) AS max_v \
                 FROM b14m.events GROUP BY 1";
    db.create_st("b14m.cons_a", agg_q, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("b14m.cons_b", agg_q, "1h", "DIFFERENTIAL")
        .await;
    let a_id = st_id(&db, "b14m", "cons_a").await;
    let _b_id = st_id(&db, "b14m", "cons_b").await;

    let raw_q = "SELECT ts, count(*) AS cnt FROM b14m.events GROUP BY ts";
    db.create_st("b14m.raw_guard", raw_q, "1h", "DIFFERENTIAL")
        .await;
    assert_public_retention_disabled(&db, "b14m.raw_guard").await;

    // M-ABSENT: absent baseline returns NULL and does not emit certification.
    assert!(baseline_of(&db, a_id).await.is_none());
    let cut_mar03 = Bound::Timestamptz(8828 * DAY_US);
    assert!(
        set_baseline(&db, a_id, cut_mar03)
            .await
            .starts_with("baseline ")
    );
    let valid_base = baseline_of(&db, a_id).await.unwrap();

    // F09: Leave pending CDC for peer B throughout failure tests on A.
    db.execute("INSERT INTO b14m.events VALUES (4, '2024-03-04 01:00:00+00', 40.00)")
        .await;
    let pending_before = e2e::timescaledb::pending_buffer_rows(&db, "b14m.events").await;
    assert!(pending_before > 0);
    let b_frontier_before = stream_state(&db, "b14m.cons_b").await.2;

    // Force protected recovery via chunk drop so every metadata failure is exercised.
    db.execute(
        "SELECT drop_chunks('b14m.events', older_than => TIMESTAMPTZ '2024-03-02 00:00:00+00')",
    )
    .await;

    // M-MALFORMED / F05: Corrupt baseline JSON fails closed without advancing peer B.
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = jsonb_set(column_snapshot, '{{hypertable_trim_baseline}}', '{{\"bad\":true}}'::jsonb) \
         WHERE pgt_id = {a_id}"
    ))
    .await;
    let mal_err = try_reconcile_hook(&db, a_id)
        .await
        .expect_err("M-MALFORMED must fail closed");
    assert!(
        mal_err
            .to_string()
            .contains("invalid hypertable TRIM baseline"),
        "unexpected malformed error: {mal_err}"
    );
    assert_eq!(stream_state(&db, "b14m.cons_b").await.2, b_frontier_before);

    // M-MISSING-MEMBERS: Missing members array fails closed.
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = jsonb_set(column_snapshot, '{{hypertable_trim_baseline}}', $j${valid_base}$j$::jsonb - 'members') \
         WHERE pgt_id = {a_id}"
    ))
    .await;
    let mm_err = try_reconcile_hook(&db, a_id)
        .await
        .expect_err("M-MISSING-MEMBERS must fail closed");
    assert!(
        mm_err
            .to_string()
            .contains("invalid hypertable TRIM baseline"),
        "unexpected missing-members error: {mm_err}"
    );

    // M-OLD-SRC / F03: Stale source_oid fails closed.
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = jsonb_set(jsonb_set(column_snapshot, '{{hypertable_trim_baseline}}', $j${valid_base}$j$::jsonb), '{{hypertable_trim_baseline,source_oid}}', '1'::jsonb) \
         WHERE pgt_id = {a_id}"
    ))
    .await;
    let src_err = try_reconcile_hook(&db, a_id)
        .await
        .expect_err("M-OLD-SRC must fail closed");
    assert!(
        src_err
            .to_string()
            .contains("hypertable TRIM source or grouping query changed"),
        "unexpected old-source error: {src_err}"
    );

    // M-OLD-DIM: Stale dimension_id rejects certification without promoting baseline.
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = jsonb_set(jsonb_set(column_snapshot, '{{hypertable_trim_baseline}}', $j${valid_base}$j$::jsonb), '{{hypertable_trim_baseline,dimension_id}}', '999999'::jsonb) \
         WHERE pgt_id = {a_id}"
    ))
    .await;
    let dim_res = reconcile_hook(&db, a_id).await;
    assert_eq!(
        dim_res["trim_reconciliation"]["group_proof"]["status"], "incomplete",
        "M-OLD-DIM must reject certification: {dim_res}"
    );
    assert_ne!(
        baseline_of(&db, a_id).await.unwrap()["dimension_id"],
        valid_base["dimension_id"],
        "M-OLD-DIM must not promote baseline"
    );

    // F09: Verify peer B still owns its pending CDC and frontier untouched.
    assert_eq!(stream_state(&db, "b14m.cons_b").await.2, b_frontier_before);
    assert!(e2e::timescaledb::pending_buffer_rows(&db, "b14m.events").await >= pending_before);

    // F08: Clear bad metadata, recover cleanly, and re-establish baseline.
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies \
         SET column_snapshot = column_snapshot - 'hypertable_trim_baseline' \
         WHERE pgt_id = {a_id}"
    ))
    .await;
    db.refresh_st("b14m.cons_a").await;
    e2e::timescaledb::assert_matches_query(&db, "b14m.cons_a", agg_q).await;
    assert!(
        set_baseline(&db, a_id, cut_mar03)
            .await
            .starts_with("baseline ")
    );

    // F10: Subsequent healthy differential maintenance resumes.
    db.execute("INSERT INTO b14m.events VALUES (5, '2024-03-05 01:00:00+00', 50.00)")
        .await;
    let diff_a = reconcile_hook(&db, a_id).await;
    assert_eq!(diff_a["action"], "DIFFERENTIAL", "F10: {diff_a}");
    e2e::timescaledb::assert_matches_query(&db, "b14m.cons_a", agg_q).await;

    println!("B1.4-METADATA-RESULT ts={ts_version} status=passed");
}
