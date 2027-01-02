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
    let source_oid = db.table_oid("ts_upgrade.h").await as i64;
    let buffer_tbl = db.change_buffer_table(source_oid).await;
    let legacy_capture_relid_type: Option<String> = db
        .query_scalar(&format!(
            "SELECT (SELECT pg_catalog.format_type(a.atttypid, a.atttypmod) \
             FROM pg_catalog.pg_attribute a \
             WHERE a.attrelid = '{buffer_tbl}'::pg_catalog.regclass \
               AND a.attname = 'capture_relid' AND a.attnum > 0 AND NOT a.attisdropped)"
        ))
        .await;
    assert!(
        legacy_capture_relid_type.is_none(),
        "published v0.110.0 buffer must lack capture_relid before upgrade"
    );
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
    let capture_relid_after_extension_update: Option<String> = db
        .query_scalar(&format!(
            "SELECT (SELECT pg_catalog.format_type(a.atttypid, a.atttypmod) \
             FROM pg_catalog.pg_attribute a \
             WHERE a.attrelid = '{buffer_tbl}'::pg_catalog.regclass \
               AND a.attname = 'capture_relid' AND a.attnum > 0 AND NOT a.attisdropped)"
        ))
        .await;
    assert!(
        capture_relid_after_extension_update.is_none(),
        "extension SQL update must leave legacy capture migration to protected recovery"
    );
    // This committed write is captured by the legacy trigger before first recovery.
    db.execute("INSERT INTO ts_upgrade.h VALUES (6, '2026-03-07 12:00:00+00', 60)")
        .await;
    db.execute("SELECT pgtrickle.resume_all()").await;
    let pending_after_upgrade = e2e::timescaledb::pending_buffer_rows(&db, "ts_upgrade.h").await;
    assert!(
        pending_after_upgrade > pending_before_upgrade,
        "the source write after package upgrade must remain in the legacy buffer"
    );
    let (fast_frontier_after_upgrade, slow_frontier_after_upgrade) = (
        stream_state(&db, "ts_upgrade.fast").await.2,
        stream_state(&db, "ts_upgrade.slow").await.2,
    );
    assert_eq!(fast_frontier_after_upgrade, fast_frontier_before);
    assert_eq!(slow_frontier_after_upgrade, slow_frontier_before);
    let slow_pending_before_fast_recovery =
        e2e::timescaledb::pending_cdc_identities(&db, "ts_upgrade.h", "ts_upgrade.slow").await;
    assert!(
        !slow_pending_before_fast_recovery.is_empty(),
        "the lagging consumer must own concrete committed CDC rows before fast recovery"
    );

    let first_recovery_started = std::time::Instant::now();
    db.refresh_st("ts_upgrade.fast").await;
    let first_recovery_ms = first_recovery_started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        refresh_action(&db, "ts_upgrade.fast").await,
        ("REINITIALIZE".to_owned(), "COMPLETED".to_owned()),
        "the first post-upgrade consumer must use protected recovery"
    );
    let capture_relid_type: Option<String> = db
        .query_scalar(&format!(
            "SELECT (SELECT pg_catalog.format_type(a.atttypid, a.atttypmod) \
             FROM pg_catalog.pg_attribute a \
             WHERE a.attrelid = '{buffer_tbl}'::pg_catalog.regclass \
               AND a.attname = 'capture_relid' AND a.attnum > 0 AND NOT a.attisdropped)"
        ))
        .await;
    assert_eq!(
        capture_relid_type.as_deref(),
        Some("oid"),
        "protected recovery must migrate the legacy buffer to oid provenance"
    );
    let null_legacy_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buffer_tbl} \
             WHERE action IN ('I', 'D') AND capture_relid IS NULL"
        ))
        .await;
    assert!(
        null_legacy_rows > 0,
        "historical legacy rows must retain NULL capture provenance"
    );
    let marker_rows: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM {buffer_tbl} \
             WHERE action = 'T' AND capture_relid = {source_oid}::oid"
        ))
        .await;
    assert!(
        marker_rows > 0,
        "protected recovery must record a relevant discontinuity marker"
    );
    let slow_frontier_after_fast_recovery = stream_state(&db, "ts_upgrade.slow").await.2;
    assert_eq!(
        slow_frontier_after_fast_recovery, slow_frontier_before,
        "fast consumer recovery must not advance its lagging peer frontier"
    );
    let slow_pending_after_fast_recovery =
        e2e::timescaledb::pending_cdc_identities(&db, "ts_upgrade.h", "ts_upgrade.slow").await;
    assert_eq!(
        slow_pending_after_fast_recovery, slow_pending_before_fast_recovery,
        "fast recovery must preserve every CDC identity still owned by the slow consumer"
    );
    db.assert_st_matches_query("ts_upgrade.fast", query).await;

    db.refresh_st("ts_upgrade.slow").await;
    assert_eq!(
        refresh_action(&db, "ts_upgrade.slow").await,
        ("REINITIALIZE".to_owned(), "COMPLETED".to_owned()),
        "the lagging consumer must recover independently from the marker"
    );
    let (status, needs_reinit, _) = stream_state(&db, "ts_upgrade.slow").await;
    assert_eq!(status, "ACTIVE");
    assert!(!needs_reinit);
    db.assert_st_matches_query("ts_upgrade.slow", rows_query)
        .await;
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

    let no_data_started = std::time::Instant::now();
    db.refresh_st("ts_upgrade.fast").await;
    let no_data_ms = no_data_started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        refresh_action(&db, "ts_upgrade.fast").await,
        ("NO_DATA".to_owned(), "COMPLETED".to_owned()),
        "healthy capture must not repeat protected recovery without source changes"
    );
    eprintln!(
        "LEGACY_PG110_UPGRADE_TIMING stage=post_recovery first_recovery_ms={first_recovery_ms:.3} no_data_ms={no_data_ms:.3}"
    );

    db.execute("INSERT INTO ts_upgrade.h VALUES (7, '2026-03-07 13:00:00+00', 70)")
        .await;
    for (stream, defining_query) in [("ts_upgrade.fast", query), ("ts_upgrade.slow", rows_query)] {
        let differential_started = std::time::Instant::now();
        db.refresh_st(stream).await;
        let differential_ms = differential_started.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(
            refresh_action(&db, stream).await,
            ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
        );
        db.assert_st_matches_query(stream, defining_query).await;
        eprintln!(
            "LEGACY_PG110_UPGRADE_TIMING stage=differential_ms consumer={stream} elapsed_ms={differential_ms:.3}"
        );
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
