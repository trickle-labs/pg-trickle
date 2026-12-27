//! Installed-extension restart and consumer-frontier recovery coverage for
//! TimescaleDB hypertable sources.

#![cfg(not(feature = "light-e2e"))]

mod e2e;

use e2e::E2eDb;

async fn setup_timescaledb(db: &E2eDb) {
    e2e::timescaledb::setup(db).await;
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
    assert_ne!(fast_frontier_before, slow_frontier_before);

    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart TimescaleDB container with pending CDC");
    assert!(
        restarted.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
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

#[ignore = "requires pg_trickle_e2e_timescaledb image with TimescaleDB and Docker access"]
#[tokio::test]
async fn test_timescaledb_topology_metadata_scales_with_chunks_and_consumers() {
    let db = E2eDb::new_dedicated_instance_with_postgres_args(&[
        "postgres",
        "-c",
        "shared_preload_libraries=timescaledb,pg_trickle,pg_stat_statements",
    ])
    .await
    .with_extension()
    .await;
    setup_timescaledb(&db).await;
    db.execute("CREATE EXTENSION pg_stat_statements").await;
    db.execute("ALTER SYSTEM SET pg_stat_statements.track = 'all'")
        .await;
    db.execute("SELECT pg_reload_conf()").await;

    db.execute("CREATE SCHEMA tscale").await;
    let query = "SELECT id, ts, v FROM tscale.{source}";
    let mut measurements = Vec::new();
    for chunks in [2_i32, 10, 30] {
        let source = format!("h_{chunks}");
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
             SELECT g + 1, timestamptz '2025-01-01 00:00+00' + g * INTERVAL '1 day', g
             FROM generate_series(0, {}) g",
            chunks - 1
        ))
        .await;
        let observed_chunks: i64 = db
            .query_scalar(&format!(
                "SELECT count(*) FROM timescaledb_information.chunks
                 WHERE hypertable_schema = 'tscale' AND hypertable_name = '{source}'"
            ))
            .await;
        assert_eq!(observed_chunks, i64::from(chunks));

        let consumer_count = if chunks == 2 {
            1
        } else if chunks == 10 {
            2
        } else {
            4
        };
        let defining_query = query.replace("{source}", &source);
        let streams: Vec<String> = (1..=consumer_count)
            .map(|consumer| format!("tscale.st_{chunks}_{consumer}"))
            .collect();
        for stream in &streams {
            db.create_st(stream, &defining_query, "1h", "DIFFERENTIAL")
                .await;
            db.assert_st_matches_query(stream, &defining_query).await;
        }

        let mut no_data = Vec::new();
        for stream in &streams {
            db.execute("SELECT pg_stat_statements_reset()").await;
            let started = std::time::Instant::now();
            db.refresh_st(stream).await;
            let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
            assert_eq!(refresh_action(&db, stream).await.0, "NO_DATA");
            let (metadata_calls, metadata_ms): (i64, f64) = sqlx::query_as(
                "SELECT COALESCE(sum(calls), 0)::bigint,
                        COALESCE(sum(total_exec_time), 0)::float8
                 FROM pg_stat_statements
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND (query ILIKE '%pg_inherits%'
                     OR query ILIKE '%timescaledb_information.chunks%'
                     OR query ILIKE '%pg_trigger%'
                     OR query ILIKE '%pg_proc%')",
            )
            .fetch_one(&db.pool)
            .await
            .expect("read no-data topology and capture validation statistics");
            no_data.push(serde_json::json!({
                "stream": stream,
                "duration_ms": duration_ms,
                "matching_filtered_nested_query_calls": metadata_calls,
                "matching_filtered_nested_query_ms": metadata_ms
            }));
        }

        db.execute(&format!(
            "INSERT INTO tscale.{source} VALUES
             ({}, timestamptz '2025-01-01 00:00+00' + {} * INTERVAL '1 day' + INTERVAL '1 hour', 99)",
            chunks + 1,
            chunks - 1
        ))
        .await;
        let peak_buffer_rows =
            e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await;
        let mut differential = Vec::new();
        for stream in &streams {
            db.execute("SELECT pg_stat_statements_reset()").await;
            let started = std::time::Instant::now();
            db.refresh_st(stream).await;
            let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
            assert_eq!(
                refresh_action(&db, stream).await,
                ("DIFFERENTIAL".to_owned(), "COMPLETED".to_owned())
            );
            let (metadata_calls, metadata_ms): (i64, f64) = sqlx::query_as(
                "SELECT COALESCE(sum(calls), 0)::bigint,
                        COALESCE(sum(total_exec_time), 0)::float8
                 FROM pg_stat_statements
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND (query ILIKE '%pg_inherits%'
                     OR query ILIKE '%timescaledb_information.chunks%'
                     OR query ILIKE '%pg_trigger%'
                     OR query ILIKE '%pg_proc%')",
            )
            .fetch_one(&db.pool)
            .await
            .expect("read differential topology and capture validation statistics");
            db.assert_st_matches_query(stream, &defining_query).await;
            differential.push(serde_json::json!({
                "stream": stream,
                "duration_ms": duration_ms,
                "matching_filtered_nested_query_calls": metadata_calls,
                "matching_filtered_nested_query_ms": metadata_ms
            }));
        }
        let final_buffer_rows =
            e2e::timescaledb::pending_buffer_rows(&db, &format!("tscale.{source}")).await;
        measurements.push(serde_json::json!({
            "logical_chunks": chunks,
            "consumers": consumer_count,
            "changed_rows": 1,
            "no_data": no_data,
            "differential": differential,
            "change_buffer_rows_peak": peak_buffer_rows,
            "change_buffer_rows_final": final_buffer_rows
        }));
    }

    let report = serde_json::json!({
        "timescaledb_version": db.query_scalar::<String>("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'").await,
        "postgres_version": db.query_scalar::<String>("SELECT current_setting('server_version')").await,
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
