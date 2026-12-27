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
