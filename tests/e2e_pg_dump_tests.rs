mod e2e;
#[allow(dead_code)]
#[path = "conformance/reference_clients.rs"]
mod reference_clients;
use e2e::E2eDb;
use std::process::Command;

#[cfg(not(feature = "light-e2e"))]
async fn assert_no_pg_trickle_workers(db: &E2eDb) {
    let count: i64 = db
        .query_scalar("SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'pg_trickle%'")
        .await;
    assert_eq!(count, 0, "restore server must not run pg_trickle workers");
}

fn dump_sql(db: &E2eDb) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_pg_trickle_dump"))
        .args(["--dsn", db.connection_string()])
        .output()
        .expect("run pg_trickle_dump");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("UTF-8 dump")
}

#[tokio::test]
async fn test_dump_restores_cdc_append_only_and_pooler_settings() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE events (id int PRIMARY KEY)").await;
    db.execute(
        "SELECT pgtrickle.create_stream_table('event_stream', 'SELECT id FROM events', \
         '1h', 'DIFFERENTIAL', cdc_mode => 'trigger', append_only => true, \
         pooler_compatibility_mode => true)",
    )
    .await;

    let sql = dump_sql(&db).replace("event_stream", "event_copy");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&db.pool)
        .await
        .expect("replay CLI export");

    let restored: bool = db
        .query_scalar(
            "SELECT requested_cdc_mode IS NOT DISTINCT FROM 'trigger' \
             AND is_append_only AND pooler_compatibility_mode \
             FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'public' AND pgt_name = 'event_copy'",
        )
        .await;
    assert!(restored);
}

#[tokio::test]
async fn test_definition_exporters_preserve_orchestration_mode() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE export_source (id int PRIMARY KEY)")
        .await;
    for mode in ["EXTERNAL", "MANAGED"] {
        let name = format!("export_{}", mode.to_lowercase());
        db.execute(&format!(
            "SELECT pgtrickle.create_stream_table('{name}', 'SELECT id FROM export_source', \
             '1h', 'FULL', initialize => false, orchestration_mode => '{mode}')"
        ))
        .await;
    }

    let cli_sql = dump_sql(&db);

    for mode in ["EXTERNAL", "MANAGED"] {
        let name = format!("export_{}", mode.to_lowercase());
        let ddl: String = db
            .query_scalar(&format!("SELECT pgtrickle.export_definition('{name}')"))
            .await;
        let create = ddl.split_once('\n').expect("export has DROP and CREATE").1;
        let sql_copy = format!("{name}_sql_copy");
        db.execute(&create.replace(&name, &sql_copy)).await;
    }

    let cli_sql = cli_sql
        .replace("export_external", "export_external_cli_copy")
        .replace("export_managed", "export_managed_cli_copy");
    sqlx::raw_sql(sqlx::AssertSqlSafe(cli_sql))
        .execute(&db.pool)
        .await
        .expect("replay CLI export");

    for mode in ["EXTERNAL", "MANAGED"] {
        for suffix in ["", "_sql_copy", "_cli_copy"] {
            let name = format!("export_{}{suffix}", mode.to_lowercase());
            let actual: String = sqlx::query_scalar(
                "SELECT orchestration_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'public' AND pgt_name = $1",
            )
            .bind(&name)
            .fetch_one(&db.pool)
            .await
            .expect("read restored orchestration mode");
            assert_eq!(actual, mode, "{name}");
        }
    }
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_pg_dump_restore_recreates_oid_shifted_dag() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let launchers: i64 = db.query_scalar("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_trickle launcher'").await;
            if launchers > 0 { break; }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }).await.expect("pre-restart launcher must be running");

    db.execute("CREATE TABLE source (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO source VALUES (1, 'one'), (2, 'two')")
        .await;
    db.execute_seq(&[
        "CREATE TABLE dump_join_left (id int NOT NULL, n int NOT NULL)",
        "CREATE TABLE dump_join_right (id int NOT NULL, label text NOT NULL)",
        "INSERT INTO dump_join_left VALUES (1, 2), (1, 2)",
        "INSERT INTO dump_join_right VALUES (1, 'initial')",
    ])
    .await;

    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             name => 'dump_test_st', query => 'SELECT id, val FROM source', \
             schedule => '1m', refresh_mode => 'DIFFERENTIAL', initialize => false, \
             orchestration_mode => 'EXTERNAL')",
    )
    .await;
    db.execute(
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.dump_test_st'::regclass], \
             (SELECT graph_digest FROM pgtrickle.graph_contract(\
                 ARRAY['public.dump_test_st'::regclass])), 'ALLOW')",
    )
    .await;
    db.create_st(
        "dump_test_downstream",
        "SELECT id, val FROM dump_test_st",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    let rowwise_query = "SELECT l.id, g.value, r.label FROM dump_join_left l CROSS JOIN LATERAL generate_series(1, l.n) g(value) JOIN dump_join_right r ON r.id = l.id";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table(name => 'dump_rowwise_st', query => $${rowwise_query}$$, schedule => '1m', refresh_mode => 'DIFFERENTIAL', initialize => false, orchestration_mode => 'EXTERNAL')"
    ))
    .await;
    let rowwise_root = "public.dump_rowwise_st";
    let rowwise_digest = reference_clients::graph_digest(&db.pool, rowwise_root).await;
    reference_clients::refresh_graph(&db.pool, rowwise_root, &rowwise_digest).await;
    for (label, expected) in [
        ("warm", "explicit_dml_reconciled"),
        ("committed", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE dump_join_right SET label = $1")
            .bind(label)
            .execute(&db.pool)
            .await
            .expect("mutate the rowwise source before dump");
        reference_clients::refresh_graph_without_full(&db.pool, rowwise_root, &rowwise_digest)
            .await;
        let strategy: String = db.query_scalar("SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) WHERE s.pgt_name = 'dump_rowwise_st' AND h.status = 'COMPLETED' ORDER BY h.refresh_id DESC LIMIT 1").await;
        assert_eq!(strategy, expected);
    }

    assert_eq!(db.count("public.dump_test_st").await, 2);
    assert_eq!(db.count("public.dump_test_downstream").await, 2);
    let upstream_ddl: String = db
        .query_scalar("SELECT pgtrickle.export_definition('public.dump_test_st')")
        .await;
    let downstream_ddl: String = db
        .query_scalar("SELECT pgtrickle.export_definition('public.dump_test_downstream')")
        .await;
    let rowwise_ddl: String = db
        .query_scalar("SELECT pgtrickle.export_definition('public.dump_rowwise_st')")
        .await;
    let consumer_id: String = db
        .query_scalar(
            "SELECT consumer_id::text \
               FROM pgtrickle.register_output_delta_consumer(\
                    'public.dump_test_st'::regclass, 'dump_restore_consumer', \
                    (SELECT contract_digest \
                       FROM pgtrickle.stream_table_contract('public.dump_test_st'::regclass)), \
                    'RESNAPSHOT_REQUIRED')",
        )
        .await;
    let source_recovery: String = db
        .query_scalar("SELECT pgtrickle.validate_recovery()")
        .await;
    assert!(
        source_recovery.contains("\"status\":\"SAFE\""),
        "source capture identity must be initialized before dump: {source_recovery}"
    );

    let mut baseline = db.pool.begin().await.expect("begin consumer baseline");
    let (resnapshot_token, baseline_head): (String, i64) = sqlx::query_as(
        "SELECT resnapshot_token::text, log_head \
         FROM pgtrickle.begin_output_delta_resnapshot($1::uuid)",
    )
    .bind(&consumer_id)
    .fetch_one(&mut *baseline)
    .await
    .expect("begin real consumer baseline before logical dump");
    assert_eq!(baseline_head, 0);
    let baseline_state: String =
        sqlx::query_scalar("SELECT pgtrickle.ack_output_delta_resnapshot($1::uuid, $2::uuid)")
            .bind(&consumer_id)
            .bind(&resnapshot_token)
            .fetch_one(&mut *baseline)
            .await
            .expect("acknowledge consumer baseline before logical dump");
    assert_eq!(baseline_state, "ACTIVE");
    baseline.commit().await.expect("commit consumer baseline");

    db.execute("INSERT INTO source VALUES (3, 'three')").await;
    db.execute(
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.dump_test_st'::regclass], \
             (SELECT graph_digest FROM pgtrickle.graph_contract(\
                 ARRAY['public.dump_test_st'::regclass])), 'ALLOW')",
    )
    .await;
    let first_batch_token: i64 = sqlx::query_scalar(
        "SELECT log_head FROM pgtrickle.pgt_output_delta_logs l \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = 'dump_test_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read first output-delta token");
    assert_eq!(first_batch_token, baseline_head + 1);
    let first_ack: String =
        sqlx::query_scalar("SELECT pgtrickle.ack_output_delta($1::uuid, $2, 'APPLIED')")
            .bind(&consumer_id)
            .bind(first_batch_token)
            .fetch_one(&db.pool)
            .await
            .expect("acknowledge first output-delta batch before logical dump");
    assert_eq!(first_ack, "APPLIED");

    db.execute("INSERT INTO source VALUES (4, 'four')").await;
    db.execute(
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.dump_test_st'::regclass], \
             (SELECT graph_digest FROM pgtrickle.graph_contract(\
                 ARRAY['public.dump_test_st'::regclass])), 'ALLOW')",
    )
    .await;

    // Avoid scheduled source refreshes while preparing the dump. This does not
    // establish quiescence for the destination; that is tested after restart.
    e2e::disable_scheduler(&db).await;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let pgt_id: i64 = db
        .query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'dump_test_st'",
        )
        .await;
    let (cursor_before_dump, head_before_dump): (i64, i64) = sqlx::query_as(
        "SELECT c.acknowledged_batch_token, l.log_head \
         FROM pgtrickle.pgt_output_delta_consumers c \
         JOIN pgtrickle.pgt_output_delta_logs l USING (pgt_id) \
         WHERE c.consumer_id = $1::uuid",
    )
    .bind(&consumer_id)
    .fetch_one(&db.pool)
    .await
    .expect("inspect output-delta cursor before logical dump");
    assert_eq!(
        (cursor_before_dump, head_before_dump),
        (first_batch_token, first_batch_token + 1)
    );
    let delta_relation: String = sqlx::query_scalar(
        "SELECT l.delta_relid::regclass::text \
         FROM pgtrickle.pgt_output_delta_logs l \
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
         WHERE st.pgt_name = 'dump_test_st'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read output-delta payload relation before logical dump");
    let batch_metadata_before_dump: String = sqlx::query_scalar(
        "SELECT to_jsonb(batch)::text FROM pgtrickle.pgt_output_delta_batches batch \
         WHERE pgt_id = $1 AND batch_token = $2",
    )
    .bind(pgt_id)
    .bind(head_before_dump)
    .fetch_one(&db.pool)
    .await
    .expect("read pending output-delta batch metadata before logical dump");
    let pending_batch_shape: (String, i64) = sqlx::query_as(
        "SELECT mode, row_count FROM pgtrickle.pgt_output_delta_batches \
         WHERE pgt_id = $1 AND batch_token = $2",
    )
    .bind(pgt_id)
    .bind(head_before_dump)
    .fetch_one(&db.pool)
    .await
    .expect("inspect pending output-delta batch before logical dump");
    assert_eq!(pending_batch_shape, ("EXACT".into(), 1));
    let payload_before_dump: Vec<(i64, String, i32, String, i64)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT batch_token, action, id, val, ordinal FROM {} \
             WHERE batch_token = $1 ORDER BY ordinal",
            delta_relation
        )))
        .bind(head_before_dump)
        .fetch_all(&db.pool)
        .await
        .expect("read pending output-delta payload before logical dump");
    assert_eq!(
        payload_before_dump,
        vec![(head_before_dump, "INSERT".into(), 4, "four".into(), 0)]
    );
    db.execute_seq(&[
        "CREATE TABLE pgtrickle.__pgt_dump_window_partitions \
             (state_generation bigint NOT NULL)",
        "CREATE TABLE pgtrickle.__pgt_dump_window_rows \
             (state_generation bigint NOT NULL)",
        "ALTER EXTENSION pg_trickle ADD TABLE pgtrickle.__pgt_dump_window_partitions",
        "ALTER EXTENSION pg_trickle ADD TABLE pgtrickle.__pgt_dump_window_rows",
    ])
    .await;
    sqlx::query(
        "INSERT INTO pgtrickle.pgt_window_states \
         (pgt_id, node_ordinal, spec_ordinal, partition_relid, row_relid, \
          schema_version, strategy_version, query_hash, state_generation, status) \
         SELECT $1, 0, 0, \
                'pgtrickle.__pgt_dump_window_partitions'::regclass, \
                'pgtrickle.__pgt_dump_window_rows'::regclass, \
                1, 1, defining_query_hash, 1, 'STALE' \
         FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
    )
    .bind(pgt_id)
    .execute(&db.pool)
    .await
    .expect("register derived window state before logical dump");

    let container_id = db.container_id().to_owned();
    let source_database: String = db.query_scalar("SELECT current_database()").await;

    // 1. pg_dump the database
    let dump_output = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_dump",
            "-U",
            "postgres",
            "-d",
            source_database.as_str(),
            "-F",
            "c",
            "-f",
            "/tmp/dump.backup",
        ])
        .output()
        .expect("Failed to execute docker exec");
    assert!(
        dump_output.status.success(),
        "pg_dump failed: {:?}",
        String::from_utf8_lossy(&dump_output.stderr)
    );
    let before_restart: String = db
        .query_scalar("SELECT pg_postmaster_start_time()::text")
        .await;
    db.execute("ALTER SYSTEM RESET shared_preload_libraries")
        .await;
    let config = Command::new("docker")
        .args([
            "exec",
            "-u",
            "postgres",
            &container_id,
            "sh",
            "-c",
            "printf '\\nshared_preload_libraries = %s\\n' \"''\" >> \"$PGDATA/postgresql.conf\"",
        ])
        .output()
        .expect("configure isolated PostgreSQL without preload");
    assert!(
        config.status.success(),
        "configure failed: {}",
        String::from_utf8_lossy(&config.stderr)
    );
    let restart = Command::new("docker")
        .args(["restart", &container_id])
        .output()
        .expect("restart isolated PostgreSQL without preload");
    assert!(
        restart.status.success(),
        "restart failed: {}",
        String::from_utf8_lossy(&restart.stderr)
    );
    db.pool = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        db.reconnect_after_restart(),
    )
    .await
    .expect("isolated PostgreSQL did not restart within 30 seconds");
    let after_restart: String = db
        .query_scalar("SELECT pg_postmaster_start_time()::text")
        .await;
    assert_ne!(
        before_restart, after_restart,
        "restart must replace the postmaster"
    );
    let preload: String = db.query_scalar("SHOW shared_preload_libraries").await;
    assert_eq!(
        preload, "",
        "isolated restore requires no preloaded extensions"
    );
    assert_no_pg_trickle_workers(&db).await;

    // 2. Drop the original schema to simulate starting fresh
    let create_db_output = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-c",
            "CREATE DATABASE restored_db",
        ])
        .output()
        .expect("Failed to create restored_db");
    assert!(create_db_output.status.success(), "create db failed");

    let filler_output = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "restored_db",
            "-c",
            "CREATE TABLE public.restore_oid_filler (id bigint)",
        ])
        .output()
        .expect("Failed to create restore OID filler");
    assert!(filler_output.status.success(), "create filler failed");

    // 3. Section 1 Validate Restoring Pre-Data
    let restore_output = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_restore",
            "-U",
            "postgres",
            "-d",
            "restored_db",
            "--section=pre-data",
            "--exit-on-error",
            "--jobs=4",
            "/tmp/dump.backup",
        ])
        .output()
        .expect("Failed to execute pg_restore pre-data");
    assert!(
        restore_output.status.success(),
        "pg_restore pre-data failed: {}",
        String::from_utf8_lossy(&restore_output.stderr)
    );
    assert_no_pg_trickle_workers(&db).await;

    // 4. Section 2 Validate Restoring Data
    let restore_data = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_restore",
            "-U",
            "postgres",
            "-d",
            "restored_db",
            "--section=data",
            "--exit-on-error",
            // PostgreSQL 18.7 archives omit FK ordering edges between extension config data.
            "--jobs=1",
            "/tmp/dump.backup",
        ])
        .output()
        .expect("Failed to execute pg_restore data");
    assert!(
        restore_data.status.success(),
        "pg_restore data failed: {}",
        String::from_utf8_lossy(&restore_data.stderr)
    );
    assert_no_pg_trickle_workers(&db).await;

    let restore_post_data = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_restore",
            "-U",
            "postgres",
            "-d",
            "restored_db",
            "--section=post-data",
            "--exit-on-error",
            "--jobs=4",
            "/tmp/dump.backup",
        ])
        .output()
        .expect("execute pg_restore post-data");
    assert!(
        restore_post_data.status.success(),
        "pg_restore post-data failed: {}",
        String::from_utf8_lossy(&restore_post_data.stderr)
    );
    assert_no_pg_trickle_workers(&db).await;

    // 5. Connect to restored DB to manually heal metadata buffer
    let restored_options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .database("restored_db");
    let restored_pool = sqlx::PgPool::connect_with(restored_options).await.unwrap();

    let full_index_sql =
        "SELECT pg_get_indexdef('pgtrickle.idx_hist_pgt_completed_full'::regclass)";
    let original: String = db.query_scalar(full_index_sql).await;
    let restored: String = sqlx::query_scalar(full_index_sql)
        .fetch_one(&restored_pool)
        .await
        .expect("restored effective FULL history index");
    assert_eq!(restored, original, "FULL history index changed on restore");

    let (registry_rows, derived_relations_absent, strategy_preserved): (i64, bool, bool) =
        sqlx::query_as(
            "SELECT (SELECT count(*) FROM pgtrickle.pgt_window_states), \
                    to_regclass('pgtrickle.__pgt_dump_window_partitions') IS NULL \
                    AND to_regclass('pgtrickle.__pgt_dump_window_rows') IS NULL, \
                    EXISTS ( \
                        SELECT 1 FROM pgtrickle.pgt_stream_tables \
                        WHERE pgt_name = 'dump_test_st' AND window_strategy IS NOT NULL \
                    )",
        )
        .fetch_one(&restored_pool)
        .await
        .expect("inspect restored window metadata");
    assert_eq!(registry_rows, 0, "derived registry rows must not restore");
    assert!(
        derived_relations_absent,
        "derived extension-member relations must not restore"
    );
    assert!(strategy_preserved, "durable strategy metadata must restore");

    // Exercise the documented inspection commands before explicit adoption.
    sqlx::query("SELECT * FROM pgtrickle.pgt_status()")
        .fetch_all(&restored_pool)
        .await
        .expect("inspect restored stream table status without preload");
    sqlx::query("SELECT pgtrickle.capture_instance_status()")
        .fetch_one(&restored_pool)
        .await
        .expect("inspect restored capture owner without preload");

    // v0.92 validates the restored identity and keeps capture quarantined
    // until a superuser explicitly adopts the restored database.
    let recovery_report: String = sqlx::query_scalar("SELECT pgtrickle.validate_recovery()")
        .fetch_one(&restored_pool)
        .await
        .expect("validate restored capture state");
    assert!(
        recovery_report.contains("CDC_CLONE_DETECTED")
            && recovery_report.contains("OPERATOR_INTERVENTION_REQUIRED"),
        "logical restore must be quarantined: {recovery_report}"
    );
    let capture_state: String =
        sqlx::query_scalar("SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton")
            .fetch_one(&restored_pool)
            .await
            .expect("inspect restored capture state");
    assert_eq!(capture_state, "QUARANTINED");

    let (stored_relid, restored_relid, stored_delta_relid, restored_delta_relid): (
        i64,
        i64,
        i64,
        i64,
    ) = sqlx::query_as(
        "SELECT st.pgt_relid::bigint, \
                'public.dump_test_st'::regclass::oid::bigint, \
                l.delta_relid::bigint, \
                to_regclass(format('%I.%I', 'pgtrickle_changes', \
                    'output_delta_' || st.pgt_id::text))::oid::bigint \
           FROM pgtrickle.pgt_stream_tables st \
           JOIN pgtrickle.pgt_output_delta_logs l ON l.pgt_id = st.pgt_id \
          WHERE st.pgt_name = 'dump_test_st'",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored stream-table OID");
    assert_ne!(
        stored_relid, restored_relid,
        "logical restore must shift the stream-table OID"
    );
    assert_ne!(
        stored_delta_relid, restored_delta_relid,
        "logical restore must shift the output-delta payload OID"
    );
    let (stored_rowwise_relid, restored_rowwise_relid): (i64, i64) = sqlx::query_as(
        "SELECT st.pgt_relid::bigint, 'public.dump_rowwise_st'::regclass::oid::bigint \
           FROM pgtrickle.pgt_stream_tables st WHERE st.pgt_name = 'dump_rowwise_st'",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored rowwise stream-table OID");
    assert_ne!(
        stored_rowwise_relid, restored_rowwise_relid,
        "logical restore must shift the rowwise stream-table OID"
    );

    // The legacy bulk restore helper remains disabled. The supported workflow
    // explicitly adopts the database, drops restored stream tables, and
    // recreates them from definitions resolved against the restored OIDs.
    let restore_error = sqlx::query("SELECT pgtrickle.restore_stream_tables()")
        .execute(&restored_pool)
        .await
        .expect_err("restore_stream_tables() must fail closed");
    assert!(
        restore_error
            .to_string()
            .contains("restore_stream_tables() is disabled"),
        "unexpected restore error: {restore_error}"
    );

    let adoption: String = sqlx::query_scalar("SELECT pgtrickle.recover_capture_instance()")
        .fetch_one(&restored_pool)
        .await
        .expect("adopt restored capture instance");
    assert!(adoption.contains("capture ownership adopted"));

    let (adopted_relid, live_relid, delta_relid, live_delta_relid): (i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT st.pgt_relid::bigint, \
                    'public.dump_test_st'::regclass::oid::bigint, \
                    l.delta_relid::bigint, \
                    to_regclass(format('%I.%I', 'pgtrickle_changes', \
                        'output_delta_' || st.pgt_id::text))::oid::bigint \
               FROM pgtrickle.pgt_stream_tables st \
               JOIN pgtrickle.pgt_output_delta_logs l ON l.pgt_id = st.pgt_id \
              WHERE st.pgt_name = 'dump_test_st'",
        )
        .fetch_one(&restored_pool)
        .await
        .expect("inspect adopted output-delta relation OIDs");
    assert_eq!(adopted_relid, live_relid);
    assert_eq!(delta_relid, live_delta_relid);
    let consumer_state: (String, Option<String>) = sqlx::query_as(
        "SELECT state, state_reason \
           FROM pgtrickle.pgt_output_delta_consumers \
          WHERE consumer_id = $1::uuid",
    )
    .bind(&consumer_id)
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored consumer invalidation");
    assert_eq!(
        consumer_state,
        (
            "INVALIDATED".to_string(),
            Some("DATABASE_INSTANCE_CHANGED".to_string())
        )
    );
    let (restored_cursor, restored_head): (i64, i64) = sqlx::query_as(
        "SELECT c.acknowledged_batch_token, l.log_head \
         FROM pgtrickle.pgt_output_delta_consumers c \
         JOIN pgtrickle.pgt_output_delta_logs l USING (pgt_id) \
         WHERE c.consumer_id = $1::uuid",
    )
    .bind(&consumer_id)
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored output-delta cursor");
    assert_eq!(
        (restored_cursor, restored_head),
        (cursor_before_dump, head_before_dump)
    );
    let batch_metadata_after_restore: String = sqlx::query_scalar(
        "SELECT to_jsonb(batch)::text FROM pgtrickle.pgt_output_delta_batches batch \
         WHERE pgt_id = $1 AND batch_token = $2",
    )
    .bind(pgt_id)
    .bind(restored_head)
    .fetch_one(&restored_pool)
    .await
    .expect("read pending output-delta batch metadata after logical restore");
    assert_eq!(batch_metadata_after_restore, batch_metadata_before_dump);
    let payload_after_restore: Vec<(i64, String, i32, String, i64)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT batch_token, action, id, val, ordinal FROM {} \
             WHERE batch_token = $1 ORDER BY ordinal",
            delta_relation
        )))
        .bind(restored_head)
        .fetch_all(&restored_pool)
        .await
        .expect("read pending output-delta payload after logical restore");
    assert_eq!(payload_after_restore, payload_before_dump);
    let public_pending_batches: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pgtrickle.output_delta_batches($1::uuid, NULL)")
            .bind(&consumer_id)
            .fetch_one(&restored_pool)
            .await
            .expect("invalidated consumer must not expose pre-restore batches");
    assert_eq!(public_pending_batches, 0);
    let guard_enabled: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger \
          WHERE tgrelid = 'pgtrickle.pgt_stream_tables'::regclass \
            AND tgname = 'pgt_stream_tables_output_delta_contract_guard' \
            AND tgenabled <> 'D')",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("inspect output-delta contract guard after adoption");
    assert!(
        guard_enabled,
        "adoption must restore the output-delta contract guard"
    );

    sqlx::query(
        "SELECT pgtrickle.bulk_drop_stream_tables(
             ARRAY['public.dump_test_st', 'public.dump_test_downstream', 'public.dump_rowwise_st'])",
    )
    .execute(&restored_pool)
    .await
    .expect("drop restored stream-table DAG");

    sqlx::raw_sql(sqlx::AssertSqlSafe(upstream_ddl))
        .execute(&restored_pool)
        .await
        .expect("recreate upstream stream table verbatim");
    sqlx::raw_sql(sqlx::AssertSqlSafe(downstream_ddl))
        .execute(&restored_pool)
        .await
        .expect("recreate downstream stream table verbatim");
    sqlx::raw_sql(sqlx::AssertSqlSafe(rowwise_ddl))
        .execute(&restored_pool)
        .await
        .expect("recreate rowwise stream table against restored source OIDs");
    sqlx::query("SELECT pgtrickle.rebuild_cdc_triggers()")
        .execute(&restored_pool)
        .await
        .expect("rebuild restored CDC triggers");

    sqlx::query(
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.dump_test_st'::regclass], \
             (SELECT graph_digest FROM pgtrickle.graph_contract(\
                 ARRAY['public.dump_test_st'::regclass])), 'ALLOW')",
    )
    .execute(&restored_pool)
    .await
    .expect("initialize recreated upstream before resuming");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('dump_test_downstream')")
        .execute(&restored_pool)
        .await
        .expect("initialize recreated downstream before resuming");
    let rowwise_digest: Vec<u8> = sqlx::query_scalar(
        "SELECT graph_digest FROM pgtrickle.graph_contract(ARRAY['public.dump_rowwise_st'::regclass])",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("read recreated rowwise graph contract");
    sqlx::query(
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.dump_rowwise_st'::regclass], $1::bytea, 'ALLOW')",
    )
    .bind(&rowwise_digest)
    .execute(&restored_pool)
    .await
    .expect("initialize recreated rowwise stream table");

    let recovery_report: String = sqlx::query_scalar("SELECT pgtrickle.validate_recovery()")
        .fetch_one(&restored_pool)
        .await
        .expect("validate recreated capture state before resuming");
    assert!(
        recovery_report.contains("\"status\":\"SAFE\""),
        "recreated DAG must validate SAFE before resuming: {recovery_report}"
    );
    for table in ["dump_test_st", "dump_test_downstream"] {
        let matches: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT NOT EXISTS ((SELECT id,val FROM source EXCEPT ALL SELECT id,val FROM {table}) UNION ALL (SELECT id,val FROM {table} EXCEPT ALL SELECT id,val FROM source))"
        )))
        .fetch_one(&restored_pool)
        .await
        .expect("compare recovered stream table before resuming");
        assert!(
            matches,
            "{table} must match its defining query before resuming"
        );
    }
    let rowwise_compare_sql = format!(
        "WITH actual AS (SELECT record_send(ROW(id, value, label)) AS image FROM dump_rowwise_st), \
         expected AS (SELECT record_send(ROW(id, value, label)) AS image FROM ({rowwise_query}) q) \
         SELECT NOT EXISTS ((SELECT image FROM actual EXCEPT ALL SELECT image FROM expected) \
         UNION ALL (SELECT image FROM expected EXCEPT ALL SELECT image FROM actual))"
    );
    let rowwise_matches: bool =
        sqlx::query_scalar(sqlx::AssertSqlSafe(rowwise_compare_sql.clone()))
            .fetch_one(&restored_pool)
            .await
            .expect("compare recreated rowwise result with its defining query");
    assert!(
        rowwise_matches,
        "rowwise restore preserves exact duplicate rows"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM dump_rowwise_st")
            .fetch_one(&restored_pool)
            .await
            .expect("count recreated rowwise rows"),
        4
    );
    for (label, expected) in [
        ("restore_warm", "explicit_dml_reconciled"),
        ("restore_ready", "explicit_dml_exact_join"),
    ] {
        sqlx::query("UPDATE dump_join_right SET label = $1")
            .bind(label)
            .execute(&restored_pool)
            .await
            .expect("mutate restored rowwise source");
        sqlx::query(
            "SELECT * FROM pgtrickle.refresh_graph_strict(\
                 ARRAY['public.dump_rowwise_st'::regclass], $1::bytea, 'ERROR')",
        )
        .bind(&rowwise_digest)
        .execute(&restored_pool)
        .await
        .expect("refresh restored rowwise join without full fallback");
        let strategy: String = sqlx::query_scalar(
            "SELECT merge_strategy_used FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_name = 'dump_rowwise_st' AND h.status = 'COMPLETED' \
             ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .fetch_one(&restored_pool)
        .await
        .expect("read restored rowwise merge strategy");
        assert_eq!(strategy, expected);
        let rowwise_matches: bool =
            sqlx::query_scalar(sqlx::AssertSqlSafe(rowwise_compare_sql.clone()))
                .fetch_one(&restored_pool)
                .await
                .expect("compare updated rowwise result with its defining query");
        assert!(rowwise_matches, "restored rowwise rows after {label}");
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM dump_rowwise_st")
            .fetch_one(&restored_pool)
            .await
            .expect("count rows after restored rowwise refresh");
        assert_eq!(count, 4);
    }
    assert_no_pg_trickle_workers(&db).await;
    restored_pool.close().await;
    db.pool.close().await;
    let config = Command::new("docker")
        .args([
            "exec", "-u", "postgres", &container_id, "sh", "-c",
            "printf '\\nshared_preload_libraries = %s\\n' \"'pg_trickle'\" >> \"$PGDATA/postgresql.conf\"",
        ])
        .output()
        .expect("restore preload configuration");
    assert!(
        config.status.success(),
        "restore preload config failed: {}",
        String::from_utf8_lossy(&config.stderr)
    );
    let restart = Command::new("docker")
        .args(["restart", &container_id])
        .output()
        .expect("restart with preload restored");
    assert!(
        restart.status.success(),
        "preload restart failed: {}",
        String::from_utf8_lossy(&restart.stderr)
    );
    db.pool = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        db.reconnect_after_restart(),
    )
    .await
    .expect("preload restart timed out");
    let resumed_start: String = db
        .query_scalar("SELECT pg_postmaster_start_time()::text")
        .await;
    assert_ne!(
        after_restart, resumed_start,
        "resume must restart the postmaster"
    );
    let resumed_preload: String = db.query_scalar("SHOW shared_preload_libraries").await;
    assert_eq!(resumed_preload, "pg_trickle");
    let restored_options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .database("restored_db");
    let restored_pool = sqlx::PgPool::connect_with(restored_options).await.unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let scheduler_count: i64 = db
                .query_scalar("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_trickle scheduler' AND datname = 'restored_db'")
                .await;
            if scheduler_count > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("restored scheduler must start after preload is restored");

    sqlx::query("INSERT INTO source VALUES (5, 'five')")
        .execute(&restored_pool)
        .await
        .expect("write after logical restore recreation");
    sqlx::query(
        "SELECT * FROM pgtrickle.refresh_graph_strict(\
             ARRAY['public.dump_test_st'::regclass], \
             (SELECT graph_digest FROM pgtrickle.graph_contract(\
                 ARRAY['public.dump_test_st'::regclass])), 'ALLOW')",
    )
    .execute(&restored_pool)
    .await
    .expect("refresh recreated upstream stream table through its coordinator");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('dump_test_downstream')")
        .execute(&restored_pool)
        .await
        .expect("refresh recreated downstream stream table");

    let recovery_report: String = sqlx::query_scalar("SELECT pgtrickle.validate_recovery()")
        .fetch_one(&restored_pool)
        .await
        .expect("validate recreated capture state");
    assert!(
        recovery_report.contains("\"status\":\"SAFE\""),
        "recreated DAG must validate SAFE: {recovery_report}"
    );
    let expected_rows = vec![
        (1, "one".to_string()),
        (2, "two".to_string()),
        (3, "three".to_string()),
        (4, "four".to_string()),
        (5, "five".to_string()),
    ];
    let upstream_rows: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, val FROM dump_test_st ORDER BY id")
            .fetch_all(&restored_pool)
            .await
            .expect("inspect recreated upstream stream rows");
    let downstream_rows: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, val FROM dump_test_downstream ORDER BY id")
            .fetch_all(&restored_pool)
            .await
            .expect("inspect recreated downstream stream rows");
    assert_eq!(upstream_rows, expected_rows);
    assert_eq!(downstream_rows, expected_rows);
    e2e::attest_release_installation(&container_id);
}

#[tokio::test]
async fn test_export_definition_psql_gexec_verbatim_and_topk() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("CREATE TABLE public.audit_src (id INT PRIMARY KEY, score INT NOT NULL)")
        .await;
    db.execute("INSERT INTO public.audit_src VALUES (1, 8), (2, 8), (3, 6)")
        .await;
    db.execute(
        "SELECT pgtrickle.create_stream_table(\
             'public.audit_top',\
             'SELECT id FROM public.audit_src ORDER BY id LIMIT 1',\
             '1h',\
             'FULL',\
             diamond_consistency => 'none'\
         )",
    )
    .await;

    let container_id = db.container_id();
    let database: String = db.query_scalar("SELECT current_database()").await;

    let psql_script = "\
        SELECT pgtrickle.export_definition('public.audit_top') \\gexec\n\
        SELECT replace(\
            split_part(pgtrickle.export_definition('public.audit_top'), E';\\n', 2),\
            '''public.audit_top''',\
            '''public.audit_top_copy'''\
        ) \\gexec\n";

    let mut child = Command::new("docker")
        .args([
            "exec",
            "-i",
            container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            database.as_str(),
            "-v",
            "ON_ERROR_STOP=1",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn psql for export_definition gexec test");

    use std::io::Write;
    child
        .stdin
        .as_mut()
        .expect("psql stdin")
        .write_all(psql_script.as_bytes())
        .expect("write psql gexec script");
    let output = child.wait_with_output().expect("wait for psql");
    assert!(
        output.status.success(),
        "psql \\gexec failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let (orig_count, copy_count): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM public.audit_top), \
                (SELECT count(*) FROM public.audit_top_copy)",
    )
    .fetch_one(&db.pool)
    .await
    .expect("count original and copied TopK stream tables");
    assert_eq!((orig_count, copy_count), (1, 1));

    let opted_out: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'public' AND pgt_name IN ('audit_top', 'audit_top_copy') \
             AND diamond_consistency = 'none'",
        )
        .await;
    assert_eq!(opted_out, 2);
}
