//! Focused E2E safety regression tests for TimescaleDB hypertable sources
//! (#1656, #1657, #1660, #1661, #1664 v0.109.0 release subset).
//!
//! These tests require a real PostgreSQL 18 + TimescaleDB E2E image (for
//! example `PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:2.32.3`, built via
//! `./tests/build_e2e_timescaledb_image.sh 2.32.3`). They are marked `#[ignore]`
//! so default non-TimescaleDB PR and scheduled CI stays independent, and are
//! executed explicitly with `--run-ignored all --no-tests fail`.

#![cfg(not(feature = "light-e2e"))]

mod e2e;

use e2e::E2eDb;
use std::process::Command;

async fn setup_timescaledb(db: &E2eDb) -> String {
    e2e::timescaledb::setup(db).await
}

async fn latest_refresh_action_and_status(db: &E2eDb, st_name: &str) -> (String, String, i64) {
    sqlx::query_as(
        "SELECT h.action, h.status, h.rows_inserted + h.rows_deleted
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_schema || '.' || st.pgt_name = $1
            OR st.pgt_name = $1
         ORDER BY h.refresh_id DESC
         LIMIT 1",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|e| panic!("failed to fetch latest refresh history for {st_name}: {e}"))
}

async fn latest_refresh_reason(db: &E2eDb, st_name: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT h.refresh_reason_detail
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_schema || '.' || st.pgt_name = $1 OR st.pgt_name = $1
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|e| panic!("failed to fetch latest refresh reason for {st_name}: {e}"))
}

async fn refresh_history_action_count(db: &E2eDb, st_name: &str, action: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*)
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE (st.pgt_schema || '.' || st.pgt_name = $1 OR st.pgt_name = $1)
           AND h.action = $2
           AND h.status = 'COMPLETED'",
    )
    .bind(st_name)
    .bind(action)
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

async fn chunk_logical_membership_snapshot(db: &E2eDb, schema: &str, hypertable: &str) -> String {
    sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object(
                    'oid', format('%I.%I', chunk_schema, chunk_name)::regclass::oid::bigint,
                    'name', format('%I.%I', chunk_schema, chunk_name),
                    'range_start', range_start::text,
                    'range_end', range_end::text,
                    'creation_time', chunk_creation_time::text
                ) ORDER BY range_start)::text, '[]')
         FROM timescaledb_information.chunks
         WHERE hypertable_schema = $1 AND hypertable_name = $2",
    )
    .bind(schema)
    .bind(hypertable)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read logical chunk membership: {error}"))
}

async fn chunk_storage_identity_snapshot(db: &E2eDb, schema: &str, hypertable: &str) -> String {
    sqlx::query_scalar(
        "SELECT COALESCE(string_agg(
                    format('%s:%s', format('%I.%I', chunk_schema, chunk_name)::regclass::oid,
                           pg_catalog.pg_relation_filenode(format('%I.%I', chunk_schema, chunk_name)::regclass)),
                    ',' ORDER BY range_start), '')
         FROM timescaledb_information.chunks
         WHERE hypertable_schema = $1 AND hypertable_name = $2",
    )
    .bind(schema)
    .bind(hypertable)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read chunk storage identities: {error}"))
}

async fn chunk_physical_storage_snapshot(db: &E2eDb, schema: &str, hypertable: &str) -> String {
    sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object(
                    'logical_oid', format('%I.%I', chunk_schema, chunk_name)::regclass::oid::bigint,
                    'logical_relation', format('%I.%I', chunk_schema, chunk_name),
                    'logical_filenode', pg_catalog.pg_relation_filenode(format('%I.%I', chunk_schema, chunk_name)::regclass),
                    'logical_relation_bytes', pg_catalog.pg_total_relation_size(c.oid),
                    'logical_access_method', am.amname,
                    'timescaledb_chunk_record', to_jsonb(ch),
                    'timescaledb_catalog_chunk_records', COALESCE((
                        SELECT jsonb_agg(to_jsonb(tc) ORDER BY to_jsonb(tc)::text)
                        FROM _timescaledb_catalog.chunk tc
                        WHERE tc.relid = format('%I.%I', ch.chunk_schema, ch.chunk_name)::regclass
                    ), '[]'::jsonb),
                    'internal_chunk_relations', COALESCE((
                        SELECT jsonb_agg(jsonb_build_object(
                            'oid', physical.oid::bigint,
                            'name', format('%I.%I', physical_ns.nspname, physical.relname),
                            'filenode', pg_catalog.pg_relation_filenode(physical.oid),
                            'bytes', pg_catalog.pg_total_relation_size(physical.oid),
                            'access_method', physical_am.amname,
                            'triggers', COALESCE((
                                SELECT jsonb_agg(jsonb_build_object(
                                    'oid', t.oid::bigint,
                                    'name', t.tgname,
                                    'function_oid', t.tgfoid::bigint,
                                    'enabled', t.tgenabled,
                                    'definition', pg_catalog.pg_get_triggerdef(t.oid, true)
                                ) ORDER BY t.oid)
                                FROM pg_catalog.pg_trigger t
                                WHERE t.tgrelid = physical.oid
                            ), '[]'::jsonb)
                        ) ORDER BY physical.oid)
                        FROM pg_catalog.pg_class physical
                        JOIN pg_catalog.pg_namespace physical_ns ON physical_ns.oid = physical.relnamespace
                        LEFT JOIN pg_catalog.pg_am physical_am ON physical_am.oid = physical.relam
                        WHERE physical_ns.nspname = ch.chunk_schema
                          AND physical.relkind IN ('r', 'p')
                          AND starts_with(physical.relname, ch.chunk_name)
                    ), '[]'::jsonb)
                ) ORDER BY range_start)::text, '[]')
         FROM timescaledb_information.chunks ch
         JOIN pg_catalog.pg_class c
           ON c.oid = format('%I.%I', ch.chunk_schema, ch.chunk_name)::regclass
         JOIN pg_catalog.pg_am am ON am.oid = c.relam
         WHERE hypertable_schema = $1 AND hypertable_name = $2",
    )
    .bind(schema)
    .bind(hypertable)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read physical chunk storage: {error}"))
}

async fn source_capture_identity_snapshot(db: &E2eDb, hypertable: &str) -> String {
    sqlx::query_scalar(
        "WITH source AS (
             SELECT source_stable_name
             FROM pgtrickle.pgt_change_tracking
             WHERE source_relid = $1::regclass
         ), functions AS (
             SELECT p.oid, p.pronamespace, p.proowner, p.proname, p.prolang, p.prorettype,
                    p.proargtypes, p.prosecdef, p.proconfig, p.provolatile, p.proparallel,
                    p.proisstrict, p.proretset, p.prokind, p.proleakproof
             FROM source s
             JOIN pg_catalog.pg_namespace n ON n.nspname = 'pgtrickle_changes'
             JOIN pg_catalog.pg_proc p ON p.pronamespace = n.oid
                                       AND p.proname LIKE 'pg_trickle_cdc_%' || s.source_stable_name
         )
         SELECT jsonb_build_object(
             'functions', COALESCE((
                 SELECT jsonb_agg(jsonb_build_object(
                     'oid', f.oid::bigint,
                     'schema', n.nspname,
                     'owner', pg_catalog.pg_get_userbyid(f.proowner),
                     'name', f.proname,
                     'body_md5', md5(pg_catalog.pg_get_functiondef(f.oid)),
                     'language', l.lanname,
                     'return_type', pg_catalog.format_type(f.prorettype, NULL),
                     'arguments', f.proargtypes::text,
                     'security_definer', f.prosecdef,
                     'configuration', f.proconfig,
                     'volatility', f.provolatile,
                     'parallel', f.proparallel,
                     'strict', f.proisstrict,
                     'returns_set', f.proretset,
                     'kind', f.prokind,
                     'leakproof', f.proleakproof
                 ) ORDER BY f.oid)
                 FROM functions f
                 JOIN pg_catalog.pg_language l ON l.oid = f.prolang
                 JOIN pg_catalog.pg_namespace n ON n.oid = f.pronamespace
             ), '[]'::jsonb),
             'triggers', COALESCE((
                 SELECT jsonb_agg(jsonb_build_object(
                     'oid', t.oid::bigint,
                     'relation_oid', t.tgrelid::bigint,
                     'name', t.tgname,
                     'function_oid', t.tgfoid::bigint,
                     'enabled', t.tgenabled,
                     'type', t.tgtype,
                     'constraint_oid', t.tgconstraint::bigint,
                     'deferrable', t.tgdeferrable,
                     'initially_deferred', t.tginitdeferred,
                     'internal', t.tgisinternal,
                     'arguments_hex', encode(t.tgargs, 'hex'),
                     'definition', pg_catalog.pg_get_triggerdef(t.oid, true)
                 ) ORDER BY t.tgrelid, t.oid)
                 FROM pg_catalog.pg_trigger t
                 WHERE t.tgfoid IN (SELECT oid FROM functions)
             ), '[]'::jsonb)
         )::text",
    )
    .bind(hypertable)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read capture identity: {error}"))
}

async fn pending_cdc_snapshot(db: &E2eDb, hypertable: &str) -> String {
    let source_oid = db.table_oid(hypertable).await as i64;
    let buffer = db.change_buffer_table(source_oid).await;
    db.query_scalar(&format!(
        "SELECT COALESCE(jsonb_agg(to_jsonb(cdc) ORDER BY to_jsonb(cdc)::text)::text, '[]') FROM {buffer} cdc"
    ))
    .await
}

async fn persisted_topology_snapshot(db: &E2eDb, st_name: &str, source: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT (d.column_snapshot->'partition_descendants')::text
         FROM pgtrickle.pgt_stream_tables st
         JOIN pgtrickle.pgt_dependencies d USING (pgt_id)
         WHERE (st.pgt_schema || '.' || st.pgt_name = $1 OR st.pgt_name = $1)
           AND d.source_relid = $2::regclass",
    )
    .bind(st_name)
    .bind(source)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to read persisted topology for {st_name}: {error}"))
}

async fn st_state(db: &E2eDb, st_name: &str) -> (String, bool, String, Option<String>) {
    sqlx::query_as(
        "SELECT status, needs_reinit, effective_refresh_mode, frontier::text
         FROM pgtrickle.pgt_stream_tables
         WHERE pgt_schema || '.' || pgt_name = $1
            OR pgt_name = $1",
    )
    .bind(st_name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|e| panic!("failed to query pgt_stream_tables for {st_name}: {e}"))
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_repro_1656_auto_row_cdc_rebuild_columnstore_and_heap_control() {
    let db = E2eDb::new().await.with_extension().await;
    let ts_ver = setup_timescaledb(&db).await;
    if let Ok(expected) = std::env::var("TIMESCALEDB_EXPECTED_VERSION")
        && !expected.is_empty()
    {
        assert_eq!(ts_ver, expected, "expected pinned TimescaleDB {expected}");
    } else {
        assert!(!ts_ver.is_empty(), "timescaledb version must be non-empty");
    }

    // Verify server default is statement mode before creating any stream tables.
    let default_trig_mode: String = db.show_setting("pg_trickle.cdc_trigger_mode").await;
    assert_eq!(default_trig_mode, "statement");

    db.execute_seq(&[
        "CREATE SCHEMA tm",
        "CREATE TABLE tm.h (id INT NOT NULL, d DATE NOT NULL, a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('tm.h', by_range('d', interval '30 days'))",
        "INSERT INTO tm.h
         SELECT g, (date '2026-01-01' + ((g % 300) || ' days')::interval)::date, g, g * 10
         FROM generate_series(1, 600) g",
        "ALTER TABLE tm.h SET (timescaledb.enable_columnstore, timescaledb.orderby = 'd, id')",
        "SELECT count(compress_chunk(c)) FROM show_chunks('tm.h', older_than => date '2026-06-01') c",
        // Ordinary heap & declarative partition controls in the same database.
        "CREATE TABLE tm.heap_ctrl (id INT PRIMARY KEY, v INT NOT NULL)",
        "INSERT INTO tm.heap_ctrl VALUES (1, 100), (2, 200)",
        "CREATE TABLE tm.part_ctrl (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE tm.part_ctrl_p1 PARTITION OF tm.part_ctrl FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE tm.part_ctrl_p2 PARTITION OF tm.part_ctrl FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
        "INSERT INTO tm.part_ctrl VALUES (1, '2026-01-10', 50), (2, '2026-02-10', 60)",
    ])
    .await;

    let q_s1 = "SELECT id, d, a FROM tm.h";
    let q_s2 = "SELECT d, SUM(b)::bigint AS total_b, COUNT(*) AS cnt FROM tm.h GROUP BY d";
    let q_heap = "SELECT id, v FROM tm.heap_ctrl";
    let q_part = "SELECT d, SUM(v)::bigint AS total_v FROM tm.part_ctrl GROUP BY d";

    // Repro A/C (#1656): create first and second STs under default `statement`
    // mode without overriding pg_trickle.cdc_trigger_mode.
    db.create_st("tm.s1", q_s1, "1h", "DIFFERENTIAL").await;
    db.create_st("tm.s2", q_s2, "1h", "DIFFERENTIAL").await;
    db.create_st("tm.heap_st", q_heap, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("tm.part_st", q_part, "1h", "DIFFERENTIAL")
        .await;

    e2e::timescaledb::assert_cdc_mode(&db, "tm.h", e2e::timescaledb::CdcMode::Row).await;
    e2e::timescaledb::assert_cdc_mode(&db, "tm.heap_ctrl", e2e::timescaledb::CdcMode::Statement)
        .await;
    e2e::timescaledb::assert_cdc_mode(&db, "tm.part_ctrl", e2e::timescaledb::CdcMode::Row).await;

    // Verify both consumers share one CDC tracking/buffer entry on tm.h.
    let tracking_rows: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_change_tracking WHERE source_relid = {}::oid",
            db.table_oid("tm.h").await
        ))
        .await;
    assert_eq!(tracking_rows, 1);

    // Compressed + uncompressed DML on tm.h.
    db.execute_seq(&[
        "INSERT INTO tm.h VALUES (5001, date '2026-02-10', 1, 1)",
        "UPDATE tm.h SET a = -a, b = b + 5 WHERE id IN (10, 590)",
        "DELETE FROM tm.h WHERE id IN (11, 591)",
    ])
    .await;

    let (_, _, _, frontier_before_s1) = st_state(&db, "tm.s1").await;
    db.refresh_st("tm.s1").await;
    let (action_s1, status_s1, _) = latest_refresh_action_and_status(&db, "tm.s1").await;
    assert_eq!(
        (action_s1.as_str(), status_s1.as_str()),
        ("DIFFERENTIAL", "COMPLETED")
    );
    let (st_status, needs_reinit, eff_mode, frontier_after_s1) = st_state(&db, "tm.s1").await;
    assert_eq!(st_status, "ACTIVE");
    assert!(!needs_reinit);
    assert_eq!(eff_mode, "DIFFERENTIAL");
    assert_ne!(frontier_before_s1, frontier_after_s1);
    db.assert_st_matches_query("tm.s1", q_s1).await;

    // Keep pending CDC on both tm.h and tm.heap_ctrl BEFORE rebuild_cdc_triggers(),
    // then rebuild under server-default `statement` mode (#1656 repro D).
    db.execute_seq(&[
        "INSERT INTO tm.h VALUES (5002, date '2026-03-10', 77, 770)",
        "UPDATE tm.h SET a = a + 1 WHERE id = 12",
        "INSERT INTO tm.heap_ctrl VALUES (3, 300)",
        "INSERT INTO tm.part_ctrl VALUES (3, '2026-02-20', 70)",
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SELECT pgtrickle.rebuild_cdc_triggers()",
    ])
    .await;

    e2e::timescaledb::assert_cdc_mode(&db, "tm.h", e2e::timescaledb::CdcMode::Row).await;
    e2e::timescaledb::assert_cdc_mode(&db, "tm.heap_ctrl", e2e::timescaledb::CdcMode::Statement)
        .await;
    e2e::timescaledb::assert_cdc_mode(&db, "tm.part_ctrl", e2e::timescaledb::CdcMode::Row).await;

    // Post-rebuild DML across compressed & uncompressed chunks + decompress/recompress.
    db.execute_seq(&[
        "SELECT count(decompress_chunk(c, if_compressed => true)) FROM show_chunks('tm.h', older_than => date '2026-03-01') c",
        "DELETE FROM tm.h WHERE id = 15",
        "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('tm.h', older_than => date '2026-03-01') c",
        "INSERT INTO tm.h VALUES (5003, date '2026-01-15', 88, 880)",
    ])
    .await;

    for (st, q, expected_action) in [
        ("tm.s1", q_s1, "REINITIALIZE"),
        ("tm.s2", q_s2, "REINITIALIZE"),
        ("tm.heap_st", q_heap, "DIFFERENTIAL"),
        ("tm.part_st", q_part, "DIFFERENTIAL"),
    ] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            (expected_action, "COMPLETED"),
            "unexpected recovery strategy for {st} after columnstore storage changes"
        );
        db.assert_st_matches_query(st, q).await;
    }
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_repro_1657_drop_detach_zero_dml_and_detached_write_isolation() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA dc",
        "CREATE TABLE dc.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('dc.h', by_range('d', interval '1 month'))",
        "INSERT INTO dc.h
         SELECT g, (date '2024-01-01' + make_interval(months => (g - 1) / 200, days => g % 28))::date, 1
         FROM generate_series(1, 1200) g",
    ])
    .await;

    let q_detail = "SELECT id, d, v FROM dc.h";
    let q_agg = "SELECT date_trunc('month', d::timestamp)::date AS m, count(*)::bigint AS n, sum(v)::bigint AS s FROM dc.h GROUP BY 1";
    db.create_st("dc.detail_st", q_detail, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("dc.agg_st", q_agg, "1h", "DIFFERENTIAL").await;
    db.assert_st_matches_query("dc.detail_st", q_detail).await;
    db.assert_st_matches_query("dc.agg_st", q_agg).await;

    // 1. Control DELETE -> DIFFERENTIAL refresh matches.
    db.execute("DELETE FROM dc.h WHERE d < date '2024-02-01'")
        .await;
    for (st, q) in [("dc.detail_st", q_detail), ("dc.agg_st", q_agg)] {
        db.refresh_st(st).await;
        let (action, _, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(action, "DIFFERENTIAL");
        db.assert_st_matches_query(st, q).await;
    }

    // 2. drop_chunks() with ZERO intervening DML must NOT return NO_DATA;
    //    must recover both consumers via protected REINITIALIZE.
    let reinits_before = refresh_history_action_count(&db, "dc.agg_st", "REINITIALIZE").await;
    db.execute("SELECT drop_chunks('dc.h', older_than => date '2024-03-01')")
        .await;
    for (st, q) in [("dc.detail_st", q_detail), ("dc.agg_st", q_agg)] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("REINITIALIZE", "COMPLETED"),
            "{st} must detect zero-DML drop_chunks() instead of returning NO_DATA"
        );
        let (st_status, needs_reinit, _, _) = st_state(&db, st).await;
        assert_eq!(st_status, "ACTIVE");
        assert!(!needs_reinit);
        db.assert_st_matches_query(st, q).await;
    }
    let reinits_after = refresh_history_action_count(&db, "dc.agg_st", "REINITIALIZE").await;
    assert_eq!(reinits_after, reinits_before + 1);

    // 3. detach_chunk() with user & decoy triggers + detached-chunk writes
    //    BEFORE and AFTER refresh cleanup.
    let chunk_fqn: String = db
        .query_scalar("SELECT c::text FROM show_chunks('dc.h') c ORDER BY c LIMIT 1")
        .await;
    let (slice_dim, slice_start, slice_end): (String, String, String) = sqlx::query_as(
        "SELECT primary_dimension::text, range_start::text, range_end::text \
         FROM timescaledb_information.chunks \
         WHERE format('%I.%I', chunk_schema, chunk_name) = $1",
    )
    .bind(&chunk_fqn)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let h_oid = db.table_oid("dc.h").await as i64;
    let buffer_tbl = db.change_buffer_table(h_oid).await;

    db.execute_seq(&[
        "CREATE FUNCTION dc.user_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        &format!(
            "CREATE TRIGGER user_audit_trig AFTER INSERT ON {chunk_fqn} FOR EACH ROW EXECUTE FUNCTION dc.user_noop()"
        ),
        &format!(
            "CREATE TRIGGER pg_trickle_cdc_decoy AFTER INSERT ON {chunk_fqn} FOR EACH ROW EXECUTE FUNCTION dc.user_noop()"
        ),
        &format!("CALL detach_chunk('{chunk_fqn}')"),
    ])
    .await;

    // Write directly into the detached chunk BEFORE refresh triggers cleanup:
    // detach_guard_sql in the row trigger must prevent CDC buffer contamination!
    let buf_rows_before: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buffer_tbl} WHERE action IN ('I', 'D')"
        ))
        .await;
    db.execute(&format!(
        "INSERT INTO {chunk_fqn} VALUES (99001, date '2024-03-15', 777)"
    ))
    .await;
    let buf_rows_after_detached_write: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buffer_tbl} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(
        buf_rows_after_detached_write, buf_rows_before,
        "detached chunk write before refresh must not enter change buffer"
    );

    // Refresh with ZERO DML on parent hypertable dc.h -> REINITIALIZE + trigger cleanup.
    for (st, q) in [("dc.detail_st", q_detail), ("dc.agg_st", q_agg)] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("REINITIALIZE", "COMPLETED")
        );
        db.assert_st_matches_query(st, q).await;
        let (_, needs_reinit, _, _) = st_state(&db, st).await;
        assert!(
            !needs_reinit,
            "successful recovery must clear needs_reinit for {st}"
        );
    }

    // Verified pg_trickle trigger was dropped from detached chunk; user + decoy triggers remain.
    let remaining_pgt_trigs: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pg_trigger t
             JOIN pg_proc p ON p.oid = t.tgfoid
             JOIN pg_namespace pn ON pn.oid = p.pronamespace
             WHERE t.tgrelid = '{chunk_fqn}'::regclass
               AND pn.nspname = 'pgtrickle_changes'"
        ))
        .await;
    assert_eq!(remaining_pgt_trigs, 0);

    let remaining_user_trigs: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pg_trigger
             WHERE tgrelid = '{chunk_fqn}'::regclass
               AND tgname IN ('user_audit_trig', 'pg_trickle_cdc_decoy')"
        ))
        .await;
    assert_eq!(remaining_user_trigs, 2);

    // Further writes to the detached chunk AFTER cleanup must also not contaminate dc.h streams.
    db.execute(&format!(
        "INSERT INTO {chunk_fqn} VALUES (99002, date '2024-03-16', 888)"
    ))
    .await;
    db.execute("INSERT INTO dc.h VALUES (99003, date '2024-05-15', 5)")
        .await;
    let h_oid = db.table_oid("dc.h").await as i64;
    let buffer_tbl = db.change_buffer_table(h_oid).await;
    for (st, q) in [("dc.detail_st", q_detail), ("dc.agg_st", q_agg)] {
        let (_, needs_reinit, _, _) = st_state(&db, st).await;
        assert!(
            !needs_reinit,
            "ordinary DML must not set needs_reinit for {st}"
        );
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        let frontier_after: String = db
            .query_scalar(&format!(
                "SELECT jsonb_build_object(\
                     'frontier', st.frontier->'sources'->'{h_oid}'->>'lsn', \
                     'marker', (SELECT max(lsn)::text FROM {buffer_tbl} WHERE action = 'T'))::text \
                 FROM pgtrickle.pgt_stream_tables st \
                 WHERE st.pgt_schema = 'dc' AND st.pgt_name = 'detail_st'"
            ))
            .await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("DIFFERENTIAL", "COMPLETED"),
            "ordinary post-recovery insert should be differential; reason={:?}; frontier={frontier_after}",
            latest_refresh_reason(&db, st).await,
        );
        db.assert_st_matches_query(st, q).await;
    }

    // A changed populated reattachment cannot reuse the ordinary rollover path.
    let attach_sql = format!(
        "CALL attach_chunk('dc.h'::regclass, '{chunk_fqn}'::regclass, \
         jsonb_build_object('{slice_dim}', jsonb_build_array( \
             '{slice_start}'::date, '{slice_end}'::date)))"
    );
    db.execute(&attach_sql).await;
    db.execute("INSERT INTO dc.h VALUES (99004, date '2024-06-15', 6)")
        .await;
    db.refresh_st("dc.detail_st").await;
    let (reattach_action, reattach_status, _) =
        latest_refresh_action_and_status(&db, "dc.detail_st").await;
    assert_eq!(
        (reattach_action.as_str(), reattach_status.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "reattachment with detached writes must recover rather than certify chunk addition"
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "dc.h").await > 0,
        "first consumer recovery must retain source changes needed by a slower consumer"
    );
    db.refresh_st("dc.agg_st").await;
    let (slow_reattach_action, slow_reattach_status, _) =
        latest_refresh_action_and_status(&db, "dc.agg_st").await;
    assert_eq!(
        (slow_reattach_action.as_str(), slow_reattach_status.as_str()),
        ("REINITIALIZE", "COMPLETED")
    );
    db.assert_st_matches_query("dc.detail_st", q_detail).await;
    db.assert_st_matches_query("dc.agg_st", q_agg).await;
    let remaining_user_trigs: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pg_trigger WHERE tgrelid = '{chunk_fqn}'::regclass \
             AND tgname IN ('user_audit_trig', 'pg_trickle_cdc_decoy')"
        ))
        .await;
    assert_eq!(
        remaining_user_trigs, 2,
        "reattachment recovery must preserve user-defined triggers"
    );

    // Detach, modify the same chunk while detached, and reattach it before
    // either consumer refreshes. The relation OID/range are unchanged, but
    // TimescaleDB's chunk creation metadata must prevent continuity reuse.
    let chunk_oid: i64 = db
        .query_scalar(&format!("SELECT '{chunk_fqn}'::regclass::oid::bigint"))
        .await;
    let creation_time_before: String = sqlx::query_scalar(
        "SELECT extract(epoch FROM chunk_creation_time)::text
         FROM timescaledb_information.chunks
         WHERE format('%I.%I', chunk_schema, chunk_name) = $1",
    )
    .bind(&chunk_fqn)
    .fetch_one(&db.pool)
    .await
    .unwrap();

    db.execute("UPDATE dc.h SET v = v + 1 WHERE id = 99004 AND d = date '2024-06-15'")
        .await;
    db.refresh_st("dc.detail_st").await;
    let (pending_action, pending_status, _) =
        latest_refresh_action_and_status(&db, "dc.detail_st").await;
    assert_eq!(
        (pending_action.as_str(), pending_status.as_str()),
        ("DIFFERENTIAL", "COMPLETED")
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "dc.h").await > 0,
        "the slower consumer must retain the source update before transient reattachment"
    );

    db.execute(&format!("CALL detach_chunk('{chunk_fqn}')"))
        .await;
    db.execute(&format!(
        "INSERT INTO {chunk_fqn} VALUES (99005, '{slice_start}'::date + 1, 9)"
    ))
    .await;
    let detached_dml_before: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buffer_tbl} WHERE action IN ('I', 'D')"
        ))
        .await;
    db.execute(&attach_sql).await;
    let detached_dml_after: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buffer_tbl} WHERE action IN ('I', 'D')"
        ))
        .await;
    assert_eq!(
        detached_dml_after, detached_dml_before,
        "detached writes must not be attributed as ordinary hypertable CDC"
    );
    assert_eq!(
        db.query_scalar::<i64>(&format!("SELECT '{chunk_fqn}'::regclass::oid::bigint"))
            .await,
        chunk_oid,
        "reattachment must exercise the same relation OID"
    );
    let creation_time_after: String = sqlx::query_scalar(
        "SELECT extract(epoch FROM chunk_creation_time)::text
         FROM timescaledb_information.chunks
         WHERE format('%I.%I', chunk_schema, chunk_name) = $1",
    )
    .bind(&chunk_fqn)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_ne!(
        creation_time_before, creation_time_after,
        "TimescaleDB must identify the reattached chunk membership generation"
    );

    db.refresh_st("dc.detail_st").await;
    let (transient_action, transient_status, _) =
        latest_refresh_action_and_status(&db, "dc.detail_st").await;
    assert_eq!(
        (transient_action.as_str(), transient_status.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "same-OID reattachment with detached writes must recover conservatively"
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "dc.h").await > 0,
        "fast consumer recovery must retain CDC required by the slower consumer"
    );
    db.refresh_st("dc.agg_st").await;
    let (slow_transient_action, slow_transient_status, _) =
        latest_refresh_action_and_status(&db, "dc.agg_st").await;
    assert_eq!(
        (
            slow_transient_action.as_str(),
            slow_transient_status.as_str()
        ),
        ("REINITIALIZE", "COMPLETED")
    );
    db.assert_st_matches_query("dc.detail_st", q_detail).await;
    db.assert_st_matches_query("dc.agg_st", q_agg).await;
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_scheduled_zero_dml_drop_detach_and_concurrency() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    setup_timescaledb(&db).await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "scheduler must be running"
    );

    db.execute_seq(&[
        "CREATE SCHEMA sd",
        "CREATE TABLE sd.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('sd.h', by_range('d', interval '1 month'))",
        "INSERT INTO sd.h VALUES
            (1, '2025-01-10', 10),
            (2, '2025-02-10', 20),
            (3, '2025-03-10', 30)",
    ])
    .await;

    let q_agg = "SELECT date_trunc('month', d::timestamp)::date AS m, SUM(v)::bigint AS total FROM sd.h GROUP BY 1";
    let q_det = "SELECT id, d, v FROM sd.h";
    db.create_st("sd.agg_st", q_agg, "1s", "DIFFERENTIAL").await;
    db.create_st("sd.det_st", q_det, "1s", "DIFFERENTIAL").await;
    db.assert_st_matches_query("sd.agg_st", q_agg).await;
    db.assert_st_matches_query("sd.det_st", q_det).await;

    // Scheduled zero-DML drop_chunks() convergence.
    db.execute("SELECT drop_chunks('sd.h', older_than => date '2025-02-01')")
        .await;
    assert!(
        db.wait_for_condition(
            "scheduled streams converge after zero-DML drop_chunks",
            "SELECT (SELECT count(*) FROM sd.agg_st) = 2 AND (SELECT count(*) FROM sd.det_st) = 2",
            std::time::Duration::from_secs(45),
            std::time::Duration::from_millis(200),
        )
        .await
    );
    db.assert_st_matches_query("sd.agg_st", q_agg).await;
    db.assert_st_matches_query("sd.det_st", q_det).await;

    // Scheduled zero-DML detach_chunk() + detached write isolation + concurrent parent DML.
    let chunk_fqn: String = db
        .query_scalar("SELECT c::text FROM show_chunks('sd.h') c ORDER BY c LIMIT 1")
        .await;
    db.execute(&format!("CALL detach_chunk('{chunk_fqn}')"))
        .await;
    db.execute(&format!(
        "INSERT INTO {chunk_fqn} VALUES (999, date '2025-02-15', 9999)"
    ))
    .await;
    assert!(
        db.wait_for_condition(
            "scheduled streams converge after zero-DML detach_chunk",
            "SELECT (SELECT count(*) FROM sd.agg_st) = 1 AND (SELECT count(*) FROM sd.det_st) = 1",
            std::time::Duration::from_secs(45),
            std::time::Duration::from_millis(200),
        )
        .await
    );
    db.assert_st_matches_query("sd.agg_st", q_agg).await;
    db.assert_st_matches_query("sd.det_st", q_det).await;

    // Direct chunk TRUNCATE does not fire the hypertable root's statement trigger.
    // Its storage identity change must still force scheduled protected recovery.
    let chunk_fqn: String = db
        .query_scalar("SELECT tableoid::regclass::text FROM sd.h LIMIT 1")
        .await;
    let agg_reinits = refresh_history_action_count(&db, "sd.agg_st", "REINITIALIZE").await;
    let det_reinits = refresh_history_action_count(&db, "sd.det_st", "REINITIALIZE").await;
    db.execute(&format!("TRUNCATE TABLE ONLY {chunk_fqn}"))
        .await;
    assert!(
        db.wait_for_condition(
            "scheduled streams recover after direct chunk TRUNCATE",
            &format!(
                "SELECT (SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history h \
                   JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                   WHERE st.pgt_name = 'agg_st' AND h.action = 'REINITIALIZE' \
                     AND h.status = 'COMPLETED') > {agg_reinits} \
                 AND (SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history h \
                   JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                   WHERE st.pgt_name = 'det_st' AND h.action = 'REINITIALIZE' \
                     AND h.status = 'COMPLETED') > {det_reinits}"
            ),
            std::time::Duration::from_secs(45),
            std::time::Duration::from_millis(200),
        )
        .await,
        "direct chunk TRUNCATE must not be certified as NO_DATA"
    );
    db.assert_st_matches_query("sd.agg_st", q_agg).await;
    db.assert_st_matches_query("sd.det_st", q_det).await;

    // Concurrent writers across existing and new chunks while scheduler refreshes.
    let pool_clone = db.pool.clone();
    let writer = tokio::spawn(async move {
        for i in 100..120 {
            let month = if i % 2 == 0 {
                "2025-03-15"
            } else {
                "2025-04-15"
            };
            sqlx::query("INSERT INTO sd.h VALUES ($1, $2::date, $3)")
                .bind(i)
                .bind(month)
                .bind(i)
                .execute(&pool_clone)
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }
    });
    writer.await.unwrap();

    assert!(
        db.wait_for_condition(
            "scheduled streams converge after concurrent multi-chunk writes",
            "SELECT (SELECT count(*) FROM sd.det_st) = (SELECT count(*) FROM sd.h) \
                 AND (SELECT COALESCE(SUM(total), 0) FROM sd.agg_st) = (SELECT COALESCE(SUM(v), 0) FROM sd.h)",
            std::time::Duration::from_secs(45),
            std::time::Duration::from_millis(200),
        )
        .await
    );
    db.assert_st_matches_query("sd.agg_st", q_agg).await;
    db.assert_st_matches_query("sd.det_st", q_det).await;

    // Execute a real native TimescaleDB retention policy job. Keep two consumers
    // at different frontiers so protected recovery cannot discard CDC needed by
    // the slower consumer when old logical chunks disappear without source DML.
    db.execute_seq(&[
        "CREATE TABLE sd.policy_h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('sd.policy_h', by_range('d', interval '1 month'))",
        "INSERT INTO sd.policy_h VALUES
            (1, '2020-01-10', 10),
            (2, '2020-02-10', 20),
            (3, '2099-01-10', 30)",
    ])
    .await;
    let cross_chunk_update =
        sqlx::query("UPDATE sd.policy_h SET d = date '2020-06-10' WHERE id = 3")
            .execute(&db.pool)
            .await
            .expect_err("TimescaleDB does not support UPDATEs that move rows between chunks");
    let cross_chunk_error = cross_chunk_update.to_string();
    assert!(
        cross_chunk_error.to_ascii_lowercase().contains("partition")
            || cross_chunk_error.to_ascii_lowercase().contains("chunk"),
        "expected the upstream chunk-movement rejection, got: {cross_chunk_error}"
    );
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(*) FROM sd.policy_h WHERE id = 3 AND d = date '2099-01-10'",
        )
        .await,
        1,
        "upstream rejection must leave the source row unchanged"
    );
    let policy_query = "SELECT id, d, v FROM sd.policy_h";
    db.create_st("sd.policy_fast", policy_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("sd.policy_slow", policy_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("UPDATE sd.policy_h SET v = v + 1 WHERE id = 3")
        .await;
    db.refresh_st("sd.policy_fast").await;
    assert_eq!(
        latest_refresh_action_and_status(&db, "sd.policy_fast")
            .await
            .0,
        "DIFFERENTIAL"
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "sd.policy_h").await > 0,
        "the slow consumer must retain its pre-policy CDC row"
    );

    let retention_job_id: i32 = db
        .query_scalar("SELECT add_retention_policy('sd.policy_h', INTERVAL '1 year')")
        .await;
    let (retention_job_owner, retention_source_owner): (String, String) = sqlx::query_as(
        "SELECT j.owner::text, pg_get_userbyid(c.relowner)::text
         FROM timescaledb_information.jobs j
         JOIN pg_catalog.pg_class c ON c.oid = 'sd.policy_h'::regclass
         WHERE j.job_id = $1 AND j.hypertable_schema = 'sd' AND j.hypertable_name = 'policy_h'",
    )
    .bind(retention_job_id)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to inspect retention policy ownership: {error}"));
    assert_eq!(
        retention_job_owner, retention_source_owner,
        "the native retention job must run as its hypertable owner"
    );
    db.execute(&format!("CALL run_job({retention_job_id})"))
        .await;
    assert!(
        db.wait_for_condition(
            "native retention policy job success",
            &format!(
                "SELECT COALESCE((SELECT last_run_started_at IS NOT NULL \
                                  AND lower(last_run_status) = 'success' \
                                  FROM timescaledb_information.job_stats \
                                  WHERE job_id = {retention_job_id}), false)"
            ),
            std::time::Duration::from_secs(30),
            std::time::Duration::from_millis(50),
        )
        .await,
        "the manually executed native retention policy job must finish successfully"
    );
    let remaining_chunks: i64 = db
        .query_scalar(
            "SELECT count(*) FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'sd' AND hypertable_name = 'policy_h'",
        )
        .await;
    assert_eq!(
        remaining_chunks, 1,
        "retention must remove the two old chunks"
    );
    let remaining_source_rows: i64 = db.query_scalar("SELECT count(*) FROM sd.policy_h").await;
    assert_eq!(remaining_source_rows, 1);

    for (st, expected_action) in [
        ("sd.policy_fast", "REINITIALIZE"),
        ("sd.policy_slow", "REINITIALIZE"),
    ] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            (expected_action, "COMPLETED"),
            "a native retention policy's zero-DML chunk removal must recover {st}"
        );
        let (stream_status, needs_reinit, mode, _) = st_state(&db, st).await;
        assert_eq!(
            (stream_status.as_str(), needs_reinit, mode.as_str()),
            ("ACTIVE", false, "FULL"),
            "protected recovery must report its FULL baseline execution"
        );
        db.assert_st_matches_query(st, policy_query).await;
        if st == "sd.policy_fast" {
            assert!(
                e2e::timescaledb::pending_buffer_rows(&db, "sd.policy_h").await > 0,
                "fast consumer recovery must preserve CDC for the slow consumer"
            );
        }
    }

    db.execute("UPDATE sd.policy_h SET v = v + 1 WHERE id = 3")
        .await;
    for st in ["sd.policy_fast", "sd.policy_slow"] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("DIFFERENTIAL", "COMPLETED"),
            "healthy source DML after native retention recovery must resume differential maintenance"
        );
        assert_eq!(st_state(&db, st).await.2, "DIFFERENTIAL");
        db.assert_st_matches_query(st, policy_query).await;
    }
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_chunk_rollover_differential_vs_uncertain_recovery() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA cr",
        "CREATE TABLE cr.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('cr.h', by_range('d', interval '30 days'))",
        "INSERT INTO cr.h VALUES (1, '2026-01-10', 10), (2, '2026-02-10', 20)",
    ])
    .await;

    let q = "SELECT d, SUM(v)::bigint AS total, COUNT(*) AS n FROM cr.h GROUP BY d";
    db.create_st("cr.st", q, "1h", "DIFFERENTIAL").await;
    let initial_reinits = refresh_history_action_count(&db, "cr.st", "REINITIALIZE").await;

    // 1. Ordinary chunk creation via new time intervals AND explicit create_chunk + write in one tx.
    db.execute("INSERT INTO cr.h VALUES (3, '2026-04-10', 40), (4, '2026-05-10', 50)")
        .await;
    db.execute_seq(&[
        "BEGIN",
        "SELECT _timescaledb_functions.create_chunk('cr.h'::regclass, jsonb_build_object('d', jsonb_build_array('2027-01-01', '2027-01-31')))",
        "INSERT INTO cr.h VALUES (5, '2027-01-15', 60)",
        "INSERT INTO cr.h VALUES (9, '2027-02-10', 90), (10, '2027-03-10', 100)",
        "SAVEPOINT rollback_chunk_rows",
        "INSERT INTO cr.h VALUES (11, '2027-04-10', 110)",
        "ROLLBACK TO SAVEPOINT rollback_chunk_rows",
        "INSERT INTO cr.h VALUES (12, '2027-04-11', 120)",
        "COMMIT",
    ])
    .await;

    db.refresh_st("cr.st").await;
    let (action, status, _) = latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (action.as_str(), status.as_str()),
        ("DIFFERENTIAL", "COMPLETED"),
        "ordinary chunk rollover must stay DIFFERENTIAL without spurious REINITIALIZE"
    );
    assert_eq!(
        refresh_history_action_count(&db, "cr.st", "REINITIALIZE").await,
        initial_reinits
    );
    db.assert_st_matches_query("cr.st", q).await;

    // 2. Simultaneous chunk addition AND chunk drop between refreshes -> conservative REINITIALIZE.
    db.execute("INSERT INTO cr.h VALUES (6, '2026-07-15', 70)")
        .await;
    let dropped_cnt: i64 = db
        .query_scalar("SELECT COUNT(*) FROM drop_chunks('cr.h', older_than => date '2026-03-01')")
        .await;
    assert!(
        dropped_cnt >= 1,
        "expected drop_chunks to remove at least one chunk before conservative recovery check"
    );
    db.refresh_st("cr.st").await;
    let (action_mixed, status_mixed, _) = latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (action_mixed.as_str(), status_mixed.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "combined chunk addition + removal must recover conservatively"
    );
    db.assert_st_matches_query("cr.st", q).await;

    // 3. Uncertain legacy snapshot simulation (e.g. upgraded from v0.108.3 without
    //    is_hypertable / partition_descendant_oids in column_snapshot) with pending CDC.
    let h_oid = db.table_oid("cr.h").await as i64;
    let buffer_tbl = db.change_buffer_table(h_oid).await;
    db.execute_seq(&[
        "INSERT INTO cr.h VALUES (7, '2026-08-15', 80)",
        &format!(
            "UPDATE pgtrickle.pgt_dependencies
             SET column_snapshot = column_snapshot - 'is_hypertable' - 'source_kind' \
                 - 'hypertable_capture_version' - 'partition_descendant_oids' - 'partition_descendants'
             WHERE source_relid = {h_oid}::oid"
        ),
        &format!("ALTER TABLE {buffer_tbl} DROP COLUMN capture_relid"),
        "SELECT pgtrickle.rebuild_cdc_triggers()",
    ])
    .await;
    db.refresh_st("cr.st").await;
    let (action_uncertain, status_uncertain, _) =
        latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (action_uncertain.as_str(), status_uncertain.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "missing hypertable snapshot metadata must recover conservatively"
    );
    db.assert_st_matches_query("cr.st", q).await;

    // Verify subsequent DML returns to DIFFERENTIAL cleanly.
    db.execute("INSERT INTO cr.h VALUES (8, '2026-09-15', 90)")
        .await;
    db.refresh_st("cr.st").await;
    let (action_after, _, _) = latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(action_after, "DIFFERENTIAL");
    db.assert_st_matches_query("cr.st", q).await;

    // Trigger disable and its continuity fence commit atomically. Re-enabling
    // capture before refresh must not erase the unobserved TRUNCATE window.
    let history_before_disable = refresh_history_action_count(&db, "cr.st", "NO_DATA").await;
    db.execute("ALTER TABLE cr.h DISABLE TRIGGER ALL").await;
    db.execute("TRUNCATE cr.h").await;
    let (disabled_status, _, _, _) = st_state(&db, "cr.st").await;
    assert_eq!(disabled_status, "SUSPENDED");
    assert_eq!(
        refresh_history_action_count(&db, "cr.st", "NO_DATA").await,
        history_before_disable,
        "trigger removal must not certify NO_DATA"
    );
    db.execute("ALTER TABLE cr.h ENABLE TRIGGER ALL").await;
    db.execute("SELECT pgtrickle.resume_stream_table('cr.st')")
        .await;
    db.refresh_st("cr.st").await;
    let (action_disabled, status_disabled, _) =
        latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (action_disabled.as_str(), status_disabled.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "missing hypertable trigger coverage must recover instead of certifying NO_DATA"
    );
    db.assert_st_matches_query("cr.st", q).await;

    let truncate_function: String = db
        .query_scalar(
            "SELECT p.proname::text FROM pg_trigger t
             JOIN pg_proc p ON p.oid = t.tgfoid
             WHERE t.tgrelid = 'cr.h'::regclass AND t.tgname LIKE 'pg_trickle_cdc_truncate_%'",
        )
        .await;
    db.execute("INSERT INTO cr.h VALUES (13, '2026-10-15', 100)")
        .await;
    db.refresh_st("cr.st").await;
    db.execute(&format!(
        "CREATE OR REPLACE FUNCTION pgtrickle_changes.\"{}\"() \
         RETURNS trigger LANGUAGE plpgsql AS $body$ BEGIN\n\
         -- INSERT INTO {buffer_tbl} (action) VALUES ('T');\n\
         -- pg_current_wal_insert_lsn(); capture_relid; TG_RELID\n\
         RETURN NULL; END $body$",
        truncate_function.replace('"', "\"\"")
    ))
    .await;
    db.execute("TRUNCATE cr.h").await;
    db.refresh_st("cr.st").await;
    let (action_bad_body, status_bad_body, _) =
        latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (action_bad_body.as_str(), status_bad_body.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "an incorrectly configured TRUNCATE capture function must not certify NO_DATA"
    );
    db.assert_st_matches_query("cr.st", q).await;

    // A same-named chunk row trigger with WHEN (false) must not pass the
    // capture inventory check or let an uncaptured update certify NO_DATA.
    db.execute("INSERT INTO cr.h VALUES (20, '2027-04-11', 200)")
        .await;
    db.refresh_st("cr.st").await;
    let (healthy_action, healthy_status, _) = latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (healthy_action.as_str(), healthy_status.as_str()),
        ("DIFFERENTIAL", "COMPLETED")
    );
    let (drop_row_trigger, muted_row_trigger): (String, String) = sqlx::query_as(
        "SELECT format('DROP TRIGGER %I ON %I.%I', t.tgname, n.nspname, c.relname),
                format('CREATE TRIGGER %I AFTER INSERT OR UPDATE OR DELETE ON %I.%I \
                        FOR EACH ROW WHEN (false) EXECUTE FUNCTION %I.%I()',
                       t.tgname, n.nspname, c.relname, pn.nspname, p.proname)
         FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         JOIN pg_catalog.pg_trigger t ON t.tgrelid = c.oid
         JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
         JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace
         WHERE c.oid = (SELECT tableoid FROM cr.h WHERE id = 20 AND d = DATE '2027-04-11')
           AND t.tgname = (SELECT tgname FROM pg_catalog.pg_trigger
                           WHERE tgrelid = 'cr.h'::regclass
                             AND (tgtype::int & 1) = 1 LIMIT 1)",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    db.execute(&drop_row_trigger).await;
    db.execute(&muted_row_trigger).await;
    db.execute("UPDATE cr.h SET v = v + 1 WHERE id = 20 AND d = DATE '2027-04-11'")
        .await;
    db.refresh_st("cr.st").await;
    let (muted_action, muted_status, _) = latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (muted_action.as_str(), muted_status.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "a chunk trigger WHEN clause that suppresses CDC must force protected recovery"
    );
    db.assert_st_matches_query("cr.st", q).await;

    // Direct chunk TRUNCATE bypasses the root statement trigger; the persisted
    // storage identity must prevent a manual NO_DATA certification.
    let chunk_fqn: String = db
        .query_scalar("SELECT tableoid::regclass::text FROM cr.h LIMIT 1")
        .await;
    db.execute(&format!("TRUNCATE TABLE ONLY {chunk_fqn}"))
        .await;
    db.refresh_st("cr.st").await;
    let (chunk_truncate_action, chunk_truncate_status, _) =
        latest_refresh_action_and_status(&db, "cr.st").await;
    assert_eq!(
        (
            chunk_truncate_action.as_str(),
            chunk_truncate_status.as_str()
        ),
        ("REINITIALIZE", "COMPLETED"),
        "direct chunk TRUNCATE without ordinary source DML must recover"
    );
    db.assert_st_matches_query("cr.st", q).await;
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_populated_attach_without_source_dml_reinitializes() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA pa",
        // Allocate this candidate chunk relation before the hypertable so
        // its OID sorts before the root during the detach-lock regression.
        "CREATE TABLE pa.attached (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (d, id))",
        "ALTER TABLE pa.attached ADD CONSTRAINT attached_range CHECK (d >= DATE '2027-01-01' AND d < DATE '2027-02-01')",
        "INSERT INTO pa.attached VALUES (2, '2027-01-10', 20), (3, '2027-01-11', 30)",
        "CREATE TABLE pa.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (d, id))",
        "SELECT create_hypertable('pa.h', by_range('d', interval '1 month'))",
        "INSERT INTO pa.h VALUES (1, '2026-01-10', 10)",
    ])
    .await;

    let query = "SELECT d, SUM(v)::bigint AS total, COUNT(*)::bigint AS n FROM pa.h GROUP BY d";
    db.create_st("pa.st", query, "1h", "DIFFERENTIAL").await;
    db.create_st("pa.st_slow", query, "1h", "DIFFERENTIAL")
        .await;

    // Leave an independently required CDC row behind on the slower consumer.
    db.execute("INSERT INTO pa.h VALUES (4, '2026-03-10', 40)")
        .await;
    db.refresh_st("pa.st").await;
    let (rollover_action, _, _) = latest_refresh_action_and_status(&db, "pa.st").await;
    assert_eq!(rollover_action, "DIFFERENTIAL");

    // TimescaleDB 2.31.2–2.32.3 supports attaching a populated ordinary table
    // as a new chunk. The attach performs no DML against the hypertable root.
    db.execute("CALL attach_chunk('pa.h'::regclass, 'pa.attached'::regclass, jsonb_build_object('d', jsonb_build_array(DATE '2027-01-01', DATE '2027-02-01'))) ")
        .await;

    let attached_rows: i64 = db
        .query_scalar("SELECT COUNT(*) FROM pa.h WHERE d >= DATE '2027-01-01'")
        .await;
    assert_eq!(attached_rows, 2);

    db.refresh_st("pa.st").await;
    let (action, status, _) = latest_refresh_action_and_status(&db, "pa.st").await;
    assert_eq!(
        (action.as_str(), status.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "a populated attachment without captured root DML must not be accepted as an ordinary rollover"
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "pa.h").await > 0,
        "reinitializing one consumer must preserve CDC rows required by the slower consumer"
    );
    db.refresh_st("pa.st_slow").await;
    let (slow_action, slow_status, _) = latest_refresh_action_and_status(&db, "pa.st_slow").await;
    assert_eq!(
        (slow_action.as_str(), slow_status.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "every consumer must recover from an unproven populated attachment"
    );
    for st in ["pa.st", "pa.st_slow"] {
        let (stream_status, needs_reinit, _, _) = st_state(&db, st).await;
        assert_eq!(stream_status, "ACTIVE");
        assert!(!needs_reinit);
    }
    db.assert_st_matches_query("pa.st", query).await;
    db.assert_st_matches_query("pa.st_slow", query).await;

    let source_oid = db.table_oid("pa.h").await as i64;
    let chunk_oid = db.table_oid("pa.attached").await as i64;
    assert!(
        chunk_oid < source_oid,
        "the preexisting attached chunk must have a lower OID than its hypertable"
    );

    // TimescaleDB detach takes the hypertable lock before the chunk lock.
    // Hold that root lock, start reconciliation, then detach while refresh is
    // waiting. Parent-first acquisition must leave the lower-OID chunk free.
    let mut detach_tx = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE pa.h IN SHARE UPDATE EXCLUSIVE MODE")
        .execute(&mut *detach_tx)
        .await
        .unwrap();
    let mut refresh_conn = db.pool.acquire().await.unwrap();
    let refresh_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *refresh_conn)
        .await
        .unwrap();
    let refresh_task = tokio::spawn(async move {
        sqlx::query("SELECT pgtrickle.refresh_stream_table('pa.st')")
            .execute(&mut *refresh_conn)
            .await
    });
    assert!(
        db.wait_for_condition(
            "refresh waits for the hypertable root lock",
            &format!(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks \
                 WHERE pid = {refresh_pid} AND relation = 'pa.h'::regclass \
                   AND mode = 'ShareUpdateExclusiveLock' AND NOT granted)"
            ),
            std::time::Duration::from_secs(10),
            std::time::Duration::from_millis(20),
        )
        .await,
        "refresh must reach the root lock barrier"
    );
    let chunk_locked: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks \
             WHERE pid = {refresh_pid} AND relation = {chunk_oid}::oid \
               AND granted)"
        ))
        .await;
    assert!(
        !chunk_locked,
        "refresh must not hold any child lock while waiting for its hypertable root"
    );
    sqlx::query("CALL detach_chunk('pa.attached'::regclass)")
        .execute(&mut *detach_tx)
        .await
        .unwrap();
    detach_tx.commit().await.unwrap();
    refresh_task.await.unwrap().unwrap();

    let (detach_action, detach_status, _) = latest_refresh_action_and_status(&db, "pa.st").await;
    assert_eq!(
        (detach_action.as_str(), detach_status.as_str()),
        ("REINITIALIZE", "COMPLETED"),
        "zero-DML detach racing with refresh must not certify NO_DATA"
    );
    db.refresh_st("pa.st_slow").await;
    let (slow_detach_action, slow_detach_status, _) =
        latest_refresh_action_and_status(&db, "pa.st_slow").await;
    assert_eq!(
        (slow_detach_action.as_str(), slow_detach_status.as_str()),
        ("REINITIALIZE", "COMPLETED")
    );
    db.assert_st_matches_query("pa.st", query).await;
    db.assert_st_matches_query("pa.st_slow", query).await;
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_split_merge_replacement_reinitializes_each_consumer() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;
    db.execute_seq(&[
        "CREATE SCHEMA rw",
        "CREATE TABLE rw.h (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v INT NOT NULL, PRIMARY KEY (id, ts))",
        "SELECT create_hypertable('rw.h', by_range('ts', interval '30 days'))",
        "INSERT INTO rw.h VALUES (1, '2026-01-05', 10), (2, '2026-01-10', 20)",
    ])
    .await;

    let query = "SELECT id, ts, v FROM rw.h";
    db.create_st("rw.fast", query, "1h", "DIFFERENTIAL").await;
    db.create_st("rw.slow", query, "1h", "DIFFERENTIAL").await;

    db.execute("INSERT INTO rw.h VALUES (3, '2026-01-12', 30)")
        .await;
    db.refresh_st("rw.fast").await;
    assert_eq!(
        latest_refresh_action_and_status(&db, "rw.fast").await.0,
        "DIFFERENTIAL"
    );
    assert!(e2e::timescaledb::pending_buffer_rows(&db, "rw.h").await > 0);

    let chunks_before: i64 = db
        .query_scalar("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'rw' AND hypertable_name = 'h'")
        .await;
    db.execute(
        "DO $$ DECLARE c regclass; BEGIN
             SELECT format('%I.%I', chunk_schema, chunk_name)::regclass INTO c
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'rw' AND hypertable_name = 'h'
               AND range_start <= timestamptz '2026-01-15'
               AND range_end > timestamptz '2026-01-15';
             CALL split_chunk(c, timestamptz '2026-01-15');
         END $$",
    )
    .await;
    let chunks_after_split: i64 = db
        .query_scalar("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'rw' AND hypertable_name = 'h'")
        .await;
    assert_eq!(chunks_after_split, chunks_before + 1);

    for (st, action) in [("rw.fast", "REINITIALIZE"), ("rw.slow", "REINITIALIZE")] {
        db.refresh_st(st).await;
        let (observed, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!((observed.as_str(), status.as_str()), (action, "COMPLETED"));
        db.assert_st_matches_query(st, query).await;
        if st == "rw.fast" {
            assert!(
                e2e::timescaledb::pending_buffer_rows(&db, "rw.h").await > 0,
                "fast-consumer recovery must retain CDC needed by the slow consumer"
            );
        }
    }

    db.execute(
        "DO $$ DECLARE cs regclass[]; BEGIN
             SELECT array_agg(format('%I.%I', chunk_schema, chunk_name)::regclass ORDER BY range_start)
             INTO cs
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'rw' AND hypertable_name = 'h'
               AND (range_start = timestamptz '2026-01-15' OR range_end = timestamptz '2026-01-15');
             CALL merge_chunks(cs);
         END $$",
    )
    .await;
    let chunks_after_merge: i64 = db
        .query_scalar("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'rw' AND hypertable_name = 'h'")
        .await;
    assert_eq!(chunks_after_merge, chunks_before);
    for st in ["rw.fast", "rw.slow"] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("REINITIALIZE", "COMPLETED")
        );
        db.assert_st_matches_query(st, query).await;
    }

    let reinits = [
        refresh_history_action_count(&db, "rw.fast", "REINITIALIZE").await,
        refresh_history_action_count(&db, "rw.slow", "REINITIALIZE").await,
    ];
    db.refresh_st("rw.fast").await;
    assert_eq!(
        refresh_history_action_count(&db, "rw.fast", "REINITIALIZE").await,
        reinits[0],
        "a promoted replacement baseline must not reinitialize again"
    );
    db.execute("INSERT INTO rw.h VALUES (4, '2026-01-20', 40)")
        .await;
    for (st, before) in [("rw.fast", reinits[0]), ("rw.slow", reinits[1])] {
        db.refresh_st(st).await;
        assert_eq!(
            latest_refresh_action_and_status(&db, st).await.0,
            "DIFFERENTIAL",
            "ordinary captured writes after chunk replacement must resume differential refresh"
        );
        assert_eq!(
            refresh_history_action_count(&db, st, "REINITIALIZE").await,
            before
        );
        db.assert_st_matches_query(st, query).await;
    }
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_columnstore_policy_and_conversion_distinguishes_continuity() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;
    db.execute_seq(&[
        "CREATE SCHEMA cl",
        "CREATE TABLE cl.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('cl.h', by_range('d', interval '30 days'))",
        "INSERT INTO cl.h VALUES (1, '2026-01-05', 10), (2, '2026-02-10', 20)",
        "ALTER TABLE cl.h SET (timescaledb.enable_columnstore, timescaledb.orderby = 'd, id')",
    ])
    .await;

    let query = "SELECT id, d, v FROM cl.h";
    db.create_st("cl.fast", query, "1h", "DIFFERENTIAL").await;
    db.create_st("cl.slow", query, "1h", "DIFFERENTIAL").await;
    db.execute("CALL add_columnstore_policy('cl.h', after => interval '1 day')")
        .await;
    let job_id: i32 = db
        .query_scalar(
            "SELECT job_id FROM timescaledb_information.jobs
             WHERE hypertable_schema = 'cl' AND hypertable_name = 'h'
               AND proc_name LIKE '%compress%'",
        )
        .await;
    let (job_owner, source_owner): (String, String) = sqlx::query_as(
        "SELECT j.owner::text, pg_get_userbyid(c.relowner)::text
         FROM timescaledb_information.jobs j
         JOIN pg_catalog.pg_class c ON c.oid = 'cl.h'::regclass
         WHERE j.job_id = $1 AND j.hypertable_schema = 'cl' AND j.hypertable_name = 'h'",
    )
    .bind(job_id)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to inspect columnstore policy ownership: {error}"));
    assert_eq!(
        job_owner, source_owner,
        "the policy job must run as its hypertable owner"
    );
    db.execute(&format!("CALL run_job({job_id})")).await;
    assert!(
        db.wait_for_condition(
            "columnstore policy job success",
            &format!(
                "SELECT last_run_started_at IS NOT NULL AND lower(last_run_status) = 'success'
                 FROM timescaledb_information.job_stats WHERE job_id = {job_id}"
            ),
            std::time::Duration::from_secs(30),
            std::time::Duration::from_millis(50),
        )
        .await,
        "the manually run TimescaleDB columnstore job must finish successfully"
    );
    let compressed: i64 = db
        .query_scalar("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'cl' AND hypertable_name = 'h' AND is_compressed")
        .await;
    assert!(
        compressed > 0,
        "the background policy must convert an existing chunk"
    );
    assert!(
        db.wait_for_condition(
            "columnstore policy completion",
            "SELECT count(*) > 0 AND bool_and(is_compressed)
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'cl' AND hypertable_name = 'h'",
            std::time::Duration::from_secs(30),
            std::time::Duration::from_millis(50),
        )
        .await,
        "the manually run columnstore policy must convert every eligible chunk"
    );

    for st in ["cl.fast", "cl.slow"] {
        db.refresh_st(st).await;
        assert_eq!(
            latest_refresh_action_and_status(&db, st).await.0,
            "REINITIALIZE"
        );
        db.assert_st_matches_query(st, query).await;
    }
    let policy_reinits = [
        refresh_history_action_count(&db, "cl.fast", "REINITIALIZE").await,
        refresh_history_action_count(&db, "cl.slow", "REINITIALIZE").await,
    ];
    assert_eq!(policy_reinits, [1, 1]);
    db.refresh_st("cl.fast").await;
    assert_eq!(
        latest_refresh_action_and_status(&db, "cl.fast").await.0,
        "NO_DATA"
    );
    let conversion_chunk_oid: i64 = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name)::regclass::oid::bigint
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'cl' AND hypertable_name = 'h' AND is_compressed
             ORDER BY range_start LIMIT 1",
        )
        .await;

    db.execute("INSERT INTO cl.h VALUES (3, '2026-02-11', 30)")
        .await;
    db.refresh_st("cl.fast").await;
    assert_eq!(
        latest_refresh_action_and_status(&db, "cl.fast").await.0,
        "DIFFERENTIAL"
    );
    assert!(e2e::timescaledb::pending_buffer_rows(&db, "cl.h").await > 0);

    for (cycle, (procedure, expect_compressed, topology_changes, fast_action, slow_action)) in [
        (
            "convert_to_rowstore",
            false,
            false,
            "NO_DATA",
            "DIFFERENTIAL",
        ),
        (
            "convert_to_columnstore",
            true,
            true,
            "REINITIALIZE",
            "REINITIALIZE",
        ),
        ("convert_to_rowstore", false, false, "NO_DATA", "NO_DATA"),
        (
            "convert_to_columnstore",
            true,
            true,
            "REINITIALIZE",
            "REINITIALIZE",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let logical_before = chunk_logical_membership_snapshot(&db, "cl", "h").await;
        let storage_identity_before = chunk_storage_identity_snapshot(&db, "cl", "h").await;
        let physical_before = chunk_physical_storage_snapshot(&db, "cl", "h").await;
        let capture_before = source_capture_identity_snapshot(&db, "cl.h").await;
        let pending_before = e2e::timescaledb::pending_buffer_rows(&db, "cl.h").await;
        let pending_cdc_before = pending_cdc_snapshot(&db, "cl.h").await;
        let source_frontier_before = e2e::timescaledb::source_frontier(&db, "cl.h").await;
        let mut consumer_frontiers_before = std::collections::BTreeMap::new();
        let mut persisted_before = std::collections::BTreeMap::new();
        for st in ["cl.fast", "cl.slow"] {
            consumer_frontiers_before.insert(st, st_state(&db, st).await.3);
            persisted_before.insert(st, persisted_topology_snapshot(&db, st, "cl.h").await);
        }
        db.execute(&format!(
            "CALL {procedure}({conversion_chunk_oid}::oid::regclass)"
        ))
        .await;
        let logical_after_operation = chunk_logical_membership_snapshot(&db, "cl", "h").await;
        let storage_identity_after_operation =
            chunk_storage_identity_snapshot(&db, "cl", "h").await;
        let physical_after_operation = chunk_physical_storage_snapshot(&db, "cl", "h").await;
        let capture_after_operation = source_capture_identity_snapshot(&db, "cl.h").await;
        let pending_after_operation = e2e::timescaledb::pending_buffer_rows(&db, "cl.h").await;
        let pending_cdc_after_operation = pending_cdc_snapshot(&db, "cl.h").await;
        let source_frontier_after_operation = e2e::timescaledb::source_frontier(&db, "cl.h").await;
        let mut consumer_frontiers_after_operation = std::collections::BTreeMap::new();
        let mut persisted_after_operation = std::collections::BTreeMap::new();
        for st in ["cl.fast", "cl.slow"] {
            consumer_frontiers_after_operation.insert(st, st_state(&db, st).await.3);
            persisted_after_operation
                .insert(st, persisted_topology_snapshot(&db, st, "cl.h").await);
        }
        assert_eq!(
            logical_before, logical_after_operation,
            "columnstore conversion must preserve logical membership and ranges during cycle {cycle}"
        );
        assert_eq!(
            consumer_frontiers_before, consumer_frontiers_after_operation,
            "physical storage conversion must not advance a consumer frontier during cycle {cycle}"
        );
        assert_eq!(
            persisted_before, persisted_after_operation,
            "physical storage conversion must not rewrite the persisted consumer topology before refresh during cycle {cycle}"
        );
        assert_eq!(
            capture_before, capture_after_operation,
            "storage conversion must preserve capture trigger and function identity during cycle {cycle}"
        );
        assert_eq!(
            storage_identity_before != storage_identity_after_operation,
            topology_changes,
            "unexpected physical filenode change during cycle {cycle} ({procedure}): {storage_identity_before} -> {storage_identity_after_operation}"
        );
        let is_compressed: bool = db
            .query_scalar(&format!(
                "SELECT is_compressed FROM timescaledb_information.chunks
                 WHERE format('%I.%I', chunk_schema, chunk_name)::regclass::oid = {conversion_chunk_oid}::oid"
            ))
            .await;
        assert_eq!(is_compressed, expect_compressed);
        let mut refresh_observations = Vec::new();
        for (st, expected_action) in [("cl.fast", fast_action), ("cl.slow", slow_action)] {
            let started = std::time::Instant::now();
            db.refresh_st(st).await;
            let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
            let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
            let reason = latest_refresh_reason(&db, st).await;
            assert_eq!(
                (action.as_str(), status.as_str()),
                (expected_action, "COMPLETED"),
                "unexpected refresh after cycle {cycle} ({procedure}) for {st}, reason {reason:?}"
            );
            db.assert_st_matches_query(st, query).await;
            if st == "cl.fast" && slow_action == "DIFFERENTIAL" {
                assert!(
                    e2e::timescaledb::pending_buffer_rows(&db, "cl.h").await > 0,
                    "fast recovery must preserve CDC for the slow consumer"
                );
            }
            refresh_observations.push(serde_json::json!({
                "consumer": st,
                "action": action,
                "status": status,
                "reason": reason,
                "duration_ms": duration_ms,
                "frontier": st_state(&db, st).await.3,
                "persisted_topology": persisted_topology_snapshot(&db, st, "cl.h").await,
                "pending_cdc_rows": e2e::timescaledb::pending_buffer_rows(&db, "cl.h").await,
            }));
        }
        let compression_observation = serde_json::json!({
            "cycle": cycle,
            "operation": procedure,
            "expected_compressed": expect_compressed,
            "before": {
                "logical_membership_ranges_creation": logical_before,
                "storage_filenodes": storage_identity_before,
                "physical_chunk_records": physical_before,
                "capture_functions_and_triggers": capture_before,
                "persisted_topology_by_consumer": persisted_before,
                "source_frontier": source_frontier_before,
                "consumer_frontiers": consumer_frontiers_before,
                "pending_cdc_rows": pending_before,
                "pending_cdc_records": pending_cdc_before,
            },
            "after_operation_before_refresh": {
                "logical_membership_ranges_creation": logical_after_operation,
                "storage_filenodes": storage_identity_after_operation,
                "physical_chunk_records": physical_after_operation,
                "capture_functions_and_triggers": capture_after_operation,
                "persisted_topology_by_consumer": persisted_after_operation,
                "source_frontier": source_frontier_after_operation,
                "consumer_frontiers": consumer_frontiers_after_operation,
                "pending_cdc_rows": pending_after_operation,
                "pending_cdc_records": pending_cdc_after_operation,
            },
            "consumer_refreshes": refresh_observations,
        });
        eprintln!("TIMESCALEDB_COMPRESSION_JSON {compression_observation}");
        for st in ["cl.fast", "cl.slow"] {
            let reinitializations = refresh_history_action_count(&db, st, "REINITIALIZE").await;
            db.refresh_st(st).await;
            assert_eq!(latest_refresh_action_and_status(&db, st).await.0, "NO_DATA");
            assert_eq!(
                refresh_history_action_count(&db, st, "REINITIALIZE").await,
                reinitializations,
                "a stable recovered baseline must not reinitialize again after cycle {cycle}"
            );
        }
    }
    let conversion_reinits = [
        refresh_history_action_count(&db, "cl.fast", "REINITIALIZE").await,
        refresh_history_action_count(&db, "cl.slow", "REINITIALIZE").await,
    ];
    assert_eq!(conversion_reinits, [3, 3]);

    db.execute("UPDATE cl.h SET v = v + 1 WHERE id = 1").await;
    for st in ["cl.fast", "cl.slow"] {
        db.refresh_st(st).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("DIFFERENTIAL", "COMPLETED")
        );
        let (stream_status, needs_reinit, mode, _) = st_state(&db, st).await;
        assert_eq!(
            (stream_status.as_str(), needs_reinit, mode.as_str()),
            ("ACTIVE", false, "DIFFERENTIAL")
        );
        db.assert_st_matches_query(st, query).await;
    }
    assert_eq!(
        [
            refresh_history_action_count(&db, "cl.fast", "REINITIALIZE").await,
            refresh_history_action_count(&db, "cl.slow", "REINITIALIZE").await,
        ],
        conversion_reinits,
        "a stable storage baseline must resume differential maintenance"
    );
    e2e::timescaledb::assert_cdc_mode(&db, "cl.h", e2e::timescaledb::CdcMode::Row).await;
}

#[ignore = "requires pg_trickle_e2e image with TimescaleDB and Docker access"]
#[tokio::test]
async fn test_timescaledb_logical_restore_adopts_and_reinitializes_time_bucket_consumers() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    let expected_ts_version = setup_timescaledb(&db).await;
    db.execute_seq(&[
        "CREATE SCHEMA rr",
        "CREATE TABLE rr.h (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL, v INT NOT NULL, PRIMARY KEY (id, ts))",
        "SELECT create_hypertable('rr.h', by_range('ts', interval '30 days'))",
        "ALTER TABLE rr.h SET (timescaledb.enable_columnstore, timescaledb.orderby = 'ts, id')",
        "INSERT INTO rr.h VALUES (1, '2026-01-05', 10), (2, '2026-02-05', 20), (3, '2026-03-05', 30)",
    ])
    .await;

    let rollup_query =
        "SELECT time_bucket('1 day', ts) AS bucket, sum(v) AS total FROM rr.h GROUP BY 1";
    let rows_query = "SELECT id, ts, v FROM rr.h";
    db.create_st("rr.rollup", rollup_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("rr.rows", rows_query, "1h", "DIFFERENTIAL")
        .await;
    let chunk: String = db
        .query_scalar(
            "SELECT format('%I.%I', chunk_schema, chunk_name)
             FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'rr' AND hypertable_name = 'h'
               AND range_start <= timestamptz '2026-01-15'
               AND range_end > timestamptz '2026-01-15'",
        )
        .await;
    sqlx::query("CALL convert_to_columnstore($1::regclass)")
        .bind(&chunk)
        .execute(&db.pool)
        .await
        .expect("compress a logical chunk before backup");
    for (st, query) in [("rr.rollup", rollup_query), ("rr.rows", rows_query)] {
        db.refresh_st(st).await;
        db.assert_st_matches_query(st, query).await;
    }
    db.execute("INSERT INTO rr.h VALUES (4, '2026-03-06', 40)")
        .await;
    db.refresh_st("rr.rollup").await;
    assert_eq!(
        latest_refresh_action_and_status(&db, "rr.rollup").await.0,
        "DIFFERENTIAL",
        "the faster consumer must advance before the backup snapshot"
    );
    assert!(e2e::timescaledb::pending_buffer_rows(&db, "rr.h").await > 0);
    let source_oid_before = db.table_oid("rr.h").await as i64;
    let change_buffer = db.change_buffer_table(source_oid_before).await;
    let pending_buffer_rows_before: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {change_buffer}"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("record pending CDC included in the backup snapshot");
    assert!(pending_buffer_rows_before > 0);
    let consumer_frontiers_before: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT
             max(frontier::text) FILTER (WHERE pgt_name = 'rollup'),
             max(frontier::text) FILTER (WHERE pgt_name = 'rows')
         FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'rr'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("record independent consumer frontiers at backup time");
    assert!(
        consumer_frontiers_before.0.is_some() && consumer_frontiers_before.1.is_some(),
        "both consumers must have durable frontiers at backup time"
    );
    assert_ne!(
        consumer_frontiers_before.0, consumer_frontiers_before.1,
        "the backup must contain deliberately different consumer frontiers"
    );
    let container_id = db.container_id().to_owned();
    let source_database: String = db.query_scalar("SELECT current_database()").await;

    let dump = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_dump",
            "-U",
            "postgres",
            "-d",
            &source_database,
            "-Fc",
            "-f",
            "/tmp/timescaledb-lifecycle.backup",
        ])
        .output()
        .expect("run pg_dump for TimescaleDB lifecycle restore");
    assert!(
        dump.status.success(),
        "pg_dump failed: {}",
        String::from_utf8_lossy(&dump.stderr)
    );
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
            "CREATE DATABASE timescaledb_lifecycle_restore",
        ])
        .output()
        .expect("create TimescaleDB restore database");
    assert!(
        create_db.status.success(),
        "CREATE DATABASE failed: {}",
        String::from_utf8_lossy(&create_db.stderr)
    );
    let disable_pgtrickle = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-c",
            "ALTER DATABASE timescaledb_lifecycle_restore SET pg_trickle.enabled = off",
        ])
        .output()
        .expect("disable pg_trickle workers in the restore target");
    assert!(
        disable_pgtrickle.status.success(),
        "disable pg_trickle for restore failed: {}",
        String::from_utf8_lossy(&disable_pgtrickle.stderr)
    );
    let prepare_restore = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "timescaledb_lifecycle_restore",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "CREATE TABLE public.restore_oid_filler (id bigint); CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT timescaledb_pre_restore()",
        ])
        .output()
        .expect("prepare destination with the supported TimescaleDB restore hook");
    assert!(
        prepare_restore.status.success(),
        "TimescaleDB restore preparation failed: {}",
        String::from_utf8_lossy(&prepare_restore.stderr)
    );
    let restore = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "pg_restore",
            "-U",
            "postgres",
            "-d",
            "timescaledb_lifecycle_restore",
            "--exit-on-error",
            "/tmp/timescaledb-lifecycle.backup",
        ])
        .output()
        .expect("run single-worker pg_restore required by TimescaleDB");
    assert!(
        restore.status.success(),
        "pg_restore failed: {}",
        String::from_utf8_lossy(&restore.stderr)
    );
    let finish_restore = Command::new("docker")
        .args([
            "exec",
            &container_id,
            "psql",
            "-U",
            "postgres",
            "-d",
            "timescaledb_lifecycle_restore",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "SELECT timescaledb_post_restore()",
        ])
        .output()
        .expect("finish the supported TimescaleDB restore workflow");
    assert!(
        finish_restore.status.success(),
        "TimescaleDB post-restore failed: {}",
        String::from_utf8_lossy(&finish_restore.stderr)
    );

    let restored_options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .database("timescaledb_lifecycle_restore");
    let restored_pool = sqlx::PgPool::connect_with(restored_options)
        .await
        .expect("connect to restored TimescaleDB database");
    let restored_ts_version: String =
        sqlx::query_scalar("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
            .fetch_one(&restored_pool)
            .await
            .expect("verify restored TimescaleDB extension identity");
    assert_eq!(restored_ts_version, expected_ts_version);
    let (source_oid_after, compressed_chunks): (i64, i64) = sqlx::query_as(
        "SELECT 'rr.h'::regclass::oid::bigint,
                count(*) FILTER (WHERE is_compressed)
         FROM timescaledb_information.chunks
         WHERE hypertable_schema = 'rr' AND hypertable_name = 'h'",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored logical chunks and storage state");
    assert_ne!(source_oid_before, source_oid_after);
    assert!(compressed_chunks > 0, "compressed data must restore");
    let restored_stream_relids: (i64, i64, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT max(pgt_relid::bigint) FILTER (WHERE pgt_name = 'rollup'),
                max(pgt_relid::bigint) FILTER (WHERE pgt_name = 'rows'),
                max(frontier::text) FILTER (WHERE pgt_name = 'rollup'),
                max(frontier::text) FILTER (WHERE pgt_name = 'rows')
         FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'rr'",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored stream relations and historical frontiers");
    let live_stream_relids: (i64, i64) = sqlx::query_as(
        "SELECT max('rr.rollup'::regclass::oid::bigint),
                max('rr.rows'::regclass::oid::bigint)",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("resolve current restored stream relation identities");
    assert_ne!(restored_stream_relids.0, live_stream_relids.0);
    assert_ne!(restored_stream_relids.1, live_stream_relids.1);
    assert_eq!(
        (restored_stream_relids.2, restored_stream_relids.3),
        consumer_frontiers_before,
        "the logical backup must preserve both historical consumer frontiers"
    );
    let pending_buffer_rows_after_restore: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {change_buffer}"
    )))
    .fetch_one(&restored_pool)
    .await
    .expect("inspect restored shared CDC buffer before certifying any frontier");
    assert_eq!(
        pending_buffer_rows_after_restore,
        pending_buffer_rows_before
    );
    let recovery_report: String = sqlx::query_scalar("SELECT pgtrickle.validate_recovery()")
        .fetch_one(&restored_pool)
        .await
        .expect("validate restored capture identity");
    assert!(
        recovery_report.contains("CDC_CLONE_DETECTED")
            && recovery_report.contains("OPERATOR_INTERVENTION_REQUIRED"),
        "restored capture must remain quarantined until explicit adoption: {recovery_report}"
    );
    sqlx::query("SELECT pgtrickle.recover_capture_instance()")
        .execute(&restored_pool)
        .await
        .expect("explicitly adopt restored capture instance");
    let invalidated_frontiers: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE frontier IS NULL),
                count(*) FILTER (WHERE status = 'SUSPENDED' AND needs_reinit)
         FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'rr'",
    )
    .fetch_one(&restored_pool)
    .await
    .expect("verify cloned frontiers were invalidated before protected recovery");
    assert_eq!(invalidated_frontiers, (2, 2));
    let restored_rollup_ddl: String =
        sqlx::query_scalar("SELECT pgtrickle.export_definition('rr.rollup')")
            .fetch_one(&restored_pool)
            .await
            .expect("read the restored rollup definition from pg_trickle metadata");
    assert!(
        restored_rollup_ddl.contains("time_bucket"),
        "restored catalog must retain the persisted time_bucket query"
    );
    let restored_rows_ddl: String =
        sqlx::query_scalar("SELECT pgtrickle.export_definition('rr.rows')")
            .fetch_one(&restored_pool)
            .await
            .expect("read the restored row definition from pg_trickle metadata");
    sqlx::query("SELECT pgtrickle.bulk_drop_stream_tables(ARRAY['rr.rollup', 'rr.rows'])")
        .execute(&restored_pool)
        .await
        .expect("remove stale stream-table relation identities");
    for ddl in [restored_rollup_ddl, restored_rows_ddl] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&restored_pool)
            .await
            .expect("recreate stream-table definition against restored hypertable");
    }
    sqlx::query("SELECT pgtrickle.rebuild_cdc_triggers()")
        .execute(&restored_pool)
        .await
        .expect("rebuild capture triggers after restore adoption");
    for (st, projection, query) in [
        ("rr.rollup", "bucket, total", rollup_query),
        ("rr.rows", "id, ts, v", rows_query),
    ] {
        sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
            .bind(st)
            .execute(&restored_pool)
            .await
            .expect("establish protected restored baseline");
        let expected = format!("SELECT {projection} FROM ({query}) expected");
        let actual = format!("SELECT {projection} FROM {st}");
        let matches: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT NOT EXISTS (({expected} EXCEPT ALL {actual}) UNION ALL ({actual} EXCEPT ALL {expected}))"
        )))
        .fetch_one(&restored_pool)
        .await
        .expect("compare restored output against exact native query bag");
        assert!(matches, "restored {st} must equal its native query");
    }
    db.execute("ALTER DATABASE timescaledb_lifecycle_restore RESET pg_trickle.enabled")
        .await;
    restored_pool.close().await;
    let restored_options = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .database("timescaledb_lifecycle_restore");
    let restored_pool = sqlx::PgPool::connect_with(restored_options)
        .await
        .expect("reconnect with the restored database's normal worker setting");
    sqlx::query("INSERT INTO rr.h VALUES (5, '2026-03-07', 50)")
        .execute(&restored_pool)
        .await
        .expect("write after restore baseline promotion");
    for (st, projection, query) in [
        ("rr.rollup", "bucket, total", rollup_query),
        ("rr.rows", "id, ts, v", rows_query),
    ] {
        sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
            .bind(st)
            .execute(&restored_pool)
            .await
            .expect("resume differential refresh after restore");
        let action: String = sqlx::query_scalar(
            "SELECT h.action FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
             WHERE s.pgt_name = $1 AND h.status = 'COMPLETED'
             ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .bind(st.rsplit('.').next().unwrap())
        .fetch_one(&restored_pool)
        .await
        .expect("read post-restore refresh action");
        assert_eq!(action, "DIFFERENTIAL", "{st} must resume differential work");
        let expected = format!("SELECT {projection} FROM ({query}) expected");
        let actual = format!("SELECT {projection} FROM {st}");
        let matches: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT NOT EXISTS (({expected} EXCEPT ALL {actual}) UNION ALL ({actual} EXCEPT ALL {expected}))"
        )))
        .fetch_one(&restored_pool)
        .await
        .expect("compare post-restore differential output against native query");
        assert!(matches, "post-restore {st} must equal its native query");
    }
    restored_pool.close().await;
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_columnstore_mixed_joins_keyless_bulk_and_cascades() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA mx",
        // Keyed hypertable with rowstore + compressed chunks
        "CREATE TABLE mx.events (id INT NOT NULL, d DATE NOT NULL, acct INT NOT NULL, amt INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('mx.events', by_range('d', interval '30 days'))",
        "INSERT INTO mx.events VALUES
            (1, '2026-01-10', 10, 100),
            (2, '2026-01-15', 20, 200),
            (3, '2026-02-10', 10, 300)",
        "ALTER TABLE mx.events SET (timescaledb.enable_columnstore, timescaledb.orderby = 'd, id')",
        "SELECT count(compress_chunk(c)) FROM show_chunks('mx.events', older_than => date '2026-02-01') c",
        // Ordinary PostgreSQL dimension heap table
        "CREATE TABLE mx.accounts (acct INT PRIMARY KEY, tier TEXT NOT NULL)",
        "INSERT INTO mx.accounts VALUES (10, 'gold'), (20, 'silver')",
        // Keyless hypertable (multiplicity test)
        "CREATE TABLE mx.keyless_ht (d DATE NOT NULL, tag TEXT NOT NULL, qty INT NOT NULL)",
        "SELECT create_hypertable('mx.keyless_ht', by_range('d', interval '30 days'))",
        "INSERT INTO mx.keyless_ht VALUES
            ('2026-01-10', 'dup', 5),
            ('2026-01-10', 'dup', 5),
            ('2026-02-10', 'uniq', 7)",
        // Rowstore-only keyed hypertable for MERGE (TimescaleDB rejects MERGE UPDATE/DELETE on columnstore hypertables)
        "CREATE TABLE mx.rowstore_ht (id INT NOT NULL, d DATE NOT NULL, amt INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('mx.rowstore_ht', by_range('d', interval '30 days'))",
        "INSERT INTO mx.rowstore_ht VALUES (1, '2026-01-10', 10), (2, '2026-02-10', 20)",
    ])
    .await;

    let q_join =
        "SELECT e.id, e.d, a.tier, e.amt FROM mx.events e JOIN mx.accounts a ON a.acct = e.acct";
    let q_cascade_agg =
        "SELECT tier, SUM(amt)::bigint AS total_amt, COUNT(*) AS n FROM mx.join_st GROUP BY tier";
    let q_cascade_imm = "SELECT id, tier, amt FROM mx.join_st";
    let q_keyless = "SELECT d, tag, qty FROM mx.keyless_ht";
    let q_rowstore = "SELECT id, d, amt FROM mx.rowstore_ht";

    db.create_st("mx.join_st", q_join, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("mx.cascade_agg", q_cascade_agg, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("mx.cascade_imm", q_cascade_imm, "calculated", "IMMEDIATE")
        .await;
    db.create_st("mx.keyless_st", q_keyless, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("mx.rowstore_st", q_rowstore, "1h", "DIFFERENTIAL")
        .await;

    e2e::timescaledb::assert_cdc_mode(&db, "mx.events", e2e::timescaledb::CdcMode::Row).await;
    e2e::timescaledb::assert_cdc_mode(&db, "mx.accounts", e2e::timescaledb::CdcMode::Statement)
        .await;
    e2e::timescaledb::assert_cdc_mode(&db, "mx.keyless_ht", e2e::timescaledb::CdcMode::Row).await;
    e2e::timescaledb::assert_cdc_mode(&db, "mx.rowstore_ht", e2e::timescaledb::CdcMode::Row).await;

    // Storage-only compression can require protected recovery when TimescaleDB
    // replaces the chunk's physical relation; it must never fabricate a delta.
    db.execute("SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('mx.events') c")
        .await;
    db.refresh_st("mx.join_st").await;
    let (action_noop, status_noop, _) = latest_refresh_action_and_status(&db, "mx.join_st").await;
    assert!(
        action_noop == "NO_DATA" || action_noop == "REINITIALIZE",
        "storage-only compression must continue without false deltas or recover: {action_noop}"
    );
    assert_eq!(status_noop, "COMPLETED");
    db.assert_st_matches_query("mx.join_st", q_join).await;

    // Bulk COPY, UPSERT (columnstore hypertable), MERGE (rowstore hypertable), and mixed heap DML.
    {
        let mut conn = db.pool.acquire().await.unwrap();
        let mut copy = conn
            .copy_in_raw("COPY mx.events (id, d, acct, amt) FROM STDIN")
            .await
            .unwrap();
        copy.send(b"4\t2026-01-20\t20\t400\n5\t2026-03-10\t10\t500\n".as_slice())
            .await
            .unwrap();
        copy.finish().await.unwrap();
    }
    db.execute_seq(&[
        "INSERT INTO mx.events VALUES (1, '2026-01-10', 10, 150)
         ON CONFLICT (id, d) DO UPDATE SET amt = EXCLUDED.amt",
        "MERGE INTO mx.rowstore_ht AS t
         USING (VALUES (2, date '2026-02-10', 25), (3, date '2026-03-15', 30)) AS s(id, d, amt)
         ON t.id = s.id AND t.d = s.d
         WHEN MATCHED THEN UPDATE SET amt = s.amt
         WHEN NOT MATCHED THEN INSERT (id, d, amt) VALUES (s.id, s.d, s.amt)",
        "UPDATE mx.accounts SET tier = 'platinum' WHERE acct = 10",
        // Keyless duplicates: add another identical duplicate, delete one copy, insert in new chunk
        "INSERT INTO mx.keyless_ht VALUES ('2026-01-10', 'dup', 5), ('2026-03-10', 'dup', 5)",
        "DELETE FROM mx.keyless_ht WHERE ctid IN (
            SELECT ctid FROM mx.keyless_ht WHERE d = '2026-01-10' AND tag = 'dup' LIMIT 1
         )",
    ])
    .await;

    for (st, q) in [
        ("mx.join_st", q_join),
        ("mx.keyless_st", q_keyless),
        ("mx.rowstore_st", q_rowstore),
    ] {
        db.refresh_st(st).await;
        let (action, _, _) = latest_refresh_action_and_status(&db, st).await;
        assert_eq!(action, "DIFFERENTIAL", "{st} must refresh differentially");
        db.assert_st_matches_query(st, q).await;
    }
    db.refresh_st("mx.cascade_agg").await;
    let (agg_action, _, _) = latest_refresh_action_and_status(&db, "mx.cascade_agg").await;
    assert_eq!(agg_action, "DIFFERENTIAL");
    db.assert_st_matches_query("mx.cascade_agg", q_cascade_agg)
        .await;
    db.assert_st_matches_query("mx.cascade_imm", q_cascade_imm)
        .await;

    // A direct child TRUNCATE followed by new rows and compression must not
    // hide the storage change behind a compression-state-only comparison.
    let chunk_fqn: String = db
        .query_scalar(
            "SELECT tableoid::regclass::text FROM mx.events \
             WHERE d = DATE '2026-03-10' LIMIT 1",
        )
        .await;
    let child_truncate_trigger: String = db
        .query_scalar(&format!(
            "SELECT COALESCE((SELECT tgname::text FROM pg_catalog.pg_trigger \
             WHERE tgrelid = '{chunk_fqn}'::regclass AND (tgtype::int & 32) = 32 \
               AND tgname LIKE 'pg_trickle_cdc_truncate_%' LIMIT 1), '')"
        ))
        .await;
    if !child_truncate_trigger.is_empty() {
        db.execute(&format!(
            "DROP TRIGGER \"{}\" ON {chunk_fqn}",
            child_truncate_trigger.replace('"', "\"\"")
        ))
        .await;
    }
    db.execute(&format!("TRUNCATE TABLE ONLY {chunk_fqn}"))
        .await;
    db.execute("INSERT INTO mx.events VALUES (50, '2026-03-11', 10, 500)")
        .await;
    db.execute(&format!("SELECT compress_chunk('{chunk_fqn}'::regclass)"))
        .await;
    db.refresh_st("mx.join_st").await;
    let (truncate_compress_action, truncate_compress_status, _) =
        latest_refresh_action_and_status(&db, "mx.join_st").await;
    assert_eq!(
        (
            truncate_compress_action.as_str(),
            truncate_compress_status.as_str()
        ),
        ("REINITIALIZE", "COMPLETED"),
        "TRUNCATE plus captured insert plus compression must recover conservatively"
    );
    db.assert_st_matches_query("mx.join_st", q_join).await;

    // TRUNCATE hypertable + post-truncate differential insert.
    db.execute("TRUNCATE mx.events").await;
    db.refresh_st("mx.join_st").await;
    db.refresh_st("mx.cascade_agg").await;
    db.assert_st_matches_query("mx.join_st", q_join).await;
    db.assert_st_matches_query("mx.cascade_agg", q_cascade_agg)
        .await;
    db.assert_st_matches_query("mx.cascade_imm", q_cascade_imm)
        .await;

    db.execute("INSERT INTO mx.events VALUES (7, '2026-04-01', 10, 700)")
        .await;
    db.refresh_st("mx.join_st").await;
    let (post_trunc_action, _, _) = latest_refresh_action_and_status(&db, "mx.join_st").await;
    assert_eq!(post_trunc_action, "DIFFERENTIAL");
    db.refresh_st("mx.cascade_agg").await;
    db.assert_st_matches_query("mx.join_st", q_join).await;
    db.assert_st_matches_query("mx.cascade_agg", q_cascade_agg)
        .await;
    db.assert_st_matches_query("mx.cascade_imm", q_cascade_imm)
        .await;

    db.execute_seq(&[
        "CREATE TABLE mx.oracle_wrong (v INT)",
        "INSERT INTO mx.oracle_wrong VALUES (1), (1), (NULL), (3)",
    ])
    .await;
    let diff = e2e::oracle::compare_st_to_query(
        &db,
        "mx.oracle_wrong",
        "SELECT v FROM (VALUES (1), (NULL::int), (NULL::int), (2)) AS expected(v)",
    )
    .await
    .expect_err("EXCEPT ALL oracle must detect missing, excess, duplicate and NULL multiplicities");
    assert_eq!((diff.extra_count, diff.missing_count), (2, 2), "{diff}");
    assert!(
        diff.extra_rows.iter().any(|row| row.contains("3")),
        "{diff}"
    );
    assert!(
        diff.missing_rows
            .iter()
            .any(|row| row.to_ascii_lowercase().contains("null")),
        "{diff}"
    );
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_trusted_classification_roles_and_negative_controls() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;

    // 1. Restricted non-superuser role WITHOUT GRANT SET ON PARAMETER pg_trickle.cdc_trigger_mode
    //    and non-standard search_path creates & refreshes stream tables on an extension-owned
    //    hypertable, and fails closed cleanly if a non-superuser hypertable owner lacks private
    //    pgtrickle_changes schema access during chunk trigger cloning.
    db.execute_seq(&[
        "CREATE ROLE ts_restricted LOGIN NOINHERIT",
        "CREATE SCHEMA rs AUTHORIZATION ts_restricted",
        "CREATE TABLE rs.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT public.create_hypertable('rs.h', public.by_range('d', interval '1 month'))",
        "INSERT INTO rs.h VALUES (1, '2024-01-10', 10), (2, '2025-06-10', 20)",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON rs.h TO ts_restricted",
        "GRANT USAGE ON SCHEMA pgtrickle TO ts_restricted",
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO ts_restricted",
        "SET ROLE ts_restricted",
        "SET search_path = pg_temp, rs, public",
        "SELECT pgtrickle.create_stream_table('rs.st', 'SELECT id, d, v FROM rs.h', '1h', 'DIFFERENTIAL')",
        "INSERT INTO rs.h VALUES (3, '2025-07-15', 30)",
        "SELECT pgtrickle.refresh_stream_table('rs.st')",
        "CREATE TABLE rs.owned_h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT public.create_hypertable('rs.owned_h', public.by_range('d', interval '1 month'))",
        "INSERT INTO rs.owned_h VALUES (1, '2025-06-10', 10)",
        "RESET search_path",
        "RESET ROLE",
    ])
    .await;

    let owned_err = db
        .try_execute_with_role(
            "SET ROLE ts_restricted",
            "SELECT pgtrickle.create_stream_table('rs.owned_st', 'SELECT id, d, v FROM rs.owned_h', '1h', 'DIFFERENTIAL')",
            "RESET ROLE",
        )
        .await
        .expect_err("non-superuser hypertable owner without pgtrickle_changes access must fail closed cleanly");
    assert!(
        owned_err
            .to_string()
            .contains("permission denied for schema pgtrickle_changes"),
        "unexpected non-superuser hypertable-owner error: {owned_err}"
    );
    let owned_cat: i64 = db
        .query_scalar(
            "SELECT COUNT(*) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'owned_st'",
        )
        .await;
    assert_eq!(
        owned_cat, 0,
        "failed restricted create must leave zero catalog rows"
    );

    let q_rs = "SELECT id, d, v FROM rs.h";
    db.assert_st_matches_query("rs.st", q_rs).await;
    e2e::timescaledb::assert_cdc_mode(&db, "rs.h", e2e::timescaledb::CdcMode::Row).await;

    // 2. TimescaleDB retention policy job (run_job) removes old chunk -> detected on next refresh.
    db.execute("SELECT add_retention_policy('rs.h', drop_after => interval '6 months')")
        .await;
    let ret_job_id: i32 = db
        .query_scalar(
            "SELECT job_id FROM timescaledb_information.jobs
             WHERE hypertable_schema = 'rs' AND hypertable_name = 'h' AND proc_name = 'policy_retention'",
        )
        .await;
    let (job_owner, source_owner): (String, String) = sqlx::query_as(
        "SELECT j.owner::text, pg_get_userbyid(c.relowner)::text
         FROM timescaledb_information.jobs j
         JOIN pg_catalog.pg_class c ON c.oid = 'rs.h'::regclass
         WHERE j.job_id = $1 AND j.hypertable_schema = 'rs' AND j.hypertable_name = 'h'",
    )
    .bind(ret_job_id)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|error| panic!("failed to inspect retention policy ownership: {error}"));
    assert_eq!(
        job_owner, source_owner,
        "retention policy must use its hypertable owner"
    );
    db.execute(&format!("CALL run_job({ret_job_id})")).await;
    db.refresh_st("rs.st").await;
    let (ret_action, ret_status, _) = latest_refresh_action_and_status(&db, "rs.st").await;
    assert_eq!(
        (ret_action.as_str(), ret_status.as_str()),
        ("REINITIALIZE", "COMPLETED")
    );
    db.assert_st_matches_query("rs.st", q_rs).await;

    // 3. Negative controls for unsupported v0.109.0 capabilities:
    //    - Hypertable TRIM/RETAIN partition retention (#1663 deferred)
    //    - IMMEDIATE mode (#1661)
    db.create_st(
        "rs.agg_st",
        "SELECT d, SUM(v)::bigint AS s FROM rs.h GROUP BY d",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let trim_err = db
        .try_execute(
            "SELECT pgtrickle.set_stream_table_partition_retention('rs.agg_st', 'TRIM', 'd', '2025-01-01')",
        )
        .await
        .expect_err("TRIM partition retention must be rejected on hypertables in v0.109.0");
    assert!(
        trim_err
            .to_string()
            .contains("hypertable retention is disabled"),
        "unexpected TRIM rejection error: {trim_err}"
    );
    let retain_err = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table_with_retention('rs.ret_bad', 'SELECT d, SUM(v)::bigint AS s FROM rs.h GROUP BY d', 'RETAIN', 'd', '2025-01-01', '1h')",
        )
        .await
        .expect_err("RETAIN partition retention must be rejected on hypertables in v0.109.0");
    assert!(
        retain_err
            .to_string()
            .contains("hypertable retention is disabled"),
        "unexpected RETAIN rejection error: {retain_err}"
    );
    let imm_err = db
        .try_execute(
            "SELECT pgtrickle.create_stream_table('rs.imm_bad', 'SELECT id, d, v FROM rs.h', NULL, 'IMMEDIATE')",
        )
        .await
        .expect_err("IMMEDIATE mode must be rejected on hypertables");
    assert!(
        imm_err.to_string().contains("TimescaleDB hypertable"),
        "unexpected IMMEDIATE rejection error: {imm_err}"
    );

    // 4. Extension absence control in a separate database on the same server where
    //    `timescaledb` extension is NOT created (spoofed metadata ignored, statement CDC & IMMEDIATE work).
    let admin_cs = db
        .connection_string()
        .rsplit_once('/')
        .map(|(base, _)| format!("{base}/postgres"))
        .unwrap();
    let absent_db_name = format!("ts_absent_{}", std::process::id());
    let admin_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&admin_cs)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE \"{absent_db_name}\""
    )))
    .execute(&admin_pool)
    .await
    .unwrap();
    let absent_cs = db
        .connection_string()
        .rsplit_once('/')
        .map(|(base, _)| format!("{base}/{absent_db_name}"))
        .unwrap();
    let absent_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&absent_cs)
        .await
        .unwrap();

    for stmt in [
        "CREATE EXTENSION pg_trickle",
        "CREATE SCHEMA _timescaledb_catalog",
        "CREATE TABLE _timescaledb_catalog.hypertable (id INT PRIMARY KEY, schema_name TEXT, table_name TEXT)",
        "CREATE TABLE public.plain (id INT PRIMARY KEY, v INT NOT NULL)",
        "INSERT INTO _timescaledb_catalog.hypertable VALUES (1, 'public', 'plain')",
        "INSERT INTO public.plain VALUES (1, 10)",
        "SELECT pgtrickle.create_stream_table('public.plain_diff', 'SELECT id, v FROM public.plain', '1h', 'DIFFERENTIAL')",
        "SELECT pgtrickle.create_stream_table('public.plain_imm', 'SELECT id, v FROM public.plain', NULL, 'IMMEDIATE')",
        "INSERT INTO public.plain VALUES (2, 20)",
        "SELECT pgtrickle.refresh_stream_table('public.plain_diff')",
    ] {
        sqlx::query(stmt).execute(&absent_pool).await.unwrap();
    }
    let stmt_trigs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_trigger
         WHERE tgrelid = 'public.plain'::regclass
           AND tgname LIKE 'pg_trickle_cdc_ins_%'
           AND (tgtype & 1) = 0",
    )
    .fetch_one(&absent_pool)
    .await
    .unwrap();
    assert_eq!(
        stmt_trigs, 1,
        "DB without timescaledb extension must keep statement CDC despite spoofed metadata"
    );
    let imm_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM public.plain_imm")
        .fetch_one(&absent_pool)
        .await
        .unwrap();
    assert_eq!(imm_cnt, 2);

    absent_pool.close().await;
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{absent_db_name}\""
    )))
    .execute(&admin_pool)
    .await;
    admin_pool.close().await;
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_rollback_concurrency_restart_and_extension_order() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE SCHEMA rb",
        "CREATE TABLE rb.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('rb.h', by_range('d', interval '30 days'))",
        "INSERT INTO rb.h VALUES (1, '2026-01-10', 10), (2, '2026-02-10', 20)",
        "ALTER TABLE rb.h SET (timescaledb.enable_columnstore, timescaledb.orderby = 'd, id')",
        "SELECT count(compress_chunk(c)) FROM show_chunks('rb.h', older_than => date '2026-02-01') c",
    ])
    .await;

    let q = "SELECT id, d, v FROM rb.h";
    db.create_st("rb.st", q, "1h", "DIFFERENTIAL").await;

    // 1. Source ROLLBACK and SAVEPOINT rollback across rowstore + compressed chunks.
    {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("INSERT INTO rb.h VALUES (3, '2026-01-15', 30)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SAVEPOINT sp1")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO rb.h VALUES (4, '2026-02-15', 40)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("ROLLBACK TO SAVEPOINT sp1")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    db.refresh_st("rb.st").await;
    db.assert_st_matches_query("rb.st", q).await;

    // 2. Refresh ROLLBACK preserves committed stream table state, then commit succeeds.
    db.execute("INSERT INTO rb.h VALUES (5, '2026-01-20', 50), (6, '2026-03-20', 60)")
        .await;
    {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("SELECT pgtrickle.refresh_stream_table('rb.st')")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    assert_eq!(db.count("rb.st").await, 2);

    // 3. Extension installation order: pg_trickle BEFORE timescaledb in a fresh DB
    //    (tested before container restart while db.connection_string() port is active).
    let admin_cs = db
        .connection_string()
        .rsplit_once('/')
        .map(|(base, _)| format!("{base}/postgres"))
        .unwrap();
    let order_db_name = format!("ts_order_{}", std::process::id());
    let admin_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&admin_cs)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE \"{order_db_name}\""
    )))
    .execute(&admin_pool)
    .await
    .unwrap();
    let order_cs = db
        .connection_string()
        .rsplit_once('/')
        .map(|(base, _)| format!("{base}/{order_db_name}"))
        .unwrap();
    let order_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&order_cs)
        .await
        .unwrap();

    for stmt in [
        "CREATE EXTENSION pg_trickle",
        "CREATE EXTENSION timescaledb",
        "CREATE TABLE public.ord_h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('public.ord_h', by_range('d', interval '30 days'))",
        "INSERT INTO public.ord_h VALUES (1, '2026-01-10', 10)",
        "SELECT pgtrickle.create_stream_table('public.ord_st', 'SELECT id, d, v FROM public.ord_h', '1h', 'DIFFERENTIAL')",
        "INSERT INTO public.ord_h VALUES (2, '2026-02-10', 20)",
        "SELECT pgtrickle.refresh_stream_table('public.ord_st')",
    ] {
        sqlx::query(stmt).execute(&order_pool).await.unwrap();
    }
    let ord_diff: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (
            (SELECT id, d, v FROM public.ord_h EXCEPT ALL SELECT id, d, v FROM public.ord_st)
            UNION ALL
            (SELECT id, d, v FROM public.ord_st EXCEPT ALL SELECT id, d, v FROM public.ord_h)
         ) d",
    )
    .fetch_one(&order_pool)
    .await
    .unwrap();
    assert_eq!(ord_diff, 0);

    order_pool.close().await;
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{order_db_name}\""
    )))
    .execute(&admin_pool)
    .await;
    admin_pool.close().await;

    // 4. Pending committed CDC + compressed DML + trigger rebuild + server RESTART continuity.
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;
    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart TimescaleDB container");
    assert!(
        restarted.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    if std::env::var_os("PGT_RELEASE_ATTESTATION_PATH").is_some() {
        e2e::attest_installation(db.container_id(), true);
    }

    db.refresh_st("rb.st").await;
    db.assert_st_matches_query("rb.st", q).await;
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_cdc_rebuild_fences_dml_before_function_replacement() {
    let db = E2eDb::new().await.with_extension().await;
    setup_timescaledb(&db).await;
    db.execute_seq(&[
        "CREATE SCHEMA rf",
        "CREATE TABLE rf.h (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('rf.h', by_range('d', interval '30 days'))",
        "INSERT INTO rf.h VALUES (1, '2026-01-10', 10)",
    ])
    .await;

    let query = "SELECT id, d, v FROM rf.h";
    let aggregate_query = "SELECT d, SUM(v)::bigint AS total FROM rf.h GROUP BY d";
    db.create_st("rf.st", query, "1h", "DIFFERENTIAL").await;
    db.create_st("rf.st_agg", aggregate_query, "1h", "DIFFERENTIAL")
        .await;

    // The rebuild transaction retains its root lock after replacing functions.
    // A writer must wait on the source relation before it can wait on pg_proc.
    let mut rebuild_tx = db.pool.begin().await.unwrap();
    let rebuild_result: String = sqlx::query_scalar("SELECT pgtrickle.rebuild_cdc_triggers()")
        .fetch_one(&mut *rebuild_tx)
        .await
        .unwrap();
    assert_eq!(rebuild_result, "done");

    let application_name = "pg_trickle_cdc_rebuild_fence_writer";
    let mut writer_connection = db.pool.acquire().await.unwrap();
    sqlx::query("SELECT set_config('application_name', $1, false)")
        .bind(application_name)
        .execute(&mut *writer_connection)
        .await
        .unwrap();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let writer = tokio::spawn(async move {
        let _ = started_tx.send(());
        sqlx::query("INSERT INTO rf.h VALUES (2, '2026-02-10', 20)")
            .execute(&mut *writer_connection)
            .await
    });
    started_rx.await.unwrap();

    let writer_waiting_on_source = db
        .wait_for_condition(
            "writer waits on source lock while CDC function rebuild is held",
            "SELECT EXISTS (
                 SELECT 1
                   FROM pg_catalog.pg_stat_activity a
                   JOIN pg_catalog.pg_locks l USING (pid)
                  WHERE a.application_name = 'pg_trickle_cdc_rebuild_fence_writer'
                    AND a.wait_event_type = 'Lock'
                    AND l.locktype = 'relation'
                    AND l.relation = 'rf.h'::regclass
                    AND l.mode = 'RowExclusiveLock'
                    AND NOT l.granted
             )",
            std::time::Duration::from_secs(10),
            std::time::Duration::from_millis(20),
        )
        .await;
    assert!(
        writer_waiting_on_source,
        "DML must be fenced at the source relation before it can enter a replaced CDC function"
    );

    let rebuild_holds_source_lock: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_locks
              WHERE pid = pg_backend_pid()
                AND locktype = 'relation'
                AND relation = 'rf.h'::regclass
                AND mode = 'AccessExclusiveLock'
                AND granted
         )",
    )
    .fetch_one(&mut *rebuild_tx)
    .await
    .unwrap();
    assert!(
        rebuild_holds_source_lock,
        "trigger DDL must remain protected by the rebuild transaction"
    );

    rebuild_tx.commit().await.unwrap();
    assert_eq!(writer.await.unwrap().unwrap().rows_affected(), 1);
    db.refresh_st("rf.st").await;
    let evidence = e2e::timescaledb::refresh_evidence(&db, "rf.st").await;
    assert!(
        matches!(
            evidence.effective_mode.as_deref(),
            Some("DIFFERENTIAL" | "APPEND_ONLY")
        ),
        "unexpected effective mode after an insert-only differential refresh: {evidence:?}"
    );
    assert_eq!(evidence.stream_status, "ACTIVE");
    assert_eq!(evidence.requested_mode, "DIFFERENTIAL");
    assert_eq!(
        (evidence.action.as_str(), evidence.status.as_str()),
        ("DIFFERENTIAL", "COMPLETED")
    );
    assert!(
        evidence.strategy.is_some() && evidence.strategy.as_deref() != Some("FULL"),
        "missing or unexpected FULL differential strategy: {evidence:?}"
    );
    assert!(
        !evidence.full_fallback,
        "unexpected FULL fallback: {evidence:?}"
    );
    assert!(
        !evidence.needs_reinit,
        "unexpected needs_reinit: {evidence:?}"
    );
    db.assert_st_matches_query("rf.st", query).await;

    let source_oid = db.table_oid("rf.h").await as i64;
    let stable_name: String = db
        .query_scalar(&format!(
            "SELECT source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = {source_oid}::oid"
        ))
        .await;
    let row_trigger = format!("pg_trickle_cdc_{stable_name}");
    db.execute(&format!("DROP TRIGGER {row_trigger} ON rf.h"))
        .await;
    db.execute("INSERT INTO rf.h VALUES (3, '2026-03-10', 30)")
        .await;
    let rebuild_result: String = db
        .query_scalar("SELECT pgtrickle.rebuild_cdc_triggers()")
        .await;
    assert_eq!(rebuild_result, "done");
    e2e::timescaledb::assert_cdc_mode(&db, "rf.h", e2e::timescaledb::CdcMode::Row).await;

    let buffer = db.change_buffer_table(source_oid).await;
    let pending_barriers: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM {buffer} WHERE action = 'T' AND capture_relid = {source_oid}::oid"
        ))
        .await;
    assert!(
        pending_barriers > 0,
        "dropping the row capture trigger must persist a continuity barrier"
    );
    let detail_frontier = st_state(&db, "rf.st").await.3;
    let aggregate_frontier = st_state(&db, "rf.st_agg").await.3;
    assert_ne!(
        detail_frontier, aggregate_frontier,
        "the consumers must exercise different source frontiers"
    );
    for (st_name, defining_query, prior_frontier) in [
        ("rf.st", query, detail_frontier),
        ("rf.st_agg", aggregate_query, aggregate_frontier),
    ] {
        db.refresh_st(st_name).await;
        let (action, status, _) = latest_refresh_action_and_status(&db, st_name).await;
        assert_eq!(
            (action.as_str(), status.as_str()),
            ("REINITIALIZE", "COMPLETED"),
            "capture discontinuity must recover every consumer of rf.h"
        );
        let (stream_status, needs_reinit, effective_mode, frontier) = st_state(&db, st_name).await;
        assert_eq!(stream_status, "ACTIVE");
        assert!(!needs_reinit);
        assert_eq!(
            effective_mode, "FULL",
            "reinitialization executes a full refresh"
        );
        assert_ne!(frontier, prior_frontier);
        db.assert_st_matches_query(st_name, defining_query).await;
        if st_name == "rf.st" {
            let remaining_barriers: i64 = db
                .query_scalar(&format!(
                    "SELECT COUNT(*) FROM {buffer} WHERE action = 'T' AND capture_relid = {source_oid}::oid"
                ))
                .await;
            assert!(
                remaining_barriers > 0,
                "one consumer recovery must preserve the barrier for its slower peer"
            );
        }
    }

    db.execute("INSERT INTO rf.h VALUES (4, '2026-04-10', 40)")
        .await;
    for (st_name, defining_query) in [("rf.st", query), ("rf.st_agg", aggregate_query)] {
        db.refresh_st(st_name).await;
        e2e::timescaledb::assert_differential_refresh(&db, st_name, "DIFFERENTIAL").await;
        db.assert_st_matches_query(st_name, defining_query).await;
    }
}

#[ignore = "requires pg_trickle_e2e_timescaledb image with timescaledb installed"]
#[tokio::test]
async fn test_timescaledb_chunk_rollover_ingest_refresh_smoke() {
    let db = E2eDb::new().await.with_extension().await;
    let ts_ver = setup_timescaledb(&db).await;

    db.execute("CREATE SCHEMA sm").await;
    e2e::timescaledb::create_hypertable(
        &db,
        "CREATE TABLE sm.metrics (
            id INT NOT NULL,
            bucket_day DATE NOT NULL,
            tenant TEXT NOT NULL,
            val INT NOT NULL,
            PRIMARY KEY (id, bucket_day)
         )",
        "sm.metrics",
        "bucket_day",
        "7 days",
    )
    .await;
    db.execute_seq(&[
        "ALTER TABLE sm.metrics SET (timescaledb.enable_columnstore, timescaledb.orderby = 'bucket_day, id')",
        "INSERT INTO sm.metrics
         SELECT g, date '2026-01-01', 't' || (g % 5), g
         FROM generate_series(1, 500) g",
    ])
    .await;

    let q = "SELECT tenant, COUNT(*)::bigint AS rows_cnt, SUM(val)::bigint AS total_val FROM sm.metrics GROUP BY tenant";
    db.create_st("sm.tenant_agg_fast", q, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("sm.tenant_agg_slow", q, "1h", "DIFFERENTIAL")
        .await;
    let initial_full_count = refresh_history_action_count(&db, "sm.tenant_agg_fast", "FULL").await
        + refresh_history_action_count(&db, "sm.tenant_agg_slow", "FULL").await;
    assert_eq!(
        initial_full_count, 2,
        "each newly created stream table should have exactly one initial FULL refresh"
    );
    let initial_buffer_rows = e2e::timescaledb::pending_buffer_rows(&db, "sm.metrics").await;
    let mut metadata_query_ms = 0.0;
    let frontier_started = std::time::Instant::now();
    let initial_source_frontier = e2e::timescaledb::source_frontier(&db, "sm.metrics").await;
    let initial_consumer_frontier = e2e::timescaledb::refresh_evidence(&db, "sm.tenant_agg_fast")
        .await
        .consumer_frontier;
    metadata_query_ms += frontier_started.elapsed().as_secs_f64() * 1000.0;
    let initial_reinitialize_counts = [
        refresh_history_action_count(&db, "sm.tenant_agg_fast", "REINITIALIZE").await,
        refresh_history_action_count(&db, "sm.tenant_agg_slow", "REINITIALIZE").await,
    ];
    let mut no_data_refresh_ms = Vec::with_capacity(2);
    for st in ["sm.tenant_agg_fast", "sm.tenant_agg_slow"] {
        let started = std::time::Instant::now();
        db.refresh_st(st).await;
        no_data_refresh_ms.push(started.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(latest_refresh_action_and_status(&db, st).await.0, "NO_DATA");
    }
    let mut fast_batch_ms = Vec::with_capacity(11);
    let mut slow_batch_ms = Vec::with_capacity(5);
    let mut post_compression_refresh_ms = Vec::with_capacity(2);
    let mut post_compression_refresh_actions = Vec::with_capacity(2);
    let mut ingest_ms = 0.0;
    let mut max_buffer_rows = initial_buffer_rows;
    for batch in 1..=10_i32 {
        let start_id = batch * 500 + 1;
        let end_id = (batch + 1) * 500;
        let day_offset = batch * 7;
        let ingest_started = std::time::Instant::now();
        db.execute(&format!(
            "INSERT INTO sm.metrics
             SELECT g, (date '2026-01-01' + ({day_offset} || ' days')::interval)::date, 't' || (g % 5), g
             FROM generate_series({start_id}, {end_id}) g"
        ))
        .await;
        // Also touch a row in the prior chunk on every batch.
        db.execute(&format!(
            "UPDATE sm.metrics SET val = val + 1 WHERE id = {batch} AND bucket_day = date '2026-01-01'"
        ))
        .await;
        ingest_ms += ingest_started.elapsed().as_secs_f64() * 1000.0;

        let metadata_started = std::time::Instant::now();
        max_buffer_rows =
            max_buffer_rows.max(e2e::timescaledb::pending_buffer_rows(&db, "sm.metrics").await);
        metadata_query_ms += metadata_started.elapsed().as_secs_f64() * 1000.0;

        let t0 = std::time::Instant::now();
        db.refresh_st("sm.tenant_agg_fast").await;
        fast_batch_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        let metadata_started = std::time::Instant::now();
        let fast = e2e::timescaledb::assert_differential_refresh(
            &db,
            "sm.tenant_agg_fast",
            "DIFFERENTIAL",
        )
        .await;
        if batch == 1 {
            e2e::timescaledb::assert_frontiers_advanced(
                &db,
                "sm.metrics",
                "sm.tenant_agg_fast",
                initial_source_frontier.as_deref(),
                initial_consumer_frontier.as_deref(),
            )
            .await;
        }
        let slow_before = e2e::timescaledb::refresh_evidence(&db, "sm.tenant_agg_slow").await;
        metadata_query_ms += metadata_started.elapsed().as_secs_f64() * 1000.0;
        assert_ne!(
            fast.consumer_frontier, slow_before.consumer_frontier,
            "consumer frontiers must advance independently after fast batch {batch}"
        );

        if batch % 3 == 0 || batch == 10 {
            let started = std::time::Instant::now();
            db.refresh_st("sm.tenant_agg_slow").await;
            slow_batch_ms.push(started.elapsed().as_secs_f64() * 1000.0);
            let metadata_started = std::time::Instant::now();
            e2e::timescaledb::assert_differential_refresh(
                &db,
                "sm.tenant_agg_slow",
                "DIFFERENTIAL",
            )
            .await;
            metadata_query_ms += metadata_started.elapsed().as_secs_f64() * 1000.0;
        }
    }
    let ordinary_rollover_fast_refresh_ms = fast_batch_ms.clone();
    let ordinary_rollover_slow_refresh_ms = slow_batch_ms.clone();

    let rollover_reinitialize_counts = [
        refresh_history_action_count(&db, "sm.tenant_agg_fast", "REINITIALIZE").await,
        refresh_history_action_count(&db, "sm.tenant_agg_slow", "REINITIALIZE").await,
    ];
    assert_eq!(rollover_reinitialize_counts, initial_reinitialize_counts);
    for (st, prior_count) in [
        ("sm.tenant_agg_fast", initial_reinitialize_counts[0]),
        ("sm.tenant_agg_slow", initial_reinitialize_counts[1]),
    ] {
        e2e::timescaledb::assert_no_unnecessary_reinitialization(&db, st, prior_count).await;
    }

    // Exercise a compressed chunk after rollover and include that refresh in the same smoke.
    db.execute("SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('sm.metrics', older_than => date '2026-02-01') c").await;
    db.execute(
        "UPDATE sm.metrics SET val = val + 1 WHERE id = 1 AND bucket_day = date '2026-01-01'",
    )
    .await;
    for (st, timings) in [
        ("sm.tenant_agg_fast", &mut fast_batch_ms),
        ("sm.tenant_agg_slow", &mut slow_batch_ms),
    ] {
        let started = std::time::Instant::now();
        db.refresh_st(st).await;
        let compression_refresh_ms = started.elapsed().as_secs_f64() * 1000.0;
        timings.push(compression_refresh_ms);
        post_compression_refresh_ms.push(compression_refresh_ms);
        let metadata_started = std::time::Instant::now();
        let (action, status, _) = latest_refresh_action_and_status(&db, st).await;
        assert!(
            action == "DIFFERENTIAL" || action == "REINITIALIZE",
            "compression transition must refresh differentially or recover: {st} {action}"
        );
        post_compression_refresh_actions.push(action);
        assert_eq!(status, "COMPLETED", "{st} compression refresh failed");
        db.assert_st_matches_query(st, q).await;
        metadata_query_ms += metadata_started.elapsed().as_secs_f64() * 1000.0;
    }
    let chunk_count: i64 = db
        .query_scalar("SELECT COUNT(*) FROM show_chunks('sm.metrics')")
        .await;
    assert!(
        chunk_count >= 10,
        "expected >= 10 chunks across rollover, found {chunk_count}"
    );
    e2e::timescaledb::assert_matches_query(&db, "sm.tenant_agg_fast", q).await;
    e2e::timescaledb::assert_matches_query(&db, "sm.tenant_agg_slow", q).await;
    let final_buffer_rows = e2e::timescaledb::pending_buffer_rows(&db, "sm.metrics").await;
    let source_rows: i64 = db.query_scalar("SELECT count(*) FROM sm.metrics").await;
    let source_frontier = e2e::timescaledb::source_frontier(&db, "sm.metrics").await;
    let fast_frontier = e2e::timescaledb::refresh_evidence(&db, "sm.tenant_agg_fast")
        .await
        .consumer_frontier;
    let slow_frontier = e2e::timescaledb::refresh_evidence(&db, "sm.tenant_agg_slow")
        .await
        .consumer_frontier;
    let total_refresh_ms: f64 = fast_batch_ms.iter().chain(&slow_batch_ms).sum();
    let mut ordinary_latency_ms: Vec<_> = ordinary_rollover_fast_refresh_ms
        .iter()
        .chain(&ordinary_rollover_slow_refresh_ms)
        .copied()
        .collect();
    ordinary_latency_ms.sort_by(f64::total_cmp);
    let percentile = |p: f64| {
        ordinary_latency_ms
            [((p * ordinary_latency_ms.len() as f64).ceil() as usize).saturating_sub(1)]
    };
    let mut strategy_counts = std::collections::BTreeMap::<String, i64>::new();
    let mut full_count = 0_i64;
    let mut reinitialize_count = 0_i64;
    for st in ["sm.tenant_agg_fast", "sm.tenant_agg_slow"] {
        let counts: Vec<(String, i64)> = sqlx::query_as(
            "SELECT coalesce(h.merge_strategy_used, '<null>'), count(*)
             FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
             WHERE st.pgt_schema || '.' || st.pgt_name = $1 AND h.status = 'COMPLETED'
             GROUP BY h.merge_strategy_used",
        )
        .bind(st)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        for (strategy, count) in counts {
            *strategy_counts.entry(strategy).or_default() += count;
        }
        full_count += refresh_history_action_count(&db, st, "FULL").await;
        reinitialize_count += refresh_history_action_count(&db, st, "REINITIALIZE").await;
    }
    let maintenance_full_count = full_count - initial_full_count;
    assert_eq!(
        maintenance_full_count, 0,
        "smoke maintenance must not fall back to FULL refresh"
    );
    let rollover_reinitialize_count = rollover_reinitialize_counts.iter().sum::<i64>()
        - initial_reinitialize_counts.iter().sum::<i64>();
    let post_compression_reinitialize_count =
        reinitialize_count - rollover_reinitialize_counts.iter().sum::<i64>();
    assert_eq!(rollover_reinitialize_count, 0);
    assert!(
        (0..=2).contains(&post_compression_reinitialize_count),
        "unexpected post-compression recovery count: {post_compression_reinitialize_count}"
    );
    let total_ingest_rows = source_rows - 500;
    let smoke = serde_json::json!({
        "timescaledb_version": ts_ver,
        "postgres_version": db.query_scalar::<String>("SELECT current_setting('server_version')").await,
        "source_rows": source_rows,
        "inserted_rows": total_ingest_rows,
        "logical_chunks": chunk_count,
        "ingest_throughput_rows_per_second": total_ingest_rows as f64 / (ingest_ms / 1000.0),
        "total_refresh_duration_ms": total_refresh_ms,
        "per_batch_refresh_duration_ms": {"fast_consumer": fast_batch_ms, "slow_consumer": slow_batch_ms},
        "ordinary_rollover_refresh_duration_ms": {"fast_consumer": ordinary_rollover_fast_refresh_ms, "slow_consumer": ordinary_rollover_slow_refresh_ms},
        "no_data_refresh_duration_ms": no_data_refresh_ms,
        "post_compression_refresh_duration_ms": post_compression_refresh_ms,
        "post_compression_refresh_actions": post_compression_refresh_actions,
        "ordinary_rollover_refresh_latency_median_ms": percentile(0.50),
        "ordinary_rollover_refresh_latency_p95_ms": percentile(0.95),
        "refresh_strategy_counts": strategy_counts,
        "initial_full_refresh_count": initial_full_count,
        "full_refresh_count": full_count,
        "maintenance_full_refresh_count": maintenance_full_count,
        "reinitialize_count": reinitialize_count,
        "rollover_reinitialize_count": rollover_reinitialize_count,
        "post_compression_reinitialize_count": post_compression_reinitialize_count,
        "change_buffer_rows_initial": initial_buffer_rows,
        "change_buffer_rows_peak": max_buffer_rows,
        "change_buffer_rows_final": final_buffer_rows,
        "metadata_observation_duration_ms": metadata_query_ms,
        "consumer_frontiers": {"fast": fast_frontier, "slow": slow_frontier},
        "source_frontier": source_frontier,
        "consumer_refresh_cadence_batches": {"fast": "each", "slow": [3, 6, 9, 10]},
        "columnstore_compressed_chunk_dml": true
    });
    eprintln!("TIMESCALEDB_SMOKE_JSON {smoke}");
    if let Ok(path) = std::env::var("PGT_TIMESCALEDB_SMOKE_PATH") {
        use std::io::Write;
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap_or_else(|error| panic!("create performance smoke report {path}: {error}"));
        serde_json::to_writer_pretty(&mut output, &smoke)
            .expect("serialize TimescaleDB performance smoke report");
        output
            .write_all(b"\n")
            .expect("finish TimescaleDB performance smoke report");
    }
}
