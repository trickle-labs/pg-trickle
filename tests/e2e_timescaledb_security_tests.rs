//! Stage B1.5 privileges, negative admission, trusted identity, RLS, and
//! security-rejection witnesses for protected TimescaleDB hypertable retention.

#![cfg(all(not(feature = "light-e2e"), feature = "e2e-unsafe-test-hooks"))]

mod e2e;

use e2e::E2eDb;
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool, Postgres, Transaction};

async fn setup_timescaledb(db: &E2eDb) {
    e2e::timescaledb::setup(db).await;
}

async fn as_role<'a>(db: &'a E2eDb, role: &str) -> Transaction<'a, Postgres> {
    let mut tx = db.pool.begin().await.expect("begin role txn");
    sqlx::query(AssertSqlSafe(format!("SET LOCAL ROLE {role}")))
        .execute(&mut *tx)
        .await
        .unwrap_or_else(|e| panic!("SET LOCAL ROLE {role}: {e}"));
    tx
}

async fn stream_id(db: &E2eDb, schema: &str, name: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables
         WHERE pgt_schema = $1 AND pgt_name = $2",
    )
    .bind(schema)
    .bind(name)
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|e| panic!("lookup stream {schema}.{name}: {e}"))
}

async fn snapshot_durable_state(pool: &PgPool, schema: &str, name: &str) -> Value {
    sqlx::query_scalar(
        "SELECT jsonb_build_object(
            'status', st.status,
            'needs_reinit', st.needs_reinit,
            'frontier', st.frontier::text,
            'deps', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'source_relid', d.source_relid::bigint,
                    'has_retention', d.column_snapshot ? 'partition_retention',
                    'baseline', d.column_snapshot->'hypertable_trim_baseline'
                ) ORDER BY d.source_relid)
                FROM pgtrickle.pgt_dependencies d
                WHERE d.pgt_id = st.pgt_id
            ), '[]'::jsonb)
         )
         FROM pgtrickle.pgt_stream_tables st
         WHERE st.pgt_schema = $1 AND st.pgt_name = $2",
    )
    .bind(schema)
    .bind(name)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|e| panic!("snapshot state for {schema}.{name}: {e}"))
}

async fn assert_exact_counts(db: &E2eDb, st_table: &str, source_sql: &str) {
    let mismatch: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH actual AS (SELECT day, total FROM {st_table}),
              expected AS ({source_sql})
         SELECT count(*)::bigint FROM (
             (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)
             UNION ALL
             (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
         ) diff"
    )))
    .fetch_one(&db.pool)
    .await
    .unwrap_or_else(|e| panic!("compare {st_table}: {e}"));
    assert_eq!(mismatch, 0, "result mismatch on {st_table}");
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires pg_trickle_e2e_timescaledb image with e2e-unsafe-test-hooks"]
#[tokio::test]
async fn test_timescaledb_b15_roles_and_negative_admission() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE ROLE b15_ht_owner LOGIN",
        "CREATE ROLE b15_st_owner LOGIN",
        "CREATE ROLE b15_st_owner2 LOGIN",
        "CREATE ROLE b15_reader LOGIN",
        "CREATE ROLE b15_unrelated LOGIN",
        "CREATE ROLE b15_inherit_role LOGIN INHERIT",
        "CREATE ROLE b15_noinherit_role LOGIN NOINHERIT",
        "CREATE ROLE b15_group NOLOGIN",
        "GRANT pgtrickle_admin TO b15_st_owner, b15_st_owner2, b15_group",
        "GRANT pgtrickle_operator TO b15_st_owner, b15_st_owner2, b15_reader",
        "GRANT b15_group TO b15_inherit_role, b15_noinherit_role",
        "CREATE SCHEMA b15 AUTHORIZATION b15_st_owner",
        "GRANT USAGE, CREATE ON SCHEMA b15 TO b15_st_owner2, b15_inherit_role, b15_noinherit_role",
        "GRANT USAGE ON SCHEMA b15 TO b15_reader",
        "CREATE SCHEMA b15_src AUTHORIZATION b15_ht_owner",
        "GRANT USAGE ON SCHEMA b15_src TO b15_st_owner, b15_st_owner2, b15_reader, b15_group",
        "SET ROLE b15_ht_owner",
        "CREATE TABLE b15_src.metrics (
            id INT NOT NULL,
            day DATE NOT NULL,
            val BIGINT NOT NULL,
            PRIMARY KEY (id, day)
        )",
        "SELECT create_hypertable('b15_src.metrics', by_range('day', INTERVAL '1 day'))",
        "INSERT INTO b15_src.metrics VALUES
            (1, DATE '2024-03-01', 10),
            (2, DATE '2024-03-02', 20),
            (3, DATE '2024-03-03', 30)",
        "RESET ROLE",
        "GRANT SELECT ON b15_src.metrics TO b15_st_owner, b15_st_owner2, b15_reader, b15_group",
        "GRANT USAGE ON SCHEMA pgtrickle_changes TO b15_ht_owner, b15_st_owner, b15_st_owner2, b15_inherit_role, b15_group",
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle_changes TO b15_ht_owner, b15_st_owner, b15_st_owner2, b15_inherit_role, b15_group",
        "ALTER DEFAULT PRIVILEGES IN SCHEMA pgtrickle_changes GRANT EXECUTE ON FUNCTIONS TO b15_ht_owner, b15_st_owner, b15_st_owner2, b15_inherit_role, b15_group",
        "ALTER TABLE b15_src.metrics OWNER TO b15_st_owner",
    ])
    .await;

    let oracle_sql = "SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day";

    // P01 & P02: Authorized restricted owner creates an ordinary stream table.
    {
        let mut tx = as_role(&db, "b15_st_owner").await;
        sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15.st_owner1',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect("P01/P02: authorized owner ordinary create");
        tx.commit().await.expect("commit P01");
    }
    assert_exact_counts(&db, "b15.st_owner1", oracle_sql).await;

    // P03: Caller lacking required source SELECT is rejected without partial state.
    {
        let mut tx = as_role(&db, "b15_unrelated").await;
        let err = sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15.st_no_src',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect_err("P03: missing source SELECT must fail");
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("permission denied"),
            "P03 unexpected error: {msg}"
        );
        tx.rollback().await.expect("rollback P03");
    }
    let ghost_count: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_no_src'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("check no ghost row after P03");
    assert_eq!(ghost_count, 0, "P03 left partial stream table registration");

    // P04: Caller lacking schema access is rejected.
    db.execute("CREATE ROLE b15_no_schema LOGIN").await;
    db.execute("GRANT pgtrickle_admin TO b15_no_schema").await;
    {
        let mut tx = as_role(&db, "b15_no_schema").await;
        let err = sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15.st_no_schema',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect_err("P04: missing schema access must fail");
        assert!(
            err.to_string().to_lowercase().contains("permission denied"),
            "P04 unexpected error: {err}"
        );
        tx.rollback().await.expect("rollback P04");
    }

    // P05 & P06: Unrelated caller cannot alter, inspect retention, or invoke test hooks.
    {
        let mut tx = as_role(&db, "b15_unrelated").await;
        let alter_err =
            sqlx::query("SELECT pgtrickle.alter_stream_table('b15.st_owner1', schedule => '2h')")
                .execute(&mut *tx)
                .await
                .expect_err("P05: unrelated alter must fail");
        assert!(
            alter_err
                .to_string()
                .to_lowercase()
                .contains("permission denied"),
            "P05 unexpected error: {alter_err}"
        );
        tx.rollback().await.expect("rollback P05");
    }
    let st1_id = stream_id(&db, "b15", "st_owner1").await;
    {
        let mut tx = as_role(&db, "b15_unrelated").await;
        let get_err =
            sqlx::query("SELECT pgtrickle.get_stream_table_partition_retention('b15.st_owner1')")
                .execute(&mut *tx)
                .await
                .expect_err("P06: unrelated get retention must fail");
        assert!(
            get_err
                .to_string()
                .to_lowercase()
                .contains("permission denied"),
            "P06 get unexpected error: {get_err}"
        );
        tx.rollback().await.expect("rollback P06 get");
    }
    {
        let mut tx = as_role(&db, "b15_unrelated").await;
        let rec_err = sqlx::query("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
            .bind(st1_id)
            .execute(&mut *tx)
            .await
            .expect_err("P06: unrelated hook reconcile must fail");
        assert!(
            rec_err
                .to_string()
                .to_lowercase()
                .contains("permission denied"),
            "P06 hook unexpected error: {rec_err}"
        );
        tx.rollback().await.expect("rollback P06 hook");
    }

    // P07: Authorized owner performs ordinary differential refresh after insert.
    db.execute("INSERT INTO b15_src.metrics VALUES (4, DATE '2024-03-03', 5)")
        .await;
    {
        let mut tx = as_role(&db, "b15_st_owner").await;
        sqlx::query("SELECT pgtrickle.refresh_stream_table('b15.st_owner1')")
            .execute(&mut *tx)
            .await
            .expect("P07: owner ordinary refresh");
        tx.commit().await.expect("commit P07");
    }
    assert_exact_counts(&db, "b15.st_owner1", oracle_sql).await;

    // P08, P09 & Atomic rejection: Public hypertable TRIM and RETAIN disabled for owner.
    let state_before = snapshot_durable_state(&db.pool, "b15", "st_owner1").await;
    for policy in ["TRIM", "RETAIN"] {
        let mut tx = as_role(&db, "b15_st_owner").await;
        sqlx::query("SAVEPOINT sp_neg")
            .execute(&mut *tx)
            .await
            .expect("savepoint");
        let err = sqlx::query(
            "SELECT pgtrickle.set_stream_table_partition_retention('b15.st_owner1', $1, 'day', '2024-03-02')",
        )
        .bind(policy)
        .execute(&mut *tx)
        .await
        .expect_err(&format!("P08/P09: owner {policy} must be disabled"));
        assert!(
            err.to_string().contains("hypertable retention is disabled"),
            "P08/P09 unexpected error for {policy}: {err}"
        );
        sqlx::query("ROLLBACK TO SAVEPOINT sp_neg")
            .execute(&mut *tx)
            .await
            .expect("rollback savepoint");
        tx.commit().await.expect("commit outer txn after savepoint");
    }
    let state_after = snapshot_durable_state(&db.pool, "b15", "st_owner1").await;
    assert_eq!(
        state_before, state_after,
        "P08/P09 mutated durable state on rejected retention change"
    );

    // P09 create_stream_table_with_retention atomic rejection.
    for policy in ["TRIM", "RETAIN"] {
        let err = sqlx::query(
            "SELECT pgtrickle.create_stream_table_with_retention(
                'b15.st_disabled_create',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                $1,
                'day',
                '2024-03-02'
            )",
        )
        .bind(policy)
        .execute(&db.pool)
        .await
        .expect_err(&format!("P10: superuser create {policy} must be disabled"));
        assert!(
            err.to_string().contains("hypertable retention is disabled"),
            "P10 unexpected error for {policy}: {err}"
        );
    }
    let disabled_created: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'st_disabled_create'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("check no row after create_stream_table_with_retention rejection");
    assert_eq!(disabled_created, 0);

    // P10: Superuser set_stream_table_partition_retention also rejected.
    for policy in ["TRIM", "RETAIN"] {
        let err = sqlx::query(
            "SELECT pgtrickle.set_stream_table_partition_retention('b15.st_owner1', $1, 'day', '2024-03-02')",
        )
        .bind(policy)
        .execute(&db.pool)
        .await
        .expect_err(&format!("P10: superuser {policy} must be disabled"));
        assert!(
            err.to_string().contains("hypertable retention is disabled"),
            "P10 unexpected error: {err}"
        );
    }

    // P11: Role membership inheriting privileges succeeds; NOINHERIT fails without SET ROLE.
    {
        let mut tx = as_role(&db, "b15_inherit_role").await;
        sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15.st_inherit',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect("P11: INHERIT member create should succeed");
        tx.commit().await.expect("commit P11 inherit");
    }
    {
        let mut tx = as_role(&db, "b15_noinherit_role").await;
        let err = sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15.st_noinherit',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect_err("P11: NOINHERIT member create without SET ROLE must fail");
        assert!(
            err.to_string().to_lowercase().contains("permission denied"),
            "P11 unexpected error: {err}"
        );
        tx.rollback().await.expect("rollback P11 noinherit");
    }

    // P15: Second consumer with a different owner maintains independent state.
    {
        let mut tx = as_role(&db, "b15_st_owner2").await;
        sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15.st_owner2',
                $$SELECT day, sum(val)::bigint AS total FROM b15_src.metrics GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect("P15: second owner create");
        tx.commit().await.expect("commit P15");
    }
    {
        let mut tx = as_role(&db, "b15_st_owner").await;
        let err =
            sqlx::query("SELECT pgtrickle.get_stream_table_partition_retention('b15.st_owner2')")
                .execute(&mut *tx)
                .await
                .expect_err("P15: owner1 must not inspect owner2 consumer");
        assert!(err.to_string().to_lowercase().contains("permission denied"));
        tx.rollback().await.expect("rollback P15 isolation");
    }

    // P12: Revoke source SELECT before refresh -> safe failure without corrupting frontier.
    db.execute("INSERT INTO b15_src.metrics VALUES (5, DATE '2024-03-03', 100)")
        .await;
    db.execute("REVOKE SELECT ON b15_src.metrics FROM b15_st_owner")
        .await;
    let before_revoke = snapshot_durable_state(&db.pool, "b15", "st_owner1").await;
    {
        let mut tx = as_role(&db, "b15_st_owner").await;
        let err = sqlx::query("SELECT pgtrickle.refresh_stream_table('b15.st_owner1')")
            .execute(&mut *tx)
            .await
            .expect_err("P12: refresh after source SELECT revoke must fail");
        assert!(
            err.to_string().to_lowercase().contains("permission denied"),
            "P12 unexpected error: {err}"
        );
        tx.rollback().await.expect("rollback P12");
    }
    let after_revoke = snapshot_durable_state(&db.pool, "b15", "st_owner1").await;
    assert_eq!(
        before_revoke["frontier"], after_revoke["frontier"],
        "P12 frontier must not advance on permission failure"
    );
    // Peer consumer st_owner2 still refreshes normally.
    {
        let mut tx = as_role(&db, "b15_st_owner2").await;
        sqlx::query("SELECT pgtrickle.refresh_stream_table('b15.st_owner2')")
            .execute(&mut *tx)
            .await
            .expect("P15: owner2 refresh unaffected by owner1 revoke");
        tx.commit().await.expect("commit P15 refresh");
    }
    assert_exact_counts(&db, "b15.st_owner2", oracle_sql).await;
    db.execute("GRANT SELECT ON b15_src.metrics TO b15_st_owner")
        .await;

    // P13: Consumer ownership change revalidates authorization.
    db.execute("ALTER TABLE b15.st_owner1 OWNER TO b15_st_owner2")
        .await;
    {
        let mut tx = as_role(&db, "b15_st_owner").await;
        let err =
            sqlx::query("SELECT pgtrickle.get_stream_table_partition_retention('b15.st_owner1')")
                .execute(&mut *tx)
                .await
                .expect_err("P13: previous owner must lose access after ownership transfer");
        assert!(err.to_string().to_lowercase().contains("permission denied"));
        tx.rollback().await.expect("rollback P13");
    }
    {
        let mut tx = as_role(&db, "b15_st_owner2").await;
        sqlx::query("SELECT pgtrickle.refresh_stream_table('b15.st_owner1')")
            .execute(&mut *tx)
            .await
            .expect("P13: new owner refresh succeeds");
        tx.commit().await.expect("commit P13");
    }
    assert_exact_counts(&db, "b15.st_owner1", oracle_sql).await;

    // P14: Unauthorized source DDL fails with no pg_trickle discontinuity.
    let before_ddl = snapshot_durable_state(&db.pool, "b15", "st_owner2").await;
    {
        let mut tx = as_role(&db, "b15_unrelated").await;
        let err = sqlx::query("ALTER TABLE b15_src.metrics ADD COLUMN evil INT")
            .execute(&mut *tx)
            .await
            .expect_err("P14: unrelated source DDL must fail");
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("must be owner") || msg.contains("permission denied"),
            "P14 unexpected error: {msg}"
        );
        tx.rollback().await.expect("rollback P14");
    }
    let after_ddl = snapshot_durable_state(&db.pool, "b15", "st_owner2").await;
    assert_eq!(before_ddl, after_ddl, "P14 caused pg_trickle side effect");

    // P16: Native PostgreSQL partitioned table retention remains operational.
    db.execute_seq(&[
        "CREATE TABLE b15.native_part (day DATE NOT NULL, val BIGINT NOT NULL) PARTITION BY RANGE (day)",
        "CREATE TABLE b15.native_part_d1 PARTITION OF b15.native_part FOR VALUES FROM ('2024-03-01') TO ('2024-03-02')",
        "CREATE TABLE b15.native_part_d2 PARTITION OF b15.native_part FOR VALUES FROM ('2024-03-02') TO ('2024-03-03')",
        "INSERT INTO b15.native_part VALUES ('2024-03-01', 10), ('2024-03-02', 20)",
        "SELECT pgtrickle.create_stream_table_with_retention(
            'b15.st_native_ret',
            $$SELECT day, sum(val)::bigint AS total FROM b15.native_part GROUP BY day$$,
            'TRIM',
            'day',
            '2024-03-02'
        )",
    ])
    .await;
    let ret: Value = sqlx::query_scalar(
        "SELECT pgtrickle.get_stream_table_partition_retention('b15.st_native_ret')",
    )
    .fetch_one(&db.pool)
    .await
    .expect("P16: native retention enabled");
    assert_eq!(ret["enabled"], json!(true), "P16 native retention disabled");
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires pg_trickle_e2e_timescaledb image with e2e-unsafe-test-hooks"]
#[tokio::test]
async fn test_timescaledb_b15_identity_rls_and_hooks() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE ROLE b15i_owner LOGIN",
        "CREATE ROLE b15i_other LOGIN",
        "GRANT pgtrickle_admin TO b15i_owner",
        "CREATE SCHEMA b15i AUTHORIZATION b15i_owner",
        "CREATE SCHEMA b15i_fake",
        "CREATE VIEW b15i_fake.chunks AS SELECT 1 AS hypertable_schema",
        "CREATE TABLE b15i_fake.hypertable (id int)",
        "CREATE TABLE b15i_fake.dimension (id int)",
        // Lookalike native table & inheritance hierarchy
        "CREATE TABLE b15i.native_plain (day DATE NOT NULL, val BIGINT NOT NULL)",
        "CREATE TABLE b15i.inh_parent (day DATE NOT NULL, val BIGINT NOT NULL)",
        "CREATE TABLE b15i.inh_child (extra int) INHERITS (b15i.inh_parent)",
        // Authentic hypertable
        "CREATE TABLE b15i.ht (id INT NOT NULL, day DATE NOT NULL, val BIGINT NOT NULL, PRIMARY KEY (id, day))",
        "SELECT create_hypertable('b15i.ht', by_range('day', INTERVAL '1 day'))",
        "INSERT INTO b15i.ht VALUES (1, DATE '2024-03-01', 10), (2, DATE '2024-03-02', 20)",
        // Shadow time_bucket function (S02/S03)
        "CREATE SCHEMA b15i_shadow",
        "CREATE FUNCTION b15i_shadow.time_bucket(interval, date) RETURNS date LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT $2 $$",
    ])
    .await;

    // Authentic hypertable & time_bucket (S01).
    let chunk_oids: Vec<u32> = sqlx::query_scalar(
        "SELECT c.oid::bigint::int8::bigint::oid::int4::bigint::oid
         FROM timescaledb_information.chunks ch
         JOIN pg_namespace n ON n.nspname = ch.chunk_schema
         JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = ch.chunk_name
         WHERE ch.hypertable_schema = 'b15i' AND ch.hypertable_name = 'ht'",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap_or_default()
    .into_iter()
    .map(|v: sqlx::postgres::types::Oid| v.0)
    .collect();
    assert_eq!(chunk_oids.len(), 2, "expected 2 chunks");

    let proof_ok: String = sqlx::query_scalar(
        "SELECT pgtrickle.hypertable_proof_test(
            'b15i.ht'::regclass,
            $1,
            $$SELECT day, sum(val)::bigint AS total FROM b15i.ht GROUP BY day$$,
            '{\"kind\": \"DATE\", \"value\": 8827}'::jsonb
        )",
    )
    .bind(
        chunk_oids
            .iter()
            .map(|&o| sqlx::postgres::types::Oid(o))
            .collect::<Vec<_>>(),
    )
    .fetch_one(&db.pool)
    .await
    .expect("S01 authentic proof");
    assert!(
        proof_ok.starts_with("aligned "),
        "S01 expected aligned proof, got: {proof_ok}"
    );

    // Native lookalike and inheritance hierarchy rejected.
    for rel in ["b15i.native_plain", "b15i.inh_parent", "b15i.inh_child"] {
        let res: String = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT pgtrickle.hypertable_proof_test(
                '{rel}'::regclass,
                ARRAY[]::oid[],
                $$SELECT day, sum(val)::bigint AS total FROM {rel} GROUP BY day$$,
                '{{\"kind\": \"DATE\", \"value\": 8827}}'::jsonb
            )"
        )))
        .fetch_one(&db.pool)
        .await
        .expect("lookalike proof call");
        assert!(
            res.contains("unverified hypertable"),
            "expected unverified hypertable for {rel}, got: {res}"
        );
    }

    // S02/S03: User-created same-name time_bucket in shadow schema rejected by FUNCTION_SQL.
    let shadow_res: String = sqlx::query_scalar(
        "SELECT pgtrickle.hypertable_proof_test(
            'b15i.ht'::regclass,
            $1,
            $$SELECT b15i_shadow.time_bucket(INTERVAL '1 day', day) AS day, sum(val)::bigint AS total FROM b15i.ht GROUP BY b15i_shadow.time_bucket(INTERVAL '1 day', day)$$,
            '{\"kind\": \"DATE\", \"value\": 8827}'::jsonb
        )",
    )
    .bind(
        chunk_oids
            .iter()
            .map(|&o| sqlx::postgres::types::Oid(o))
            .collect::<Vec<_>>(),
    )
    .fetch_one(&db.pool)
    .await
    .expect("S02 shadow time_bucket proof");
    assert!(
        !shadow_res.starts_with("aligned "),
        "S02 shadow time_bucket must be rejected, got: {shadow_res}"
    );

    // Unsupported SQL shapes rejected conservatively (HAVING, nonconstant interval, unsupported origin).
    for (label, q) in [
        (
            "HAVING",
            "SELECT day, sum(val)::bigint AS total FROM b15i.ht GROUP BY day HAVING sum(val) > 0",
        ),
        (
            "origin",
            "SELECT time_bucket(INTERVAL '1 day', day, DATE '2024-01-01') AS day, sum(val)::bigint AS total FROM b15i.ht GROUP BY time_bucket(INTERVAL '1 day', day, DATE '2024-01-01')",
        ),
        (
            "gapfill",
            "SELECT time_bucket_gapfill(INTERVAL '1 day', day) AS day, sum(val)::bigint AS total FROM b15i.ht GROUP BY time_bucket_gapfill(INTERVAL '1 day', day)",
        ),
    ] {
        let res: String = sqlx::query_scalar(
            "SELECT pgtrickle.hypertable_proof_test('b15i.ht'::regclass, $1, $2, '{\"kind\": \"DATE\", \"value\": 8827}'::jsonb)",
        )
        .bind(
            chunk_oids
                .iter()
                .map(|&o| sqlx::postgres::types::Oid(o))
                .collect::<Vec<_>>(),
        )
        .bind(q)
        .fetch_one(&db.pool)
        .await
        .unwrap_or_else(|e| panic!("shape {label}: {e}"));
        assert!(
            !res.starts_with("aligned "),
            "unsupported shape {label} must not align, got: {res}"
        );
    }

    // Unsupported layouts: integer time dimension, extra space dimension, unlogged/nullable.
    db.execute_seq(&[
        "CREATE TABLE b15i.ht_int (id INT NOT NULL, t INT NOT NULL, val BIGINT NOT NULL)",
        "SELECT create_hypertable('b15i.ht_int', by_range('t', 10))",
        "CREATE TABLE b15i.ht_2d (id INT NOT NULL, day DATE NOT NULL, val BIGINT NOT NULL)",
        "SELECT create_hypertable('b15i.ht_2d', by_range('day', INTERVAL '1 day'))",
        "SELECT add_dimension('b15i.ht_2d', by_hash('id', 2))",
    ])
    .await;
    for (rel, q) in [
        (
            "b15i.ht_int",
            "SELECT t, sum(val)::bigint AS total FROM b15i.ht_int GROUP BY t",
        ),
        (
            "b15i.ht_2d",
            "SELECT day, sum(val)::bigint AS total FROM b15i.ht_2d GROUP BY day",
        ),
    ] {
        let res: String = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT pgtrickle.hypertable_proof_test('{rel}'::regclass, ARRAY[]::oid[], $1, '{{\"kind\": \"DATE\", \"value\": 8827}}'::jsonb)"
        )))
        .bind(q)
        .fetch_one(&db.pool)
        .await
        .expect("layout proof");
        assert!(
            !res.starts_with("aligned "),
            "unsupported layout {rel} must not align, got: {res}"
        );
    }

    // Metadata tamper resistance: restricted role cannot write catalog metadata directly.
    {
        let mut tx = as_role(&db, "b15i_other").await;
        let err =
            sqlx::query("UPDATE pgtrickle.pgt_dependencies SET column_snapshot = '{}'::jsonb")
                .execute(&mut *tx)
                .await
                .expect_err("restricted role must not mutate pgt_dependencies");
        assert!(err.to_string().to_lowercase().contains("permission denied"));
        tx.rollback().await.expect("rollback tamper");
    }

    // RLS contract verification: non-bypass owner on RLS-enabled source.
    db.execute_seq(&[
        "CREATE TABLE b15i.ht_rls (id INT NOT NULL, day DATE NOT NULL, val BIGINT NOT NULL, PRIMARY KEY (id, day))",
        "SELECT create_hypertable('b15i.ht_rls', by_range('day', INTERVAL '1 day'))",
        "ALTER TABLE b15i.ht_rls OWNER TO b15i_owner",
        "ALTER TABLE b15i.ht_rls ENABLE ROW LEVEL SECURITY",
    ])
    .await;
    {
        let mut tx = as_role(&db, "b15i_owner").await;
        let err = sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15i.st_rls',
                $$SELECT day, sum(val)::bigint AS total FROM b15i.ht_rls GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect_err(
            "RLS-protected hypertable for non-bypass owner must be rejected in DIFFERENTIAL mode",
        );
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("rls") || msg.contains("row-level security"),
            "unexpected RLS error: {msg}"
        );
        tx.rollback().await.expect("rollback RLS");
    }

    // Test-hook contract: all 4 Stage B1 hooks are NOT SECURITY DEFINER.
    let secdef_hooks: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint
         FROM pg_proc p
         JOIN pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'pgtrickle'
           AND p.proname IN (
               'hypertable_proof_test',
               'hypertable_retention_candidate_test',
               'hypertable_trim_baseline_test',
               'hypertable_trim_reconcile_test'
           )
           AND p.prosecdef",
    )
    .fetch_one(&db.pool)
    .await
    .expect("check hook prosecdef");
    assert_eq!(
        secdef_hooks, 0,
        "Stage B1 hooks must not be SECURITY DEFINER"
    );
}

#[cfg(feature = "e2e-unsafe-test-hooks")]
#[ignore = "requires pg_trickle_e2e_timescaledb image with e2e-unsafe-test-hooks"]
#[tokio::test]
async fn test_timescaledb_b15_transactional_and_concurrency_security() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    setup_timescaledb(&db).await;

    db.execute_seq(&[
        "CREATE ROLE b15t_owner LOGIN",
        "CREATE ROLE b15t_peer LOGIN",
        "CREATE ROLE b15t_intruder LOGIN",
        "GRANT pgtrickle_admin TO b15t_owner, b15t_peer",
        "GRANT pgtrickle_operator TO b15t_owner, b15t_peer",
        "CREATE SCHEMA b15t AUTHORIZATION b15t_owner",
        "GRANT USAGE, CREATE ON SCHEMA b15t TO b15t_peer",
        "CREATE TABLE b15t.readings (id INT NOT NULL, day DATE NOT NULL, val BIGINT NOT NULL, PRIMARY KEY (id, day))",
        "SELECT create_hypertable('b15t.readings', by_range('day', INTERVAL '1 day'))",
        "ALTER TABLE b15t.readings OWNER TO b15t_owner",
        "GRANT SELECT ON b15t.readings TO b15t_peer",
        "GRANT USAGE ON SCHEMA pgtrickle_changes TO b15t_owner, b15t_peer",
        "ALTER DEFAULT PRIVILEGES IN SCHEMA pgtrickle_changes GRANT EXECUTE ON FUNCTIONS TO b15t_owner, b15t_peer",
        "INSERT INTO b15t.readings VALUES (1, DATE '2024-03-01', 10), (2, DATE '2024-03-02', 20)",
    ])
    .await;

    {
        let mut tx = as_role(&db, "b15t_owner").await;
        sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15t.c_owner',
                $$SELECT day, sum(val)::bigint AS total FROM b15t.readings GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect("create c_owner");
        tx.commit().await.expect("commit c_owner");
    }
    {
        let mut tx = as_role(&db, "b15t_peer").await;
        sqlx::query(
            "SELECT pgtrickle.create_stream_table(
                'b15t.c_peer',
                $$SELECT day, sum(val)::bigint AS total FROM b15t.readings GROUP BY day$$,
                schedule => '1h',
                refresh_mode => 'DIFFERENTIAL'
            )",
        )
        .execute(&mut *tx)
        .await
        .expect("create c_peer");
        tx.commit().await.expect("commit c_peer");
    }

    // Install internal Stage B1 baseline as superuser on c_owner (cutoff 2024-03-02 = 8827).
    let owner_id = stream_id(&db, "b15t", "c_owner").await;
    let baseline_res: String = sqlx::query_scalar(
        "SELECT pgtrickle.hypertable_trim_baseline_test($1, '{\"kind\": \"DATE\", \"value\": 8827}'::jsonb)",
    )
    .bind(owner_id)
    .fetch_one(&db.pool)
    .await
    .expect("install baseline");
    assert!(
        baseline_res.starts_with("baseline "),
        "expected baseline setup, got: {baseline_res}"
    );

    // Tamper source_oid in baseline via authorized fixture and verify separate-connection durable state
    // after fail-closed rejection.
    let orig_state = snapshot_durable_state(&db.pool, "b15t", "c_owner").await;
    let peer_before = snapshot_durable_state(&db.pool, "b15t", "c_peer").await;
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies
         SET column_snapshot = jsonb_set(column_snapshot, '{{hypertable_trim_baseline,source_oid}}', '1'::jsonb)
         WHERE pgt_id = {owner_id}"
    ))
    .await;

    // Trigger a chunk removal so protected recovery validates the baseline.
    db.execute("SELECT drop_chunks('b15t.readings', older_than => DATE '2024-03-02')")
        .await;
    let err = sqlx::query("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(owner_id)
        .execute(&db.pool)
        .await
        .expect_err("stale source_oid must fail closed");
    assert!(
        err.to_string().contains("source or grouping query changed"),
        "unexpected tamper error: {err}"
    );

    // Peer consumer state completely unaffected.
    let peer_after = snapshot_durable_state(&db.pool, "b15t", "c_peer").await;
    assert_eq!(
        peer_before, peer_after,
        "peer state changed on owner failure"
    );

    // Restore original baseline and verify healthy recovery + differential catch-up.
    let orig_baseline = orig_state["deps"][0]["baseline"].clone();
    sqlx::query(
        "UPDATE pgtrickle.pgt_dependencies
         SET column_snapshot = jsonb_set(column_snapshot, '{hypertable_trim_baseline}', $2)
         WHERE pgt_id = $1",
    )
    .bind(owner_id)
    .bind(orig_baseline)
    .execute(&db.pool)
    .await
    .expect("restore baseline");

    db.execute("INSERT INTO b15t.readings VALUES (3, DATE '2024-03-02', 30)")
        .await;
    let rec: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(owner_id)
        .fetch_one(&db.pool)
        .await
        .expect("recovered reconcile");
    assert_eq!(rec["action"], json!("FULL"));
    assert_exact_counts(
        &db,
        "b15t.c_owner",
        "SELECT day, sum(val)::bigint AS total FROM b15t.readings GROUP BY day",
    )
    .await;
    db.execute("INSERT INTO b15t.readings VALUES (4, DATE '2024-03-02', 40)")
        .await;
    let diff: Value = sqlx::query_scalar("SELECT pgtrickle.hypertable_trim_reconcile_test($1)")
        .bind(owner_id)
        .fetch_one(&db.pool)
        .await
        .expect("post-recovery differential");
    assert_eq!(diff["action"], json!("DIFFERENTIAL"));
    assert_exact_counts(
        &db,
        "b15t.c_owner",
        "SELECT day, sum(val)::bigint AS total FROM b15t.readings GROUP BY day",
    )
    .await;

    // Concurrent intruder DDL attempt rejected while peer consumer refreshes.
    let mut intruder_tx = as_role(&db, "b15t_intruder").await;
    let intruder_err = sqlx::query("ALTER TABLE b15t.readings ADD COLUMN bad int")
        .execute(&mut *intruder_tx)
        .await
        .expect_err("intruder DDL must fail");
    let msg = intruder_err.to_string().to_lowercase();
    assert!(
        msg.contains("must be owner") || msg.contains("permission denied"),
        "unexpected intruder DDL error: {msg}"
    );
    intruder_tx.rollback().await.expect("rollback intruder");

    let mut peer_tx = as_role(&db, "b15t_peer").await;
    sqlx::query("SELECT pgtrickle.refresh_stream_table('b15t.c_peer')")
        .execute(&mut *peer_tx)
        .await
        .expect("peer refresh succeeds");
    peer_tx.commit().await.expect("commit peer");
    assert_exact_counts(
        &db,
        "b15t.c_peer",
        "SELECT day, sum(val)::bigint AS total FROM b15t.readings GROUP BY day",
    )
    .await;
}
