//! Focused E2E regression tests for #1657 (v0.109.0 freeze):
//! - Spoofed TimescaleDB metadata negative controls & zero-guard ordinary row CDC
//! - Silent inheritance chunk/child detach & drop topology reconciliation
//! - Lock-protected, identity-verified detached trigger cleanup
//! - Concurrent writes, rollback, multiple consumers, pending CDC, and chunk
//!   creation + removal between refreshes
//! - Scheduler zero-DML convergence & explicit IMMEDIATE suspension
//! - Ordinary declarative RANGE partition regression control

mod e2e;

use e2e::E2eDb;

#[tokio::test]
async fn test_hypertable_spoofed_metadata_ignored_and_ordinary_row_cdc_has_zero_guard() {
    let db = E2eDb::new().await.with_extension().await;

    // Provision spoofed _timescaledb_catalog / timescaledb_information tables in
    // stock PostgreSQL (where the timescaledb extension is NOT installed).
    db.execute_seq(&[
        "CREATE SCHEMA _timescaledb_catalog",
        "CREATE SCHEMA timescaledb_information",
        "CREATE TABLE _timescaledb_catalog.hypertable (id INT, schema_name TEXT, table_name TEXT)",
        "CREATE VIEW timescaledb_information.hypertables AS SELECT schema_name AS hypertable_schema, table_name AS hypertable_name FROM _timescaledb_catalog.hypertable",
        "CREATE TABLE public.spoof_src (id INT PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO _timescaledb_catalog.hypertable VALUES (1, 'public', 'spoof_src')",
        "INSERT INTO public.spoof_src VALUES (1, 10)",
    ])
    .await;

    // Default statement trigger mode must ignore spoofed metadata completely.
    db.create_st(
        "spoof_st",
        "SELECT id, val FROM public.spoof_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let stmt_trigs: i64 = db
        .query_scalar(
            "SELECT COUNT(*) FROM pg_trigger
             WHERE tgrelid = 'public.spoof_src'::regclass
               AND tgname LIKE 'pg_trickle_cdc_ins_%'",
        )
        .await;
    assert_eq!(
        stmt_trigs, 1,
        "spoofed TimescaleDB catalog without installed extension must keep statement CDC"
    );

    // Ordinary heap in explicit row CDC mode must emit zero TG_RELID/catalog
    // guard queries and zero baked numeric OIDs in its trigger function.
    db.execute_seq(&[
        "CREATE TABLE public.plain_row_src (id INT PRIMARY KEY, val INT NOT NULL)",
        "INSERT INTO public.plain_row_src VALUES (1, 20)",
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table('plain_row_st', 'SELECT id, val FROM public.plain_row_src', '1h', 'DIFFERENTIAL')",
        "RESET pg_trickle.cdc_trigger_mode",
    ])
    .await;

    let fn_def: String = db
        .query_scalar(
            "SELECT pg_get_functiondef(t.tgfoid)
             FROM pg_trigger t
             WHERE t.tgrelid = 'public.plain_row_src'::regclass
               AND t.tgname LIKE 'pg_trickle_cdc_%'
               AND (t.tgtype & 1) = 1
             LIMIT 1",
        )
        .await;
    assert!(
        !fn_def.contains("TG_RELID") && !fn_def.contains("::oid"),
        "ordinary row CDC must not incur extra catalog queries or baked OIDs: {fn_def}"
    );
}

#[tokio::test]
async fn test_inheritance_descendant_detach_cleans_verified_triggers_and_reinitializes() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE TABLE public.inh_src (id INT NOT NULL, grp TEXT NOT NULL, val INT NOT NULL)",
        "CREATE TABLE public.inh_c1 () INHERITS (public.inh_src)",
        "CREATE TABLE public.inh_c2 () INHERITS (public.inh_src)",
        "INSERT INTO public.inh_c1 VALUES (1, 'a', 10), (2, 'b', 20)",
        "INSERT INTO public.inh_c2 VALUES (3, 'a', 30)",
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table('inh_st', 'SELECT grp, SUM(val) AS s, COUNT(*) AS n FROM public.inh_src GROUP BY grp', '1h', 'DIFFERENTIAL')",
        "RESET pg_trickle.cdc_trigger_mode",
    ])
    .await;

    // Clone parent's row trigger to c1 and c2 (simulating chunk-level cloned
    // triggers), AND add an unrelated user trigger + a decoying pg_trickle-prefixed
    // trigger calling a non-pg_trickle user function on c1 to prove identity checks.
    for chunk_fqn in ["public.inh_c1", "public.inh_c2"] {
        db.execute(&format!(
            "DO $$
             DECLARE
                 rec RECORD;
                 parent_fqn TEXT := 'public.inh_src';
                 def_sql    TEXT;
             BEGIN
                 FOR rec IN
                     SELECT oid, tgname FROM pg_trigger
                      WHERE tgrelid = 'public.inh_src'::regclass
                        AND tgname LIKE 'pg_trickle_cdc_%'
                        AND (tgtype & 1) = 1
                        AND NOT tgisinternal
                 LOOP
                     def_sql := pg_get_triggerdef(rec.oid);
                     def_sql := replace(def_sql, ' ON ' || parent_fqn || ' ', ' ON {chunk_fqn} ');
                     EXECUTE def_sql;
                 END LOOP;
             END $$"
        ))
        .await;
    }
    db.execute_seq(&[
        "CREATE FUNCTION public.user_audit_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER user_audit_trig AFTER INSERT ON public.inh_c1 FOR EACH ROW EXECUTE FUNCTION public.user_audit_noop()",
        "CREATE TRIGGER pg_trickle_cdc_decoy AFTER INSERT ON public.inh_c1 FOR EACH ROW EXECUTE FUNCTION public.user_audit_noop()",
    ])
    .await;

    let query = "SELECT grp, SUM(val) AS s, COUNT(*) AS n FROM public.inh_src GROUP BY grp";
    db.assert_st_matches_query("inh_st", query).await;

    // Silently detach c1 (NO INHERIT fires DDL only for c1, not parent inh_src).
    db.execute("ALTER TABLE public.inh_c1 NO INHERIT public.inh_src")
        .await;

    db.refresh_st("inh_st").await;
    db.assert_st_matches_query("inh_st", query).await;

    let (status, needs_reinit): (String, bool) = sqlx::query_as(
        "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'inh_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(status, "ACTIVE");
    assert!(!needs_reinit);

    // Verified pg_trickle trigger for inh_src was dropped; unrelated triggers remain!
    let verified_left: i64 = db
        .query_scalar(
            "SELECT COUNT(*) FROM pg_trigger t
             JOIN pg_proc p ON p.oid = t.tgfoid
             JOIN pg_namespace pn ON pn.oid = p.pronamespace
             WHERE t.tgrelid = 'public.inh_c1'::regclass
               AND pn.nspname = 'pgtrickle_changes'",
        )
        .await;
    assert_eq!(verified_left, 0);

    let unrelated_left: i64 = db
        .query_scalar(
            "SELECT COUNT(*) FROM pg_trigger
             WHERE tgrelid = 'public.inh_c1'::regclass
               AND tgname IN ('user_audit_trig', 'pg_trickle_cdc_decoy')",
        )
        .await;
    assert_eq!(
        unrelated_left, 2,
        "cleanup must verify function schema & identity before dropping triggers"
    );

    // Subsequent DML continues refreshing cleanly without spurious reinit.
    db.execute("INSERT INTO public.inh_c2 VALUES (4, 'b', 5)")
        .await;
    db.refresh_st("inh_st").await;
    db.assert_st_matches_query("inh_st", query).await;
}

#[tokio::test]
async fn test_inheritance_rollback_concurrent_writes_multiple_consumers_pending_cdc() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute_seq(&[
        "CREATE TABLE public.mc_src (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL)",
        "CREATE TABLE public.mc_c1 (PRIMARY KEY (id)) INHERITS (public.mc_src)",
        "CREATE TABLE public.mc_c2 (PRIMARY KEY (id)) INHERITS (public.mc_src)",
        "INSERT INTO public.mc_c1 VALUES (1, 'x', 10)",
        "INSERT INTO public.mc_c2 VALUES (2, 'y', 20)",
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.create_stream_table('mc_st1', 'SELECT grp, SUM(val) AS s FROM public.mc_src GROUP BY grp', '1h', 'DIFFERENTIAL')",
        "SELECT pgtrickle.create_stream_table('mc_st2', 'SELECT id, grp, val FROM public.mc_src', '1h', 'DIFFERENTIAL')",
        "RESET pg_trickle.cdc_trigger_mode",
    ])
    .await;

    // Clone parent's row trigger to c1 and c2 so direct child DML goes through CDC.
    for child in ["public.mc_c1", "public.mc_c2"] {
        db.execute(&format!(
            "DO $$
             DECLARE
                 rec RECORD;
                 def_sql TEXT;
             BEGIN
                 FOR rec IN
                     SELECT oid FROM pg_trigger
                      WHERE tgrelid = 'public.mc_src'::regclass
                        AND tgname LIKE 'pg_trickle_cdc_%'
                        AND (tgtype & 1) = 1
                        AND NOT tgisinternal
                 LOOP
                     def_sql := replace(pg_get_triggerdef(rec.oid), ' ON public.mc_src ', ' ON {child} ');
                     EXECUTE def_sql;
                 END LOOP;
             END $$"
        ))
        .await;
    }

    // Create a new child mc_c3, insert pending CDC into mc_c2, and detach mc_c1
    // all between refreshes!
    db.execute_seq(&[
        "CREATE TABLE public.mc_c3 (PRIMARY KEY (id)) INHERITS (public.mc_src)",
        "INSERT INTO public.mc_c2 VALUES (3, 'y', 5) ON CONFLICT DO NOTHING",
        "INSERT INTO public.mc_c3 VALUES (4, 'z', 40)",
        "ALTER TABLE public.mc_c1 NO INHERIT public.mc_src",
    ])
    .await;

    // A rolled-back refresh must leave prior state intact and still reinit on commit.
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pgtrickle.refresh_stream_table('mc_st1')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();

    // Concurrent DML writer racing refresh of multiple consumers.
    let pool_clone = db.pool.clone();
    let writer = tokio::spawn(async move {
        for i in 100..110 {
            sqlx::query("INSERT INTO public.mc_c2 VALUES ($1, 'y', 1)")
                .bind(i)
                .execute(&pool_clone)
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    });

    db.refresh_st("mc_st1").await;
    db.refresh_st("mc_st2").await;
    writer.await.unwrap();

    // Final catch-up after concurrent writes completes both consumers cleanly.
    db.refresh_st("mc_st1").await;
    db.refresh_st("mc_st2").await;
    db.assert_st_matches_query(
        "mc_st1",
        "SELECT grp, SUM(val) AS s FROM public.mc_src GROUP BY grp",
    )
    .await;
    db.assert_st_matches_query("mc_st2", "SELECT id, grp, val FROM public.mc_src")
        .await;
}

#[tokio::test]
async fn test_inheritance_immediate_suspends_and_native_partition_control_passes() {
    let db = E2eDb::new().await.with_extension().await;

    // 1) IMMEDIATE stream explicitly suspends when descendant is removed silently.
    db.execute_seq(&[
        "CREATE TABLE public.imm_src (id INT PRIMARY KEY, v INT NOT NULL)",
        "CREATE TABLE public.imm_c1 () INHERITS (public.imm_src)",
        "CREATE TABLE public.imm_c2 () INHERITS (public.imm_src)",
        "INSERT INTO public.imm_c1 VALUES (1, 10)",
        "INSERT INTO public.imm_c2 VALUES (2, 20)",
        "SELECT pgtrickle.create_stream_table('imm_st', 'SELECT id, v FROM public.imm_src', 'calculated', 'IMMEDIATE')",
    ])
    .await;

    db.execute("ALTER TABLE public.imm_c1 NO INHERIT public.imm_src")
        .await;
    let err = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('imm_st')")
        .await
        .expect_err("IMMEDIATE refresh after descendant removal must fail closed");
    assert!(
        err.to_string().contains("resume_stream_table") || err.to_string().contains("suspended"),
        "unexpected error: {err}"
    );

    // 2) Ordinary PostgreSQL declarative RANGE partition control remains unaffected.
    db.execute_seq(&[
        "CREATE TABLE public.nat_part (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE public.nat_p1 PARTITION OF public.nat_part FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE public.nat_p2 PARTITION OF public.nat_part FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
        "INSERT INTO public.nat_part VALUES (1, '2026-01-15', 10), (2, '2026-02-15', 20)",
    ])
    .await;
    let query = "SELECT d, SUM(v) AS s FROM public.nat_part GROUP BY d";
    db.create_st("nat_st", query, "1h", "DIFFERENTIAL").await;
    db.execute("ALTER TABLE public.nat_part DETACH PARTITION public.nat_p1")
        .await;
    db.refresh_st("nat_st").await;
    db.assert_st_matches_query("nat_st", query).await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_inheritance_scheduler_zero_dml_catches_detach() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "200", "200")
        .await;

    db.execute_seq(&[
        "CREATE TABLE public.sd_src (id INT NOT NULL, grp TEXT NOT NULL, val INT NOT NULL)",
        "CREATE TABLE public.sd_c1 () INHERITS (public.sd_src)",
        "CREATE TABLE public.sd_c2 () INHERITS (public.sd_src)",
        "INSERT INTO public.sd_c1 VALUES (1, 'alpha', 10)",
        "INSERT INTO public.sd_c2 VALUES (2, 'beta', 20)",
    ])
    .await;

    let query = "SELECT grp, SUM(val) AS s FROM public.sd_src GROUP BY grp";
    db.create_st("sd_st", query, "1s", "DIFFERENTIAL").await;
    db.assert_st_matches_query("sd_st", query).await;

    // Detach c1 silently with ZERO DML afterward; zero-DML scheduler cycle
    // must detect descendant removal and reconcile cleanly (never NO_DATA).
    db.execute("ALTER TABLE public.sd_c1 NO INHERIT public.sd_src")
        .await;

    let mut converged = false;
    for _ in 0..30 {
        let count: i64 = db.count("sd_st").await;
        if count == 1 {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    assert!(
        converged,
        "scheduler zero-DML cycle must detect silent descendant removal"
    );
    db.assert_st_matches_query("sd_st", query).await;
}
