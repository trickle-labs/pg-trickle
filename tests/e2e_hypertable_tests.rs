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

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_spoofed_hypertable_metadata_does_not_block_ordinary_heap_wal_cdc() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "'auto'", "auto")
        .await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "scheduler must be running"
    );

    // Provision spoofed TimescaleDB metadata WITHOUT the timescaledb extension installed.
    db.execute_seq(&[
        "CREATE SCHEMA _timescaledb_catalog",
        "CREATE TABLE _timescaledb_catalog.hypertable (id INT PRIMARY KEY, schema_name TEXT, table_name TEXT)",
        "CREATE SCHEMA timescaledb_information",
        "CREATE FUNCTION public.fail_if_spoofed_wal_hypertable_view_queried() RETURNS boolean \
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'spoofed hypertables view queried!'; END $$",
        "CREATE VIEW timescaledb_information.hypertables AS \
         SELECT schema_name AS hypertable_schema, table_name AS hypertable_name \
         FROM _timescaledb_catalog.hypertable \
         WHERE public.fail_if_spoofed_wal_hypertable_view_queried()",
        "CREATE TABLE public.spoof_wal_src (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL)",
        "ALTER TABLE public.spoof_wal_src REPLICA IDENTITY FULL",
        "INSERT INTO _timescaledb_catalog.hypertable VALUES (1, 'public', 'spoof_wal_src')",
        "INSERT INTO public.spoof_wal_src VALUES (1, 'a', 10), (2, 'b', 20)",
    ])
    .await;

    let q1 = "SELECT id, grp, val FROM public.spoof_wal_src";
    let q2 = "SELECT grp, SUM(val) AS total FROM public.spoof_wal_src GROUP BY grp";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('spoof_wal_st_auto', $${q1}$$, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'auto')"
    ))
    .await;
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('spoof_wal_st_explicit', $${q2}$$, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'wal')"
    ))
    .await;

    let oid = db.table_oid("public.spoof_wal_src").await;
    let reached_wal = db
        .wait_for_condition(
            "ordinary heap transitions to WAL despite spoofed metadata",
            &format!(
                "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid = {oid}::oid) \
                   AND NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid = {oid}::oid AND cdc_mode <> 'WAL')"
            ),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(200),
        )
        .await;
    assert!(
        reached_wal,
        "ordinary heap must not be blocked by spoofed TimescaleDB metadata"
    );

    let (health_mode, health_alert): (String, Option<String>) = sqlx::query_as(
        "SELECT cdc_mode, alert FROM pgtrickle.check_cdc_health() \
         WHERE source_relid = $1::bigint",
    )
    .bind(i64::from(oid))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(health_mode, "WAL");
    assert!(
        health_alert.is_none(),
        "ordinary heap in WAL mode must be healthy: {health_alert:?}"
    );

    let before_auto: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'spoof_wal_st_auto'",
        )
        .await;
    let before_explicit: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'spoof_wal_st_explicit'",
        )
        .await;

    db.execute_seq(&[
        "INSERT INTO public.spoof_wal_src VALUES (3, 'a', 30)",
        "UPDATE public.spoof_wal_src SET val = 25 WHERE id = 2",
        "DELETE FROM public.spoof_wal_src WHERE id = 1",
    ])
    .await;

    assert!(
        db.wait_for_auto_refresh_since(
            "spoof_wal_st_auto",
            before_auto,
            std::time::Duration::from_secs(60)
        )
        .await
    );
    assert!(
        db.wait_for_auto_refresh_since(
            "spoof_wal_st_explicit",
            before_explicit,
            std::time::Duration::from_secs(60)
        )
        .await
    );
    db.assert_st_matches_query("spoof_wal_st_auto", q1).await;
    db.assert_st_matches_query("spoof_wal_st_explicit", q2)
        .await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_blocked_wal_source_health_and_fallback_recovery() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    db.alter_system_set_and_wait("pg_trickle.min_schedule_seconds", "1", "1")
        .await;
    db.alter_system_set_and_wait("pg_trickle.cdc_mode", "'auto'", "auto")
        .await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "scheduler must be running"
    );

    // 1. Blocked partitioned parent with explicit cdc_mode => 'wal' stays on TRIGGER,
    // leaks zero slots/publications, and exposes blocker in check_cdc_health() and wal_source_status().
    db.execute_seq(&[
        "CREATE TABLE public.blk_part (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE public.blk_part_p1 PARTITION OF public.blk_part FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "ALTER TABLE public.blk_part REPLICA IDENTITY FULL",
        "INSERT INTO public.blk_part VALUES (1, '2026-01-15', 10)",
        "SELECT pgtrickle.create_stream_table('blk_part_st', 'SELECT id, d, v FROM public.blk_part', '1s', 'DIFFERENTIAL', true, NULL, NULL, 'wal')",
    ])
    .await;

    let part_oid = db.table_oid("public.blk_part").await;
    let part_stable: String = db
        .query_scalar(&format!(
            "SELECT pgtrickle.source_stable_name({part_oid}::oid)"
        ))
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;

    let (part_mode, part_alert): (String, Option<String>) = sqlx::query_as(
        "SELECT cdc_mode, alert FROM pgtrickle.check_cdc_health() \
         WHERE source_relid = $1::bigint",
    )
    .bind(i64::from(part_oid))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(part_mode, "TRIGGER");
    assert!(
        part_alert
            .as_deref()
            .is_some_and(|a| a.contains("WAL CDC requested:")),
        "blocked explicit WAL request must explain blocker: {part_alert:?}"
    );
    let part_status_reason: Option<String> = db
        .query_scalar_opt(&format!(
            "SELECT blocked_reason FROM pgtrickle.wal_source_status() \
             WHERE source_relid = {part_oid}::bigint"
        ))
        .await;
    assert!(
        part_status_reason.is_some(),
        "wal_source_status must report blocked_reason for blocked source"
    );

    let leaked_part_slots: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pgtrickle_{part_stable}'"
        ))
        .await;
    let leaked_part_pubs: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pg_publication WHERE pubname = 'pgtrickle_cdc_{part_stable}'"
        ))
        .await;
    assert_eq!(leaked_part_slots, 0);
    assert_eq!(leaked_part_pubs, 0);

    // 2. Ordinary heap reaches WAL with two consumers, then loses WAL eligibility:
    // scheduler must revert to TRIGGER, retire slot, drop publication, mark needs_reinit,
    // and converge cleanly on mixed DML.
    db.execute_seq(&[
        "CREATE TABLE public.wal_rev_src (id INT PRIMARY KEY, val INT NOT NULL)",
        "ALTER TABLE public.wal_rev_src REPLICA IDENTITY FULL",
        "INSERT INTO public.wal_rev_src VALUES (1, 100)",
    ])
    .await;
    let q_rev_1 = "SELECT id, val FROM public.wal_rev_src";
    let q_rev_2 = "SELECT COUNT(*) AS n, SUM(val) AS s FROM public.wal_rev_src";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('wal_rev_st1', $${q_rev_1}$$, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'wal')"
    ))
    .await;
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('wal_rev_st2', $${q_rev_2}$$, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'auto')"
    ))
    .await;

    let rev_oid = db.table_oid("public.wal_rev_src").await;
    let rev_stable: String = db
        .query_scalar(&format!(
            "SELECT pgtrickle.source_stable_name({rev_oid}::oid)"
        ))
        .await;
    assert!(
        db.wait_for_condition(
            "ordinary heap reaches WAL before eligibility revocation",
            &format!(
                "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid = {rev_oid}::oid) \
                   AND NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid = {rev_oid}::oid AND cdc_mode <> 'WAL')"
            ),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(200),
        )
        .await
    );

    db.execute("ALTER TABLE public.wal_rev_src REPLICA IDENTITY DEFAULT")
        .await;
    assert!(
        db.wait_for_condition(
            "revoked WAL source falls back to TRIGGER and cleans up slot/publication",
            &format!(
                "SELECT NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid = {rev_oid}::oid AND cdc_mode <> 'TRIGGER') \
                   AND NOT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = 'pgtrickle_{rev_stable}') \
                   AND NOT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = 'pgtrickle_cdc_{rev_stable}')"
            ),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(200),
        )
        .await
    );

    let (rev_mode, rev_alert): (String, Option<String>) = sqlx::query_as(
        "SELECT cdc_mode, alert FROM pgtrickle.check_cdc_health() \
         WHERE source_relid = $1::bigint",
    )
    .bind(i64::from(rev_oid))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(rev_mode, "TRIGGER");
    assert!(
        rev_alert
            .as_deref()
            .is_some_and(|a| a.contains("WAL CDC requested:")),
        "reverted explicit WAL consumer must surface blocker in check_cdc_health: {rev_alert:?}"
    );

    // ALTER TABLE ... REPLICA IDENTITY DEFAULT also suspends dependents under DDL safety;
    // resuming them restores protected incremental convergence on row/statement triggers.
    db.execute_seq(&[
        "SELECT pgtrickle.resume_stream_table('public.wal_rev_st1')",
        "SELECT pgtrickle.resume_stream_table('public.wal_rev_st2')",
        "INSERT INTO public.wal_rev_src VALUES (2, 200)",
        "UPDATE public.wal_rev_src SET val = 150 WHERE id = 1",
    ])
    .await;
    assert!(
        db.wait_for_condition(
            "both consumers converge after WAL fallback",
            "SELECT EXISTS(SELECT 1 FROM public.wal_rev_st1 WHERE id = 2 AND val = 200) \
               AND EXISTS(SELECT 1 FROM public.wal_rev_st1 WHERE id = 1 AND val = 150)",
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(200),
        )
        .await
    );
    db.assert_st_matches_query("wal_rev_st1", q_rev_1).await;
    db.assert_st_matches_query("wal_rev_st2", q_rev_2).await;
}

#[cfg(not(feature = "light-e2e"))]
#[ignore = "requires timescale/timescaledb-ha:pg18 and matching-arch extension package in PGT_EXTENSION_DIR"]
#[tokio::test]
async fn test_timescaledb_hypertable_wal_admission_blocked_and_conversion_recovers() {
    use sqlx::postgres::PgPoolOptions;
    use testcontainers::{
        GenericImage, ImageExt,
        core::{IntoContainerPort, WaitFor},
        runners::AsyncRunner,
    };

    let package_root = std::env::var_os("PGT_EXTENSION_DIR")
        .or_else(|| std::env::var_os("PGT_E2E_MUTATION_PACKAGE_DIR"))
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from("target/release/pg_trickle-pg18"));
    let extension_dir = package_root.join("usr/share/postgresql/18/extension");
    let library_dir = package_root.join("usr/lib/postgresql/18/lib");
    assert!(
        extension_dir.is_dir() && library_dir.is_dir(),
        "set PGT_EXTENSION_DIR to a matching-arch pg_trickle-pg18 package directory (missing {package_root:?})"
    );

    let image = GenericImage::new("timescale/timescaledb-ha", "pg18")
        .with_exposed_port(5432_u16.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd([
            "postgres",
            "-c",
            "shared_preload_libraries=timescaledb,pg_trickle",
            "-c",
            "wal_level=logical",
            "-c",
            "max_replication_slots=10",
            "-c",
            "max_worker_processes=32",
            "-c",
            "track_commit_timestamp=on",
            "-c",
            "pg_trickle.scheduler_interval_ms=100",
            "-c",
            "pg_trickle.min_schedule_seconds=1",
            "-c",
            "pg_trickle.cdc_mode=auto",
        ])
        .with_copy_to("/usr/share/postgresql/18/extension", extension_dir)
        .with_copy_to("/usr/lib/postgresql/18/lib", library_dir);

    let container = image
        .start()
        .await
        .expect("start timescale/timescaledb-ha:pg18 container");
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let cs = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&cs)
        .await
        .expect("connect to TimescaleDB container");

    for stmt in [
        "CREATE EXTENSION IF NOT EXISTS timescaledb",
        "CREATE EXTENSION IF NOT EXISTS pg_trickle",
        "CREATE SCHEMA tm",
        "CREATE TABLE tm.ht (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('tm.ht', by_range('d', interval '30 days'))",
        "ALTER TABLE tm.ht REPLICA IDENTITY FULL",
        "INSERT INTO tm.ht VALUES (1, '2026-01-10', 10), (2, '2026-02-10', 20)",
        // Eligible ordinary-heap control in the same TimescaleDB database
        "CREATE TABLE tm.heap_ctrl (id INT PRIMARY KEY, v INT NOT NULL)",
        "ALTER TABLE tm.heap_ctrl REPLICA IDENTITY FULL",
        "INSERT INTO tm.heap_ctrl VALUES (1, 100)",
        // Tracked heap that will reach WAL mode and then be converted to a hypertable
        "CREATE TABLE tm.conv_src (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "ALTER TABLE tm.conv_src REPLICA IDENTITY FULL",
        "INSERT INTO tm.conv_src VALUES (1, '2026-01-15', 5), (2, '2026-02-15', 15)",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }

    // Multiple consumers on the keyed hypertable: one explicit 'wal', one 'auto'.
    let q_ht_1 = "SELECT id, d, v FROM tm.ht";
    let q_ht_2 = "SELECT d, SUM(v)::bigint AS total FROM tm.ht GROUP BY d";
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('tm.ht_st_wal', $1, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'wal')",
    )
    .bind(q_ht_1)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('tm.ht_st_auto', $1, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'auto')",
    )
    .bind(q_ht_2)
    .execute(&pool)
    .await
    .unwrap();

    // Ordinary heap control + conversion source (with 2 consumers)
    let q_ctrl = "SELECT id, v FROM tm.heap_ctrl";
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('tm.ctrl_st', $1, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'auto')",
    )
    .bind(q_ctrl)
    .execute(&pool)
    .await
    .unwrap();

    let q_conv_1 = "SELECT id, d, v FROM tm.conv_src";
    let q_conv_2 = "SELECT d, SUM(v)::bigint AS total FROM tm.conv_src GROUP BY d";
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('tm.conv_st1', $1, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'wal')",
    )
    .bind(q_conv_1)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "SELECT pgtrickle.create_stream_table('tm.conv_st2', $1, '1s', 'DIFFERENTIAL', true, NULL, NULL, 'auto')",
    )
    .bind(q_conv_2)
    .execute(&pool)
    .await
    .unwrap();

    // Wait for both ordinary heaps (heap_ctrl and conv_src) to reach WAL mode.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let ctrl_wal: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = 'tm.heap_ctrl'::regclass::oid AND cdc_mode = 'WAL')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let conv_wal: bool = sqlx::query_scalar(
            "SELECT count(*) = 2 FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = 'tm.conv_src'::regclass::oid AND cdc_mode = 'WAL'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if ctrl_wal && conv_wal {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "ordinary heap controls did not reach WAL mode in time"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    // Confirm hypertable stayed in TRIGGER with zero slot/publication leakage and clear diagnostics.
    let ht_oid: i64 = sqlx::query_scalar("SELECT 'tm.ht'::regclass::oid::bigint")
        .fetch_one(&pool)
        .await
        .unwrap();
    let ht_stable: String =
        sqlx::query_scalar("SELECT pgtrickle.source_stable_name('tm.ht'::regclass::oid)")
            .fetch_one(&pool)
            .await
            .unwrap();
    let (ht_mode, ht_alert): (String, Option<String>) = sqlx::query_as(
        "SELECT cdc_mode, alert FROM pgtrickle.check_cdc_health() WHERE source_relid = $1",
    )
    .bind(ht_oid)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ht_mode, "TRIGGER");
    assert!(
        ht_alert
            .as_deref()
            .is_some_and(|a| a.contains("TimescaleDB hypertables are not eligible for WAL CDC")),
        "unexpected hypertable health alert: {ht_alert:?}"
    );
    let ht_slots: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1")
            .bind(format!("pgtrickle_{ht_stable}"))
            .fetch_one(&pool)
            .await
            .unwrap();
    let ht_pubs: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_publication WHERE pubname = $1")
        .bind(format!("pgtrickle_cdc_{ht_stable}"))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ht_slots, 0, "hypertable must not leak replication slots");
    assert_eq!(ht_pubs, 0, "hypertable must not leak publications");

    // Mixed DML on hypertable including a brand new chunk ('2026-04-10').
    for stmt in [
        "INSERT INTO tm.ht VALUES (3, '2026-04-10', 40)",
        "UPDATE tm.ht SET v = 25 WHERE id = 2 AND d = '2026-02-10'",
        "DELETE FROM tm.ht WHERE id = 1 AND d = '2026-01-10'",
        "INSERT INTO tm.heap_ctrl VALUES (2, 200)",
        "UPDATE tm.heap_ctrl SET v = 150 WHERE id = 1",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }

    // Now convert tm.conv_src from a WAL-mode heap to a hypertable!
    // TimescaleDB refuses create_hypertable while the table belongs to a publication,
    // so drop the publication first (simulating operator/upgrade conversion of a
    // WAL-mode heap whose triggers were already dropped) and then run create_hypertable.
    let conv_stable: String =
        sqlx::query_scalar("SELECT pgtrickle.source_stable_name('tm.conv_src'::regclass::oid)")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP PUBLICATION IF EXISTS pgtrickle_cdc_{conv_stable}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("SELECT create_hypertable('tm.conv_src', by_range('d', interval '30 days'), migrate_data => true)")
        .execute(&pool)
        .await
        .unwrap();
    let conv_deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let reverted: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = 'tm.conv_src'::regclass::oid AND cdc_mode <> 'TRIGGER') \
               AND NOT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1) \
               AND NOT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $2)",
        )
        .bind(format!("pgtrickle_{conv_stable}"))
        .bind(format!("pgtrickle_cdc_{conv_stable}"))
        .fetch_one(&pool)
        .await
        .unwrap();
        if reverted {
            break;
        }
        assert!(
            std::time::Instant::now() < conv_deadline,
            "converted hypertable did not fall back to TRIGGER and retire slot/pub in time"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }

    let (conv_mode, conv_alert): (String, Option<String>) = sqlx::query_as(
        "SELECT cdc_mode, alert FROM pgtrickle.check_cdc_health() \
         WHERE source_relid = 'tm.conv_src'::regclass::oid::bigint",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(conv_mode, "TRIGGER");
    assert!(
        conv_alert
            .as_deref()
            .is_some_and(|a| a.contains("TimescaleDB hypertables are not eligible for WAL CDC")),
        "converted hypertable must surface diagnostic blocker: {conv_alert:?}"
    );
    let conv_blocked: Option<String> = sqlx::query_scalar(
        "SELECT blocked_reason FROM pgtrickle.wal_source_status() \
         WHERE source_relid = 'tm.conv_src'::regclass::oid::bigint",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        conv_blocked
            .as_deref()
            .is_some_and(|r| r.contains("TimescaleDB hypertables are not eligible for WAL CDC")),
        "wal_source_status must report blocked_reason for converted hypertable: {conv_blocked:?}"
    );

    // Perform mixed DML on converted hypertable including a new chunk ('2026-05-15').
    for stmt in [
        "INSERT INTO tm.conv_src VALUES (3, '2026-05-15', 30)",
        "UPDATE tm.conv_src SET v = 18 WHERE id = 2 AND d = '2026-02-15'",
        "DELETE FROM tm.conv_src WHERE id = 1 AND d = '2026-01-15'",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }

    // Verify exact convergence on all stream tables (hypertables, converted hypertable, heap control).
    let converge_deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
    for (st, cols, q) in [
        ("tm.ht_st_wal", "id, d, v", q_ht_1),
        ("tm.ht_st_auto", "d, total", q_ht_2),
        ("tm.ctrl_st", "id, v", q_ctrl),
        ("tm.conv_st1", "id, d, v", q_conv_1),
        ("tm.conv_st2", "d, total", q_conv_2),
    ] {
        loop {
            let diff: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT count(*) FROM ( \
                    (SELECT {cols} FROM ({q}) q EXCEPT ALL SELECT {cols} FROM {st}) \
                    UNION ALL \
                    (SELECT {cols} FROM {st} EXCEPT ALL SELECT {cols} FROM ({q}) q) \
                 ) d"
            )))
            .fetch_one(&pool)
            .await
            .unwrap();
            if diff == 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < converge_deadline,
                "{st} did not converge to exact query result (diff={diff})"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }

    // Confirm protected REINITIALIZE ran for both converted-hypertable consumers,
    // row triggers are installed on hypertables, and heap_ctrl remained in WAL mode.
    for st in ["tm.conv_st1", "tm.conv_st2"] {
        let has_reinit: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 FROM pgtrickle.pgt_refresh_history h \
                 JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
                 WHERE st.pgt_schema || '.' || st.pgt_name = $1 \
                   AND h.action = 'REINITIALIZE' AND h.status = 'COMPLETED' \
             )",
        )
        .bind(st)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            has_reinit,
            "{st} must record protected REINITIALIZE after WAL-to-hypertable fallback"
        );
    }
    for ht in ["tm.ht", "tm.conv_src"] {
        let has_row_trig: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 FROM pg_trigger \
                 WHERE tgrelid = $1::regclass \
                   AND tgname LIKE 'pg_trickle_cdc_%' \
                   AND (tgtype & 1) = 1 \
                   AND NOT tgisinternal \
             )",
        )
        .bind(ht)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(has_row_trig, "{ht} must have row-level CDC trigger");
    }
    let ctrl_still_wal: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 FROM pgtrickle.pgt_dependencies \
             WHERE source_relid = 'tm.heap_ctrl'::regclass::oid AND cdc_mode = 'WAL' \
         )",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        ctrl_still_wal,
        "ordinary heap control must remain in WAL mode"
    );
}
