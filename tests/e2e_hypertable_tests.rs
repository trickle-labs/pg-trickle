//! Focused E2E regression tests for #1657 (v0.109.0 freeze):
//! - Spoofed TimescaleDB metadata negative controls & zero-guard ordinary row CDC
//! - Silent inheritance chunk/child detach & drop topology reconciliation
//! - Lock-protected, identity-verified detached trigger cleanup
//! - Rollback, different consumer frontiers, pending CDC, and multi-consumer
//!   protected recovery after inheritance changes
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
async fn test_inheritance_multiple_consumers_frontiers_pending_cdc_recover() {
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

    // Advance only one consumer, then leave CDC pending for the other.
    db.execute("INSERT INTO public.mc_c2 VALUES (3, 'y', 5)")
        .await;
    db.refresh_st("mc_st1").await;
    let (st1_frontier, st2_frontier): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT
             (SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'mc_st1'),
             (SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'mc_st2')",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_ne!(
        st1_frontier, st2_frontier,
        "consumers must be at different frontiers before topology invalidation"
    );
    assert!(
        e2e::timescaledb::pending_buffer_rows(&db, "public.mc_src").await > 0,
        "the lagging consumer must leave CDC pending before topology invalidation"
    );

    db.execute("INSERT INTO public.mc_c2 VALUES (5, 'y', 8)")
        .await;
    db.execute("ALTER TABLE public.mc_c1 NO INHERIT public.mc_src")
        .await;

    let (source_oid, child_oids): (i64, Vec<i64>) = sqlx::query_as(
        "SELECT
             'public.mc_src'::regclass::oid::bigint,
             COALESCE(ARRAY(
                 SELECT i.inhrelid::bigint FROM pg_catalog.pg_inherits i
                  WHERE i.inhparent = 'public.mc_src'::regclass
                  ORDER BY i.inhrelid
             ), ARRAY[]::bigint[])",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let capture_fns: Vec<String> = sqlx::query_scalar(
        "SELECT p.proname::text
           FROM pg_catalog.pg_trigger t
           JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
          WHERE t.tgrelid = 'public.mc_src'::regclass
            AND t.tgname LIKE 'pg_trickle_cdc_%'
            AND NOT t.tgisinternal
          ORDER BY t.tgname",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    type ConsumerMetaRow = (
        i64,
        String,
        String,
        String,
        Option<String>,
        bool,
        Option<String>,
    );
    let consumer_meta: Vec<ConsumerMetaRow> = sqlx::query_as(
        "SELECT pgt_id, pgt_name, status, refresh_mode, effective_refresh_mode, needs_reinit, frontier::text
           FROM pgtrickle.pgt_stream_tables
          WHERE pgt_name IN ('mc_st1', 'mc_st2')
          ORDER BY pgt_name",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(consumer_meta.len(), 2);
    assert!(
        consumer_meta[0].5,
        "mc_st1 must require reinit after NO INHERIT"
    );
    assert!(
        consumer_meta[1].5,
        "mc_st2 must require reinit after NO INHERIT"
    );
    let st1_id = consumer_meta[0].0;
    let st2_id = consumer_meta[1].0;
    let st1_effective_mode = consumer_meta[0].4.clone();
    let st2_effective_mode = consumer_meta[1].4.clone();
    let st1_frontier_before = consumer_meta[0].6.clone();
    let st2_frontier_before = consumer_meta[1].6.clone();
    let pending_before_recovery = e2e::timescaledb::pending_buffer_rows(&db, "public.mc_src").await;
    assert!(
        pending_before_recovery > 0,
        "shared CDC buffer must retain pending events before protected recovery"
    );

    // Record exact CDC buffer rows visible before recovery (actions, LSNs, source_xids).
    let buffer_table = db.change_buffer_table(source_oid).await;
    let cdc_rows_summary: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT format('change_id=%s action=%s lsn=%s xid=%s', change_id, action, lsn, source_xid)
           FROM {buffer_table}
          ORDER BY lsn, change_id"
    )))
    .fetch_all(&db.pool)
    .await
    .unwrap();

    let history_before_abort: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history
          WHERE pgt_id = $1 AND status = 'COMPLETED'",
    )
    .bind(st1_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();

    // A rolled-back protected refresh must leave both consumers pending reinitialization,
    // without advancing mc_st1's frontier or durably committing refresh history.
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("SELECT pgtrickle.refresh_stream_table('mc_st1')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let after_abort: Vec<(String, bool, Option<String>)> = sqlx::query_as(
        "SELECT pgt_name, needs_reinit, frontier::text
           FROM pgtrickle.pgt_stream_tables
          WHERE pgt_name IN ('mc_st1', 'mc_st2')
          ORDER BY pgt_name",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(
        after_abort[0].1,
        "mc_st1 must stay needs_reinit after aborted recovery"
    );
    assert!(
        after_abort[1].1,
        "mc_st2 must stay needs_reinit after aborted recovery"
    );
    assert_eq!(
        after_abort[0].2, st1_frontier_before,
        "mc_st1 frontier must not advance on aborted recovery"
    );
    assert_eq!(
        after_abort[1].2, st2_frontier_before,
        "mc_st2 frontier must not advance on aborted recovery"
    );
    let history_after_abort: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history
          WHERE pgt_id = $1 AND status = 'COMPLETED'",
    )
    .bind(st1_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        history_after_abort, history_before_abort,
        "aborted recovery must not commit a COMPLETED refresh_history row"
    );

    // Recover first consumer (mc_st1) while peer (mc_st2) remains behind.
    db.refresh_st("mc_st1").await;
    let (st1_refresh_id, st1_action, st1_status, st1_vis_xid, st1_needs_reinit, st1_frontier_after): (
        i64,
        String,
        String,
        Option<String>,
        bool,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT h.refresh_id, h.action, h.status, h.visibility_xid::text, s.needs_reinit, s.frontier::text
           FROM pgtrickle.pgt_stream_tables s
           JOIN LATERAL (
               SELECT refresh_id, action, status, visibility_xid
                 FROM pgtrickle.pgt_refresh_history
                WHERE pgt_id = s.pgt_id
                ORDER BY refresh_id DESC
                LIMIT 1
           ) h ON true
          WHERE s.pgt_name = 'mc_st1'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        matches!(st1_action.as_str(), "REINITIALIZE" | "FULL"),
        "mc_st1 must consume topology changes through protected recovery, got {st1_action}"
    );
    assert_eq!(st1_status, "COMPLETED");
    assert!(
        !st1_needs_reinit,
        "mc_st1 must clear needs_reinit after protected recovery"
    );
    assert_ne!(
        st1_frontier_after, st1_frontier_before,
        "mc_st1 frontier must advance after protected recovery"
    );
    assert!(
        st1_vis_xid.is_some(),
        "mc_st1 completed recovery must record stable visibility_xid"
    );
    db.assert_st_matches_query(
        "mc_st1",
        "SELECT grp, SUM(val) AS s FROM public.mc_src GROUP BY grp",
    )
    .await;

    // Peer (mc_st2) must remain untouched while behind, and shared CDC must keep its events.
    let (st2_mid_needs_reinit, st2_mid_frontier): (bool, Option<String>) = sqlx::query_as(
        "SELECT needs_reinit, frontier::text
           FROM pgtrickle.pgt_stream_tables
          WHERE pgt_name = 'mc_st2'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        st2_mid_needs_reinit,
        "peer mc_st2 must remain needs_reinit while only mc_st1 recovered"
    );
    assert_eq!(
        st2_mid_frontier, st2_frontier_before,
        "peer mc_st2 frontier must remain unchanged when mc_st1 recovers"
    );
    let pending_while_peer_behind =
        e2e::timescaledb::pending_buffer_rows(&db, "public.mc_src").await;
    assert!(
        pending_while_peer_behind >= pending_before_recovery,
        "shared CDC cleanup must retain all {pending_before_recovery} pending events required by lagging peer mc_st2, got {pending_while_peer_behind}"
    );

    // Recover peer consumer (mc_st2).
    db.refresh_st("mc_st2").await;
    let (st2_refresh_id, st2_action, st2_status, st2_vis_xid, st2_needs_reinit, st2_frontier_after): (
        i64,
        String,
        String,
        Option<String>,
        bool,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT h.refresh_id, h.action, h.status, h.visibility_xid::text, s.needs_reinit, s.frontier::text
           FROM pgtrickle.pgt_stream_tables s
           JOIN LATERAL (
               SELECT refresh_id, action, status, visibility_xid
                 FROM pgtrickle.pgt_refresh_history
                WHERE pgt_id = s.pgt_id
                ORDER BY refresh_id DESC
                LIMIT 1
           ) h ON true
          WHERE s.pgt_name = 'mc_st2'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        matches!(st2_action.as_str(), "REINITIALIZE" | "FULL"),
        "mc_st2 must consume topology changes through protected recovery, got {st2_action}"
    );
    assert_eq!(st2_status, "COMPLETED");
    assert!(
        !st2_needs_reinit,
        "mc_st2 must clear needs_reinit after protected recovery"
    );
    assert_ne!(
        st2_frontier_after, st2_frontier_before,
        "mc_st2 frontier must advance after protected recovery"
    );
    assert!(
        st2_vis_xid.is_some(),
        "mc_st2 completed recovery must record stable visibility_xid"
    );
    db.assert_st_matches_query("mc_st2", "SELECT id, grp, val FROM public.mc_src")
        .await;

    eprintln!(
        "pgt_pr1890_recovery_observation source_oid={source_oid} child_oids={child_oids:?} \
         buffer_table={buffer_table} capture_fns={capture_fns:?} \
         st1_id={st1_id} st1_mode={st1_effective_mode:?} st2_id={st2_id} st2_mode={st2_effective_mode:?} \
         st1_frontier_before={st1_frontier_before:?} st1_frontier_after={st1_frontier_after:?} \
         st2_frontier_before={st2_frontier_before:?} st2_frontier_after={st2_frontier_after:?} \
         st1_refresh_id={st1_refresh_id} st1_action={st1_action} st1_vis_xid={st1_vis_xid:?} \
         st2_refresh_id={st2_refresh_id} st2_action={st2_action} st2_vis_xid={st2_vis_xid:?} \
         pending_before={pending_before_recovery} pending_mid={pending_while_peer_behind} \
         cdc_rows={cdc_rows_summary:?}"
    );

    db.execute("INSERT INTO public.mc_c2 VALUES (6, 'y', 13)")
        .await;
    db.refresh_st("mc_st1").await;
    db.refresh_st("mc_st2").await;
    e2e::timescaledb::assert_differential_refresh(&db, "mc_st1", "DIFFERENTIAL").await;
    e2e::timescaledb::assert_differential_refresh(&db, "mc_st2", "DIFFERENTIAL").await;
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

    let child_in_snapshot: bool = db
        .query_scalar(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pgtrickle.pgt_dependencies d,
                        jsonb_array_elements_text(d.column_snapshot->'partition_descendant_oids') child
                  WHERE d.pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st')
                    AND d.source_relid = 'public.imm_src'::regclass
                    AND child.value = ('public.imm_c1'::regclass::oid)::text
             )",
        )
        .await;
    assert!(
        child_in_snapshot,
        "IMMEDIATE source baseline must retain the inherited child OID before NO INHERIT"
    );

    let mut rollback_tx = db.pool.begin().await.unwrap();
    sqlx::query("SAVEPOINT no_inherit_rollback")
        .execute(&mut *rollback_tx)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE public.imm_c2 NO INHERIT public.imm_src, ADD COLUMN transient INT")
        .execute(&mut *rollback_tx)
        .await
        .unwrap();
    let status_in_savepoint: String = sqlx::query_scalar(
        "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&mut *rollback_tx)
    .await
    .unwrap();
    assert_eq!(status_in_savepoint, "SUSPENDED");
    sqlx::query("ROLLBACK TO SAVEPOINT no_inherit_rollback")
        .execute(&mut *rollback_tx)
        .await
        .unwrap();
    sqlx::query("RELEASE SAVEPOINT no_inherit_rollback")
        .execute(&mut *rollback_tx)
        .await
        .unwrap();
    let (status_after_savepoint, child_restored): (String, bool) = sqlx::query_as(
        "SELECT s.status, EXISTS (
             SELECT 1 FROM pg_catalog.pg_inherits
              WHERE inhparent = 'public.imm_src'::regclass
                AND inhrelid = 'public.imm_c2'::regclass
         )
           FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_name = 'imm_st'",
    )
    .fetch_one(&mut *rollback_tx)
    .await
    .unwrap();
    assert_eq!(status_after_savepoint, "ACTIVE");
    assert!(
        child_restored,
        "savepoint rollback must restore inheritance"
    );
    sqlx::query("ALTER TABLE public.imm_c2 NO INHERIT public.imm_src, ADD COLUMN transient INT")
        .execute(&mut *rollback_tx)
        .await
        .unwrap();
    let status_before_rollback: String = sqlx::query_scalar(
        "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&mut *rollback_tx)
    .await
    .unwrap();
    assert_eq!(status_before_rollback, "SUSPENDED");
    rollback_tx.rollback().await.unwrap();
    let (status_after_rollback, child_after_rollback): (String, bool) = sqlx::query_as(
        "SELECT s.status, EXISTS (
             SELECT 1 FROM pg_catalog.pg_inherits
              WHERE inhparent = 'public.imm_src'::regclass
                AND inhrelid = 'public.imm_c2'::regclass
         )
           FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_name = 'imm_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(status_after_rollback, "ACTIVE");
    assert!(
        child_after_rollback,
        "transaction rollback must restore inheritance"
    );

    let mut ddl_tx = db.pool.begin().await.unwrap();
    let mut observer = db.pool.acquire().await.unwrap();
    let ddl_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ddl_tx)
        .await
        .unwrap();
    let observer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    assert_ne!(
        ddl_pid, observer_pid,
        "observer must use a separate session"
    );
    sqlx::query("ALTER TABLE public.imm_c1 NO INHERIT public.imm_src")
        .execute(&mut *ddl_tx)
        .await
        .unwrap();
    sqlx::query("SAVEPOINT immediate_refresh_attempt")
        .execute(&mut *ddl_tx)
        .await
        .unwrap();
    let refresh_in_ddl_tx = sqlx::query("SELECT pgtrickle.refresh_stream_table('imm_st')")
        .execute(&mut *ddl_tx)
        .await;
    assert!(
        refresh_in_ddl_tx.is_err(),
        "IMMEDIATE refresh must reject NO INHERIT in the same transaction"
    );
    sqlx::query("ROLLBACK TO SAVEPOINT immediate_refresh_attempt")
        .execute(&mut *ddl_tx)
        .await
        .unwrap();
    sqlx::query("RELEASE SAVEPOINT immediate_refresh_attempt")
        .execute(&mut *ddl_tx)
        .await
        .unwrap();
    let status_in_ddl_tx: String = sqlx::query_scalar(
        "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&mut *ddl_tx)
    .await
    .unwrap();
    let status_before_commit: String = sqlx::query_scalar(
        "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(status_in_ddl_tx, "SUSPENDED");
    assert_eq!(status_before_commit, "ACTIVE");
    ddl_tx.commit().await.unwrap();
    let status_after_commit: String = sqlx::query_scalar(
        "SELECT status FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(status_after_commit, "SUSPENDED");

    let detached: bool = db
        .query_scalar(
            "SELECT NOT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_inherits
                  WHERE inhparent = 'public.imm_src'::regclass
                    AND inhrelid = 'public.imm_c1'::regclass
             )",
        )
        .await;
    assert!(
        detached,
        "NO INHERIT must remove the live parent relationship"
    );
    let child_in_snapshot_after: bool = db
        .query_scalar(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pgtrickle.pgt_dependencies d,
                        jsonb_array_elements_text(d.column_snapshot->'partition_descendant_oids') child
                  WHERE d.pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st')
                    AND d.source_relid = 'public.imm_src'::regclass
                    AND child.value = ('public.imm_c1'::regclass::oid)::text
             )",
        )
        .await;
    assert!(
        !child_in_snapshot_after,
        "committed NO INHERIT must promote the current descendant snapshot"
    );

    let (status, needs_reinit): (String, bool) = sqlx::query_as(
        "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        status, "SUSPENDED",
        "committed NO INHERIT must suspend IMMEDIATE maintenance"
    );
    assert!(
        needs_reinit,
        "suspended IMMEDIATE stream must require protected recovery"
    );
    let frontier_before_rejected_refresh: Option<String> = sqlx::query_scalar(
        "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    db.execute("INSERT INTO public.imm_c1 VALUES (3, 30)").await;
    let detached_write_in_parent: bool = db
        .query_scalar("SELECT EXISTS (SELECT 1 FROM public.imm_src WHERE id = 3)")
        .await;
    assert!(
        !detached_write_in_parent,
        "writes to a detached child must stay isolated from its former parent"
    );

    let err = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('imm_st')")
        .await
        .expect_err("IMMEDIATE refresh after descendant removal must fail closed");
    assert!(
        err.to_string().contains("resume_stream_table") || err.to_string().contains("suspended"),
        "unexpected error: {err}"
    );
    let frontier_after_rejected_refresh: Option<String> = sqlx::query_scalar(
        "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        frontier_after_rejected_refresh, frontier_before_rejected_refresh,
        "rejected IMMEDIATE refresh must not advance the committed data frontier"
    );

    db.execute("ALTER TABLE public.imm_c1 INHERIT public.imm_src")
        .await;
    let (reattached, reattach_status, reattach_needs_reinit): (bool, String, bool) =
        sqlx::query_as(
            "SELECT
                 EXISTS (SELECT 1 FROM pg_catalog.pg_inherits
                          WHERE inhparent = 'public.imm_src'::regclass
                            AND inhrelid = 'public.imm_c1'::regclass),
                 status, needs_reinit
               FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_st'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(reattached, "the original child must reattach to its parent");
    assert_eq!(reattach_status, "SUSPENDED");
    assert!(reattach_needs_reinit);
    db.execute("SELECT pgtrickle.resume_stream_table('imm_st')")
        .await;
    let immediate_query = "SELECT id, v FROM public.imm_src";
    db.assert_st_matches_query("imm_st", immediate_query).await;
    db.execute("INSERT INTO public.imm_src VALUES (4, 40)")
        .await;
    db.assert_st_matches_query("imm_st", immediate_query).await;

    // Reattaching an existing child to an active IMMEDIATE source also invalidates membership.
    db.execute_seq(&[
        "CREATE TABLE public.imm_attach_src (id INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE public.imm_attach_child (id INT NOT NULL, v INT NOT NULL)",
        "INSERT INTO public.imm_attach_child VALUES (10, 100)",
        "SELECT pgtrickle.create_stream_table('imm_attach_st', 'SELECT id, v FROM public.imm_attach_src', 'calculated', 'IMMEDIATE')",
        "ALTER TABLE public.imm_attach_child INHERIT public.imm_attach_src",
    ])
    .await;
    let (attach_status, attach_needs_reinit): (String, bool) = sqlx::query_as(
        "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'imm_attach_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(attach_status, "SUSPENDED");
    assert!(
        attach_needs_reinit,
        "INHERIT must require protected recovery"
    );
    let attach_err = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('imm_attach_st')")
        .await
        .expect_err("IMMEDIATE refresh after INHERIT must fail closed");
    assert!(
        attach_err.to_string().contains("resume_stream_table")
            || attach_err.to_string().contains("suspended"),
        "unexpected error after INHERIT: {attach_err}"
    );

    db.execute_seq(&[
        "CREATE TABLE public.imm_multi_p1 (id INT, v INT)",
        "CREATE TABLE public.imm_multi_p2 (id INT, v INT)",
        "CREATE TABLE public.imm_multi_child (id INT, v INT) INHERITS (public.imm_multi_p1, public.imm_multi_p2)",
        "SELECT pgtrickle.create_stream_table('imm_multi_st1', 'SELECT id, v FROM public.imm_multi_p1', 'calculated', 'IMMEDIATE')",
        "SELECT pgtrickle.create_stream_table('imm_multi_st2', 'SELECT id, v FROM public.imm_multi_p2', 'calculated', 'IMMEDIATE')",
        "ALTER TABLE public.imm_multi_child NO INHERIT public.imm_multi_p1, NO INHERIT public.imm_multi_p2",
    ])
    .await;
    let multi_statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM pgtrickle.pgt_stream_tables
          WHERE pgt_name IN ('imm_multi_st1', 'imm_multi_st2') ORDER BY pgt_name",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(multi_statuses, ["SUSPENDED", "SUSPENDED"]);

    // Native declarative RANGE partition controls remain unaffected.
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

#[tokio::test]
async fn test_inheritance_unqualified_names_use_invoker_search_path() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE SCHEMA inherit_target",
        "CREATE SCHEMA inherit_other",
        "CREATE TABLE inherit_target.parent (id INT)",
        "CREATE TABLE inherit_target.child (id INT)",
        "CREATE TABLE inherit_other.parent (id INT)",
        "CREATE TABLE inherit_other.child (id INT)",
        "SELECT pgtrickle.create_stream_table('inherit_target_st', 'SELECT id FROM inherit_target.parent', 'calculated', 'IMMEDIATE')",
        "SELECT pgtrickle.create_stream_table('inherit_other_st', 'SELECT id FROM inherit_other.parent', 'calculated', 'IMMEDIATE')",
    ])
    .await;

    let mut ddl_tx = db.pool.begin().await.unwrap();
    sqlx::query("SET LOCAL search_path = inherit_target, inherit_other, public")
        .execute(&mut *ddl_tx)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE child INHERIT parent")
        .execute(&mut *ddl_tx)
        .await
        .unwrap();
    ddl_tx.commit().await.unwrap();

    let attached_to_invoker_parent: bool = db
        .query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_inherits
                  WHERE inhparent = 'inherit_target.parent'::regclass
                    AND inhrelid = 'inherit_target.child'::regclass
             )",
        )
        .await;
    assert!(attached_to_invoker_parent);
    let (target_status, target_needs_reinit): (String, bool) = sqlx::query_as(
        "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'inherit_target_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let (other_status, other_needs_reinit): (String, bool) = sqlx::query_as(
        "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'inherit_other_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        (target_status.as_str(), target_needs_reinit),
        ("SUSPENDED", true)
    );
    assert_eq!(
        (other_status.as_str(), other_needs_reinit),
        ("ACTIVE", false)
    );
}

#[tokio::test]
async fn test_inheritance_ddl_waits_before_taking_child_access_exclusive_lock() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE public.inh_lock_src (id INT PRIMARY KEY)",
        "CREATE TABLE public.inh_lock_child () INHERITS (public.inh_lock_src)",
        "INSERT INTO public.inh_lock_child VALUES (1)",
        "SELECT pgtrickle.create_stream_table('inh_lock_st', 'SELECT id FROM public.inh_lock_src', 'calculated', 'IMMEDIATE')",
    ])
    .await;

    // Match refresh lock order: the ST row is protected before source relations.
    let mut holder = db.pool.begin().await.unwrap();
    let _: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'inh_lock_st' FOR UPDATE",
    )
    .fetch_one(&mut *holder)
    .await
    .unwrap();
    sqlx::query("LOCK TABLE ONLY public.inh_lock_src IN SHARE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *holder)
        .await
        .unwrap();

    let mut ddl = db.pool.acquire().await.unwrap();
    sqlx::query("SELECT set_config('application_name', 'inheritance_ddl_lock_order', false)")
        .execute(&mut *ddl)
        .await
        .unwrap();
    let ddl_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ddl)
        .await
        .unwrap();
    let ddl_task = tokio::spawn(async move {
        let result =
            sqlx::query("ALTER TABLE public.inh_lock_child NO INHERIT public.inh_lock_src")
                .execute(&mut *ddl)
                .await;
        (ddl, result)
    });

    let waiting = db
        .wait_for_condition(
            "inheritance DDL reaches its protected lock boundary",
            &format!(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_stat_activity a
                      WHERE a.pid = {ddl_pid}
                        AND a.wait_event_type = 'Lock'
                        AND {holder_pid} = ANY(pg_catalog.pg_blocking_pids(a.pid))
                 )"
            ),
            std::time::Duration::from_secs(10),
            std::time::Duration::from_millis(5),
        )
        .await;
    if !waiting {
        holder.rollback().await.unwrap();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), ddl_task).await;
        panic!("inheritance DDL did not reach the expected protected lock boundary");
    }

    let child_access_exclusive: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_locks
                  WHERE pid = {ddl_pid}
                    AND locktype = 'relation'
                    AND relation = 'public.inh_lock_child'::regclass
                    AND mode = 'AccessExclusiveLock'
                    AND granted
             )"
        ))
        .await;
    if child_access_exclusive {
        holder.commit().await.unwrap();
        let (_, ddl_result) = tokio::time::timeout(std::time::Duration::from_secs(10), ddl_task)
            .await
            .expect("DDL should finish after releasing the blocker")
            .expect("DDL task should finish");
        assert!(
            ddl_result.is_ok(),
            "DDL failed after releasing blocker: {ddl_result:?}"
        );
        panic!("DDL held child AccessExclusiveLock while waiting on a refresh-held lock");
    }

    // The DDL must wait before acquiring the child lock, so a refresh holding the
    // source lock can still complete its parent-to-child lock sequence.
    sqlx::query("LOCK TABLE public.inh_lock_child IN SHARE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    holder.commit().await.unwrap();
    let (_, ddl_result) = tokio::time::timeout(std::time::Duration::from_secs(10), ddl_task)
        .await
        .expect("DDL should complete once the refresh lock holder commits")
        .expect("DDL task should finish");
    ddl_result.expect("NO INHERIT should complete without a lock-order deadlock");

    let (status, needs_reinit): (String, bool) = sqlx::query_as(
        "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'inh_lock_st'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(status, "SUSPENDED");
    assert!(needs_reinit);
}

#[tokio::test]
async fn test_inheritance_mixed_ddl_locks_direct_child_consumers_before_child_lock() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute_seq(&[
        "CREATE TABLE public.inh_mixed_src (id INT PRIMARY KEY)",
        "CREATE TABLE public.inh_mixed_child () INHERITS (public.inh_mixed_src)",
        "INSERT INTO public.inh_mixed_child VALUES (1)",
        "SELECT pgtrickle.create_stream_table('inh_mixed_child_st', 'SELECT id FROM public.inh_mixed_child', 'calculated', 'IMMEDIATE')",
    ])
    .await;

    let mut holder = db.pool.begin().await.unwrap();
    let _: i64 = sqlx::query_scalar(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'inh_mixed_child_st' FOR UPDATE",
    )
    .fetch_one(&mut *holder)
    .await
    .unwrap();
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *holder)
        .await
        .unwrap();

    let mut ddl = db.pool.acquire().await.unwrap();
    let ddl_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *ddl)
        .await
        .unwrap();
    let ddl_task = tokio::spawn(async move {
        let result = async {
            sqlx::query("BEGIN").execute(&mut *ddl).await?;
            sqlx::query("SET LOCAL pg_trickle.block_source_ddl = 'false'")
                .execute(&mut *ddl)
                .await?;
            sqlx::query(
                "ALTER TABLE public.inh_mixed_child NO INHERIT public.inh_mixed_src, ADD COLUMN transient INT",
            )
            .execute(&mut *ddl)
            .await?;
            sqlx::query("COMMIT").execute(&mut *ddl).await?;
            Ok::<_, sqlx::Error>(())
        }
        .await;
        if result.is_err() {
            let _ = sqlx::query("ROLLBACK").execute(&mut *ddl).await;
        }
        (ddl, result)
    });

    let waiting = db
        .wait_for_condition(
            "mixed inheritance DDL reaches its direct-consumer lock boundary",
            &format!(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_stat_activity a
                      WHERE a.pid = {ddl_pid}
                        AND a.wait_event_type = 'Lock'
                        AND {holder_pid} = ANY(pg_catalog.pg_blocking_pids(a.pid))
                 )"
            ),
            std::time::Duration::from_secs(10),
            std::time::Duration::from_millis(5),
        )
        .await;
    if !waiting {
        holder.rollback().await.unwrap();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), ddl_task).await;
        panic!("mixed inheritance DDL did not wait for its direct child consumer");
    }

    let child_access_exclusive: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_locks
                  WHERE pid = {ddl_pid}
                    AND locktype = 'relation'
                    AND relation = 'public.inh_mixed_child'::regclass
                    AND mode = 'AccessExclusiveLock'
                    AND granted
             )"
        ))
        .await;
    if child_access_exclusive {
        holder.commit().await.unwrap();
        let (_, ddl_result) = tokio::time::timeout(std::time::Duration::from_secs(10), ddl_task)
            .await
            .expect("DDL should finish after releasing the blocker")
            .expect("DDL task should finish");
        assert!(
            ddl_result.is_ok(),
            "DDL failed after releasing blocker: {ddl_result:?}"
        );
        panic!(
            "mixed inheritance DDL held child AccessExclusiveLock while waiting on its consumer"
        );
    }

    holder.commit().await.unwrap();
    let (_, ddl_result) = tokio::time::timeout(std::time::Duration::from_secs(10), ddl_task)
        .await
        .expect("DDL should finish after releasing the consumer lock")
        .expect("DDL task should finish");
    ddl_result.expect("mixed inheritance DDL should complete without a lock-order deadlock");

    let (detached, added_column): (bool, bool) = sqlx::query_as(
        "SELECT NOT EXISTS (
             SELECT 1 FROM pg_catalog.pg_inherits
              WHERE inhparent = 'public.inh_mixed_src'::regclass
                AND inhrelid = 'public.inh_mixed_child'::regclass
         ), EXISTS (
             SELECT 1 FROM pg_catalog.pg_attribute
              WHERE attrelid = 'public.inh_mixed_child'::regclass
                AND attname = 'transient'
                AND NOT attisdropped
         )",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        detached && added_column,
        "both mixed DDL actions must commit"
    );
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
               AND EXISTS(SELECT 1 FROM public.wal_rev_st1 WHERE id = 1 AND val = 150) \
               AND EXISTS(SELECT 1 FROM public.wal_rev_st2 WHERE n = 2 AND s = 350)",
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(200),
        )
        .await
    );
    db.assert_st_matches_query("wal_rev_st1", q_rev_1).await;
    db.assert_st_matches_query("wal_rev_st2", q_rev_2).await;
}

#[cfg(not(feature = "light-e2e"))]
async fn start_timescaledb_container(
    extra_gucs: &[&str],
) -> (
    testcontainers::ContainerAsync<testcontainers::GenericImage>,
    sqlx::PgPool,
) {
    use sqlx::postgres::PgPoolOptions;
    use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};

    let (img_name, img_tag, copy_pkg) = match std::env::var("PGS_E2E_IMAGE") {
        Ok(val) if !val.is_empty() => {
            let (name, tag) = e2e::image::parse(&val);
            (name, tag, false)
        }
        _ => (
            "timescale/timescaledb-ha".to_string(),
            "pg18".to_string(),
            true,
        ),
    };

    let mut cmd = vec![
        "postgres".to_string(),
        "-c".to_string(),
        "shared_preload_libraries=timescaledb,pg_trickle".to_string(),
        "-c".to_string(),
        "wal_level=logical".to_string(),
        "-c".to_string(),
        "max_replication_slots=10".to_string(),
        "-c".to_string(),
        "max_worker_processes=32".to_string(),
        "-c".to_string(),
        "track_commit_timestamp=on".to_string(),
        "-c".to_string(),
        "pg_trickle.scheduler_interval_ms=100".to_string(),
        "-c".to_string(),
        "pg_trickle.min_schedule_seconds=1".to_string(),
        "-c".to_string(),
        "timescaledb.telemetry_level=off".to_string(),
    ];
    for guc in extra_gucs {
        cmd.push("-c".to_string());
        cmd.push((*guc).to_string());
    }

    let mut image = GenericImage::new(img_name, img_tag)
        .with_exposed_port(5432_u16.tcp())
        .with_wait_for(e2e::postgres_ready_wait())
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd(cmd);

    if copy_pkg {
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
        image = image
            .with_copy_to("/usr/share/postgresql/18/extension", extension_dir)
            .with_copy_to("/usr/lib/postgresql/18/lib", library_dir);
    }

    let container = match std::env::var("PGS_E2E_PLATFORM") {
        Ok(platform) if !platform.is_empty() => image.with_platform(platform).start().await,
        _ => image.start().await,
    }
    .expect("start TimescaleDB E2E container");
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    e2e::wait_for_postgres_host_port(port).await;
    let cs = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut pool = None;
    for attempt in 0..30 {
        match PgPoolOptions::new().max_connections(5).connect(&cs).await {
            Ok(p) => {
                pool = Some(p);
                break;
            }
            Err(e) if attempt < 29 => {
                eprintln!("TimescaleDB E2E connect attempt {}/30: {e}", attempt + 1);
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            Err(e) => panic!("connect to TimescaleDB container: {e}"),
        }
    }
    let pool = pool.expect("TimescaleDB pool");
    e2e::attest_release_installation(container.id());
    (container, pool)
}

#[cfg(not(feature = "light-e2e"))]
#[ignore = "requires timescale/timescaledb-ha:pg18 and matching-arch extension package in PGT_EXTENSION_DIR"]
#[tokio::test]
async fn test_timescaledb_hypertable_wal_admission_blocked_and_conversion_recovers() {
    let (container, pool) = start_timescaledb_container(&["pg_trickle.cdc_mode=auto"]).await;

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
        if let Err(error) = sqlx::query(stmt).execute(&pool).await {
            let server_logs = match tokio::process::Command::new("docker")
                .args(["logs", "--tail", "500", container.id()])
                .output()
                .await
            {
                Ok(output) => format!(
                    "{}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                ),
                Err(log_error) => format!("could not read container logs: {log_error}"),
            };
            panic!(
                "converted hypertable DML failed ({stmt}): {error}\nTimescaleDB server logs:\n{server_logs}"
            );
        }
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

#[tokio::test]
async fn test_spoofed_hypertable_metadata_does_not_block_immediate_mode() {
    let db = E2eDb::new().await.with_extension().await;

    // Provision spoofed TimescaleDB metadata WITHOUT the timescaledb extension installed.
    db.execute_seq(&[
        "CREATE SCHEMA _timescaledb_catalog",
        "CREATE TABLE _timescaledb_catalog.hypertable (id INT PRIMARY KEY, schema_name TEXT, table_name TEXT)",
        "CREATE SCHEMA timescaledb_information",
        "CREATE FUNCTION public.fail_if_spoofed_imm_hypertable_view_queried() RETURNS boolean \
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'spoofed hypertables view queried!'; END $$",
        "CREATE VIEW timescaledb_information.hypertables AS \
         SELECT schema_name AS hypertable_schema, table_name AS hypertable_name \
         FROM _timescaledb_catalog.hypertable \
         WHERE public.fail_if_spoofed_imm_hypertable_view_queried()",
        "CREATE TABLE public.spoof_imm_heap (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL)",
        "CREATE TABLE public.spoof_imm_dim (grp TEXT PRIMARY KEY, label TEXT NOT NULL)",
        "CREATE TABLE public.spoof_imm_part (id INT NOT NULL, d DATE NOT NULL, val INT NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE public.spoof_imm_part_p1 PARTITION OF public.spoof_imm_part FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "INSERT INTO _timescaledb_catalog.hypertable VALUES \
            (1, 'public', 'spoof_imm_heap'), \
            (2, 'public', 'spoof_imm_dim'), \
            (3, 'public', 'spoof_imm_part')",
        "INSERT INTO public.spoof_imm_heap VALUES (1, 'a', 10), (2, 'b', 20)",
        "INSERT INTO public.spoof_imm_dim VALUES ('a', 'alpha'), ('b', 'beta')",
        "INSERT INTO public.spoof_imm_part VALUES (1, '2026-01-10', 100)",
        "CREATE VIEW public.spoof_imm_v1 AS SELECT id, grp, val FROM public.spoof_imm_heap",
        "CREATE VIEW public.spoof_imm_v2 AS SELECT v1.id, d.label, v1.val FROM public.spoof_imm_v1 v1 JOIN public.spoof_imm_dim d USING (grp)",
    ])
    .await;

    let q_direct = "SELECT id, grp, val FROM public.spoof_imm_heap";
    let q_view = "SELECT id, label, val FROM public.spoof_imm_v2";
    let q_part = "SELECT id, d, val FROM public.spoof_imm_part";
    let q_downstream =
        "SELECT label, SUM(val)::bigint AS total FROM public.spoof_imm_st_view GROUP BY label";

    db.create_st("spoof_imm_st_direct", q_direct, "calculated", "IMMEDIATE")
        .await;
    db.create_st("spoof_imm_st_view", q_view, "calculated", "IMMEDIATE")
        .await;
    db.create_st("spoof_imm_st_part", q_part, "calculated", "IMMEDIATE")
        .await;
    db.create_st(
        "spoof_imm_st_downstream",
        q_downstream,
        "calculated",
        "IMMEDIATE",
    )
    .await;

    // Also test target_freshness => 'on_commit' and DIFFERENTIAL -> IMMEDIATE alter.
    db.execute(
        "SELECT pgtrickle.create_stream_table('spoof_imm_on_commit', \
         'SELECT id, val FROM public.spoof_imm_heap', NULL, 'AUTO', true, 'atomic', 'fastest', NULL, false, false, NULL, NULL, NULL, NULL, false, NULL, NULL, 'on_commit')"
    )
    .await;
    db.create_st(
        "spoof_imm_alter",
        "SELECT id, val FROM public.spoof_imm_heap",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.alter_st("spoof_imm_alter", "refresh_mode => 'IMMEDIATE'")
        .await;

    db.execute_seq(&[
        "INSERT INTO public.spoof_imm_heap VALUES (3, 'a', 30)",
        "UPDATE public.spoof_imm_heap SET val = 25 WHERE id = 2",
        "DELETE FROM public.spoof_imm_heap WHERE id = 1",
        "INSERT INTO public.spoof_imm_part VALUES (2, '2026-01-20', 200)",
    ])
    .await;

    db.assert_st_matches_query("spoof_imm_st_direct", q_direct)
        .await;
    db.assert_st_matches_query("spoof_imm_st_view", q_view)
        .await;
    db.assert_st_matches_query("spoof_imm_st_part", q_part)
        .await;
    db.assert_st_matches_query("spoof_imm_st_downstream", q_downstream)
        .await;
    db.assert_st_matches_query(
        "spoof_imm_on_commit",
        "SELECT id, val FROM public.spoof_imm_heap",
    )
    .await;
    db.assert_st_matches_query(
        "spoof_imm_alter",
        "SELECT id, val FROM public.spoof_imm_heap",
    )
    .await;

    db.execute("TRUNCATE public.spoof_imm_heap").await;
    db.assert_st_matches_query("spoof_imm_st_direct", q_direct)
        .await;
    db.assert_st_matches_query("spoof_imm_st_view", q_view)
        .await;
    db.assert_st_matches_query("spoof_imm_st_downstream", q_downstream)
        .await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_immediate_ordinary_heap_and_partition_unaffected_under_scheduler() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.alter_system_set_and_wait("pg_trickle.scheduler_interval_ms", "100", "100")
        .await;
    assert!(
        db.wait_for_scheduler(std::time::Duration::from_secs(30))
            .await,
        "scheduler must be running"
    );

    db.execute_seq(&[
        "CREATE TABLE public.imm_ok_heap (id INT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL)",
        "CREATE TABLE public.imm_ok_part (id INT NOT NULL, d DATE NOT NULL, val INT NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE public.imm_ok_part_p1 PARTITION OF public.imm_ok_part FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE public.imm_ok_part_p2 PARTITION OF public.imm_ok_part FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
        "INSERT INTO public.imm_ok_heap VALUES (1, 'a', 10), (2, 'b', 20)",
        "INSERT INTO public.imm_ok_part VALUES (1, '2026-01-10', 100), (2, '2026-02-10', 200)",
    ])
    .await;

    let q_heap = "SELECT id, grp, val FROM public.imm_ok_heap";
    let q_ds = "SELECT grp, SUM(val)::bigint AS total FROM public.imm_ok_heap_st GROUP BY grp";
    let q_part = "SELECT d, SUM(val)::bigint AS total FROM public.imm_ok_part GROUP BY d";

    db.create_st("imm_ok_heap_st", q_heap, "calculated", "IMMEDIATE")
        .await;
    db.create_st("imm_ok_ds_st", q_ds, "calculated", "IMMEDIATE")
        .await;
    db.create_st("imm_ok_part_st", q_part, "calculated", "IMMEDIATE")
        .await;

    // Wait through several scheduler ticks to verify reconcile_active_immediate_topology()
    // never spuriously suspends or marks ordinary heap / native partition IMMEDIATE STs.
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;

    for st in ["imm_ok_heap_st", "imm_ok_ds_st", "imm_ok_part_st"] {
        let (status, needs_reinit): (String, bool) = sqlx::query_as(
            "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1",
        )
        .bind(st)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(status, "ACTIVE", "{st} must stay ACTIVE under scheduler");
        assert!(!needs_reinit, "{st} must not mark needs_reinit");
    }

    db.execute_seq(&[
        "INSERT INTO public.imm_ok_heap VALUES (3, 'a', 30)",
        "UPDATE public.imm_ok_heap SET val = 25 WHERE id = 2",
        "DELETE FROM public.imm_ok_heap WHERE id = 1",
        "INSERT INTO public.imm_ok_part VALUES (3, '2026-02-20', 50)",
        "DELETE FROM public.imm_ok_part WHERE id = 1 AND d = '2026-01-10'",
    ])
    .await;

    db.assert_st_matches_query("imm_ok_heap_st", q_heap).await;
    db.assert_st_matches_query("imm_ok_ds_st", q_ds).await;
    db.assert_st_matches_query("imm_ok_part_st", q_part).await;
}

#[cfg(not(feature = "light-e2e"))]
#[ignore = "requires timescale/timescaledb-ha:pg18 and matching-arch extension package in PGT_EXTENSION_DIR"]
#[tokio::test]
async fn test_timescaledb_hypertable_immediate_rejected_and_conversion_contained() {
    let (_container, pool) = start_timescaledb_container(&[]).await;

    for stmt in [
        "CREATE EXTENSION IF NOT EXISTS timescaledb",
        "CREATE EXTENSION IF NOT EXISTS pg_trickle",
        "CREATE SCHEMA tm",
        "CREATE TABLE tm.ht (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "SELECT create_hypertable('tm.ht', by_range('d', interval '30 days'))",
        "INSERT INTO tm.ht VALUES (1, '2026-01-10', 10), (2, '2026-02-10', 20)",
        "CREATE VIEW tm.ht_v1 AS SELECT id, d, v FROM tm.ht",
        "CREATE VIEW tm.ht_v2 AS SELECT id, d, v FROM tm.ht_v1",
        // Ordinary heap and declarative partition controls in the same database
        "CREATE TABLE tm.heap_ctrl (id INT PRIMARY KEY, v INT NOT NULL)",
        "INSERT INTO tm.heap_ctrl VALUES (1, 100), (2, 200)",
        "CREATE TABLE tm.part_ctrl (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE tm.part_ctrl_p1 PARTITION OF tm.part_ctrl FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "INSERT INTO tm.part_ctrl VALUES (1, '2026-01-05', 50)",
        // Existing IMMEDIATE streams whose heap sources will be converted to hypertables
        "CREATE TABLE tm.conv_imm_src (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "CREATE TABLE tm.conv_dml_src (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "CREATE TABLE tm.conv_migrate_src (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "INSERT INTO tm.conv_migrate_src VALUES (1, '2026-01-15', 5), (2, '2026-02-15', 15)",
        "CREATE TABLE tm.conv_paused_src (id INT NOT NULL, d DATE NOT NULL, v INT NOT NULL, PRIMARY KEY (id, d))",
        "INSERT INTO tm.conv_paused_src VALUES (1, '2026-01-25', 50)",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }

    // 1. Targeted rejection BEFORE partial installation across direct, target_freshness,
    //    view, nested view, mixed source, TopK, and create_or_replace paths.
    let rejection_cases = [
        (
            "direct IMMEDIATE",
            "SELECT pgtrickle.create_stream_table('tm.rej_direct', 'SELECT id, d, v FROM tm.ht', NULL, 'IMMEDIATE')",
        ),
        (
            "target_freshness on_commit",
            "SELECT pgtrickle.create_stream_table('tm.rej_on_commit', 'SELECT id, d, v FROM tm.ht', NULL, 'AUTO', true, 'atomic', 'fastest', NULL, false, false, NULL, NULL, NULL, NULL, false, NULL, NULL, 'on_commit')",
        ),
        (
            "view over hypertable",
            "SELECT pgtrickle.create_stream_table('tm.rej_view', 'SELECT id, d, v FROM tm.ht_v1', NULL, 'IMMEDIATE')",
        ),
        (
            "nested view over hypertable",
            "SELECT pgtrickle.create_stream_table('tm.rej_nested_view', 'SELECT id, d, v FROM tm.ht_v2', NULL, 'IMMEDIATE')",
        ),
        (
            "mixed hypertable + heap",
            "SELECT pgtrickle.create_stream_table('tm.rej_mixed', 'SELECT h.id, h.v, c.v AS cv FROM tm.ht h JOIN tm.heap_ctrl c USING (id)', NULL, 'IMMEDIATE')",
        ),
        (
            "TopK over hypertable",
            "SELECT pgtrickle.create_stream_table('tm.rej_topk', 'SELECT id, d, v FROM tm.ht ORDER BY id LIMIT 5', NULL, 'IMMEDIATE')",
        ),
        (
            "create_or_replace IMMEDIATE",
            "SELECT pgtrickle.create_or_replace_stream_table('tm.rej_cor', 'SELECT id, d, v FROM tm.ht', NULL, 'IMMEDIATE')",
        ),
    ];

    for (label, sql) in rejection_cases {
        let err = sqlx::query(sql)
            .execute(&pool)
            .await
            .expect_err(&format!("{label} must be rejected"));
        let msg = err.to_string();
        assert!(
            msg.contains("TimescaleDB hypertable") && msg.contains("IMMEDIATE"),
            "{label} returned unexpected error: {msg}"
        );
    }

    // Verify ZERO partial state, catalog rows, storage tables, or IVM triggers were left behind.
    let catalog_count: i64 = sqlx::query_scalar("SELECT count(*) FROM pgtrickle.pgt_stream_tables")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        catalog_count, 0,
        "rejected IMMEDIATE creations must leave zero catalog entries"
    );
    let leaked_ivm_trigs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'pgt_ivm_%' AND NOT tgisinternal",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        leaked_ivm_trigs, 0,
        "rejected IMMEDIATE creations must leave zero IVM triggers (including on mixed heap_ctrl)"
    );
    let leaked_tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'tm' AND c.relname LIKE 'rej_%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        leaked_tables, 0,
        "rejected IMMEDIATE creations must leave zero storage relations"
    );

    // 2. Verify DIFFERENTIAL and FULL on hypertable + downstream IMMEDIATE over DIFFERENTIAL ST work unaffected!
    let q_ht_diff = "SELECT d, SUM(v)::bigint AS total FROM tm.ht GROUP BY d";
    let q_ht_full = "SELECT id, d, v FROM tm.ht";
    let q_imm_over_diff = "SELECT d, total FROM tm.diff_ht";
    for (name, q, sched, mode) in [
        ("tm.diff_ht", q_ht_diff, Some("1h"), "DIFFERENTIAL"),
        ("tm.full_ht", q_ht_full, Some("1h"), "FULL"),
        ("tm.imm_over_diff", q_imm_over_diff, None, "IMMEDIATE"),
    ] {
        sqlx::query("SELECT pgtrickle.create_stream_table($1, $2, $3, $4)")
            .bind(name)
            .bind(q)
            .bind(sched)
            .bind(mode)
            .execute(&pool)
            .await
            .unwrap();
    }

    // Reject mode transitions from DIFFERENTIAL / FULL -> IMMEDIATE (alter_stream_table,
    // target_freshness => 'on_commit', set_stream_table_refresh_policy, create_or_replace).
    for (label, sql) in [
        (
            "alter DIFFERENTIAL -> IMMEDIATE",
            "SELECT pgtrickle.alter_stream_table('tm.diff_ht', refresh_mode => 'IMMEDIATE')",
        ),
        (
            "alter DIFFERENTIAL -> on_commit",
            "SELECT pgtrickle.alter_stream_table('tm.diff_ht', target_freshness => 'on_commit')",
        ),
        (
            "alter FULL -> IMMEDIATE",
            "SELECT pgtrickle.alter_stream_table('tm.full_ht', refresh_mode => 'IMMEDIATE')",
        ),
        (
            "set_stream_table_refresh_policy -> IMMEDIATE",
            "SELECT pgtrickle.set_stream_table_refresh_policy('tm.diff_ht', 'IMMEDIATE')",
        ),
        (
            "create_or_replace existing DIFFERENTIAL -> IMMEDIATE",
            "SELECT pgtrickle.create_or_replace_stream_table('tm.diff_ht', 'SELECT d, SUM(v)::bigint AS total FROM tm.ht GROUP BY d', NULL, 'IMMEDIATE')",
        ),
    ] {
        let err = sqlx::query(sql)
            .execute(&pool)
            .await
            .expect_err(&format!("{label} must be rejected"));
        assert!(
            err.to_string().contains("TimescaleDB hypertable"),
            "{label} returned unexpected error: {err}"
        );
    }

    // Verify tm.diff_ht remained DIFFERENTIAL & ACTIVE and refreshes + cascades into tm.imm_over_diff.
    sqlx::query("INSERT INTO tm.ht VALUES (3, '2026-03-10', 30)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pgtrickle.refresh_stream_table('tm.diff_ht')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pgtrickle.refresh_stream_table('tm.full_ht')")
        .execute(&pool)
        .await
        .unwrap();

    // Also verify drop_chunks() REINITIALIZE on tm.diff_ht keeps tm.imm_over_diff in sync!
    sqlx::query("SELECT drop_chunks('tm.ht', older_than => DATE '2026-02-01')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pgtrickle.refresh_stream_table('tm.diff_ht')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pgtrickle.refresh_stream_table('tm.full_ht')")
        .execute(&pool)
        .await
        .unwrap();

    for (st, cols, q) in [
        ("tm.diff_ht", "d, total", q_ht_diff),
        ("tm.full_ht", "id, d, v", q_ht_full),
        ("tm.imm_over_diff", "d, total", q_imm_over_diff),
    ] {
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
        assert_eq!(diff, 0, "{st} must match query");
    }

    // 3. Controls & ALTER QUERY rejection: create IMMEDIATE STs on heap_ctrl and part_ctrl,
    //    reject ALTER QUERY onto hypertable/view/mixed, and verify controls keep working.
    let q_ctrl = "SELECT id, v FROM tm.heap_ctrl";
    let q_part_ctrl = "SELECT id, d, v FROM tm.part_ctrl";
    sqlx::query("SELECT pgtrickle.create_stream_table('tm.imm_ctrl', $1, NULL, 'IMMEDIATE')")
        .bind(q_ctrl)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pgtrickle.create_stream_table('tm.imm_part_ctrl', $1, NULL, 'IMMEDIATE')")
        .bind(q_part_ctrl)
        .execute(&pool)
        .await
        .unwrap();

    for (label, sql) in [
        (
            "alter query direct hypertable",
            "SELECT pgtrickle.alter_stream_table('tm.imm_ctrl', query => 'SELECT id, v FROM tm.ht')",
        ),
        (
            "alter query view over hypertable",
            "SELECT pgtrickle.alter_stream_table('tm.imm_ctrl', query => 'SELECT id, v FROM tm.ht_v1')",
        ),
        (
            "alter query mixed hypertable",
            "SELECT pgtrickle.alter_stream_table('tm.imm_ctrl', query => 'SELECT h.id, c.v FROM tm.ht h JOIN tm.heap_ctrl c USING (id)')",
        ),
    ] {
        let err = sqlx::query(sql)
            .execute(&pool)
            .await
            .expect_err(&format!("{label} must be rejected"));
        assert!(
            err.to_string().contains("TimescaleDB hypertable"),
            "{label} returned unexpected error: {err}"
        );
    }

    // 4. Heap-to-hypertable conversion on existing IMMEDIATE streams:
    //    - Non-empty migrate_data conversion with ACTIVE IMMEDIATE ST is rejected cleanly.
    //    - Empty conversion while paused scheduler blocks subsequent DML/TRUNCATE until scheduler suspends.
    //    - Scheduler detects conversion, suspends upstream & downstream IMMEDIATE STs, cleans triggers.
    //    - Paused IMMEDIATE ST converted with migrate_data cannot resume/repair/reinit while IMMEDIATE.
    let q_conv_imm = "SELECT id, d, v FROM tm.conv_imm_src";
    let q_conv_ds = "SELECT d, SUM(v)::bigint AS total FROM tm.conv_imm_st GROUP BY d";
    let q_conv_dml = "SELECT id, d, v FROM tm.conv_dml_src";
    let q_conv_migrate = "SELECT id, d, v FROM tm.conv_migrate_src";
    let q_conv_paused = "SELECT id, d, v FROM tm.conv_paused_src";
    for (name, q) in [
        ("tm.conv_imm_st", q_conv_imm),
        ("tm.conv_imm_ds", q_conv_ds),
        ("tm.conv_dml_st", q_conv_dml),
        ("tm.conv_migrate_st", q_conv_migrate),
        ("tm.conv_paused_st", q_conv_paused),
    ] {
        sqlx::query("SELECT pgtrickle.create_stream_table($1, $2, NULL, 'IMMEDIATE')")
            .bind(name)
            .bind(q)
            .execute(&pool)
            .await
            .unwrap();
    }

    // 4a. Non-empty migrate_data => true conversion fails closed immediately.
    let migrate_err = sqlx::query(
        "SELECT create_hypertable('tm.conv_migrate_src', by_range('d', interval '30 days'), migrate_data => true)",
    )
    .execute(&pool)
    .await
    .expect_err("create_hypertable(migrate_data => true) on active IMMEDIATE ST must be rejected");
    assert!(
        migrate_err.to_string().contains("TimescaleDB hypertable"),
        "unexpected migrate_data rejection error: {migrate_err}"
    );
    let migrate_st_count: i64 = sqlx::query_scalar("SELECT count(*) FROM tm.conv_migrate_st")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(migrate_st_count, 2);

    // 4b. Paused IMMEDIATE ST allows create_hypertable(migrate_data => true),
    //     but resume/repair/reinit fail closed until switched off IMMEDIATE.
    sqlx::query("SELECT pgtrickle.pause_stream_table('tm.conv_paused_st')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "SELECT create_hypertable('tm.conv_paused_src', by_range('d', interval '30 days'), migrate_data => true)",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (label, sql) in [
        (
            "resume paused converted IMMEDIATE ST",
            "SELECT pgtrickle.resume_stream_table('tm.conv_paused_st')",
        ),
        (
            "repair paused converted IMMEDIATE ST",
            "SELECT pgtrickle.repair_stream_table('tm.conv_paused_st')",
        ),
    ] {
        let err = sqlx::query(sql)
            .execute(&pool)
            .await
            .expect_err(&format!("{label} must fail closed"));
        assert!(
            err.to_string().contains("TimescaleDB hypertable"),
            "{label} returned unexpected error: {err}"
        );
    }

    // 4c. Empty heap conversion while scheduler is paused: immediate DML & TRUNCATE fail closed.
    sqlx::query("ALTER SYSTEM SET pg_trickle.enabled = off")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pg_reload_conf()")
        .execute(&pool)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    sqlx::query("SELECT create_hypertable('tm.conv_dml_src', by_range('d', interval '30 days'))")
        .execute(&pool)
        .await
        .unwrap();
    let dml_err = sqlx::query("INSERT INTO tm.conv_dml_src VALUES (2, '2026-02-20', 99)")
        .execute(&pool)
        .await
        .expect_err("DML on converted hypertable with active IMMEDIATE ST must fail closed");
    assert!(
        dml_err.to_string().contains("TimescaleDB hypertable"),
        "unexpected DML containment error: {dml_err}"
    );
    let trunc_err = sqlx::query("TRUNCATE tm.conv_dml_src")
        .execute(&pool)
        .await
        .expect_err("TRUNCATE on converted hypertable with active IMMEDIATE ST must fail closed");
    assert!(
        trunc_err.to_string().contains("TimescaleDB hypertable"),
        "unexpected TRUNCATE containment error: {trunc_err}"
    );
    let dml_st_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM tm.conv_dml_st")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        dml_st_rows, 0,
        "rolled-back DML/TRUNCATE must not corrupt tm.conv_dml_st"
    );

    // 4d. Re-enable scheduler and convert tm.conv_imm_src (empty) to a hypertable!
    sqlx::query("ALTER SYSTEM SET pg_trickle.enabled = on")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pg_reload_conf()")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT create_hypertable('tm.conv_imm_src', by_range('d', interval '30 days'))")
        .execute(&pool)
        .await
        .unwrap();

    // Scheduler must automatically suspend tm.conv_imm_st, its downstream tm.conv_imm_ds,
    // and tm.conv_dml_st, and clean up stale IVM triggers on the converted hypertables!
    let suspend_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let suspended_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'tm' \
               AND pgt_name IN ('conv_imm_st', 'conv_imm_ds', 'conv_dml_st') \
               AND status = 'SUSPENDED' AND needs_reinit = TRUE",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let remaining_ivm_trigs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_trigger \
             WHERE tgrelid IN ('tm.conv_imm_src'::regclass, 'tm.conv_dml_src'::regclass) \
               AND tgname LIKE 'pgt_ivm_%' AND NOT tgisinternal",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if suspended_count == 3 && remaining_ivm_trigs == 0 {
            break;
        }
        let stream_states: String = sqlx::query_scalar(
            "SELECT COALESCE(string_agg(\
                 pgt_name::text || ':' || status::text || ':' || needs_reinit::text, ',' \
                 ORDER BY pgt_name::text), '') \
             FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'tm' AND pgt_name IN ('conv_imm_st','conv_imm_ds','conv_dml_st')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let source_state: String = sqlx::query_scalar(
            "SELECT c.relkind::text || ':' || (EXISTS (\
                 SELECT 1 FROM timescaledb_information.hypertables \
                 WHERE hypertable_schema = 'tm' AND hypertable_name = 'conv_imm_src'\
             ))::text FROM pg_class c WHERE c.oid = 'tm.conv_imm_src'::regclass",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            std::time::Instant::now() < suspend_deadline,
            "scheduler did not contain converted IMMEDIATE streams in time (suspended={suspended_count}, trigs={remaining_ivm_trigs}, streams={stream_states}, source={source_state})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    }

    // explain_refresh_mode must report the hypertable incompatibility.
    let explain_reason: Option<String> = sqlx::query_scalar(
        "SELECT downgrade_reason FROM pgtrickle.explain_refresh_mode('tm.conv_imm_st')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        explain_reason
            .as_deref()
            .is_some_and(|r| r.contains("TimescaleDB hypertable")),
        "unexpected explain_refresh_mode output: {explain_reason:?}"
    );

    // resume / repair / reinitialize / refresh must all fail closed while refresh_mode stays IMMEDIATE.
    for (label, sql) in [
        (
            "resume_stream_table while IMMEDIATE",
            "SELECT pgtrickle.resume_stream_table('tm.conv_imm_st')",
        ),
        (
            "repair_stream_table while IMMEDIATE",
            "SELECT pgtrickle.repair_stream_table('tm.conv_imm_st')",
        ),
        (
            "reinitialize_stream_table while IMMEDIATE",
            "SELECT pgtrickle.reinitialize_stream_table('tm.conv_imm_st')",
        ),
    ] {
        let err = sqlx::query(sql)
            .execute(&pool)
            .await
            .expect_err(&format!("{label} must fail closed"));
        assert!(
            err.to_string().contains("TimescaleDB hypertable"),
            "{label} returned unexpected error: {err}"
        );
    }
    let refresh_err = sqlx::query("SELECT pgtrickle.refresh_stream_table('tm.conv_imm_st')")
        .execute(&pool)
        .await
        .expect_err("refresh_stream_table on suspended converted IMMEDIATE ST must fail closed");
    let refresh_msg = refresh_err.to_string();
    assert!(
        refresh_msg.contains("TimescaleDB hypertable") || refresh_msg.contains("suspended"),
        "refresh_stream_table returned unexpected error: {refresh_msg}"
    );

    // Safe mode & recovery path: switch tm.conv_imm_st to DIFFERENTIAL and activate both
    // tm.conv_imm_st and its downstream tm.conv_imm_ds.
    sqlx::query(
        "SELECT pgtrickle.alter_stream_table('tm.conv_imm_st', refresh_mode => 'DIFFERENTIAL', schedule => '1s', status => 'ACTIVE')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("SELECT pgtrickle.resume_stream_table('tm.conv_imm_ds')")
        .execute(&pool)
        .await
        .unwrap();

    // Verify row CDC trigger installed on tm.conv_imm_src and mixed DML converges both STs!
    let has_row_cdc: bool = sqlx::query_scalar(
        "SELECT EXISTS( \
             SELECT 1 FROM pg_trigger \
             WHERE tgrelid = 'tm.conv_imm_src'::regclass \
               AND tgname LIKE 'pg_trickle_cdc_%' AND (tgtype & 1) = 1 AND NOT tgisinternal \
         )",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        has_row_cdc,
        "recovered tm.conv_imm_src must use row-level CDC triggers"
    );

    for stmt in [
        "INSERT INTO tm.conv_imm_src VALUES (1, '2026-01-15', 5), (2, '2026-02-15', 15), (3, '2026-04-15', 30)",
        "UPDATE tm.conv_imm_src SET v = 22 WHERE id = 2 AND d = '2026-02-15'",
        "DELETE FROM tm.conv_imm_src WHERE id = 1 AND d = '2026-01-15'",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }

    let recover_deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    for (st, cols, q) in [
        ("tm.conv_imm_st", "id, d, v", q_conv_imm),
        ("tm.conv_imm_ds", "d, total", q_conv_ds),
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
                std::time::Instant::now() < recover_deadline,
                "{st} did not converge after DIFFERENTIAL recovery (diff={diff})"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }

    // 5. Ordinary heap & native declarative partition IMMEDIATE controls remain ACTIVE and synced!
    for stmt in [
        "INSERT INTO tm.heap_ctrl VALUES (3, 300)",
        "UPDATE tm.heap_ctrl SET v = 250 WHERE id = 2",
        "INSERT INTO tm.part_ctrl VALUES (2, '2026-01-25', 75)",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }
    for (st, cols, q) in [
        ("tm.imm_ctrl", "id, v", q_ctrl),
        ("tm.imm_part_ctrl", "id, d, v", q_part_ctrl),
    ] {
        let (status, needs_reinit): (String, bool) = sqlx::query_as(
            "SELECT status, needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1",
        )
        .bind(st.strip_prefix("tm.").unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(status, "ACTIVE", "{st} control must remain ACTIVE");
        assert!(!needs_reinit, "{st} control must not require reinit");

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
        assert_eq!(diff, 0, "{st} control must match query synchronously");
    }
}
