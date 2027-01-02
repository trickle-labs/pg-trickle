//! E2E tests for `pgtrickle.drop_stream_table()`.
//!
//! Validates that dropping a ST cleans up the storage table, catalog entries,
//! dependencies, CDC triggers, and change tracking — while preserving
//! shared resources when other STs still depend on them.
//!
//! Prerequisites: `./tests/build_e2e_image.sh`

mod e2e;

use e2e::E2eDb;

// ── Basic Drop Cleanup ─────────────────────────────────────────────────

#[tokio::test]
async fn test_drop_removes_storage_table() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO dr_src VALUES (1, 'a')").await;

    db.create_st("dr_st", "SELECT id, val FROM dr_src", "1m", "FULL")
        .await;

    assert!(db.table_exists("public", "dr_st").await);

    db.drop_st("dr_st").await;

    // Storage table should be gone
    let result = db.try_execute("SELECT * FROM public.dr_st").await;
    assert!(result.is_err(), "Querying dropped ST storage should fail");
}

#[tokio::test]
async fn test_drop_removes_dml_guard_function_so_schema_can_be_dropped() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE SCHEMA dr_guard").await;
    db.execute("CREATE TABLE dr_guard.src (id INT PRIMARY KEY)")
        .await;
    db.create_st("dr_guard.st", "SELECT id FROM dr_guard.src", "1m", "FULL")
        .await;
    db.execute(
        "CREATE FUNCTION dr_guard._pgt_guard_legacy() RETURNS trigger \
         LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .await;

    let guards_before: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'dr_guard' \
               AND pg_catalog.starts_with(p.proname::text, '_pgt_guard_')",
        )
        .await;
    assert_eq!(guards_before, 2);

    db.drop_st("dr_guard.st").await;

    let guards_after: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'dr_guard' \
               AND pg_catalog.starts_with(p.proname::text, '_pgt_guard_')",
        )
        .await;
    assert_eq!(
        guards_after, 1,
        "only the registered guard should be removed"
    );
    db.execute("DROP FUNCTION dr_guard._pgt_guard_legacy()")
        .await;

    db.execute("DROP TABLE dr_guard.src").await;
    db.execute("DROP SCHEMA dr_guard").await;
}

#[tokio::test]
async fn test_drop_removes_catalog_entry() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_cat (id INT PRIMARY KEY)").await;
    db.execute("INSERT INTO dr_cat VALUES (1)").await;

    db.create_st("dr_cat_st", "SELECT id FROM dr_cat", "1m", "FULL")
        .await;

    let before: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'dr_cat_st'",
        )
        .await;
    assert_eq!(before, 1);

    db.drop_st("dr_cat_st").await;

    let after: i64 = db
        .query_scalar(
            "SELECT count(*) FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'dr_cat_st'",
        )
        .await;
    assert_eq!(after, 0, "Catalog entry should be removed");
}

#[tokio::test]
async fn test_drop_removes_dependencies() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_dep (id INT PRIMARY KEY)").await;
    db.execute("INSERT INTO dr_dep VALUES (1)").await;

    db.create_st("dr_dep_st", "SELECT id FROM dr_dep", "1m", "FULL")
        .await;

    let pgt_id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'dr_dep_st'")
        .await;

    let deps_before: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_dependencies WHERE pgt_id = {}",
            pgt_id
        ))
        .await;
    assert!(
        deps_before >= 1,
        "Should have dependency entries before drop"
    );

    db.drop_st("dr_dep_st").await;

    let deps_after: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_dependencies WHERE pgt_id = {}",
            pgt_id
        ))
        .await;
    assert_eq!(deps_after, 0, "Dependencies should be removed on drop");
}

#[tokio::test]
async fn test_drop_removes_cdc_trigger() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_trig (id INT PRIMARY KEY)")
        .await;
    db.execute("INSERT INTO dr_trig VALUES (1)").await;

    db.create_st("dr_trig_st", "SELECT id FROM dr_trig", "1m", "DIFFERENTIAL")
        .await;

    let source_oid = db.table_oid("dr_trig").await;
    let trigger_name = db.cdc_trigger_name(source_oid as i64).await;

    assert!(
        db.trigger_exists(&trigger_name, "dr_trig").await,
        "Trigger should exist before drop"
    );

    db.drop_st("dr_trig_st").await;

    assert!(
        !db.trigger_exists(&trigger_name, "dr_trig").await,
        "Trigger should be removed after dropping sole consumer"
    );
}

#[tokio::test]
async fn test_drop_preserves_trigger_for_other_st() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_shared (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO dr_shared VALUES (1, 'a'), (2, 'b')")
        .await;

    // Create two STs on the same source
    db.create_st(
        "st_shared_1",
        "SELECT id, val FROM dr_shared",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "st_shared_2",
        "SELECT id FROM dr_shared",
        "1m",
        "DIFFERENTIAL",
    )
    .await;

    let source_oid = db.table_oid("dr_shared").await;
    let trigger_name = db.cdc_trigger_name(source_oid as i64).await;

    // Drop one ST
    db.drop_st("st_shared_1").await;

    // Trigger should still exist for the other ST
    assert!(
        db.trigger_exists(&trigger_name, "dr_shared").await,
        "Trigger should be preserved when another ST still depends on the source"
    );

    // The other ST should still work
    let count = db.count("public.st_shared_2").await;
    assert_eq!(count, 2);
}

#[tokio::test]
async fn test_drop_removes_change_tracking() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_ct (id INT PRIMARY KEY)").await;
    db.execute("INSERT INTO dr_ct VALUES (1)").await;

    db.create_st("dr_ct_st", "SELECT id FROM dr_ct", "1m", "DIFFERENTIAL")
        .await;

    let source_oid = db.table_oid("dr_ct").await;

    let ct_before: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_change_tracking WHERE source_relid = {}::oid",
            source_oid
        ))
        .await;
    assert!(ct_before >= 1, "Change tracking should exist before drop");

    db.drop_st("dr_ct_st").await;

    let ct_after: i64 = db
        .query_scalar(&format!(
            "SELECT count(*) FROM pgtrickle.pgt_change_tracking WHERE source_relid = {}::oid",
            source_oid
        ))
        .await;
    assert_eq!(
        ct_after, 0,
        "Change tracking should be removed for sole consumer"
    );
}

// ── Error Cases ────────────────────────────────────────────────────────

#[tokio::test]
async fn test_drop_nonexistent_fails() {
    let db = E2eDb::new().await.with_extension().await;

    let result = db
        .try_execute("SELECT pgtrickle.drop_stream_table('no_such_st')")
        .await;
    assert!(result.is_err(), "Dropping a nonexistent ST should fail");
}

// ── Source Table Preservation ──────────────────────────────────────────

#[tokio::test]
async fn test_drop_preserves_source_table() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute("CREATE TABLE dr_preserved (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO dr_preserved VALUES (1, 'keep_me')")
        .await;

    db.create_st(
        "st_to_drop",
        "SELECT id, val FROM dr_preserved",
        "1m",
        "FULL",
    )
    .await;

    db.drop_st("st_to_drop").await;

    // Source table should be untouched
    let count = db.count("public.dr_preserved").await;
    assert_eq!(count, 1, "Source table should still have its data");

    let val: String = db
        .query_scalar("SELECT val FROM public.dr_preserved WHERE id = 1")
        .await;
    assert_eq!(val, "keep_me");
}

#[tokio::test]
async fn test_guard_cleanup_preserves_unrelated_function() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE trr_src(k int PRIMARY KEY,v int)")
        .await;
    db.execute("INSERT INTO trr_src VALUES(1,4)").await;
    db.execute("CREATE FUNCTION public._pgt_guard_payment_report() RETURNS integer LANGUAGE sql AS 'select 123'").await;
    let witness = "SELECT 'public._pgt_guard_payment_report()'::regprocedure::oid::text || ':' || pg_get_functiondef('public._pgt_guard_payment_report()'::regprocedure) || ':' || public._pgt_guard_payment_report()";
    let before = db.query_scalar::<String>(witness).await;
    db.create_st(
        "cleanprobe",
        "SELECT k,v FROM trr_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "SELECT pgtrickle.alter_stream_table('cleanprobe',query=>'SELECT k,v+1 AS v FROM trr_src')",
    )
    .await;
    assert_eq!(db.query_scalar::<String>(witness).await, before);
    db.execute("SELECT pgtrickle.repair_stream_table('cleanprobe')")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('cleanprobe')")
        .await;
    assert_eq!(db.query_scalar::<String>(witness).await, before);
    db.drop_st("cleanprobe").await;
    assert_eq!(db.query_scalar::<String>(witness).await, before);
}

#[tokio::test]
async fn test_guard_cleanup_preserves_replaced_body() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE replacement_src(id int primary key)")
        .await;
    db.create_st(
        "replacement_st",
        "SELECT id FROM replacement_src",
        "1m",
        "FULL",
    )
    .await;
    let oid=db.query_scalar::<i64>("SELECT tgfoid::bigint FROM pg_trigger WHERE tgrelid='replacement_st'::regclass AND tgname='pgt_dml_guard'").await;
    let function = db
        .query_scalar::<String>(&format!("SELECT {oid}::regprocedure::text"))
        .await;
    db.execute(&format!("CREATE OR REPLACE FUNCTION {function} RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owner replacement'; END $$")).await;
    db.drop_st("replacement_st").await;
    assert!(db.query_scalar::<bool>(&format!("SELECT EXISTS(SELECT FROM pg_proc WHERE oid={oid} AND prosrc LIKE '%owner replacement%')")).await);
}

#[tokio::test]
async fn test_guard_cleanup_preserves_new_generation() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE gen_src(id int primary key)").await;
    db.create_st("gen_st", "SELECT id FROM gen_src", "1m", "FULL")
        .await;
    let oid=db.query_scalar::<i64>("SELECT tgfoid::bigint FROM pg_trigger WHERE tgrelid='gen_st'::regclass AND tgname='pgt_dml_guard'").await;
    let query = format!("SELECT pg_get_functiondef({oid}::oid)");
    let original = db.query_scalar::<String>(&query).await;
    db.execute(&original).await;
    db.drop_st("gen_st").await;
    assert_eq!(db.query_scalar::<String>(&query).await, original);
}

#[tokio::test]
async fn test_drop_waits_for_share_update_exclusive_and_succeeds() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE dr_lock_src (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO dr_lock_src SELECT g, g FROM generate_series(1, 20) g")
        .await;
    db.create_st(
        "dr_lock_st",
        "SELECT id, v FROM dr_lock_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    let guard_oid: i64 = db
        .query_scalar(
            "SELECT tgfoid::bigint FROM pg_trigger \
             WHERE tgrelid = 'public.dr_lock_st'::regclass AND tgname = 'pgt_dml_guard'",
        )
        .await;

    let mut locker = db.pool.begin().await.expect("begin lock tx");
    sqlx::query("LOCK TABLE public.dr_lock_st IN SHARE UPDATE EXCLUSIVE MODE")
        .execute(&mut *locker)
        .await
        .expect("acquire share update exclusive lock");

    // With a short lock_timeout, fail with lock_not_available (55P03) rather
    // than InternalError("cannot lock guard storage ...").
    let mut timeout_tx = db.pool.begin().await.expect("begin timeout tx");
    sqlx::query("SET LOCAL lock_timeout = '50ms'")
        .execute(&mut *timeout_tx)
        .await
        .expect("set lock_timeout");
    let timeout_err = sqlx::query("SELECT pgtrickle.drop_stream_table('public.dr_lock_st')")
        .execute(&mut *timeout_tx)
        .await
        .expect_err("drop should fail on lock_timeout while lock held");
    let err_msg = timeout_err.to_string();
    assert!(
        !err_msg.contains("cannot lock guard storage"),
        "must not raise internal guard lock error: {err_msg}"
    );
    assert!(
        err_msg.contains("lock timeout") || err_msg.contains("55P03"),
        "expected PostgreSQL lock timeout, got: {err_msg}"
    );
    timeout_tx.rollback().await.expect("rollback timeout tx");

    let releaser = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        locker.commit().await.expect("release lock tx");
    });

    db.drop_st("public.dr_lock_st").await;
    releaser.await.expect("lock releaser task");

    assert!(!db.table_exists("public", "dr_lock_st").await);
    let guard_exists: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM pg_proc WHERE oid = {guard_oid}::oid)"
        ))
        .await;
    assert!(!guard_exists, "verified DML guard should be dropped");
}

#[tokio::test]
async fn test_create_or_replace_waits_for_share_update_exclusive_and_succeeds() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE cor_lock_src (id INT PRIMARY KEY, v INT)")
        .await;
    db.execute("INSERT INTO cor_lock_src VALUES (1, 10), (2, 20)")
        .await;
    db.create_st(
        "cor_lock_st",
        "SELECT id, v FROM cor_lock_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;

    let mut locker = db.pool.begin().await.expect("begin lock tx");
    sqlx::query("LOCK TABLE public.cor_lock_st IN SHARE UPDATE EXCLUSIVE MODE")
        .execute(&mut *locker)
        .await
        .expect("acquire share update exclusive lock");

    let releaser = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        locker.commit().await.expect("release lock tx");
    });

    db.execute(
        "SELECT pgtrickle.create_or_replace_stream_table(\
             name => 'public.cor_lock_st',\
             query => 'SELECT id, v * 2 AS v2 FROM cor_lock_src',\
             schedule => '1h',\
             refresh_mode => 'DIFFERENTIAL')",
    )
    .await;
    releaser.await.expect("lock releaser task");

    let sum: i64 = db
        .query_scalar("SELECT COALESCE(SUM(v2), 0)::bigint FROM public.cor_lock_st")
        .await;
    assert_eq!(sum, 60);
}
