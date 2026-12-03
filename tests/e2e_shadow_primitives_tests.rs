//! PostgreSQL 18.7 primitive proofs for the availability-preserving shadow FULL
//! protocol. This suite deliberately does not exercise or enable a production
//! shadow refresh path.

mod e2e;

use e2e::E2eDb;
#[cfg(feature = "phase0-test-hooks")]
use e2e::IsolationLevel;
use sqlx::{Acquire, AssertSqlSafe};
use std::time::Duration;
use tokio::sync::oneshot;

const HANDOFF_BOUND: Duration = Duration::from_secs(10);
const LOCK_BOUND: Duration = Duration::from_secs(15);

#[derive(Debug)]
struct ExportedSnapshot {
    snapshot: String,
    wal_boundary: String,
    helper_pid: i32,
}

async fn assert_postgres_18_7(db: &E2eDb) {
    let version: i32 = db
        .query_scalar("SELECT current_setting('server_version_num')::int")
        .await;
    assert_eq!(
        version, 180007,
        "Phase 0 evidence is qualified only on the pinned PostgreSQL 18.7 image"
    );
}

async fn wait_for_backend(db: &E2eDb, application_name: &str) -> i32 {
    let condition = format!(
        "SELECT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_stat_activity
            WHERE datname = current_database()
              AND application_name = '{application_name}'
              AND pid <> pg_catalog.pg_backend_pid()
         )"
    );
    assert!(
        tokio::time::timeout(
            LOCK_BOUND,
            db.wait_for_condition(
                "Phase 0 backend registration",
                &condition,
                LOCK_BOUND,
                Duration::from_millis(10),
            ),
        )
        .await
        .expect("backend registration timed out"),
        "backend {application_name} did not register"
    );
    db.query_scalar(&format!(
        "SELECT pid
           FROM pg_catalog.pg_stat_activity
          WHERE datname = current_database()
            AND application_name = '{application_name}'
          ORDER BY backend_start DESC
          LIMIT 1"
    ))
    .await
}

async fn wait_for_relation_waiter(db: &E2eDb, waiter_pid: i32, blocker_pid: i32, relation: &str) {
    let condition = format!(
        "SELECT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_locks l
            WHERE l.pid = {waiter_pid}
              AND l.relation = '{relation}'::regclass
              AND NOT l.granted
              AND {blocker_pid} = ANY(pg_catalog.pg_blocking_pids(l.pid))
         )"
    );
    assert!(
        tokio::time::timeout(
            LOCK_BOUND,
            db.wait_for_condition(
                "Phase 0 relation lock wait",
                &condition,
                LOCK_BOUND,
                Duration::from_millis(10),
            ),
        )
        .await
        .expect("relation lock wait timed out"),
        "backend {waiter_pid} never waited behind {blocker_pid} on {relation}"
    );
}

async fn wait_for_relation_oid_waiter(
    db: &E2eDb,
    waiter_pid: i32,
    blocker_pid: i32,
    relation_oid: i32,
) {
    let condition = format!(
        "SELECT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_locks l
            WHERE l.pid = {waiter_pid}
              AND l.relation = {relation_oid}::oid
              AND NOT l.granted
              AND {blocker_pid} = ANY(pg_catalog.pg_blocking_pids(l.pid))
         )"
    );
    assert!(
        tokio::time::timeout(
            LOCK_BOUND,
            db.wait_for_condition(
                "Phase 0 relation OID lock wait",
                &condition,
                LOCK_BOUND,
                Duration::from_millis(10),
            ),
        )
        .await
        .expect("relation OID lock wait timed out"),
        "backend {waiter_pid} never waited behind {blocker_pid} on relation OID {relation_oid}"
    );
}

async fn wait_for_advisory_waiters(
    db: &E2eDb,
    blocker_pid: i32,
    application_prefix: &str,
    expected: i64,
) {
    let condition = format!(
        "SELECT count(*) = {expected}
           FROM pg_catalog.pg_stat_activity a
          WHERE a.datname = current_database()
            AND a.application_name LIKE '{application_prefix}%'
            AND a.wait_event_type = 'Lock'
            AND {blocker_pid} = ANY(pg_catalog.pg_blocking_pids(a.pid))"
    );
    assert!(
        tokio::time::timeout(
            LOCK_BOUND,
            db.wait_for_condition(
                "Phase 0 advisory lock waiters",
                &condition,
                LOCK_BOUND,
                Duration::from_millis(10),
            ),
        )
        .await
        .expect("advisory lock wait timed out"),
        "expected {expected} retention operations to wait behind {blocker_pid}"
    );
}

async fn try_nowait_lock(db: &E2eDb, relation_sql: &str) -> Result<(), sqlx::Error> {
    let mut transaction = db.pool.begin().await.expect("begin NOWAIT lock probe");
    let result = sqlx::query(AssertSqlSafe(format!(
        "LOCK TABLE {relation_sql} IN ACCESS EXCLUSIVE MODE NOWAIT"
    )))
    .execute(&mut *transaction)
    .await;
    match result {
        Ok(_) => {
            transaction
                .commit()
                .await
                .expect("commit successful NOWAIT lock");
            Ok(())
        }
        Err(error) => {
            transaction
                .rollback()
                .await
                .expect("roll back failed NOWAIT lock");
            Err(error)
        }
    }
}

async fn create_cutover_fixture(db: &E2eDb, suffix: &str) {
    let create_live =
        format!("CREATE TABLE po4_{suffix}_live(id integer PRIMARY KEY, payload text NOT NULL)");
    let create_shadow =
        format!("CREATE TABLE po4_{suffix}_shadow(id integer PRIMARY KEY, payload text NOT NULL)");
    let insert_live = format!("INSERT INTO po4_{suffix}_live VALUES (1, 'old')");
    let insert_shadow = format!("INSERT INTO po4_{suffix}_shadow VALUES (1, 'new')");
    db.execute_seq(&[&create_live, &create_shadow, &insert_live, &insert_shadow])
        .await;
}

#[cfg(feature = "phase0-test-hooks")]
async fn create_phase0_bgw_fixture(db: &E2eDb) {
    db.execute_seq(&[
        "CREATE TABLE phase0_bgw_source(id integer PRIMARY KEY, payload text NOT NULL)",
        "CREATE TABLE phase0_bgw_changes(source_id integer NOT NULL, lsn pg_lsn NOT NULL)",
        "CREATE TABLE phase0_bgw_pin(pin_frontier pg_lsn NOT NULL)",
        "CREATE FUNCTION phase0_bgw_capture() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
           INSERT INTO phase0_bgw_changes
           VALUES (NEW.id, pg_current_wal_insert_lsn());
           RETURN NEW;
         END
         $$",
        "CREATE TRIGGER phase0_bgw_capture
         AFTER INSERT ON phase0_bgw_source
         FOR EACH ROW EXECUTE FUNCTION phase0_bgw_capture()",
        "INSERT INTO phase0_bgw_source VALUES (1, 'initial')",
    ])
    .await;
}

#[cfg(feature = "phase0-test-hooks")]
async fn phase0_bgw_status(db: &E2eDb) -> serde_json::Value {
    db.query_scalar("SELECT pgtrickle._phase0_bgw_status()")
        .await
}

#[cfg(feature = "phase0-test-hooks")]
async fn wait_for_phase0_bgw_phase(db: &E2eDb, phase: &str) {
    let reached = db
        .wait_for_condition(
            "Phase 0 BGW handshake phase",
            &format!("SELECT pgtrickle._phase0_bgw_status()->>'phase' = '{phase}'"),
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await;
    if !reached && db.isolation_level() != IsolationLevel::SharedDatabase {
        let output = tokio::process::Command::new("docker")
            .args(["logs", "--tail", "120", db.container_id()])
            .output()
            .await
            .expect("read Phase 0 BGW PostgreSQL logs");
        eprintln!(
            "PHASE0_BGW_LOGS\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert!(
        reached,
        "Phase 0 BGW prototype did not reach {phase}: {}",
        phase0_bgw_status(db).await
    );
}

#[tokio::test]
async fn test_po1_snapshot_export_handoff_blocks_ddl_and_preserves_frontier() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po1_source(id integer PRIMARY KEY, payload integer NOT NULL)",
        "CREATE TABLE po1_changes(
           source_id integer NOT NULL,
           lsn pg_lsn NOT NULL,
           action text NOT NULL
         )",
        "CREATE TABLE po1_pin(pin_frontier pg_lsn NOT NULL)",
        "CREATE FUNCTION po1_capture_change() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
           INSERT INTO po1_changes
           VALUES (NEW.id, pg_catalog.pg_current_wal_insert_lsn(), 'I');
           RETURN NEW;
         END
         $$",
        "CREATE TRIGGER po1_capture_change
         AFTER INSERT ON po1_source
         FOR EACH ROW EXECUTE FUNCTION po1_capture_change()",
        "INSERT INTO po1_source VALUES (1, 10)",
    ])
    .await;

    let pool = db.pool.clone();
    let (discovered_tx, discovered_rx) = oneshot::channel();
    let (fence_continue_tx, fence_continue_rx) = oneshot::channel();
    let (exported_tx, exported_rx) = oneshot::channel();
    let (imported_tx, imported_rx) = oneshot::channel();
    let (pin_committed_tx, pin_committed_rx) = oneshot::channel();
    let helper = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire helper connection");
        sqlx::query("SET application_name = 'po1_helper'")
            .execute(&mut *connection)
            .await
            .expect("name helper connection");
        let mut helper = connection.begin().await.expect("begin helper");
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *helper)
            .await
            .expect("set helper isolation");
        let _: (i32, i32) = sqlx::query_as(
            "SELECT 'po1_source'::regclass::oid::int,
                    'po1_changes'::regclass::oid::int",
        )
        .fetch_one(&mut *helper)
        .await
        .expect("discover source and buffer before fencing");
        discovered_tx.send(()).expect("publish source discovery");
        tokio::time::timeout(HANDOFF_BOUND, fence_continue_rx)
            .await
            .expect("Helper bounded pre-fence continuation wait expired")
            .expect("pre-fence writer coordinator disappeared");
        sqlx::query("SELECT pg_catalog.pg_advisory_xact_lock(190001, 4242)")
            .execute(&mut *helper)
            .await
            .expect("lock retention namespace");
        sqlx::query("LOCK TABLE po1_source, po1_changes IN SHARE MODE")
            .execute(&mut *helper)
            .await
            .expect("fence source and buffer");
        let (snapshot, wal_boundary, xid, helper_pid): (String, String, Option<String>, i32) =
            sqlx::query_as(
                "SELECT pg_catalog.pg_export_snapshot(),
                    pg_catalog.pg_current_wal_insert_lsn()::text,
                    pg_catalog.pg_current_xact_id_if_assigned()::text,
                    pg_catalog.pg_backend_pid()",
            )
            .fetch_one(&mut *helper)
            .await
            .expect("export post-lock snapshot");
        assert_eq!(xid, None, "snapshot export must precede XID assignment");
        exported_tx
            .send(ExportedSnapshot {
                snapshot,
                wal_boundary: wal_boundary.clone(),
                helper_pid,
            })
            .expect("publish exported snapshot");
        tokio::time::timeout(HANDOFF_BOUND, imported_rx)
            .await
            .expect("Helper bounded wait for Imported expired")
            .expect("Builder disappeared before Imported");
        sqlx::query("INSERT INTO po1_pin SELECT $1::pg_lsn")
            .bind(&wal_boundary)
            .execute(&mut *helper)
            .await
            .expect("install WAL-logged pin");
        helper.commit().await.expect("commit helper pin");
        pin_committed_tx.send(()).expect("publish PinCommitted");
    });

    tokio::time::timeout(HANDOFF_BOUND, discovered_rx)
        .await
        .expect("Helper did not finish discovery")
        .expect("Helper disappeared during discovery");
    db.execute("INSERT INTO po1_source VALUES (2, 20)").await;
    fence_continue_tx
        .send(())
        .expect("allow Helper to acquire post-discovery fence");

    let exported = tokio::time::timeout(HANDOFF_BOUND, exported_rx)
        .await
        .expect("Builder bounded wait for Exported expired")
        .expect("Helper disappeared before Exported");

    let (writer_pid_tx, writer_pid_rx) = oneshot::channel();
    let writer_pool = db.pool.clone();
    let writer = tokio::spawn(async move {
        let mut writer = writer_pool.acquire().await.expect("acquire writer");
        sqlx::query("SET application_name = 'po1_writer'")
            .execute(&mut *writer)
            .await
            .expect("name writer");
        let pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
            .fetch_one(&mut *writer)
            .await
            .expect("read writer PID");
        writer_pid_tx.send(pid).expect("publish writer PID");
        sqlx::query("INSERT INTO po1_source VALUES (3, 30)")
            .execute(&mut *writer)
            .await
            .expect("post-fence writer commit");
    });
    let writer_pid = writer_pid_rx.await.expect("writer PID");
    wait_for_relation_waiter(&db, writer_pid, exported.helper_pid, "po1_source").await;

    let (builder_pid_tx, builder_pid_rx) = oneshot::channel();
    let (scan_tx, scan_rx) = oneshot::channel();
    let (release_builder_tx, release_builder_rx) = oneshot::channel();
    let builder_pool = db.pool.clone();
    let imported_snapshot = exported.snapshot.clone();
    let builder = tokio::spawn(async move {
        let mut connection = builder_pool
            .acquire()
            .await
            .expect("acquire builder connection");
        sqlx::query("SET application_name = 'po1_builder'")
            .execute(&mut *connection)
            .await
            .expect("name builder");
        let mut builder = connection
            .begin()
            .await
            .expect("begin imported snapshot transaction");
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *builder)
            .await
            .expect("set builder isolation");
        sqlx::query(AssertSqlSafe(format!(
            "SET TRANSACTION SNAPSHOT '{imported_snapshot}'"
        )))
        .execute(&mut *builder)
        .await
        .expect("import snapshot");
        sqlx::query("LOCK TABLE po1_source, po1_changes IN ACCESS SHARE MODE")
            .execute(&mut *builder)
            .await
            .expect("protect snapshot handoff");
        let pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
            .fetch_one(&mut *builder)
            .await
            .expect("read builder PID");
        imported_tx.send(()).expect("publish Imported");
        builder_pid_tx.send(pid).expect("publish builder PID");
        tokio::time::timeout(HANDOFF_BOUND, pin_committed_rx)
            .await
            .expect("Builder bounded wait for PinCommitted expired")
            .expect("Helper disappeared before PinCommitted");
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM po1_source")
            .fetch_one(&mut *builder)
            .await
            .expect("scan source under imported snapshot");
        scan_tx.send(rows).expect("publish imported scan result");
        tokio::time::timeout(HANDOFF_BOUND, release_builder_rx)
            .await
            .expect("Builder bounded test-release wait expired")
            .expect("test dropped builder release");
        builder
            .commit()
            .await
            .expect("release builder AccessShareLock");
    });

    let builder_pid = tokio::time::timeout(HANDOFF_BOUND, builder_pid_rx)
        .await
        .expect("builder did not import in time")
        .expect("builder disappeared before Imported");

    let mut ddl_tasks = Vec::new();
    for (application_name, sql) in [
        ("po1_truncate", "TRUNCATE po1_source"),
        (
            "po1_rewrite",
            "ALTER TABLE po1_source ALTER COLUMN payload TYPE text USING payload::text",
        ),
    ] {
        let pool = db.pool.clone();
        let task = tokio::spawn(async move {
            let mut ddl = pool.acquire().await.expect("acquire DDL connection");
            sqlx::query(AssertSqlSafe(format!(
                "SET application_name = '{application_name}'"
            )))
            .execute(&mut *ddl)
            .await
            .expect("name DDL connection");
            sqlx::query(AssertSqlSafe(sql.to_owned()))
                .execute(&mut *ddl)
                .await
                .expect("execute concurrent DDL");
        });
        ddl_tasks.push(task);
        let ddl_pid = wait_for_backend(&db, application_name).await;
        wait_for_relation_waiter(&db, ddl_pid, builder_pid, "po1_source").await;
    }

    assert_eq!(
        tokio::time::timeout(HANDOFF_BOUND, scan_rx)
            .await
            .expect("Builder scan timed out")
            .expect("Builder did not publish scan"),
        2,
        "imported snapshot must include the pre-fence writer and exclude the post-fence writer"
    );
    tokio::time::timeout(HANDOFF_BOUND, writer)
        .await
        .expect("post-fence writer remained blocked")
        .expect("post-fence writer panicked");
    release_builder_tx
        .send(())
        .expect("release builder transaction");
    tokio::time::timeout(HANDOFF_BOUND, helper)
        .await
        .expect("Helper did not finish")
        .expect("Helper panicked");
    tokio::time::timeout(HANDOFF_BOUND, builder)
        .await
        .expect("Builder did not finish")
        .expect("Builder panicked");
    for ddl in ddl_tasks {
        tokio::time::timeout(HANDOFF_BOUND, ddl)
            .await
            .expect("concurrent DDL did not finish after handoff")
            .expect("concurrent DDL panicked");
    }

    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT bool_and(lsn > '{}'::pg_lsn)
               FROM po1_changes
              WHERE source_id = 3",
            exported.wal_boundary
        ))
        .await,
        "every post-fence CDC row must have lsn strictly after L0"
    );
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT bool_and(lsn <= '{}'::pg_lsn)
               FROM po1_changes
              WHERE source_id IN (1, 2)",
            exported.wal_boundary
        ))
        .await,
        "every pre-fence committed CDC row must be at or before L0"
    );
    assert_eq!(db.count("po1_pin").await, 1);
    assert_eq!(
        db.query_scalar::<String>(
            "SELECT pg_catalog.format_type(atttypid, atttypmod)
               FROM pg_catalog.pg_attribute
              WHERE attrelid = 'po1_source'::regclass
                AND attname = 'payload'",
        )
        .await,
        "text"
    );
}

#[tokio::test]
async fn test_po1_repeatable_read_discovery_negative_control_misses_pre_fence_writer() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po1_rr_source(id integer PRIMARY KEY)",
        "INSERT INTO po1_rr_source VALUES (1)",
    ])
    .await;

    let mut rr_helper = db.pool.begin().await.expect("begin RR helper control");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *rr_helper)
        .await
        .expect("set RR helper control isolation");
    let _: i32 = sqlx::query_scalar("SELECT 'po1_rr_source'::regclass::oid::int")
        .fetch_one(&mut *rr_helper)
        .await
        .expect("freeze RR helper discovery snapshot");
    db.execute("INSERT INTO po1_rr_source VALUES (2)").await;
    sqlx::query("LOCK TABLE po1_rr_source IN SHARE MODE")
        .execute(&mut *rr_helper)
        .await
        .expect("fence RR helper control");
    let snapshot: String = sqlx::query_scalar("SELECT pg_export_snapshot()")
        .fetch_one(&mut *rr_helper)
        .await
        .expect("export stale RR snapshot");

    let mut builder = db.pool.begin().await.expect("begin RR control importer");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *builder)
        .await
        .expect("set RR control importer isolation");
    sqlx::query(AssertSqlSafe(format!(
        "SET TRANSACTION SNAPSHOT '{snapshot}'"
    )))
    .execute(&mut *builder)
    .await
    .expect("import stale RR snapshot");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM po1_rr_source")
        .fetch_one(&mut *builder)
        .await
        .expect("read stale RR snapshot");
    assert_eq!(
        count, 1,
        "negative control proves pre-lock discovery must not freeze the Helper snapshot"
    );
    builder.commit().await.expect("commit RR control importer");
    rr_helper
        .rollback()
        .await
        .expect("release RR helper control");
}

#[tokio::test]
async fn test_po1_imported_builder_aborts_when_helper_dies_before_pin_commit() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po1_failure_source(id integer PRIMARY KEY)",
        "CREATE TABLE po1_failure_pin(pin_frontier pg_lsn)",
        "INSERT INTO po1_failure_source VALUES (1)",
    ])
    .await;

    let mut termination_blocker = db
        .pool
        .acquire()
        .await
        .expect("acquire termination blocker");
    sqlx::query("SELECT pg_advisory_lock(190002, 1)")
        .execute(&mut *termination_blocker)
        .await
        .expect("hold helper termination gate");
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *termination_blocker)
        .await
        .expect("read termination blocker PID");

    let pool = db.pool.clone();
    let (exported_tx, exported_rx) = oneshot::channel();
    let (imported_tx, imported_rx) = oneshot::channel();
    let (pin_inserted_tx, pin_inserted_rx) = oneshot::channel();
    let (pin_committed_tx, pin_committed_rx) = oneshot::channel::<()>();
    let helper = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire failing helper");
        sqlx::query("SET application_name = 'po1_terminated_helper'")
            .execute(&mut *connection)
            .await
            .expect("name terminated helper");
        let mut helper = connection.begin().await.expect("begin failing helper");
        let helper_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *helper)
            .await
            .expect("read failing helper PID");
        sqlx::query("LOCK TABLE po1_failure_source IN SHARE MODE")
            .execute(&mut *helper)
            .await
            .expect("fence failure source");
        let snapshot: String = sqlx::query_scalar("SELECT pg_catalog.pg_export_snapshot()")
            .fetch_one(&mut *helper)
            .await
            .expect("export failure snapshot");
        exported_tx
            .send((snapshot, helper_pid))
            .expect("publish failure snapshot");
        tokio::time::timeout(HANDOFF_BOUND, imported_rx)
            .await
            .expect("failing Helper bounded wait expired")
            .expect("Builder disappeared before Imported");
        sqlx::query(
            "INSERT INTO po1_failure_pin
             VALUES (pg_current_wal_insert_lsn())",
        )
        .execute(&mut *helper)
        .await
        .expect("insert uncommitted failure pin");
        pin_inserted_tx
            .send(())
            .expect("publish uncommitted failure pin");
        let blocked = sqlx::query("SELECT pg_advisory_lock(190002, 1)")
            .execute(&mut *helper)
            .await;
        drop(pin_committed_tx);
        blocked
    });
    let (snapshot, helper_pid) = tokio::time::timeout(HANDOFF_BOUND, exported_rx)
        .await
        .expect("Builder did not receive failure snapshot")
        .expect("failing Helper disappeared");

    let pool = db.pool.clone();
    let builder = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire failure builder");
        let mut builder = connection.begin().await.expect("begin failure builder");
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *builder)
            .await
            .expect("set failure builder isolation");
        sqlx::query(AssertSqlSafe(format!(
            "SET TRANSACTION SNAPSHOT '{snapshot}'"
        )))
        .execute(&mut *builder)
        .await
        .expect("import failure snapshot");
        sqlx::query("LOCK TABLE po1_failure_source IN ACCESS SHARE MODE")
            .execute(&mut *builder)
            .await
            .expect("protect failure source");
        imported_tx.send(()).expect("publish failure Imported");
        let pin = tokio::time::timeout(HANDOFF_BOUND, pin_committed_rx).await;
        assert!(
            matches!(pin, Ok(Err(_))),
            "Builder must observe loss of Helper without PinCommitted"
        );
        builder
            .rollback()
            .await
            .expect("abort Builder after helper loss");
    });

    tokio::time::timeout(HANDOFF_BOUND, pin_inserted_rx)
        .await
        .expect("Helper did not insert the uncommitted pin")
        .expect("Helper disappeared before inserting the pin");
    assert!(
        db.wait_for_condition(
            "terminated Helper waits on deterministic advisory gate",
            &format!(
                "SELECT EXISTS (
                   SELECT 1
                     FROM pg_stat_activity
                    WHERE pid = {helper_pid}
                      AND wait_event_type = 'Lock'
                      AND {blocker_pid} = ANY(pg_blocking_pids(pid))
                 )"
            ),
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await
    );
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(helper_pid)
        .fetch_one(&db.pool)
        .await
        .expect("terminate Helper backend");
    assert!(terminated);
    let helper_result = tokio::time::timeout(HANDOFF_BOUND, helper)
        .await
        .expect("failing Helper did not exit")
        .expect("failing Helper task panicked");
    assert!(
        helper_result.is_err(),
        "terminated Helper must not report a committed pin acknowledgement"
    );
    tokio::time::timeout(HANDOFF_BOUND, builder)
        .await
        .expect("failure Builder did not abort")
        .expect("failure Builder panicked");
    assert_eq!(db.count("po1_failure_pin").await, 0);
    let lock_probe = try_nowait_lock(&db, "po1_failure_source").await;
    assert!(
        lock_probe.is_ok(),
        "terminated Helper must release all source locks: {lock_probe:?}"
    );
    sqlx::query("SELECT pg_advisory_unlock(190002, 1)")
        .execute(&mut *termination_blocker)
        .await
        .expect("release termination blocker");
}

#[tokio::test]
async fn test_po1_prepared_transaction_blocks_snapshot_fence_until_resolution() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute("CREATE TABLE po1_2pc_source(id integer PRIMARY KEY, payload text NOT NULL)")
        .await;
    let mut prepared = db.pool.acquire().await.expect("acquire prepared writer");
    sqlx::query("BEGIN")
        .execute(&mut *prepared)
        .await
        .expect("begin prepared writer");
    sqlx::query("INSERT INTO po1_2pc_source VALUES (1, 'prepared')")
        .execute(&mut *prepared)
        .await
        .expect("write prepared row");
    sqlx::query("PREPARE TRANSACTION 'po1_phase0_writer'")
        .execute(&mut *prepared)
        .await
        .expect("prepare transaction");
    drop(prepared);

    let pool = db.pool.clone();
    let (helper_pid_tx, helper_pid_rx) = oneshot::channel();
    let (snapshot_tx, snapshot_rx) = oneshot::channel();
    let (imported_tx, imported_rx) = oneshot::channel();
    let helper = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire 2PC helper");
        sqlx::query("SET application_name = 'po1_2pc_helper'")
            .execute(&mut *connection)
            .await
            .expect("name 2PC helper");
        let pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read 2PC helper PID");
        helper_pid_tx.send(pid).expect("publish 2PC helper PID");
        let mut helper = connection.begin().await.expect("begin 2PC helper");
        sqlx::query("LOCK TABLE po1_2pc_source IN SHARE MODE")
            .execute(&mut *helper)
            .await
            .expect("fence after prepared transaction resolves");
        let snapshot: String = sqlx::query_scalar("SELECT pg_catalog.pg_export_snapshot()")
            .fetch_one(&mut *helper)
            .await
            .expect("export snapshot after COMMIT PREPARED");
        snapshot_tx
            .send(snapshot)
            .expect("publish post-2PC snapshot");
        tokio::time::timeout(HANDOFF_BOUND, imported_rx)
            .await
            .expect("2PC Helper bounded wait expired")
            .expect("2PC Builder disappeared");
        helper.commit().await.expect("commit 2PC helper");
    });

    let helper_pid = helper_pid_rx.await.expect("2PC helper PID");
    assert!(
        db.wait_for_condition(
            "prepared transaction blocks SHARE fence",
            &format!(
                "SELECT EXISTS (
                   SELECT 1 FROM pg_catalog.pg_locks
                    WHERE pid = {helper_pid}
                      AND relation = 'po1_2pc_source'::regclass
                      AND mode = 'ShareLock'
                      AND NOT granted
                 )"
            ),
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await,
        "SHARE fence must wait for the prepared writer"
    );
    assert!(
        db.query_scalar::<bool>(
            "SELECT EXISTS (
               SELECT 1 FROM pg_catalog.pg_prepared_xacts
                WHERE gid = 'po1_phase0_writer'
             )",
        )
        .await
    );
    db.execute("COMMIT PREPARED 'po1_phase0_writer'").await;

    let snapshot = tokio::time::timeout(HANDOFF_BOUND, snapshot_rx)
        .await
        .expect("2PC snapshot export timed out")
        .expect("2PC helper disappeared");
    let mut builder = db.pool.begin().await.expect("begin post-2PC builder");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *builder)
        .await
        .expect("set post-2PC builder isolation");
    sqlx::query(AssertSqlSafe(format!(
        "SET TRANSACTION SNAPSHOT '{snapshot}'"
    )))
    .execute(&mut *builder)
    .await
    .expect("import post-2PC snapshot");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM po1_2pc_source")
        .fetch_one(&mut *builder)
        .await
        .expect("read post-2PC snapshot");
    imported_tx.send(()).expect("release post-2PC helper");
    builder.commit().await.expect("commit post-2PC builder");
    tokio::time::timeout(HANDOFF_BOUND, helper)
        .await
        .expect("post-2PC helper timed out")
        .expect("post-2PC helper panicked");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn test_po1_queued_ddl_forces_builder_nowait_abort() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po1_nowait_source(id integer PRIMARY KEY)",
        "CREATE TABLE po1_nowait_changes(id integer PRIMARY KEY)",
        "INSERT INTO po1_nowait_source VALUES (1)",
    ])
    .await;

    let mut helper = db.pool.begin().await.expect("begin queued-DDL helper");
    sqlx::query("LOCK TABLE po1_nowait_source, po1_nowait_changes IN SHARE MODE")
        .execute(&mut *helper)
        .await
        .expect("hold queued-DDL helper fence");
    let (snapshot, helper_pid): (String, i32) =
        sqlx::query_as("SELECT pg_export_snapshot(), pg_backend_pid()")
            .fetch_one(&mut *helper)
            .await
            .expect("export queued-DDL snapshot");

    let pool = db.pool.clone();
    let (ddl_pid_tx, ddl_pid_rx) = oneshot::channel();
    let ddl = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire queued DDL connection");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read queued DDL PID");
        ddl_pid_tx.send(pid).expect("publish queued DDL PID");
        sqlx::query("TRUNCATE po1_nowait_source")
            .execute(&mut *connection)
            .await
            .expect("queued DDL completes after failed handoff")
    });
    let ddl_pid = ddl_pid_rx.await.expect("queued DDL PID");
    wait_for_relation_waiter(&db, ddl_pid, helper_pid, "po1_nowait_source").await;

    let mut builder = db.pool.begin().await.expect("begin NOWAIT builder");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *builder)
        .await
        .expect("set NOWAIT builder isolation");
    sqlx::query(AssertSqlSafe(format!(
        "SET TRANSACTION SNAPSHOT '{snapshot}'"
    )))
    .execute(&mut *builder)
    .await
    .expect("import NOWAIT builder snapshot");
    let lock_error = sqlx::query(
        "LOCK TABLE po1_nowait_source, po1_nowait_changes
         IN ACCESS SHARE MODE NOWAIT",
    )
    .execute(&mut *builder)
    .await
    .expect_err("queued ACCESS EXCLUSIVE request must force NOWAIT failure");
    assert_eq!(
        lock_error
            .as_database_error()
            .and_then(|error| error.code())
            .map(|code| code.to_string())
            .as_deref(),
        Some("55P03")
    );
    builder.rollback().await.expect("abort failed Builder");
    helper
        .rollback()
        .await
        .expect("abort Helper after Builder handoff failure");
    tokio::time::timeout(HANDOFF_BOUND, ddl)
        .await
        .expect("queued DDL did not finish after handoff abort")
        .expect("queued DDL panicked");
    assert_eq!(db.count("po1_nowait_source").await, 0);
}

#[tokio::test]
async fn test_po1_partition_attach_after_export_is_visible_and_requires_ineligibility() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po1_partitioned(
           id integer NOT NULL,
           payload text NOT NULL
         ) PARTITION BY RANGE (id)",
        "CREATE TABLE po1_partition_before PARTITION OF po1_partitioned
         FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE po1_partition_after(
           id integer NOT NULL,
           payload text NOT NULL
         )",
        "INSERT INTO po1_partitioned VALUES (1, 'visible')",
        "INSERT INTO po1_partition_after VALUES (11, 'late-attach')",
    ])
    .await;

    let mut helper = db
        .pool
        .begin()
        .await
        .expect("begin partition snapshot helper");
    sqlx::query("LOCK TABLE po1_partitioned, po1_partition_before IN SHARE MODE")
        .execute(&mut *helper)
        .await
        .expect("fence discovered partition set");
    let (snapshot, helper_pid): (String, i32) =
        sqlx::query_as("SELECT pg_export_snapshot(), pg_backend_pid()")
            .fetch_one(&mut *helper)
            .await
            .expect("export partition snapshot");

    let mut builder = db
        .pool
        .begin()
        .await
        .expect("begin partition snapshot builder");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *builder)
        .await
        .expect("set partition builder isolation");
    sqlx::query(AssertSqlSafe(format!(
        "SET TRANSACTION SNAPSHOT '{snapshot}'"
    )))
    .execute(&mut *builder)
    .await
    .expect("import partition snapshot");
    sqlx::query("LOCK TABLE po1_partitioned, po1_partition_before IN ACCESS SHARE MODE")
        .execute(&mut *builder)
        .await
        .expect("protect partition handoff");
    let builder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *builder)
        .await
        .expect("read partition builder PID");

    let pool = db.pool.clone();
    let (attach_pid_tx, attach_pid_rx) = oneshot::channel();
    let mut attach = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire attach connection");
        sqlx::query("SET application_name = 'po1_partition_attach'")
            .execute(&mut *connection)
            .await
            .expect("name attach connection");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read attach PID");
        attach_pid_tx.send(pid).expect("publish attach PID");
        sqlx::query(
            "ALTER TABLE po1_partitioned
             ATTACH PARTITION po1_partition_after FOR VALUES FROM (10) TO (20)",
        )
        .execute(&mut *connection)
        .await
        .expect("attach late partition")
    });
    let attach_pid = attach_pid_rx.await.expect("attach PID");
    wait_for_relation_waiter(&db, attach_pid, helper_pid, "po1_partitioned").await;
    helper
        .commit()
        .await
        .expect("commit partition snapshot helper");

    let builder_blocked_condition =
        format!("SELECT {builder_pid} = ANY(pg_catalog.pg_blocking_pids({attach_pid}))");
    let attached_before_scan = tokio::time::timeout(HANDOFF_BOUND, async {
        tokio::select! {
            result = &mut attach => {
                result.expect("attach task panicked");
                true
            }
            blocked = db.wait_for_condition(
                "partition attach waits for Builder",
                &builder_blocked_condition,
                HANDOFF_BOUND,
                Duration::from_millis(10),
            ) => {
                assert!(blocked, "late attach neither completed nor waited for Builder");
                false
            }
        }
    })
    .await
    .expect("late partition synchronization timed out");

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM po1_partitioned")
        .fetch_one(&mut *builder)
        .await
        .expect("scan imported partition snapshot");
    assert!(
        attached_before_scan,
        "PG 18.7 must allow ATTACH PARTITION despite Builder AccessShareLock"
    );
    assert_eq!(
        count, 2,
        "late ATTACH exposes a pre-existing tuple; partitioned sources are ineligible"
    );
    builder.commit().await.expect("release partition builder");
    if !attached_before_scan {
        tokio::time::timeout(HANDOFF_BOUND, attach)
            .await
            .expect("late attach did not resume")
            .expect("late attach panicked");
    }
    let final_count: i64 = db
        .query_scalar("SELECT count(*) FROM po1_partitioned")
        .await;
    assert_eq!(final_count, 2);
}

#[tokio::test]
async fn test_po1_late_inheritance_attach_changes_plain_source_and_requires_ddl_guard() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po1_inherit_parent(id integer NOT NULL)",
        "CREATE TABLE po1_inherit_child(id integer NOT NULL)",
        "INSERT INTO po1_inherit_parent VALUES (1)",
        "INSERT INTO po1_inherit_child VALUES (2)",
    ])
    .await;

    let mut helper = db.pool.begin().await.expect("begin inheritance helper");
    sqlx::query("LOCK TABLE po1_inherit_parent IN SHARE MODE")
        .execute(&mut *helper)
        .await
        .expect("fence initially plain source");
    let (snapshot, helper_pid): (String, i32) =
        sqlx::query_as("SELECT pg_export_snapshot(), pg_backend_pid()")
            .fetch_one(&mut *helper)
            .await
            .expect("export initially plain snapshot");
    let mut builder = db.pool.begin().await.expect("begin inheritance builder");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *builder)
        .await
        .expect("set inheritance builder isolation");
    sqlx::query(AssertSqlSafe(format!(
        "SET TRANSACTION SNAPSHOT '{snapshot}'"
    )))
    .execute(&mut *builder)
    .await
    .expect("import inheritance snapshot");
    sqlx::query("LOCK TABLE po1_inherit_parent IN ACCESS SHARE MODE")
        .execute(&mut *builder)
        .await
        .expect("protect inheritance handoff");
    let builder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *builder)
        .await
        .expect("read inheritance builder PID");

    let pool = db.pool.clone();
    let (inherit_pid_tx, inherit_pid_rx) = oneshot::channel();
    let mut inherit = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire inheritance DDL");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read inheritance DDL PID");
        inherit_pid_tx
            .send(pid)
            .expect("publish inheritance DDL PID");
        sqlx::query("ALTER TABLE po1_inherit_child INHERIT po1_inherit_parent")
            .execute(&mut *connection)
            .await
            .expect("attach ordinary inheritance child")
    });
    let inherit_pid = inherit_pid_rx.await.expect("inheritance DDL PID");
    wait_for_relation_waiter(&db, inherit_pid, helper_pid, "po1_inherit_parent").await;
    helper
        .commit()
        .await
        .expect("commit inheritance snapshot helper");
    let condition =
        format!("SELECT {builder_pid} = ANY(pg_catalog.pg_blocking_pids({inherit_pid}))");
    let attached_before_scan = tokio::time::timeout(HANDOFF_BOUND, async {
        tokio::select! {
            result = &mut inherit => {
                result.expect("inheritance DDL task panicked");
                true
            }
            blocked = db.wait_for_condition(
                "inheritance attach waits for Builder",
                &condition,
                HANDOFF_BOUND,
                Duration::from_millis(10),
            ) => {
                assert!(blocked);
                false
            }
        }
    })
    .await
    .expect("inheritance DDL synchronization timed out");
    assert!(
        attached_before_scan,
        "PG 18.7 must allow INHERIT despite Builder AccessShareLock"
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM po1_inherit_parent")
        .fetch_one(&mut *builder)
        .await
        .expect("scan initially plain source after INHERIT");
    assert_eq!(
        count, 2,
        "late INHERIT exposes the child's row; an eligibility check is insufficient"
    );
    builder.commit().await.expect("release inheritance builder");
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM po1_inherit_parent")
            .await,
        2
    );
}

#[tokio::test]
async fn test_po2_wal_pin_advances_boundary_and_unlogged_capture_is_not_durable() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po2_source(id integer PRIMARY KEY, payload text NOT NULL)",
        "CREATE UNLOGGED TABLE po2_changes(
           source_id integer NOT NULL,
           lsn pg_lsn NOT NULL
         )",
        "CREATE TABLE po2_pin(pin_frontier pg_lsn NOT NULL)",
        "CREATE FUNCTION po2_capture_change() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
           INSERT INTO po2_changes
           VALUES (NEW.id, pg_catalog.pg_current_wal_insert_lsn());
           RETURN NEW;
         END
         $$",
        "CREATE TRIGGER po2_capture_change
         AFTER INSERT ON po2_source
         FOR EACH ROW EXECUTE FUNCTION po2_capture_change()",
    ])
    .await;

    let mut helper = db.pool.begin().await.expect("begin WAL helper");
    sqlx::query("LOCK TABLE po2_source, po2_changes IN SHARE MODE")
        .execute(&mut *helper)
        .await
        .expect("hold WAL fence");
    let (wal_boundary, helper_pid): (String, i32) =
        sqlx::query_as("SELECT pg_current_wal_insert_lsn()::text, pg_backend_pid()")
            .fetch_one(&mut *helper)
            .await
            .expect("capture WAL boundary");

    let (writer_pid_tx, writer_pid_rx) = oneshot::channel();
    let pool = db.pool.clone();
    let writer = tokio::spawn(async move {
        let mut writer = pool
            .acquire()
            .await
            .expect("acquire unlogged-buffer writer");
        let pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
            .fetch_one(&mut *writer)
            .await
            .expect("read unlogged-buffer writer PID");
        writer_pid_tx.send(pid).expect("publish writer PID");
        sqlx::query("INSERT INTO po2_source VALUES (1, 'post-fence')")
            .execute(&mut *writer)
            .await
            .expect("insert post-fence row");
    });
    let writer_pid = writer_pid_rx.await.expect("writer PID");
    wait_for_relation_waiter(&db, writer_pid, helper_pid, "po2_source").await;

    sqlx::query("INSERT INTO po2_pin VALUES ($1::pg_lsn)")
        .bind(&wal_boundary)
        .execute(&mut *helper)
        .await
        .expect("write logged pin under SHARE");
    let pin_advanced: bool = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn() > $1::pg_lsn")
        .bind(&wal_boundary)
        .fetch_one(&mut *helper)
        .await
        .expect("isolate pin-induced WAL advancement");
    assert!(
        pin_advanced,
        "the pin INSERT itself must advance past L0 before the writer is allowed to proceed"
    );
    helper.commit().await.expect("commit WAL pin");
    let advanced = sqlx::query_scalar::<_, bool>("SELECT pg_current_wal_insert_lsn() > $1::pg_lsn")
        .bind(&wal_boundary)
        .fetch_one(&db.pool)
        .await
        .expect("compare post-pin WAL");
    assert!(advanced);
    tokio::time::timeout(HANDOFF_BOUND, writer)
        .await
        .expect("unlogged-buffer writer did not resume")
        .expect("unlogged-buffer writer panicked");
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT bool_and(lsn > '{}'::pg_lsn) FROM po2_changes",
            wal_boundary
        ))
        .await,
        "the logged source write must advance beyond the pre-pin boundary"
    );
    assert_eq!(db.count("po2_changes").await, 1);

    db.pool.close().await;
    let killed = tokio::process::Command::new("docker")
        .args(["kill", "--signal", "KILL", db.container_id()])
        .output()
        .await
        .expect("crash PostgreSQL container");
    assert!(
        killed.status.success(),
        "container crash failed: {}",
        String::from_utf8_lossy(&killed.stderr)
    );
    let started = tokio::process::Command::new("docker")
        .args(["start", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL container");
    assert!(
        started.status.success(),
        "container restart failed: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    assert_eq!(db.count("po2_source").await, 1);
    assert_eq!(db.count("po2_pin").await, 1);
    assert_eq!(
        db.count("po2_changes").await,
        0,
        "UNLOGGED CDC rows must remain excluded because crash recovery truncates them"
    );
}

#[tokio::test]
async fn test_po3_retention_operations_serialize_before_observing_frontier() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po3_retention_pins(
           source_oid oid PRIMARY KEY,
           consumer_frontier bigint NOT NULL,
           pin_frontier bigint
         )",
        "INSERT INTO po3_retention_pins
         SELECT 'pg_class'::regclass::oid, 80, 80",
        "CREATE TABLE po3_changes(lsn bigint PRIMARY KEY)",
        "INSERT INTO po3_changes VALUES (50), (70), (90)",
        "CREATE TABLE po3_observations(
           operation text PRIMARY KEY,
           observed_frontier bigint NOT NULL
         )",
    ])
    .await;

    let (registrar_pid_tx, registrar_pid_rx) = oneshot::channel();
    let (registrar_ready_tx, registrar_ready_rx) = oneshot::channel();
    let (release_registrar_tx, release_registrar_rx) = oneshot::channel();
    let registrar_pool = db.pool.clone();
    let registrar = tokio::spawn(async move {
        let mut connection = registrar_pool
            .acquire()
            .await
            .expect("acquire retention registrar");
        sqlx::query("SET application_name = 'po3_registrar'")
            .execute(&mut *connection)
            .await
            .expect("name registrar");
        let mut registrar = connection.begin().await.expect("begin pin registration");
        let pid: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
            .fetch_one(&mut *registrar)
            .await
            .expect("read registrar PID");
        registrar_pid_tx.send(pid).expect("publish registrar PID");
        sqlx::query(
            "SELECT pg_catalog.pg_advisory_xact_lock(
               190003,
               'pg_class'::regclass::oid::integer
             )",
        )
        .execute(&mut *registrar)
        .await
        .expect("lock unified retention key");
        sqlx::query("UPDATE po3_retention_pins SET pin_frontier = 60")
            .execute(&mut *registrar)
            .await
            .expect("lower active pin");
        registrar_ready_tx
            .send(())
            .expect("publish pin installation");
        tokio::time::timeout(HANDOFF_BOUND, release_registrar_rx)
            .await
            .expect("pin registrar release timed out")
            .expect("test dropped registrar release");
        registrar
            .commit()
            .await
            .expect("commit active retention pin");
    });
    let registrar_pid = registrar_pid_rx.await.expect("registrar PID");
    registrar_ready_rx.await.expect("registrar lock");

    let operations = [
        "gc",
        "st_gc",
        "partition_detach",
        "compaction",
        "buffer_reset",
        "capture_repair",
    ];
    let mut workers = Vec::new();
    for operation in operations {
        let pool = db.pool.clone();
        workers.push(tokio::spawn(async move {
            let mut connection = pool.acquire().await.expect("acquire retention operation");
            sqlx::query(AssertSqlSafe(format!(
                "SET application_name = 'po3_destructive_{operation}'"
            )))
            .execute(&mut *connection)
            .await
            .expect("name retention operation");
            let mut operation_tx = connection.begin().await.expect("begin retention operation");
            sqlx::query(
                "SELECT pg_catalog.pg_advisory_xact_lock(
                   190003,
                   'pg_class'::regclass::oid::integer
                 )",
            )
            .execute(&mut *operation_tx)
            .await
            .expect("serialize retention operation");
            let observed: i64 = sqlx::query_scalar(
                "SELECT least(consumer_frontier, pin_frontier)
                   FROM po3_retention_pins
                  WHERE source_oid = 'pg_class'::regclass::oid",
            )
            .fetch_one(&mut *operation_tx)
            .await
            .expect("read safe retention frontier");
            sqlx::query("INSERT INTO po3_observations VALUES ($1, $2)")
                .bind(operation)
                .bind(observed)
                .execute(&mut *operation_tx)
                .await
                .expect("record retention decision");
            if operation == "gc" {
                sqlx::query("DELETE FROM po3_changes WHERE lsn <= $1")
                    .bind(observed)
                    .execute(&mut *operation_tx)
                    .await
                    .expect("delete only at or below safe frontier");
            }
            operation_tx
                .commit()
                .await
                .expect("commit retention operation");
        }));
    }
    wait_for_advisory_waiters(&db, registrar_pid, "po3_destructive_", 6).await;
    release_registrar_tx.send(()).expect("release registrar");
    tokio::time::timeout(HANDOFF_BOUND, registrar)
        .await
        .expect("registrar timed out")
        .expect("registrar panicked");
    for worker in workers {
        tokio::time::timeout(HANDOFF_BOUND, worker)
            .await
            .expect("retention operation timed out")
            .expect("retention operation panicked");
    }

    let observations: Vec<(String, i64)> = sqlx::query_as(
        "SELECT operation, observed_frontier FROM po3_observations ORDER BY operation",
    )
    .fetch_all(&db.pool)
    .await
    .expect("read retention observations");
    assert_eq!(observations.len(), 6);
    assert!(
        observations.iter().all(|(_, frontier)| *frontier == 60),
        "all destructive decisions must observe the committed pin: {observations:?}"
    );
    let remaining: Vec<i64> = sqlx::query_scalar("SELECT lsn FROM po3_changes ORDER BY lsn")
        .fetch_all(&db.pool)
        .await
        .expect("read retained CDC rows");
    assert_eq!(remaining, vec![70, 90]);
}

#[tokio::test]
async fn test_po3_advisory_lock_does_not_refresh_an_old_snapshot() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute(
        "CREATE TABLE po3_snapshot_frontier(
           source_oid oid PRIMARY KEY,
           consumer_frontier bigint NOT NULL,
           pin_frontier bigint NOT NULL
         )",
    )
    .await;
    db.execute(
        "INSERT INTO po3_snapshot_frontier
         SELECT 'pg_class'::regclass::oid, 100, 80",
    )
    .await;

    let mut stale = db.pool.begin().await.expect("begin stale retention reader");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *stale)
        .await
        .expect("set stale retention isolation");
    let before: i64 = sqlx::query_scalar(
        "SELECT least(consumer_frontier, pin_frontier)
         FROM po3_snapshot_frontier",
    )
    .fetch_one(&mut *stale)
    .await
    .expect("freeze stale retention snapshot");
    assert_eq!(before, 80);

    let mut registrar = db.pool.begin().await.expect("begin pin registrar");
    sqlx::query("SELECT pg_advisory_xact_lock(190004, 1)")
        .execute(&mut *registrar)
        .await
        .expect("lock retention snapshot namespace");
    let registrar_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *registrar)
        .await
        .expect("read retention registrar PID");
    sqlx::query("UPDATE po3_snapshot_frontier SET pin_frontier = 90")
        .execute(&mut *registrar)
        .await
        .expect("advance retention pin");

    let stale_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *stale)
        .await
        .expect("read stale retention PID");
    let mut stale_reader = Some(stale);
    let stale_task = tokio::spawn(async move {
        let mut stale = stale_reader.take().expect("take stale transaction");
        sqlx::query("SELECT pg_advisory_xact_lock(190004, 1)")
            .execute(&mut *stale)
            .await
            .expect("acquire retention lock after snapshot");
        let frontier: i64 = sqlx::query_scalar(
            "SELECT least(consumer_frontier, pin_frontier)
             FROM po3_snapshot_frontier",
        )
        .fetch_one(&mut *stale)
        .await
        .expect("read frontier through stale snapshot");
        stale.rollback().await.expect("release stale snapshot");
        frontier
    });
    assert!(
        db.wait_for_condition(
            "stale retention reader waits on registrar",
            &format!(
                "SELECT EXISTS (
                   SELECT 1 FROM pg_stat_activity
                    WHERE pid = {stale_pid}
                      AND wait_event_type = 'Lock'
                      AND {registrar_pid} = ANY(pg_blocking_pids(pid))
                 )"
            ),
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await
    );
    registrar
        .commit()
        .await
        .expect("commit retained pin advancement");
    let stale_frontier = tokio::time::timeout(HANDOFF_BOUND, stale_task)
        .await
        .expect("stale retention reader timed out")
        .expect("stale retention reader panicked");
    assert_eq!(
        stale_frontier, 80,
        "advisory locks do not refresh an already-established MVCC snapshot"
    );

    let mut fresh = db.pool.begin().await.expect("begin fresh retention reader");
    sqlx::query("SELECT pg_advisory_xact_lock(190004, 1)")
        .execute(&mut *fresh)
        .await
        .expect("acquire retention lock in fresh transaction");
    let fresh_frontier: i64 = sqlx::query_scalar(
        "SELECT least(consumer_frontier, pin_frontier)
         FROM po3_snapshot_frontier",
    )
    .fetch_one(&mut *fresh)
    .await
    .expect("read retention frontier in fresh READ COMMITTED snapshot");
    fresh.commit().await.expect("commit fresh retention reader");
    assert_eq!(fresh_frontier, 90);
}

#[tokio::test]
async fn test_po3_pin_registration_serializes_after_gc_lock_owner() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po3_reverse_pin(pin_frontier bigint NOT NULL)",
        "INSERT INTO po3_reverse_pin VALUES (70)",
        "CREATE TABLE po3_reverse_changes(lsn bigint PRIMARY KEY)",
        "INSERT INTO po3_reverse_changes VALUES (60), (80), (90)",
    ])
    .await;

    let mut gc = db.pool.begin().await.expect("begin reverse GC");
    sqlx::query("SELECT pg_advisory_xact_lock(190005, 1)")
        .execute(&mut *gc)
        .await
        .expect("GC acquires unified lock first");
    let gc_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gc)
        .await
        .expect("read reverse GC PID");
    let safe_before_pin: i64 = sqlx::query_scalar("SELECT pin_frontier FROM po3_reverse_pin")
        .fetch_one(&mut *gc)
        .await
        .expect("read pre-pin safe frontier");
    assert_eq!(safe_before_pin, 70);
    sqlx::query("DELETE FROM po3_reverse_changes WHERE lsn <= $1")
        .bind(safe_before_pin)
        .execute(&mut *gc)
        .await
        .expect("delete through old linearized frontier");

    let pool = db.pool.clone();
    let (pin_pid_tx, pin_pid_rx) = oneshot::channel();
    let registrar = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire reverse registrar");
        let mut registrar = connection.begin().await.expect("begin reverse registrar");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *registrar)
            .await
            .expect("read reverse registrar PID");
        pin_pid_tx.send(pid).expect("publish reverse registrar PID");
        sqlx::query("SELECT pg_advisory_xact_lock(190005, 1)")
            .execute(&mut *registrar)
            .await
            .expect("wait behind GC lock owner");
        sqlx::query("UPDATE po3_reverse_pin SET pin_frontier = 90")
            .execute(&mut *registrar)
            .await
            .expect("advance pin after GC");
        registrar.commit().await.expect("commit reverse pin");
    });
    let registrar_pid = pin_pid_rx.await.expect("reverse registrar PID");
    assert!(
        db.wait_for_condition(
            "reverse pin waits behind destructive GC",
            &format!("SELECT {gc_pid} = ANY(pg_catalog.pg_blocking_pids({registrar_pid}))"),
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await
    );
    gc.commit().await.expect("commit linearized GC");
    tokio::time::timeout(HANDOFF_BOUND, registrar)
        .await
        .expect("reverse registrar timed out")
        .expect("reverse registrar panicked");
    let remaining: Vec<i64> =
        sqlx::query_scalar("SELECT lsn FROM po3_reverse_changes ORDER BY lsn")
            .fetch_all(&db.pool)
            .await
            .expect("read reverse GC survivors");
    assert_eq!(remaining, vec![80, 90]);
}

#[tokio::test]
async fn test_po4_cutover_reader_old_snapshot_join_and_open_cursor_semantics() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    create_cutover_fixture(&db, "readers").await;
    db.execute_seq(&[
        "CREATE TABLE po4_readers_aux(id integer PRIMARY KEY)",
        "INSERT INTO po4_readers_aux VALUES (1), (2)",
        "DELETE FROM po4_readers_shadow",
    ])
    .await;

    let mut old_snapshot = db.pool.begin().await.expect("begin old snapshot");
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *old_snapshot)
        .await
        .expect("set old snapshot isolation");
    let old_snapshot_id: String = sqlx::query_scalar("SELECT pg_current_snapshot()::text")
        .fetch_one(&mut *old_snapshot)
        .await
        .expect("freeze old snapshot");
    db.execute("INSERT INTO po4_readers_shadow VALUES (1, 'new'), (2, 'new-2')")
        .await;

    let mut cursor = db.pool.begin().await.expect("begin cursor holder");
    sqlx::query("DECLARE po4_open_cursor CURSOR FOR SELECT * FROM po4_readers_live")
        .execute(&mut *cursor)
        .await
        .expect("declare cursor on live relation");
    let _: (i32, String) = sqlx::query_as("FETCH 1 FROM po4_open_cursor")
        .fetch_one(&mut *cursor)
        .await
        .expect("fetch cursor row");
    let nowait_error = try_nowait_lock(&db, "po4_readers_live, po4_readers_shadow")
        .await
        .expect_err("open cursor must make NOWAIT cutover fail closed");
    assert!(
        nowait_error.to_string().contains("could not obtain lock"),
        "unexpected cursor lock error: {nowait_error}"
    );
    cursor.rollback().await.expect("close cursor holder");

    let old_oid = db.table_oid("po4_readers_live").await;
    let mut cutover = db.pool.begin().await.expect("begin cutover");
    sqlx::query("LOCK TABLE po4_readers_live, po4_readers_shadow IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *cutover)
        .await
        .expect("lock cutover relations");
    let cutover_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *cutover)
        .await
        .expect("read cutover PID");
    sqlx::query("ALTER TABLE po4_readers_live RENAME TO po4_readers_retired")
        .execute(&mut *cutover)
        .await
        .expect("rename live relation");
    sqlx::query("ALTER TABLE po4_readers_shadow RENAME TO po4_readers_live")
        .execute(&mut *cutover)
        .await
        .expect("publish shadow relation");

    let pool = db.pool.clone();
    let (reader_pid_tx, reader_pid_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire queued reader");
        sqlx::query("SET application_name = 'po4_queued_reader'")
            .execute(&mut *connection)
            .await
            .expect("name queued reader");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read queued reader PID");
        reader_pid_tx.send(pid).expect("publish queued reader PID");
        sqlx::query_as::<_, (i64, String)>(
            "SELECT id::bigint, payload FROM po4_readers_live ORDER BY id LIMIT 1",
        )
        .fetch_one(&mut *connection)
        .await
        .expect("queued reader must not receive an OID error")
    });
    let reader_pid = reader_pid_rx.await.expect("queued reader PID");
    wait_for_relation_oid_waiter(&db, reader_pid, cutover_pid, old_oid).await;

    let pool = db.pool.clone();
    let (join_pid_tx, join_pid_rx) = oneshot::channel();
    let join = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire queued join");
        sqlx::query("SET application_name = 'po4_queued_join'")
            .execute(&mut *connection)
            .await
            .expect("name queued join");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read queued join PID");
        join_pid_tx.send(pid).expect("publish queued join PID");
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM po4_readers_live l JOIN po4_readers_aux a USING (id)",
        )
        .fetch_one(&mut *connection)
        .await
        .expect("queued join must not receive an OID error")
    });
    let join_pid = join_pid_rx.await.expect("queued join PID");
    wait_for_relation_oid_waiter(&db, join_pid, cutover_pid, old_oid).await;

    cutover.commit().await.expect("commit cutover");
    let queued_row = tokio::time::timeout(HANDOFF_BOUND, reader)
        .await
        .expect("queued reader timed out")
        .expect("queued reader panicked");
    let queued_join = tokio::time::timeout(HANDOFF_BOUND, join)
        .await
        .expect("queued join timed out")
        .expect("queued join panicked");
    assert_eq!(queued_row, (1, "new".into()));
    assert_eq!(queued_join, 2);
    let untouched_old_snapshot_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM po4_readers_live")
            .fetch_one(&mut *old_snapshot)
            .await
            .expect("read target after old snapshot was frozen");
    old_snapshot.commit().await.expect("release old snapshot");
    assert_eq!(
        untouched_old_snapshot_count, 0,
        "an untouched pre-existing REPEATABLE READ snapshot resolves the new OID and sees no tuples"
    );
    let fresh: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, payload FROM po4_readers_live ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .expect("read fresh relation");
    assert_eq!(fresh, vec![(1, "new".into()), (2, "new-2".into())]);
    assert_eq!(
        db.table_oid("po4_readers_retired").await,
        old_oid,
        "deferred retirement retains the old OID only for OID-verified cleanup"
    );
    assert!(
        old_snapshot_id.starts_with("1:") || old_snapshot_id.contains(':'),
        "snapshot witness should be a real exported PostgreSQL snapshot value: {old_snapshot_id}"
    );
}

#[tokio::test]
async fn test_po4_long_read_committed_statement_resolves_target_with_old_snapshot() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute_seq(&[
        "CREATE TABLE po4_long_live(id integer PRIMARY KEY)",
        "CREATE TABLE po4_long_shadow(id integer PRIMARY KEY)",
        "INSERT INTO po4_long_live VALUES (1)",
        "CREATE FUNCTION po4_deferred_live_count() RETURNS bigint
         LANGUAGE plpgsql STABLE AS $$
         BEGIN
           PERFORM pg_advisory_lock(190020, 1);
           RETURN (SELECT count(*) FROM po4_long_live);
         END
         $$",
    ])
    .await;

    let mut gate = db.pool.acquire().await.expect("acquire long-reader gate");
    sqlx::query("SELECT pg_advisory_lock(190020, 1)")
        .execute(&mut *gate)
        .await
        .expect("hold long-reader gate");
    let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .expect("read long-reader gate PID");
    let pool = db.pool.clone();
    let (reader_pid_tx, reader_pid_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        let mut connection = pool
            .acquire()
            .await
            .expect("acquire long READ COMMITTED statement");
        sqlx::query("SET application_name = 'po4_long_statement'")
            .execute(&mut *connection)
            .await
            .expect("name long statement");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read long statement PID");
        reader_pid_tx.send(pid).expect("publish long statement PID");
        sqlx::query_scalar::<_, i64>("SELECT po4_deferred_live_count()")
            .fetch_one(&mut *connection)
            .await
            .expect("complete deferred live read")
    });
    let reader_pid = reader_pid_rx.await.expect("long reader PID");
    assert!(
        db.wait_for_condition(
            "long READ COMMITTED statement waits before relation resolution",
            &format!(
                "SELECT EXISTS (
                   SELECT 1 FROM pg_stat_activity
                    WHERE pid = {reader_pid}
                      AND wait_event_type = 'Lock'
                      AND {gate_pid} = ANY(pg_blocking_pids(pid))
                 )"
            ),
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await
    );

    db.execute("INSERT INTO po4_long_shadow VALUES (2)").await;
    db.execute_seq(&[
        "BEGIN",
        "LOCK TABLE po4_long_live, po4_long_shadow IN ACCESS EXCLUSIVE MODE",
        "ALTER TABLE po4_long_live RENAME TO po4_long_retired",
        "ALTER TABLE po4_long_shadow RENAME TO po4_long_live",
        "COMMIT",
    ])
    .await;
    sqlx::query("SELECT pg_advisory_unlock(190020, 1)")
        .execute(&mut *gate)
        .await
        .expect("release long statement after cutover");
    let old_snapshot_count = tokio::time::timeout(HANDOFF_BOUND, reader)
        .await
        .expect("long READ COMMITTED statement timed out")
        .expect("long READ COMMITTED statement panicked");
    assert_eq!(
        old_snapshot_count, 0,
        "late relation resolution still uses the statement snapshot acquired before cutover"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM po4_long_live")
            .await,
        1
    );
}

#[tokio::test]
async fn test_po4_prepared_and_plpgsql_plans_replan_after_retirement() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    create_cutover_fixture(&db, "plans").await;
    db.execute(
        "CREATE FUNCTION po4_plpgsql_lookup(integer) RETURNS text
         LANGUAGE plpgsql STABLE AS $$
         DECLARE result text;
         BEGIN
           SELECT payload INTO result FROM po4_plans_live WHERE id = $1;
           RETURN result;
         END
         $$",
    )
    .await;

    let mut custom = db
        .pool
        .acquire()
        .await
        .expect("acquire custom-plan backend");
    sqlx::query("SET plan_cache_mode = force_custom_plan")
        .execute(&mut *custom)
        .await
        .expect("force custom plans");
    sqlx::query(
        "PREPARE po4_custom_lookup(integer) AS
         SELECT payload FROM po4_plans_live WHERE id = $1",
    )
    .execute(&mut *custom)
    .await
    .expect("prepare custom plan");
    let custom_before: String = sqlx::query_scalar("EXECUTE po4_custom_lookup(1)")
        .fetch_one(&mut *custom)
        .await
        .expect("warm custom plan");
    assert_eq!(custom_before, "old");

    let mut generic = db
        .pool
        .acquire()
        .await
        .expect("acquire generic-plan backend");
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *generic)
        .await
        .expect("force generic plan");
    sqlx::query(
        "PREPARE po4_generic_lookup(integer) AS
         SELECT payload FROM po4_plans_live WHERE id = $1",
    )
    .execute(&mut *generic)
    .await
    .expect("prepare generic plan");
    let generic_before: String = sqlx::query_scalar("EXECUTE po4_generic_lookup(1)")
        .fetch_one(&mut *generic)
        .await
        .expect("warm generic plan");
    assert_eq!(generic_before, "old");

    let mut plpgsql = db.pool.acquire().await.expect("acquire PL/pgSQL backend");
    let plpgsql_before: String = sqlx::query_scalar("SELECT po4_plpgsql_lookup(1)")
        .fetch_one(&mut *plpgsql)
        .await
        .expect("warm PL/pgSQL plan");
    assert_eq!(plpgsql_before, "old");

    db.execute_seq(&[
        "BEGIN",
        "LOCK TABLE po4_plans_live, po4_plans_shadow IN ACCESS EXCLUSIVE MODE",
        "ALTER TABLE po4_plans_live RENAME TO po4_plans_retired",
        "ALTER TABLE po4_plans_shadow RENAME TO po4_plans_live",
        "COMMIT",
    ])
    .await;
    let between: (String, String, String) = (
        sqlx::query_scalar("EXECUTE po4_custom_lookup(1)")
            .fetch_one(&mut *custom)
            .await
            .expect("execute custom plan between cutover and retirement"),
        sqlx::query_scalar("EXECUTE po4_generic_lookup(1)")
            .fetch_one(&mut *generic)
            .await
            .expect("execute generic plan between cutover and retirement"),
        sqlx::query_scalar("SELECT po4_plpgsql_lookup(1)")
            .fetch_one(&mut *plpgsql)
            .await
            .expect("execute PL/pgSQL plan between cutover and retirement"),
    );
    assert_eq!(between, ("new".into(), "new".into(), "new".into()));

    let mut cursor = db.pool.begin().await.expect("begin retirement cursor");
    sqlx::query("DECLARE po4_retired_cursor CURSOR FOR SELECT * FROM po4_plans_retired")
        .execute(&mut *cursor)
        .await
        .expect("open cursor on retired relation");
    let _: (i32, String) = sqlx::query_as("FETCH 1 FROM po4_retired_cursor")
        .fetch_one(&mut *cursor)
        .await
        .expect("fetch retired cursor");
    let drop_error = try_nowait_lock(&db, "po4_plans_retired")
        .await
        .expect_err("retirement must wait for the old relation cursor");
    assert!(
        drop_error.to_string().contains("could not obtain lock"),
        "unexpected retirement lock error: {drop_error}"
    );
    cursor.rollback().await.expect("release retired cursor");

    db.execute("DROP TABLE po4_plans_retired").await;
    let after: (String, String, String) = (
        sqlx::query_scalar("EXECUTE po4_custom_lookup(1)")
            .fetch_one(&mut *custom)
            .await
            .expect("custom plan must replan after retirement"),
        sqlx::query_scalar("EXECUTE po4_generic_lookup(1)")
            .fetch_one(&mut *generic)
            .await
            .expect("generic plan must replan after retirement"),
        sqlx::query_scalar("SELECT po4_plpgsql_lookup(1)")
            .fetch_one(&mut *plpgsql)
            .await
            .expect("PL/pgSQL plan must replan after retirement"),
    );
    assert_eq!(after, ("new".into(), "new".into(), "new".into()));
}

#[tokio::test]
async fn test_po4_retirement_and_cached_plan_resolution_are_serialized_by_relation_locks() {
    let db = E2eDb::new().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    create_cutover_fixture(&db, "race").await;
    let mut racing_plan = db
        .pool
        .acquire()
        .await
        .expect("acquire retirement race plan backend");
    sqlx::query(
        "PREPARE po4_race_lookup(integer) AS
         SELECT payload FROM po4_race_live WHERE id = $1",
    )
    .execute(&mut *racing_plan)
    .await
    .expect("prepare old-OID plan");
    let before: String = sqlx::query_scalar("EXECUTE po4_race_lookup(1)")
        .fetch_one(&mut *racing_plan)
        .await
        .expect("warm old-OID plan");
    assert_eq!(before, "old");
    db.execute_seq(&[
        "BEGIN",
        "LOCK TABLE po4_race_live, po4_race_shadow IN ACCESS EXCLUSIVE MODE",
        "ALTER TABLE po4_race_live RENAME TO po4_race_retired",
        "ALTER TABLE po4_race_shadow RENAME TO po4_race_live",
        "COMMIT",
    ])
    .await;

    let mut gate = db.pool.begin().await.expect("begin retirement gate");
    sqlx::query("LOCK TABLE po4_race_retired IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .expect("hold retirement gate");
    let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .expect("read retirement gate PID");

    let pool = db.pool.clone();
    let (drop_pid_tx, drop_pid_rx) = oneshot::channel();
    let drop = tokio::spawn(async move {
        let mut connection = pool.acquire().await.expect("acquire drop backend");
        sqlx::query("SET application_name = 'po4_retirement_drop'")
            .execute(&mut *connection)
            .await
            .expect("name drop backend");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .expect("read drop PID");
        drop_pid_tx.send(pid).expect("publish drop PID");
        sqlx::query("DROP TABLE po4_race_retired")
            .execute(&mut *connection)
            .await
    });
    let drop_pid = drop_pid_rx.await.expect("drop PID");
    wait_for_relation_waiter(&db, drop_pid, gate_pid, "po4_race_retired").await;

    let (reader_pid_tx, reader_pid_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        sqlx::query("SET application_name = 'po4_racing_plan'")
            .execute(&mut *racing_plan)
            .await
            .expect("name racing plan backend");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *racing_plan)
            .await
            .expect("read racing plan PID");
        reader_pid_tx.send(pid).expect("publish racing plan PID");
        sqlx::query_scalar::<_, String>("EXECUTE po4_race_lookup(1)")
            .fetch_one(&mut *racing_plan)
            .await
    });
    let reader_pid = reader_pid_rx.await.expect("racing plan PID");
    let reader_result = tokio::time::timeout(HANDOFF_BOUND, reader)
        .await
        .expect("cached plan did not replan away from retired OID")
        .expect("cached plan panicked")
        .expect("cached plan must resolve the surviving live relation");
    assert_eq!(reader_result, "new");
    let reader_still_waiting: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (
               SELECT 1 FROM pg_catalog.pg_stat_activity
                WHERE pid = {reader_pid}
                  AND wait_event_type = 'Lock'
             )"
        ))
        .await;
    assert!(
        !reader_still_waiting,
        "rename invalidation must steer the cached plan away from the retired OID"
    );
    gate.commit().await.expect("release retirement gate");

    let drop_result = tokio::time::timeout(HANDOFF_BOUND, drop)
        .await
        .expect("retirement DROP timed out")
        .expect("retirement DROP panicked");
    assert!(drop_result.is_ok(), "queued retirement must complete");
}

#[tokio::test]
#[cfg(feature = "phase0-test-hooks")]
async fn test_q1_two_bgw_handoff_imports_post_discovery_read_committed_snapshot() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    create_phase0_bgw_fixture(&db).await;
    let started: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle._phase0_bgw_start(true, false)")
            .fetch_one(&db.pool)
            .await
            .expect("start Phase 0 BGW pair");
    assert_eq!(started["helper_registered"], true);
    assert_eq!(started["builder_registered"], true);
    wait_for_phase0_bgw_phase(&db, "discovered").await;
    let status = phase0_bgw_status(&db).await;
    assert!(
        status["helper_pid"].as_i64().is_some_and(|pid| pid > 0),
        "Helper PID must be registered in shared state: {status}"
    );
    assert!(
        status["builder_pid"].as_i64().is_some_and(|pid| pid > 0),
        "Builder PID must be registered in shared state: {status}"
    );
    let worker_count: i64 = db
        .query_scalar(
            "SELECT count(*)
               FROM pg_stat_activity
              WHERE backend_type IN (
                'pg_trickle phase0 helper',
                'pg_trickle phase0 builder'
              )",
        )
        .await;
    assert_eq!(worker_count, 2);
    let duplicate_start = db
        .try_execute("SELECT pgtrickle._phase0_bgw_start(false, false)")
        .await
        .expect_err("a concurrent Phase 0 generation must be rejected");
    assert!(
        duplicate_start.to_string().contains("still active"),
        "{duplicate_start}"
    );

    db.execute("INSERT INTO phase0_bgw_source VALUES (2, 'pre-fence')")
        .await;
    db.execute("SELECT pgtrickle._phase0_bgw_release_discovery()")
        .await;
    wait_for_phase0_bgw_phase(&db, "complete").await;
    let complete = phase0_bgw_status(&db).await;
    assert_eq!(complete["imported_count"], 2);
    assert!(
        !complete["snapshot"].as_str().unwrap_or_default().is_empty(),
        "shared-memory handoff must contain the exported snapshot"
    );
    assert!(
        !complete["wal_boundary"]
            .as_str()
            .unwrap_or_default()
            .is_empty(),
        "shared-memory handoff must contain L0"
    );
    let all_captured: bool = db
        .query_scalar(
            "SELECT bool_and(c.lsn <= p.pin_frontier)
               FROM phase0_bgw_changes c
               CROSS JOIN phase0_bgw_pin p",
        )
        .await;
    assert!(
        all_captured,
        "both pre-fence CDC rows must be at or before the BGW Helper boundary"
    );
    assert_eq!(db.count("phase0_bgw_pin").await, 1);
}

#[tokio::test]
#[cfg(feature = "phase0-test-hooks")]
async fn test_q1_bgw_helper_termination_rolls_back_uncommitted_pin() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    create_phase0_bgw_fixture(&db).await;
    let started: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle._phase0_bgw_start(false, true)")
            .fetch_one(&db.pool)
            .await
            .expect("start terminating Phase 0 BGW pair");
    assert_eq!(started["helper_registered"], true);
    assert_eq!(started["builder_registered"], true);
    wait_for_phase0_bgw_phase(&db, "pin_pending").await;
    let helper_pid = phase0_bgw_status(&db).await["helper_pid"]
        .as_i64()
        .and_then(|pid| i32::try_from(pid).ok())
        .expect("Phase 0 Helper PID");
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(helper_pid)
        .fetch_one(&db.pool)
        .await
        .expect("terminate Phase 0 Helper");
    assert!(terminated);
    wait_for_phase0_bgw_phase(&db, "aborted").await;
    assert_eq!(
        db.count("phase0_bgw_pin").await,
        0,
        "terminated Helper must roll back its uncommitted pin"
    );
    assert!(
        try_nowait_lock(&db, "phase0_bgw_source").await.is_ok(),
        "terminated Helper must release source locks"
    );
}

#[tokio::test]
#[cfg(feature = "phase0-test-hooks")]
async fn test_q1_bgw_builder_registration_failure_releases_helper() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    db.execute("ALTER SYSTEM SET max_worker_processes = 4")
        .await;
    db.pool.close().await;
    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart Builder-registration fixture");
    assert!(restarted.status.success());
    db.pool = db.reconnect_after_restart().await;
    assert!(
        db.wait_for_scheduler(Duration::from_secs(30)).await,
        "Builder-registration fixture scheduler did not start"
    );
    create_phase0_bgw_fixture(&db).await;
    let started: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle._phase0_bgw_start(true, false)")
            .fetch_one(&db.pool)
            .await
            .expect("probe one-slot pair registration");
    assert_eq!(started["helper_registered"], true);
    assert_eq!(started["builder_registered"], false);
    assert_eq!(started["phase"], "failed");
    assert!(
        db.wait_for_condition(
            "failed Builder registration releases Helper",
            "SELECT NOT EXISTS (
               SELECT 1 FROM pg_stat_activity
                WHERE backend_type = 'pg_trickle phase0 helper'
             )",
            LOCK_BOUND,
            Duration::from_millis(10),
        )
        .await
    );
    assert_eq!(db.count("phase0_bgw_pin").await, 0);
    assert!(
        try_nowait_lock(&db, "phase0_bgw_source").await.is_ok(),
        "Helper must release its transaction after Builder registration failure"
    );
}

#[tokio::test]
#[cfg(feature = "phase0-test-hooks")]
async fn test_q1_bgw_builder_termination_rolls_back_helper_pin() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    create_phase0_bgw_fixture(&db).await;
    let _: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle._phase0_bgw_start(false, true)")
            .fetch_one(&db.pool)
            .await
            .expect("start Builder-termination fixture");
    wait_for_phase0_bgw_phase(&db, "pin_pending").await;
    let builder_pid = phase0_bgw_status(&db).await["builder_pid"]
        .as_i64()
        .and_then(|pid| i32::try_from(pid).ok())
        .expect("Phase 0 Builder PID");
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(builder_pid)
        .fetch_one(&db.pool)
        .await
        .expect("terminate Phase 0 Builder");
    assert!(terminated);
    wait_for_phase0_bgw_phase(&db, "aborted").await;
    assert_eq!(
        db.count("phase0_bgw_pin").await,
        0,
        "Helper must observe Builder death and abort its uncommitted pin"
    );
    assert!(
        try_nowait_lock(&db, "phase0_bgw_source").await.is_ok(),
        "Helper must release locks after Builder termination"
    );
}

#[tokio::test]
#[cfg(feature = "phase0-test-hooks")]
async fn test_q1_phase0_bgw_pair_bypasses_saturated_extension_worker_quota() {
    let db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    for (setting, value, expected) in [
        ("pg_trickle.parallel_refresh_mode", "'on'", "on"),
        ("pg_trickle.max_dynamic_refresh_workers", "1", "1"),
        ("pg_trickle.max_parallel_workers", "1", "1"),
        ("pg_trickle.per_database_worker_quota", "1", "1"),
        ("pg_trickle.adaptive_workers", "off", "off"),
        ("pg_trickle.scheduler_interval_ms", "100", "100"),
        ("pg_trickle.min_schedule_seconds", "1", "1"),
        ("pg_trickle.load_shed_threshold", "0", "0"),
    ] {
        db.alter_system_set_and_wait(setting, value, expected).await;
    }
    assert!(
        db.wait_for_scheduler(Duration::from_secs(60)).await,
        "quota-bypass fixture scheduler did not start"
    );
    db.execute_seq(&[
        "CREATE TABLE q1_quota_source(
           id integer PRIMARY KEY,
           delay_seconds double precision NOT NULL
         )",
        "INSERT INTO q1_quota_source VALUES (1, 0)",
    ])
    .await;
    db.create_st(
        "q1_quota_stream",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept,
                count(*)::bigint AS n
           FROM q1_quota_source",
        "1s",
        "FULL",
    )
    .await;
    db.execute("UPDATE q1_quota_source SET delay_seconds = 30")
        .await;
    assert!(
        db.wait_for_condition(
            "ordinary extension worker quota is saturated",
            "SELECT count(*) = 1
               FROM pg_stat_activity
              WHERE backend_type = 'pg_trickle refresh worker'
                AND wait_event = 'PgSleep'",
            Duration::from_secs(60),
            Duration::from_millis(25),
        )
        .await
    );

    create_phase0_bgw_fixture(&db).await;
    let started: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle._phase0_bgw_start(false, false)")
            .fetch_one(&db.pool)
            .await
            .expect("start reserved Phase 0 BGW pair outside worker quota");
    assert_eq!(started["helper_registered"], true);
    assert_eq!(started["builder_registered"], true);
    wait_for_phase0_bgw_phase(&db, "complete").await;
    assert_eq!(
        db.query_scalar::<i64>(
            "SELECT count(*)
               FROM pg_stat_activity
              WHERE backend_type = 'pg_trickle refresh worker'
                AND wait_event = 'PgSleep'",
        )
        .await,
        1,
        "the ordinary dynamic refresh worker remains the sole normal-quota worker"
    );
}

#[tokio::test]
#[cfg(feature = "phase0-test-hooks")]
async fn test_q1_dynamic_worker_spawn_fails_cleanly_when_postgres_slots_are_exhausted() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    assert_postgres_18_7(&db).await;
    for (setting, value) in [
        ("max_worker_processes", "4"),
        ("pg_trickle.parallel_refresh_mode", "'on'"),
        ("pg_trickle.max_dynamic_refresh_workers", "4"),
        ("pg_trickle.max_parallel_workers", "4"),
        ("pg_trickle.per_database_worker_quota", "4"),
        ("pg_trickle.adaptive_workers", "off"),
        ("pg_trickle.scheduler_interval_ms", "100"),
        ("pg_trickle.min_schedule_seconds", "1"),
        ("pg_trickle.load_shed_threshold", "0"),
        ("pg_trickle.auto_backoff", "off"),
    ] {
        db.execute(&format!("ALTER SYSTEM SET {setting} = {value}"))
            .await;
    }
    db.pool.close().await;
    let restarted = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart worker-slot fixture");
    assert!(
        restarted.status.success(),
        "worker-slot fixture restart failed: {}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    assert_eq!(
        db.query_scalar::<String>("SHOW max_worker_processes").await,
        "4"
    );
    assert!(
        db.wait_for_scheduler(Duration::from_secs(30)).await,
        "one per-database scheduler must own the final fixed worker slot"
    );
    let fixed_workers: i64 = db
        .query_scalar(
            "SELECT count(*)
               FROM pg_stat_activity
              WHERE backend_type IN ('pg_trickle launcher', 'pg_trickle scheduler')",
        )
        .await;
    assert_eq!(
        fixed_workers, 2,
        "launcher and database scheduler consume two fixed pg_trickle slots"
    );

    db.execute_seq(&[
        "CREATE TABLE q1_source_a(id integer PRIMARY KEY, delay_seconds double precision NOT NULL)",
        "CREATE TABLE q1_source_b(id integer PRIMARY KEY, delay_seconds double precision NOT NULL)",
        "CREATE TABLE q1_source_c(id integer PRIMARY KEY, delay_seconds double precision NOT NULL)",
        "INSERT INTO q1_source_a VALUES (1, 0)",
        "INSERT INTO q1_source_b VALUES (1, 0)",
        "INSERT INTO q1_source_c VALUES (1, 0)",
    ])
    .await;
    db.create_st(
        "q1_stream_a",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept, count(*)::bigint AS n FROM q1_source_a",
        "1s",
        "FULL",
    )
    .await;
    db.create_st(
        "q1_stream_b",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept, count(*)::bigint AS n FROM q1_source_b",
        "1s",
        "FULL",
    )
    .await;
    db.create_st(
        "q1_stream_c",
        "SELECT pg_sleep(max(delay_seconds))::text AS slept, count(*)::bigint AS n FROM q1_source_c",
        "1s",
        "FULL",
    )
    .await;
    db.execute_seq(&[
        "UPDATE q1_source_a SET delay_seconds = 30",
        "UPDATE q1_source_b SET delay_seconds = 30",
        "UPDATE q1_source_c SET delay_seconds = 30",
    ])
    .await;
    assert!(
        db.wait_for_condition(
            "one dynamic worker consumes the final physical slot",
            "SELECT count(*) = 1
               FROM pg_stat_activity
              WHERE backend_type = 'pg_trickle refresh worker'
                AND wait_event = 'PgSleep'",
            Duration::from_secs(60),
            Duration::from_millis(25),
        )
        .await,
        "one FULL refresh must consume the final physical worker slot"
    );
    assert!(
        db.wait_for_condition(
            "physical background-worker exhaustion cancels spawn",
            "SELECT EXISTS (
               SELECT 1
                 FROM pgtrickle.pgt_scheduler_jobs
                WHERE status = 'CANCELLED'
                  AND COALESCE(outcome_detail, '') LIKE '%Worker spawn failed%'
             )",
            Duration::from_secs(60),
            Duration::from_millis(25),
        )
        .await,
        "scheduler did not observe dynamic worker registration exhaustion"
    );
    let active_refresh_workers: i64 = db
        .query_scalar(
            "SELECT count(*)
               FROM pg_stat_activity
              WHERE backend_type = 'pg_trickle refresh worker'",
        )
        .await;
    assert_eq!(
        active_refresh_workers, 1,
        "the successful Builder must occupy the final physical worker slot"
    );
    create_phase0_bgw_fixture(&db).await;
    let physical_failure: serde_json::Value =
        sqlx::query_scalar("SELECT pgtrickle._phase0_bgw_start(false, false)")
            .fetch_one(&db.pool)
            .await
            .expect("probe Helper registration at physical exhaustion");
    assert_eq!(physical_failure["helper_registered"], false);
    assert_eq!(physical_failure["builder_registered"], false);
    assert_eq!(physical_failure["phase"], "failed");
    assert!(
        db.wait_for_scheduler(Duration::from_secs(5)).await,
        "spawn failure must not stop the per-database scheduler"
    );
}
