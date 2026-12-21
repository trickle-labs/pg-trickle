//! Regression for #1437: the CDC upper LSN and every live source read
//! must represent the same logical input boundary.
//!
//! The existing input_boundary test barrier pauses a manual refresh *after*
//! it chooses the new frontier and *before* its staged CDC / MERGE. Writers
//! commit in that gap. The first refresh must exclude those changes, and
//! subsequent bounded refreshes must converge without FULL fallback.
//!
//! Run: cargo test --test e2e_differential_bound_tests -- --nocapture

mod e2e;

use e2e::E2eDb;
use sqlx::{
    AssertSqlSafe, Connection, PgPool, Postgres, pool::PoolConnection, postgres::PgPoolOptions,
};
use std::time::{Duration, Instant};
use testcontainers::{ImageExt, runners::AsyncRunner};

const INPUT_BOUNDARY: i32 = 1;

#[tokio::test]
async fn test_issue_1761_native_error_fields_survive_preloaded_hooks() {
    let db = E2eDb::new().await;
    e2e::disable_scheduler(&db).await;
    db.execute("DROP EXTENSION pg_trickle CASCADE").await;
    db.execute("CREATE TABLE error_preload_only (id int PRIMARY KEY)")
        .await;
    let error = sqlx::query("INSERT INTO error_preload_only VALUES (1), (1)")
        .execute(&db.pool)
        .await
        .unwrap_err();
    let error = error
        .as_database_error()
        .unwrap()
        .downcast_ref::<sqlx::postgres::PgDatabaseError>();
    assert_eq!(error.constraint(), Some("error_preload_only_pkey"));
    db.execute("DROP TABLE error_preload_only").await;
    let db = db.with_extension().await;
    let version: String = db.query_scalar("SHOW server_version").await;
    let control = testcontainers_modules::postgres::Postgres::default()
        .with_tag(version.split_whitespace().next().unwrap())
        .start()
        .await
        .expect("start PostgreSQL control");
    let port = control.get_host_port_ipv4(5432).await.unwrap();
    let native_url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let native = PgPool::connect(&native_url).await.unwrap();
    let (native_driver, native_connection) =
        tokio_postgres::connect(&native_url, tokio_postgres::NoTls)
            .await
            .unwrap();
    let (loaded_driver, loaded_connection) =
        tokio_postgres::connect(db.connection_string(), tokio_postgres::NoTls)
            .await
            .unwrap();
    let native_task = tokio::spawn(native_connection);
    let loaded_task = tokio::spawn(loaded_connection);
    let setup = "CREATE TABLE error_fields (id int PRIMARY KEY, required int NOT NULL, checked int CONSTRAINT positive CHECK (checked > 0));
      INSERT INTO error_fields VALUES (1, 1, 1);
      CREATE TABLE error_child (id int CONSTRAINT error_child_fk REFERENCES error_fields(id));
      CREATE TABLE error_exclusion (span int4range, CONSTRAINT error_exclusion_overlap EXCLUDE USING gist (span WITH &&));
      INSERT INTO error_exclusion VALUES ('[1,4)');
      CREATE DOMAIN error_domain AS int CONSTRAINT domain_positive CHECK (VALUE > 0);
      CREATE TABLE error_domain_table (value error_domain);
      CREATE TABLE error_trigger_source (id int);
      CREATE FUNCTION error_nested_trigger() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN INSERT INTO error_fields VALUES (NEW.id, 1, 1); RETURN NEW; END $$;
      CREATE TRIGGER error_nested AFTER INSERT ON error_trigger_source
        FOR EACH ROW EXECUTE FUNCTION error_nested_trigger();
      CREATE FUNCTION error_fields_diagnostics(command text) RETURNS text[] LANGUAGE plpgsql AS $$
      DECLARE code text; schema_name text; table_name text; column_name text; datatype_name text;
        constraint_name text; message text; detail text; hint text;
      BEGIN
        BEGIN EXECUTE command;
        EXCEPTION WHEN OTHERS THEN
          GET STACKED DIAGNOSTICS code = RETURNED_SQLSTATE, schema_name = SCHEMA_NAME,
            table_name = TABLE_NAME, column_name = COLUMN_NAME, datatype_name = PG_DATATYPE_NAME,
            constraint_name = CONSTRAINT_NAME, message = MESSAGE_TEXT, detail = PG_EXCEPTION_DETAIL,
            hint = PG_EXCEPTION_HINT;
          RETURN ARRAY[code, schema_name, table_name, column_name, datatype_name, constraint_name, message, detail, hint];
        END;
        RETURN NULL;
      END $$";
    for pool in [&native, &db.pool] {
        sqlx::raw_sql(setup).execute(pool).await.unwrap();
    }

    for (sql, code, table, column, datatype, constraint) in [
        (
            "INSERT INTO error_fields VALUES (1, 1, 1)",
            "23505",
            Some("error_fields"),
            None,
            None,
            Some("error_fields_pkey"),
        ),
        (
            "INSERT INTO error_fields VALUES (2, NULL, 1)",
            "23502",
            Some("error_fields"),
            Some("required"),
            None,
            None,
        ),
        (
            "INSERT INTO error_fields VALUES (2, 1, 0)",
            "23514",
            Some("error_fields"),
            None,
            None,
            Some("positive"),
        ),
        (
            "INSERT INTO error_child VALUES (99)",
            "23503",
            Some("error_child"),
            None,
            None,
            Some("error_child_fk"),
        ),
        (
            "INSERT INTO error_exclusion VALUES ('[2,5)')",
            "23P01",
            Some("error_exclusion"),
            None,
            None,
            Some("error_exclusion_overlap"),
        ),
        (
            "INSERT INTO error_domain_table VALUES (-1)",
            "23514",
            None,
            None,
            Some("error_domain"),
            Some("domain_positive"),
        ),
        (
            "WITH w AS (INSERT INTO error_fields VALUES (1, 1, 1) RETURNING id) SELECT count(*) FROM w",
            "23505",
            Some("error_fields"),
            None,
            None,
            Some("error_fields_pkey"),
        ),
        (
            "INSERT INTO error_trigger_source VALUES (1)",
            "23505",
            Some("error_fields"),
            None,
            None,
            Some("error_fields_pkey"),
        ),
    ] {
        let error = sqlx::query(sql).execute(&db.pool).await.unwrap_err();
        let error = error
            .as_database_error()
            .unwrap()
            .downcast_ref::<sqlx::postgres::PgDatabaseError>();
        assert_eq!(error.code(), code, "{sql}");
        assert_eq!(error.schema(), Some("public"), "{sql}");
        assert_eq!(error.table(), table, "{sql}");
        assert_eq!(error.column(), column, "{sql}");
        assert_eq!(error.data_type(), datatype, "{sql}");
        assert_eq!(error.constraint(), constraint, "{sql}");
        let native_error = sqlx::query(sql).execute(&native).await.unwrap_err();
        let native_error = native_error
            .as_database_error()
            .unwrap()
            .downcast_ref::<sqlx::postgres::PgDatabaseError>();
        assert_eq!(error_fields(error), error_fields(native_error), "{sql}");
        let loaded_error = loaded_driver.simple_query(sql).await.unwrap_err();
        let native_error = native_driver.simple_query(sql).await.unwrap_err();
        assert_eq!(
            tokio_error_fields(loaded_error.as_db_error().unwrap()),
            tokio_error_fields(native_error.as_db_error().unwrap()),
            "tokio-postgres: {sql}"
        );
        let loaded: Vec<String> = sqlx::query_scalar("SELECT error_fields_diagnostics($1)")
            .bind(sql)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        let original: Vec<String> = sqlx::query_scalar("SELECT error_fields_diagnostics($1)")
            .bind(sql)
            .fetch_one(&native)
            .await
            .unwrap();
        assert_eq!(loaded, original, "stacked diagnostics: {sql}");
    }

    db.create_st(
        "error_fields_live",
        "SELECT id, required, checked FROM error_fields",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let sql = "INSERT INTO error_fields VALUES (1, 1, 1)";
    let actual = sqlx::query(sql).execute(&db.pool).await.unwrap_err();
    let expected = sqlx::query(sql).execute(&native).await.unwrap_err();
    assert_eq!(
        error_fields(actual.as_database_error().unwrap().downcast_ref()),
        error_fields(expected.as_database_error().unwrap().downcast_ref()),
        "tracked table error"
    );
    let mut chained = db.pool.acquire().await.unwrap();
    sqlx::query("LOAD 'auto_explain'")
        .execute(&mut *chained)
        .await
        .unwrap();
    let chained_error = sqlx::query(sql).execute(&mut *chained).await.unwrap_err();
    assert_eq!(
        error_fields(chained_error.as_database_error().unwrap().downcast_ref()),
        error_fields(expected.as_database_error().unwrap().downcast_ref()),
        "chained executor hooks"
    );
    drop(chained);

    let mut reverse = E2eDb::new_dedicated().await.with_extension().await;
    reverse
        .execute("ALTER SYSTEM SET shared_preload_libraries = 'auto_explain', 'pg_trickle'")
        .await;
    let restart = tokio::process::Command::new("docker")
        .args(["restart", reverse.container_id()])
        .output()
        .await
        .expect("restart with reversed hook order");
    assert!(
        restart.status.success(),
        "restart with reversed hook order failed"
    );
    reverse.pool = reverse.reconnect_after_restart().await;
    sqlx::raw_sql(setup).execute(&reverse.pool).await.unwrap();
    reverse
        .create_st(
            "error_fields_reverse_live",
            "SELECT id, required, checked FROM error_fields",
            "1h",
            "DIFFERENTIAL",
        )
        .await;
    let reverse_error = sqlx::query(sql).execute(&reverse.pool).await.unwrap_err();
    assert_eq!(
        error_fields(reverse_error.as_database_error().unwrap().downcast_ref()),
        error_fields(expected.as_database_error().unwrap().downcast_ref()),
        "reverse chained executor hooks"
    );
    let reverse_diagnostics: Vec<String> =
        sqlx::query_scalar("SELECT error_fields_diagnostics($1)")
            .bind(sql)
            .fetch_one(&reverse.pool)
            .await
            .unwrap();
    let native_diagnostics: Vec<String> = sqlx::query_scalar("SELECT error_fields_diagnostics($1)")
        .bind(sql)
        .fetch_one(&native)
        .await
        .unwrap();
    assert_eq!(
        reverse_diagnostics, native_diagnostics,
        "reverse hook diagnostics"
    );
    assert_eq!(
        copy_error_fields(&db.pool).await,
        copy_error_fields(&native).await
    );
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("SAVEPOINT issue1761")
        .execute(&mut *tx)
        .await
        .unwrap();
    let savepoint_error = sqlx::query(sql).execute(&mut *tx).await.unwrap_err();
    assert_eq!(
        error_fields(savepoint_error.as_database_error().unwrap().downcast_ref()),
        error_fields(expected.as_database_error().unwrap().downcast_ref()),
        "savepoint error"
    );
    sqlx::query("ROLLBACK TO SAVEPOINT issue1761")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO error_fields VALUES (3, 1, 1)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    db.execute("SELECT pgtrickle.refresh_stream_table('error_fields_live')")
        .await;
    assert!(
        db.query_scalar::<bool>("SELECT EXISTS (SELECT 1 FROM error_fields_live WHERE id = 3)")
            .await
    );
    drop((native_driver, loaded_driver));
    native_task.await.unwrap().unwrap();
    loaded_task.await.unwrap().unwrap();
}

async fn copy_error_fields(pool: &PgPool) -> Vec<Option<String>> {
    let mut conn = pool.acquire().await.unwrap();
    let mut copy = conn
        .copy_in_raw("COPY error_fields FROM STDIN")
        .await
        .unwrap();
    copy.send(b"1\t1\t1\n".as_slice()).await.unwrap();
    let error = copy.finish().await.unwrap_err();
    error_fields(error.as_database_error().unwrap().downcast_ref())
}

fn error_fields(error: &sqlx::postgres::PgDatabaseError) -> Vec<Option<String>> {
    let mut fields: Vec<_> = [
        Some(error.code()),
        Some(error.message()),
        error.detail(),
        error.hint(),
        error.schema(),
        error.table(),
        error.column(),
        error.data_type(),
        error.constraint(),
        error.file(),
        error.routine(),
        error.r#where(),
    ]
    .into_iter()
    .map(|field| field.map(str::to_owned))
    .collect();
    fields.push(error.line().map(|line| line.to_string()));
    fields.push(error.position().map(|position| format!("{position:?}")));
    fields.push(Some(format!("{:?}", error.severity())));
    fields
}

fn tokio_error_fields(error: &tokio_postgres::error::DbError) -> Vec<Option<String>> {
    let mut fields: Vec<_> = [
        Some(error.code().code()),
        Some(error.severity()),
        Some(error.message()),
        error.detail(),
        error.hint(),
        error.schema(),
        error.table(),
        error.column(),
        error.datatype(),
        error.constraint(),
        error.file(),
        error.routine(),
        error.where_(),
    ]
    .into_iter()
    .map(|field| field.map(str::to_owned))
    .collect();
    fields.push(error.line().map(|line| line.to_string()));
    fields.push(error.position().map(|position| format!("{position:?}")));
    fields
}
const BOUNDED_SOURCE_PROBED: i32 = 7;
#[cfg(not(feature = "light-e2e"))]
const BOUNDED_STAGE_BATCH: i32 = 8;
#[cfg(not(feature = "light-e2e"))]
const BOUNDED_STAGE_SPILL: i32 = 9;
type RefreshObservations = Option<(i64, i64, i64, i64)>;
type PinnedRefreshTask = tokio::task::JoinHandle<(PoolConnection<Postgres>, RefreshObservations)>;
type PollingSnapshotMetrics = (
    i64,
    f64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    f64,
    i64,
    i64,
    f64,
    f64,
    i64,
    i64,
    i64,
);

async fn refresh_on_connection(
    connection: &mut PoolConnection<Postgres>,
    st: &'static str,
    barrier: bool,
    scan_relation: Option<&'static str>,
) -> RefreshObservations {
    // Use a tracked transaction so a failed assertion rolls back instead of
    // returning a pooled connection with an open refresh transaction.
    let mut transaction = connection.begin().await.expect("begin refresh transaction");
    sqlx::query("SET LOCAL statement_timeout = '60s'")
        .execute(&mut *transaction)
        .await
        .expect("bound refresh statement");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *transaction)
        .await
        .expect("force differential strategy");
    if matches!(st, "bound_poll_st" | "bound_delete_st") {
        sqlx::query("SET LOCAL work_mem = '1MB'")
            .execute(&mut *transaction)
            .await
            .expect("bound refresh work memory");
    }
    if st == "bound_poll_st" {
        sqlx::query("SET LOCAL pg_trickle.matview_polling = on")
            .execute(&mut *transaction)
            .await
            .expect("enable materialized-view polling in refresh session");
    }
    if barrier {
        sqlx::query("SET LOCAL pg_trickle.test_chaos_phase = 'input_boundary'")
            .execute(&mut *transaction)
            .await
            .expect("set input boundary test phase");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL pg_trickle.test_chaos_for_table = '{st}'"
        )))
        .execute(&mut *transaction)
        .await
        .expect("enable input boundary test barrier");
    }
    let scan_counts_before = if let Some(relation) = scan_relation {
        Some(
            sqlx::query_as::<_, (i64, i64, i64, i64)>(
                "SELECT
                   COALESCE((SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint,
                   COALESCE((SELECT idx_scan FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint,
                   COALESCE((SELECT seq_tup_read FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint,
                   COALESCE((SELECT idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint",
            )
            .bind(relation)
            .fetch_one(&mut *transaction)
            .await
            .expect("read pre-refresh transaction-local scan counts"),
        )
    } else {
        None
    };
    // Keep the transaction open until after transaction-local observations
    // have been collected from the backend that executed the MERGE.
    sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
        .bind(st)
        .execute(&mut *transaction)
        .await
        .expect("differential refresh");

    if matches!(
        st,
        "bound_delete_st"
            | "bound_poll_st"
            | "bound_update_st"
            | "bound_bag_down"
            | "bound_bag_delete_down"
    ) && barrier
    {
        let lingering: Vec<(String, String)> = sqlx::query_as(
            "SELECT relname::text, relkind::text FROM pg_catalog.pg_class
             WHERE relnamespace = pg_my_temp_schema()
               AND relname LIKE '__pgt_bound_%'
             ORDER BY relname",
        )
        .fetch_all(&mut *transaction)
        .await
        .expect("check for lingering bounded source relations");
        assert!(
            lingering.is_empty(),
            "future CDC must stay in a lazy view cleaned up before return, found: {lingering:?}",
        );
    }
    let scan_counts = if let Some(relation) = scan_relation {
        Some(
            sqlx::query_as::<_, (i64, i64, i64, i64)>(
                "SELECT
                   COALESCE((SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint,
                   COALESCE((SELECT idx_scan FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint,
                   COALESCE((SELECT seq_tup_read FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint,
                   COALESCE((SELECT idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relid = to_regclass($1)), 0)::bigint",
            )
            .bind(relation)
            .fetch_one(&mut *transaction)
            .await
            .expect("read refresh-backend transaction-local scan counts"),
        )
    } else {
        None
    };
    transaction.commit().await.expect("commit bounded refresh");
    scan_counts.zip(scan_counts_before).map(
        |((seq_scan, idx_scan, seq_tup_read, idx_tup_fetch), before)| {
            (
                seq_scan.saturating_sub(before.0),
                idx_scan.saturating_sub(before.1),
                seq_tup_read.saturating_sub(before.2),
                idx_tup_fetch.saturating_sub(before.3),
            )
        },
    )
}

async fn refresh_with_optional_barrier(pool: &PgPool, st: &'static str, barrier: bool) {
    let mut connection = pool.acquire().await.expect("acquire refresh connection");
    refresh_on_connection(&mut connection, st, barrier, None).await;
}

async fn polling_snapshot_metrics(db: &E2eDb, snapshot_table: &str) -> PollingSnapshotMetrics {
    let (schema, relation) = snapshot_table
        .split_once('.')
        .unwrap_or(("", snapshot_table));
    let schema = schema.trim_matches('"');
    let relation = relation.trim_matches('"');
    sqlx::query_as(
        r#"SELECT
            COALESCE(sum(rows) FILTER (WHERE query ILIKE 'INSERT INTO pg_temp.%__pgt_poll_%'), 0)::bigint,
            COALESCE(sum(total_exec_time) FILTER (WHERE query ILIKE 'INSERT INTO pg_temp.%__pgt_poll_%'), 0)::float8,
            COALESCE(sum(rows) FILTER (WHERE query ILIKE 'INSERT INTO "' || $1 || '".' || $2 || ' %' OR query ILIKE 'INSERT INTO "' || $1 || '"."' || $2 || '" %' OR query ILIKE 'INSERT INTO ' || $1 || '.' || $2 || ' %' OR query ILIKE 'INSERT INTO ' || $1 || '."' || $2 || '" %'), 0)::bigint,
            COALESCE(sum(wal_bytes) FILTER (WHERE query ILIKE 'INSERT INTO "' || $1 || '".' || $2 || ' %' OR query ILIKE 'INSERT INTO "' || $1 || '"."' || $2 || '" %' OR query ILIKE 'INSERT INTO ' || $1 || '.' || $2 || ' %' OR query ILIKE 'INSERT INTO ' || $1 || '."' || $2 || '" %'), 0)::bigint,
            COALESCE(sum(calls) FILTER (WHERE query ILIKE 'TRUNCATE "' || $1 || '".' || $2 OR query ILIKE 'TRUNCATE "' || $1 || '"."' || $2 || '"' OR query ILIKE 'TRUNCATE ' || $1 || '.' || $2 OR query ILIKE 'TRUNCATE ' || $1 || '."' || $2 || '"'), 0)::bigint,
            COALESCE(sum(wal_bytes) FILTER (WHERE query ILIKE 'TRUNCATE "' || $1 || '".' || $2 OR query ILIKE 'TRUNCATE "' || $1 || '"."' || $2 || '"' OR query ILIKE 'TRUNCATE ' || $1 || '.' || $2 OR query ILIKE 'TRUNCATE ' || $1 || '."' || $2 || '"'), 0)::bigint,
            COALESCE(sum(rows) FILTER (WHERE query ILIKE 'INSERT INTO %changes_%' AND query ILIKE '%EXCEPT ALL%'), 0)::bigint,
            COALESCE(sum(wal_bytes) FILTER (WHERE query ILIKE 'INSERT INTO %changes_%' AND query ILIKE '%EXCEPT ALL%'), 0)::bigint,
            COALESCE(sum(total_exec_time) FILTER (WHERE query ILIKE 'INSERT INTO %changes_%' AND query ILIKE '%EXCEPT ALL%'), 0)::float8,
            COALESCE(sum(temp_blks_read) FILTER (WHERE query ILIKE 'INSERT INTO %changes_%' AND query ILIKE '%EXCEPT ALL%'), 0)::bigint,
            COALESCE(sum(temp_blks_written) FILTER (WHERE query ILIKE 'INSERT INTO %changes_%' AND query ILIKE '%EXCEPT ALL%'), 0)::bigint,
            COALESCE(sum(total_exec_time) FILTER (WHERE query ILIKE 'SELECT NOT EXISTS (%record_send%' AND query ILIKE '%' || $2 || '%'), 0)::float8,
            COALESCE(sum(total_exec_time) FILTER (WHERE query ILIKE '%typsend%' AND query ILIKE '%provolatile%'), 0)::float8,
            COALESCE(sum(wal_bytes), 0)::bigint,
            COALESCE(sum(temp_blks_read), 0)::bigint,
            COALESCE(sum(temp_blks_written), 0)::bigint
         FROM pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())"#,
    )
    .bind(schema)
    .bind(relation)
    .fetch_one(&db.pool)
    .await
    .expect("collect polling performance counters")
}

async fn pgt_id(db: &E2eDb, st: &'static str) -> i32 {
    let id: i64 =
        sqlx::query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1")
            .bind(st)
            .fetch_one(&db.pool)
            .await
            .expect("read stream pgt id");
    i32::try_from(id).expect("fixture pgt id fits advisory lock key")
}

async fn hold_phase(
    db: &E2eDb,
    id: i32,
    phase: &'static str,
    lock_key: i32,
) -> (PoolConnection<Postgres>, i32) {
    let mut connection = db.pool.acquire().await.expect("acquire barrier connection");
    // Session advisory locks survive transaction rollback. Never return a
    // session that might still hold the barrier to the pool on test failure.
    connection.close_on_drop();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await
        .expect("read blocker backend pid");
    sqlx::query("SELECT pg_advisory_lock($1, $2)")
        .bind(id)
        .bind(lock_key)
        .execute(&mut *connection)
        .await
        .unwrap_or_else(|_| panic!("hold {phase} barrier"));
    (connection, pid)
}

async fn hold_boundary(db: &E2eDb, id: i32) -> (PoolConnection<Postgres>, i32) {
    hold_phase(db, id, "input_boundary", INPUT_BOUNDARY).await
}

async fn wait_for_phase(db: &E2eDb, id: i32, blocker_pid: i32, phase: &str) {
    let pattern = format!("pgt_atomicity:{id}:{phase}:%");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let observed: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity a \
                 WHERE a.application_name LIKE $1 AND a.wait_event_type = 'Lock' \
                   AND $2 = ANY(pg_blocking_pids(a.pid)))",
            )
            .bind(&pattern)
            .bind(blocker_pid)
            .fetch_one(&db.pool)
            .await
            .expect("inspect advisory barrier");
            if observed {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("manual refresh did not stop at {phase}"));
}

async fn wait_for_input_boundary(db: &E2eDb, id: i32, blocker_pid: i32) {
    wait_for_phase(db, id, blocker_pid, "input_boundary").await;
}

async fn release_phase(connection: &mut PoolConnection<Postgres>, id: i32, lock_key: i32) {
    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1, $2)")
        .bind(id)
        .bind(lock_key)
        .fetch_one(&mut **connection)
        .await
        .expect("release refresh barrier");
    assert!(released, "advisory barrier must have been held");
}

async fn release_boundary(connection: &mut PoolConnection<Postgres>, id: i32) {
    release_phase(connection, id, INPUT_BOUNDARY).await;
}

async fn start_bounded_refresh(
    db: &E2eDb,
    st: &'static str,
) -> (PoolConnection<Postgres>, i32, tokio::task::JoinHandle<()>) {
    let id = pgt_id(db, st).await;
    let (blocker, pid) = hold_boundary(db, id).await;
    let pool = db.pool.clone();
    let task = tokio::spawn(async move {
        refresh_with_optional_barrier(&pool, st, true).await;
    });
    wait_for_input_boundary(db, id, pid).await;
    (blocker, id, task)
}

async fn finish_bounded_refresh(
    blocker: &mut PoolConnection<Postgres>,
    id: i32,
    mut task: tokio::task::JoinHandle<()>,
) {
    release_boundary(blocker, id).await;
    match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
        Ok(result) => result.expect("bounded refresh task panicked"),
        Err(_) => {
            task.abort();
            panic!("bounded refresh timed out");
        }
    }
}

async fn start_bounded_refresh_on_connection(
    db: &E2eDb,
    st: &'static str,
    mut connection: PoolConnection<Postgres>,
    scan_relation: Option<&'static str>,
) -> (PoolConnection<Postgres>, i32, PinnedRefreshTask) {
    let id = pgt_id(db, st).await;
    let (blocker, pid) = hold_boundary(db, id).await;
    let task = tokio::spawn(async move {
        let observations = refresh_on_connection(&mut connection, st, true, scan_relation).await;
        (connection, observations)
    });
    wait_for_input_boundary(db, id, pid).await;
    (blocker, id, task)
}

async fn finish_bounded_refresh_on_connection(
    blocker: &mut PoolConnection<Postgres>,
    id: i32,
    mut task: PinnedRefreshTask,
) -> (PoolConnection<Postgres>, RefreshObservations) {
    release_boundary(blocker, id).await;
    match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
        Ok(result) => result.expect("bounded refresh task panicked"),
        Err(_) => {
            task.abort();
            panic!("bounded refresh timed out");
        }
    }
}

async fn refresh_normally(db: &E2eDb, st: &'static str) {
    refresh_with_optional_barrier(&db.pool, st, false).await;
}

async fn assert_no_full_fallback(db: &E2eDb, st: &str) {
    let fallbacks: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM pgtrickle.pgt_refresh_history \
         WHERE was_full_fallback = true \
           AND pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1)",
    )
    .bind(st)
    .fetch_one(&db.pool)
    .await
    .expect("read refresh history");
    assert_eq!(fallbacks, 0, "race must not be hidden by a FULL fallback");
}

async fn extremum_case(minimum: bool) {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_src(id int PRIMARY KEY, g int, v numeric)")
        .await;
    db.execute("INSERT INTO bound_src SELECT i, i % 3, i FROM generate_series(1, 30) i")
        .await;
    let function = if minimum { "min" } else { "max" };
    let query = format!(
        "SELECT g, {function}(v) AS ex, sum(v) AS s, count(*) AS n \
         FROM bound_src GROUP BY g"
    );
    db.create_st("bound_ext_st", &query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_ext_st'])")
        .await;
    // First window deletes a real old extremum (the rescan is required).
    if minimum {
        db.execute("DELETE FROM bound_src WHERE id = 3").await;
    } else {
        db.execute("DELETE FROM bound_src WHERE id = 30").await;
    }

    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_ext_st").await;
    // Committed after the new frontier but before DVM executes.
    let future = if minimum { -1000 } else { 1000 };
    sqlx::query("INSERT INTO bound_src VALUES (9999, 0, $1)")
        .bind(future)
        .execute(&db.pool)
        .await
        .expect("commit future extreme");
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    // Even though the source now contains a future extreme, this materialized
    // result corresponds to the earlier NEW frontier, not the live source.
    let ex: i64 = sqlx::query_scalar("SELECT ex::bigint FROM bound_ext_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read bounded extreme");
    assert_eq!(ex, if minimum { 6 } else { 27 });

    // In the next window that temporary row is both inserted and deleted.
    // No further delta will repair a wrongly included extremum.
    db.execute("DELETE FROM bound_src WHERE id = 9999").await;
    refresh_normally(&db, "bound_ext_st").await;
    refresh_normally(&db, "bound_ext_st").await;
    db.assert_st_matches_query("bound_ext_st", &query).await;
    assert_no_full_fallback(&db, "bound_ext_st").await;
}

#[tokio::test]
async fn max_excludes_future_insert_and_converges() {
    extremum_case(false).await;
}

#[tokio::test]
async fn min_excludes_future_insert_and_converges() {
    extremum_case(true).await;
}

/// An admitted BYPASSRLS owner must receive the eligible insert even when
/// the row no longer exists in the live table at CDC staging time.
#[tokio::test]
async fn test_rls_bypass_preserves_insert_deleted_after_bound() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_rls_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO bound_rls_src VALUES (1, 1, 10)")
        .await;
    db.execute("ALTER TABLE bound_rls_src ENABLE ROW LEVEL SECURITY")
        .await;
    db.execute("ALTER TABLE bound_rls_src FORCE ROW LEVEL SECURITY")
        .await;
    db.execute("CREATE POLICY deny_all ON bound_rls_src USING (false)")
        .await;
    let query = "SELECT g, sum(v) AS total, count(*) AS n FROM bound_rls_src GROUP BY g";
    db.create_st("bound_rls_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_rls_st'])")
        .await;
    db.execute("INSERT INTO bound_rls_src VALUES (2, 1, 20)")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_rls_st").await;
    db.execute("DELETE FROM bound_rls_src WHERE id = 2").await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let bounded: (i64, i64) = sqlx::query_as("SELECT total, n FROM bound_rls_st WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read owner-visible bounded aggregate");
    assert_eq!(bounded, (30, 2));
    refresh_normally(&db, "bound_rls_st").await;
    db.assert_st_matches_query("bound_rls_st", query).await;
    assert_no_full_fallback(&db, "bound_rls_st").await;
}

#[tokio::test]
async fn max_restores_future_deleted_row_in_current_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_del_src(id int PRIMARY KEY, g int, v int, payload text)")
        .await;
    db.execute("INSERT INTO bound_del_src SELECT i, i % 3, i, repeat(md5(i::text), 16) FROM generate_series(1, 3000) i")
        .await;
    let query = "SELECT g, max(v) AS ex, sum(v) AS s, count(*) AS n, \
                        sum(length(payload)) AS payload_bytes \
                 FROM bound_del_src GROUP BY g";
    db.create_st("bound_delete_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_delete_st'])")
        .await;
    db.execute("DELETE FROM bound_del_src WHERE id = 3000")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_delete_st").await;

    // The next largest value is deleted *after* the new frontier. A bounded
    // rescan must restore its D image even though the live table lacks it.
    db.execute("DELETE FROM bound_del_src WHERE id BETWEEN 2700 AND 2999")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let (ex, n, payload_bytes): (i32, i64, i64) =
        sqlx::query_as("SELECT ex, n, payload_bytes FROM bound_delete_st WHERE g = 0")
            .fetch_one(&db.pool)
            .await
            .expect("read bounded max after future delete");
    assert_eq!((ex, n, payload_bytes), (2997, 999, 999 * 512));

    refresh_normally(&db, "bound_delete_st").await;
    db.assert_st_matches_query("bound_delete_st", query).await;
    assert_no_full_fallback(&db, "bound_delete_st").await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn bounded_reader_ignores_other_consumers_columns() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE bound_cols_src(id int PRIMARY KEY, v int NOT NULL, extra text)")
        .await;
    db.execute("INSERT INTO bound_cols_src SELECT i, i, repeat(md5(i::text), 16) FROM generate_series(1, 200) i")
        .await;
    db.create_st(
        "bound_cols_other",
        "SELECT id, extra FROM bound_cols_src",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    let query = "SELECT max(s.v) AS ex, count(s.v) AS n FROM bound_cols_src s";
    db.create_st("bound_cols_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_cols_other', 'public.bound_cols_st'])")
        .await;
    let (captured, used): (bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT FROM pg_attribute a JOIN pgtrickle.pgt_change_tracking c \
           ON a.attrelid = to_regclass(format('pgtrickle_changes.%I', 'changes_' || c.source_stable_name)) \
           WHERE c.source_relid = 'bound_cols_src'::regclass \
             AND a.attname = 'extra' AND NOT a.attisdropped), \
         'extra' = ANY(d.columns_used) \
         FROM pgtrickle.pgt_dependencies d JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
         WHERE t.pgt_name = 'bound_cols_st' AND d.source_relid = 'bound_cols_src'::regclass",
    )
    .fetch_one(&db.pool)
    .await
    .expect("inspect shared capture and stream column usage");
    assert!(
        captured && !used,
        "fixture must capture an unrelated column"
    );
    db.execute("DELETE FROM bound_cols_src WHERE id = 200")
        .await;
    let mut connection = db.pool.acquire().await.expect("acquire refresh connection");
    for setting in [
        "LOAD 'auto_explain'",
        "SET auto_explain.log_min_duration = 0",
        "SET auto_explain.log_nested_statements = on",
    ] {
        sqlx::query(setting)
            .execute(&mut *connection)
            .await
            .expect("enable nested query logging");
    }
    let (mut blocker, id, refresh) =
        start_bounded_refresh_on_connection(&db, "bound_cols_st", connection, None).await;
    db.execute("UPDATE bound_cols_src SET extra = extra || 'x' WHERE id <= 100")
        .await;
    db.execute("DELETE FROM bound_cols_src WHERE id = 199")
        .await;
    db.execute("UPDATE bound_cols_src SET v = 10000 WHERE id = 198")
        .await;
    let (_connection, _) = finish_bounded_refresh_on_connection(&mut blocker, id, refresh).await;
    let logs = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("read nested query logs");
    assert!(logs.status.success());
    let logs = String::from_utf8_lossy(&logs.stderr);
    let scan = logs
        .lines()
        .find(|line| {
            line.contains("Query Text: SELECT c.\"__pgt_row_id\"") && line.contains("changes_")
        })
        .expect("find bounded future CDC query");
    assert!(
        scan.contains("c.\"v\"") && !scan.contains("c.\"extra\""),
        "unexpected projection: {scan}"
    );
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_cols_st")
        .fetch_one(&db.pool)
        .await
        .expect("read bounded projection");
    assert_eq!(bounded, (199, 199));
    refresh_normally(&db, "bound_cols_st").await;
    db.assert_st_matches_query("bound_cols_st", query).await;
    assert_no_full_fallback(&db, "bound_cols_st").await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn bounded_reader_cancelled_batch_recovers_on_same_backend() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    for (suffix, polling, expected_mode, spill) in [
        ("cdc", false, 1, false),
        ("poll", true, 2, false),
        ("cdc_spill", false, 1, true),
        ("poll_spill", true, 2, true),
    ] {
        let (phase, lock_key) = if spill {
            ("bounded_stage_spill", BOUNDED_STAGE_SPILL)
        } else {
            ("bounded_stage_batch", BOUNDED_STAGE_BATCH)
        };
        // A retained inline payload makes the spill case exceed work_mem even
        // when the reader projects away unrelated columns.
        let size: i32 = if spill { 5000 } else { 200 };
        let source = format!("cancel_batch_{suffix}_src");
        let view = format!("cancel_batch_{suffix}_mv");
        let st = format!("cancel_batch_{suffix}_st");
        db.execute(&format!(
            "CREATE TABLE {source}(id int PRIMARY KEY, v int NOT NULL, payload text NOT NULL)"
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO {source} SELECT i, i, repeat(md5(i::text), 16) FROM generate_series(1, {size}) i"
        ))
        .await;
        let relation = if polling {
            db.execute(&format!(
                "CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {source}"
            ))
            .await;
            db.execute(&format!("CREATE UNIQUE INDEX ON {view}(id)"))
                .await;
            &view
        } else {
            &source
        };
        let query = format!(
            "SELECT max(v) AS ex, count(*) AS n, sum(length(payload)) AS bytes FROM {relation}"
        );
        db.try_execute_with_config(
            &["SET pg_trickle.matview_polling = on"],
            &format!(
                "SELECT pgtrickle.create_stream_table('{st}', $${query}$$, '1h', 'DIFFERENTIAL')"
            ),
        )
        .await
        .expect("create cancellation fixture");
        db.execute(&format!(
            "SELECT pgtrickle.pause_scheduler(ARRAY['public.{st}'])"
        ))
        .await;
        db.execute(&format!("DELETE FROM {source} WHERE id = {size}"))
            .await;
        if polling {
            db.execute(&format!("REFRESH MATERIALIZED VIEW CONCURRENTLY {view}"))
                .await;
        }
        let id: i64 = sqlx::query_scalar(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = $1",
        )
        .bind(&st)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let id = i32::try_from(id).unwrap();
        let frontier_before: Option<String> = sqlx::query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        )
        .bind(i64::from(id))
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let (mut boundary, boundary_pid) = hold_boundary(&db, id).await;
        let (mut batch, batch_pid) = hold_phase(&db, id, phase, lock_key).await;
        let mut connection = db.pool.acquire().await.unwrap();
        let refresh_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        let portals_before: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_cursors")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        let leftovers_before: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_class WHERE relnamespace = pg_my_temp_schema() \
             AND relname LIKE '__pgt_%'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        let temp_prefix = format!("pgsql_tmp{refresh_pid}.");
        let temp_files_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pg_ls_tmpdir() WHERE starts_with(name, $1)")
                .bind(&temp_prefix)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        let task_st = st.clone();
        let task = tokio::spawn(async move {
            let mut tx = connection.begin().await.unwrap();
            for setting in [
                "SET LOCAL statement_timeout = '60s'",
                "SET LOCAL work_mem = '1MB'",
                "SET LOCAL pg_trickle.matview_polling = on",
                "SET LOCAL pg_trickle.refresh_strategy = 'differential'",
                "SET LOCAL temp_tablespaces = ''",
            ] {
                sqlx::query(setting).execute(&mut *tx).await.unwrap();
            }
            sqlx::query("SELECT set_config('pg_trickle.test_chaos_phase', $1, true)")
                .bind(phase)
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("SELECT set_config('pg_trickle.test_chaos_for_table', $1, true)")
                .bind(&task_st)
                .execute(&mut *tx)
                .await
                .unwrap();
            let result = sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
                .bind(&task_st)
                .execute(&mut *tx)
                .await;
            tx.rollback().await.unwrap();
            (connection, result)
        });
        wait_for_input_boundary(&db, id, boundary_pid).await;
        if polling {
            db.execute(&format!(
                "INSERT INTO {source} VALUES ({}, 10000, repeat('x', 512))",
                size + 1
            ))
            .await;
            db.execute(&format!("REFRESH MATERIALIZED VIEW CONCURRENTLY {view}"))
                .await;
        } else {
            let upper = size - 1;
            let lower = if spill { size / 4 } else { upper };
            db.execute(&format!(
                "DELETE FROM {source} WHERE id BETWEEN {lower} AND {upper}"
            ))
            .await;
        }
        release_boundary(&mut boundary, id).await;
        wait_for_phase(&db, id, batch_pid, phase).await;
        let app: String =
            sqlx::query_scalar("SELECT application_name FROM pg_stat_activity WHERE pid = $1")
                .bind(refresh_pid)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert!(
            app.ends_with(&format!("rows={expected_mode}")),
            "wrong reader mode: {app}"
        );
        if spill {
            let active_files: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_ls_tmpdir() WHERE starts_with(name, $1)",
            )
            .bind(&temp_prefix)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert!(
                active_files > temp_files_before,
                "spill checkpoint must have a live temporary file"
            );
        }
        let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
            .bind(refresh_pid)
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(cancelled);
        let (mut connection, result) = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("cancelled refresh returned")
            .expect("refresh task completed");
        let error = result.expect_err("batch cancellation must abort refresh");
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("57014")
        );
        release_phase(&mut batch, id, lock_key).await;
        let same_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(same_pid, refresh_pid);
        let portals: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_cursors")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(portals, portals_before, "cancelled cursor must be closed");
        let leftovers: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_class WHERE relnamespace = pg_my_temp_schema() \
             AND relname LIKE '__pgt_%'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(
            leftovers, leftovers_before,
            "cancelled staging relations must be removed"
        );
        let temp_files_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pg_ls_tmpdir() WHERE starts_with(name, $1)")
                .bind(&temp_prefix)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(
            temp_files_after, temp_files_before,
            "cancelled refresh must release temporary files"
        );
        let source_oid: i64 = sqlx::query_scalar("SELECT $1::regclass::oid::bigint")
            .bind(relation)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        let direct = sqlx::query("SELECT * FROM pgtrickle._bounded_stage_scan($1, $2::bigint::oid, '0/0'::pg_lsn, 0::smallint) AS s(id int)")
            .bind(i64::from(id))
            .bind(source_oid)
            .execute(&mut *connection)
            .await
            .expect_err("cancelled capability must be revoked");
        let db_error = direct.as_database_error().expect("database error");
        assert_eq!(db_error.code().as_deref(), Some("42501"));
        // A still-armed capability could reject the call on a later validation
        // check. Require the error from the capability lookup itself.
        assert_eq!(
            db_error.message(),
            "bounded stage scan is not authorized outside an active refresh boundary"
        );
        let unchanged: (i32, i64, i64) =
            sqlx::query_as(AssertSqlSafe(format!("SELECT ex, n, bytes FROM {st}")))
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(unchanged, (size, i64::from(size), i64::from(size) * 512));
        let frontier_after: Option<String> = sqlx::query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        )
        .bind(i64::from(id))
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(
            frontier_after, frontier_before,
            "cancel must not advance the frontier"
        );
        // The larger CDC fixture can exceed the adaptive change-ratio guard.
        // Recovery must exercise differential refresh, not an elective FULL.
        let mut recovery = connection.begin().await.unwrap();
        for setting in [
            "SET LOCAL statement_timeout = '60s'",
            "SET LOCAL work_mem = '1MB'",
            "SET LOCAL pg_trickle.matview_polling = on",
            "SET LOCAL pg_trickle.refresh_strategy = 'differential'",
        ] {
            sqlx::query(setting).execute(&mut *recovery).await.unwrap();
        }
        sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
            .bind(&st)
            .execute(&mut *recovery)
            .await
            .expect("same backend refreshes after cancellation");
        recovery.commit().await.unwrap();
        let recovered_differentially: bool = sqlx::query_scalar(
            "SELECT action = 'DIFFERENTIAL' AND status = 'COMPLETED' AND NOT was_full_fallback
             FROM pgtrickle.pgt_refresh_history WHERE pgt_id = $1
             ORDER BY refresh_id DESC LIMIT 1",
        )
        .bind(i64::from(id))
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert!(
            recovered_differentially,
            "recovery must complete differentially"
        );
        db.assert_st_matches_query(&st, &query).await;
        assert_no_full_fallback(&db, &st).await;
    }
}

#[tokio::test]
async fn max_undoes_future_update_before_replaying_it() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_upd_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO bound_upd_src SELECT i, i % 3, i FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT g, max(v) AS ex, sum(v) AS s, count(*) AS n \
                 FROM bound_upd_src GROUP BY g";
    db.create_st("bound_update_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_update_st'])")
        .await;
    db.execute("DELETE FROM bound_upd_src WHERE id = 30").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_update_st").await;
    db.execute("UPDATE bound_upd_src SET v = 1000 WHERE id = 27")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let max_before: i32 = sqlx::query_scalar("SELECT ex FROM bound_update_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read as-of max before update");
    assert_eq!(max_before, 27);
    refresh_normally(&db, "bound_update_st").await;
    db.assert_st_matches_query("bound_update_st", query).await;
    let max_after: i32 = sqlx::query_scalar("SELECT ex FROM bound_update_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read max after update replay");
    assert_eq!(max_after, 1000);
    assert_no_full_fallback(&db, "bound_update_st").await;
}

#[tokio::test]
async fn join_counts_future_partner_only_in_next_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_a(id int PRIMARY KEY, k int, g int)")
        .await;
    db.execute("CREATE TABLE bound_b(id int PRIMARY KEY, k int, w int)")
        .await;
    db.execute("INSERT INTO bound_a SELECT i, i, i % 3 FROM generate_series(1, 30) i")
        .await;
    db.execute("INSERT INTO bound_b SELECT i, i, 1 FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT a.g, count(*) AS n, sum(b.w) AS sw \
                 FROM bound_a a JOIN bound_b b ON a.k = b.k GROUP BY a.g";
    db.create_st("bound_join_st", query, "1h", "DIFFERENTIAL")
        .await;
    // Only the manual refresh may choose the first window in this test.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_join_st'])")
        .await;

    db.execute("INSERT INTO bound_a VALUES (100, 100, 0)").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_join_st").await;
    db.execute("INSERT INTO bound_b VALUES (100, 100, 5)").await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    // A had no partner at new_bound. Its partner is not counted early.
    let before: (i64, i64) = sqlx::query_as("SELECT n, sw::bigint FROM bound_join_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read as-of join");
    assert_eq!(before, (10, 10));

    refresh_normally(&db, "bound_join_st").await;
    refresh_normally(&db, "bound_join_st").await;
    let after: (i64, i64) = sqlx::query_as("SELECT n, sw::bigint FROM bound_join_st WHERE g = 0")
        .fetch_one(&db.pool)
        .await
        .expect("read final join");
    assert_eq!(after, (11, 15));
    db.assert_st_matches_query("bound_join_st", query).await;
    assert_no_full_fallback(&db, "bound_join_st").await;
}

#[tokio::test]
async fn exists_grouped_count_excludes_future_partner_until_next_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE bound_q04_orders(\
           o_orderkey int PRIMARY KEY, o_orderdate date NOT NULL, o_orderpriority text NOT NULL)",
    )
    .await;
    db.execute(
        "CREATE TABLE bound_q04_lineitem(\
           l_orderkey int NOT NULL, l_commitdate date NOT NULL, l_receiptdate date NOT NULL)",
    )
    .await;
    db.execute(
        "INSERT INTO bound_q04_orders VALUES \
                (1, DATE '1993-08-01', '1-URGENT'), \
                (2, DATE '1993-08-01', '1-URGENT')",
    )
    .await;
    db.execute(
        "INSERT INTO bound_q04_lineitem VALUES \
                (1, DATE '1993-09-01', DATE '1993-09-02')",
    )
    .await;

    let query = "SELECT o.o_orderpriority, count(*) AS order_count \
                 FROM bound_q04_orders o \
                 WHERE o.o_orderdate >= DATE '1993-07-01' \
                   AND o.o_orderdate < DATE '1993-07-01' + INTERVAL '3 months' \
                   AND EXISTS (SELECT 1 FROM bound_q04_lineitem l \
                               WHERE l.l_orderkey = o.o_orderkey \
                                 AND l.l_commitdate < l.l_receiptdate) \
                 GROUP BY o.o_orderpriority";
    db.create_st("bound_q04_st", query, "1h", "DIFFERENTIAL")
        .await;
    // The barrier test owns both refresh windows; the scheduler must not
    // consume the first mutation before the manual refresh samples its cut.
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.bound_q04_st'])")
        .await;

    // The new order is in this window, but its matching EXISTS partner is not.
    db.execute(
        "INSERT INTO bound_q04_orders VALUES \
                (3, DATE '1993-08-01', '1-URGENT')",
    )
    .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_q04_st").await;
    db.execute(
        "INSERT INTO bound_q04_lineitem VALUES \
                (3, DATE '1993-09-01', DATE '1993-09-02')",
    )
    .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    let before: i64 = sqlx::query_scalar(
        "SELECT order_count FROM bound_q04_st WHERE o_orderpriority = '1-URGENT'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read q04 count at the captured frontier");
    assert_eq!(before, 1, "future EXISTS partner must not count early");

    refresh_normally(&db, "bound_q04_st").await;
    refresh_normally(&db, "bound_q04_st").await;
    let after: i64 = sqlx::query_scalar(
        "SELECT order_count FROM bound_q04_st WHERE o_orderpriority = '1-URGENT'",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read q04 count after replaying the future partner");
    assert_eq!(after, 2);
    db.assert_st_matches_query("bound_q04_st", query).await;
    assert_no_full_fallback(&db, "bound_q04_st").await;
}

// Regression for #1453: a normal DIFFERENTIAL refresh must ANALYZE the
// materialized CDC window read by the delta query, even without planner hints.
// Inspect the staged table before COMMIT (it is ON COMMIT DROP). The negative
// control also verifies that analyze_before_delta = off still disables ANALYZE.
async fn inspect_issue_1453_stage_statistics(db: &E2eDb, analyze: bool) {
    let mut tx = db
        .pool
        .begin()
        .await
        .expect("begin inspectable CDC refresh");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *tx)
        .await
        .expect("force differential refresh");
    sqlx::query("SET LOCAL pg_trickle.planner_aggressive = off")
        .execute(&mut *tx)
        .await
        .expect("disable planner hints");
    sqlx::query(if analyze {
        "SET LOCAL pg_trickle.analyze_before_delta = on"
    } else {
        "SET LOCAL pg_trickle.analyze_before_delta = off"
    })
    .execute(&mut *tx)
    .await
    .expect("configure pre-delta ANALYZE");

    sqlx::query("SELECT pgtrickle.refresh_stream_table('analyze1453_hourly')")
        .execute(&mut *tx)
        .await
        .expect("refresh staged CDC aggregate");

    let (stage_name, lsn_stats): (String, i64) = sqlx::query_as(
        "SELECT c.relname::text,
                (SELECT count(*)::bigint
                 FROM pg_catalog.pg_statistic s
                 JOIN pg_catalog.pg_attribute a
                   ON a.attrelid = s.starelid AND a.attnum = s.staattnum
                 WHERE s.starelid = c.oid AND a.attname = 'lsn')
         FROM pg_catalog.pg_class c
         WHERE c.relnamespace = pg_catalog.pg_my_temp_schema()
           AND c.relname LIKE '__pgt_cdc_%'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("find the ordinary refresh's staged CDC table");

    assert!(stage_name.starts_with("__pgt_cdc_"));
    let window_rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM pg_temp.\"{stage_name}\""
    )))
    .fetch_one(&mut *tx)
    .await
    .expect("count the bounded CDC rows");
    assert!(window_rows > 0, "test must exercise a nonempty CDC window");

    assert_eq!(
        lsn_stats > 0,
        analyze,
        "staged table {stage_name} ({window_rows} rows) has {lsn_stats} lsn statistics"
    );
    let action: String = sqlx::query_scalar(
        "SELECT h.action::text
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = 'analyze1453_hourly'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read refresh action");
    assert_eq!(
        action, "DIFFERENTIAL",
        "the regression must not fall back to FULL"
    );

    tx.commit().await.expect("commit inspected refresh");
}

#[tokio::test]
async fn test_issue_1453_staged_cdc_analyzed_in_ordinary_refresh() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute(
        "CREATE TABLE analyze1453_usage (
            request_id text NOT NULL,
            event_day date NOT NULL,
            occurred_at timestamptz NOT NULL,
            scope_path text NOT NULL,
            meter text NOT NULL,
            value numeric NOT NULL,
            PRIMARY KEY (request_id, meter, event_day)
         ) PARTITION BY RANGE (event_day)",
    )
    .await;
    db.execute(
        "CREATE TABLE analyze1453_usage_all PARTITION OF analyze1453_usage
         FOR VALUES FROM ('2020-01-01') TO ('2100-01-01')",
    )
    .await;
    let query = "SELECT meter, scope_path,
                        date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour,
                        sum(value) AS quantity, count(*) AS events
                 FROM analyze1453_usage
                 GROUP BY meter, scope_path,
                          date_trunc('hour', occurred_at AT TIME ZONE 'UTC')";
    db.create_st("analyze1453_hourly", query, "1h", "DIFFERENTIAL")
        .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.analyze1453_hourly'])")
        .await;

    db.execute(
        "INSERT INTO analyze1453_usage
         SELECT 'on-' || g, DATE '2025-01-01',
                TIMESTAMPTZ '2025-01-01 10:00+00',
                'scope-' || (g % 20), 'm' || (g % 5), (1 + g % 5)::numeric
         FROM generate_series(1, 1200) g",
    )
    .await;
    inspect_issue_1453_stage_statistics(&db, true).await;
    db.refresh_st_until_converged("analyze1453_hourly").await;
    db.assert_st_matches_query("analyze1453_hourly", query)
        .await;

    // A new CDC copy must not inherit statistics from the previous window.
    db.execute(
        "INSERT INTO analyze1453_usage
         SELECT 'off-' || g, DATE '2025-01-01',
                TIMESTAMPTZ '2025-01-01 10:00+00',
                'scope-' || (g % 20), 'm' || (g % 5), (1 + g % 5)::numeric
         FROM generate_series(1, 120) g",
    )
    .await;
    inspect_issue_1453_stage_statistics(&db, false).await;
    db.refresh_st_until_converged("analyze1453_hourly").await;
    db.assert_st_matches_query("analyze1453_hourly", query)
        .await;
}

#[tokio::test]
async fn polling_rescan_uses_the_captured_matview_image() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_poll_src(id int PRIMARY KEY, v int NOT NULL, payload text)")
        .await;
    db.execute("INSERT INTO bound_poll_src SELECT i, i, repeat(md5(i::text), 16) FROM generate_series(1, 3000) i")
        .await;
    db.execute("CREATE MATERIALIZED VIEW bound_poll_mv AS SELECT * FROM bound_poll_src")
        .await;
    db.execute("CREATE UNIQUE INDEX bound_poll_mv_id ON bound_poll_mv(id)")
        .await;
    let query = "SELECT max(v) AS ex, count(*) AS n, sum(length(payload)) AS payload_bytes FROM bound_poll_mv";
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        &format!(
            "SELECT pgtrickle.create_stream_table('bound_poll_st', $${query}$$, \
             '1h', 'DIFFERENTIAL')"
        ),
    )
    .await
    .expect("create stream table with materialized-view polling enabled");
    db.execute("DELETE FROM bound_poll_src WHERE id = 3000")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY bound_poll_mv")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_poll_st").await;
    // The local poll has completed. A new matview image is visible, but its
    // insert has not been published to polling CDC.
    db.execute("INSERT INTO bound_poll_src VALUES (3001, 10000, repeat('x', 512))")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY bound_poll_mv")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let (ex, n, payload_bytes): (i32, i64, i64) =
        sqlx::query_as("SELECT ex, n, payload_bytes FROM bound_poll_st")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        (ex, n, payload_bytes),
        (2999, 2999, 2999 * 512),
        "rescan must read the durable poll image"
    );
    refresh_normally(&db, "bound_poll_st").await;
    db.assert_st_matches_query("bound_poll_st", query).await;
    assert_no_full_fallback(&db, "bound_poll_st").await;
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn polling_snapshot_noop_performance_witness() {
    let mut db = E2eDb::new_dedicated().await.with_extension().await;
    db.execute("ALTER SYSTEM SET shared_preload_libraries = 'pg_trickle', 'pg_stat_statements'")
        .await;
    db.execute("ALTER SYSTEM SET pg_stat_statements.track = 'all'")
        .await;
    let restart = tokio::process::Command::new("docker")
        .args(["restart", db.container_id()])
        .output()
        .await
        .expect("restart PostgreSQL with pg_stat_statements");
    assert!(
        restart.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&restart.stderr)
    );
    db.pool = db.reconnect_after_restart().await;
    db.execute("CREATE EXTENSION pg_stat_statements").await;
    db.execute("CREATE TABLE mv_in(id int PRIMARY KEY, v int NOT NULL, payload text)")
        .await;
    db.execute(
        "INSERT INTO mv_in SELECT i, i, repeat(md5(i::text), 8) FROM generate_series(1, 25000) i",
    )
    .await;
    db.execute("CREATE MATERIALIZED VIEW mv AS SELECT * FROM mv_in")
        .await;
    db.execute("CREATE UNIQUE INDEX ON mv(id)").await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.create_stream_table(\
            'mv_st', 'SELECT max(v) AS mx, count(*) AS n FROM public.mv', '1h', 'DIFFERENTIAL')",
    )
    .await
    .expect("create differential stream table over the materialized view");

    let snapshot_table: String = db
        .query_scalar(
            "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), \
                            'snapshot_' || source_stable_name) \
             FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'public.mv'::regclass",
        )
        .await;
    let snapshot_before: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&snapshot_table)
    .fetch_one(&db.pool)
    .await
    .expect("inspect durable polling snapshot before no-op polls");
    db.execute("SELECT pg_stat_statements_reset()").await;

    let first_started = Instant::now();
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.refresh_stream_table('mv_st')",
    )
    .await
    .expect("first unchanged refresh");
    let first_ms = first_started.elapsed().as_secs_f64() * 1000.0;
    let second_started = Instant::now();
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.refresh_stream_table('mv_st')",
    )
    .await
    .expect("second unchanged refresh");
    let second_ms = second_started.elapsed().as_secs_f64() * 1000.0;

    let snapshot_after: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&snapshot_table)
    .fetch_one(&db.pool)
    .await
    .expect("inspect durable polling snapshot after no-op polls");
    let metrics = polling_snapshot_metrics(&db, &snapshot_table).await;
    let refresh_history: String = db
        .query_scalar(
            "SELECT COALESCE(string_agg(h.action::text || ':' || h.status::text, ',' ORDER BY h.refresh_id), '') \
             FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'mv_st' AND h.initiated_by = 'MANUAL'",
        )
        .await;
    let result: (i32, i64) = sqlx::query_as("SELECT mx, n FROM mv_st")
        .fetch_one(&db.pool)
        .await
        .expect("read unchanged stream table result");

    eprintln!(
        "polling-snapshot-1677 rows=25000 width=~272B polls=2 \
         source_rows={} source_ms={:.2} delta_rows={} delta_wal_bytes={} delta_ms={:.2} delta_temp_read={} delta_temp_written={} \
         snapshot_insert_rows={} snapshot_insert_wal_bytes={} truncate_calls={} truncate_wal_bytes={} \
         representation_support_ms={:.2} exact_image_ms={:.2} proof_ms={:.2} total_wal_bytes={} total_temp_read={} total_temp_written={} \
         refresh_ms=[{:.2},{:.2}] snapshot_before={:?} snapshot_after={:?} history={} result={:?}",
        metrics.0,
        metrics.1,
        metrics.6,
        metrics.7,
        metrics.8,
        metrics.9,
        metrics.10,
        metrics.2,
        metrics.3,
        metrics.4,
        metrics.5,
        metrics.12,
        metrics.11,
        metrics.11 + metrics.12,
        metrics.13,
        metrics.14,
        metrics.15,
        first_ms,
        second_ms,
        snapshot_before,
        snapshot_after,
        refresh_history,
        result,
    );
    assert_eq!(metrics.0, 50_000, "each poll must read the source once");
    let expect_skip = std::env::var("PGT_EXPECT_POLLING_SNAPSHOT_SKIP")
        .map(|value| value != "0")
        .unwrap_or(true);
    if expect_skip {
        assert_eq!(
            metrics.2, 0,
            "unchanged polls must not reinsert snapshot rows"
        );
        assert_eq!(
            metrics.4, 0,
            "unchanged polls must not truncate the snapshot"
        );
        assert_eq!(
            snapshot_after, snapshot_before,
            "snapshot heap must stay intact"
        );
    } else {
        assert_eq!(metrics.2, 50_000);
        assert_eq!(metrics.4, 2);
        assert_ne!(snapshot_after.0, snapshot_before.0);
    }
    assert_eq!(metrics.6, 0, "unchanged polls must emit no CDC rows");
    assert!(refresh_history.contains("NO_DATA:COMPLETED"));
    assert_eq!(result, (25_000, 25_000));

    db.execute("CREATE TABLE mv_small_in(id int PRIMARY KEY, v int NOT NULL)")
        .await;
    db.execute("INSERT INTO mv_small_in SELECT i, i FROM generate_series(1, 100) i")
        .await;
    db.execute("CREATE MATERIALIZED VIEW mv_small AS SELECT * FROM mv_small_in")
        .await;
    db.execute("CREATE UNIQUE INDEX ON mv_small(id)").await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.create_stream_table(\
            'mv_small_st', 'SELECT * FROM public.mv_small', '1h', 'DIFFERENTIAL')",
    )
    .await
    .expect("create small narrow polling stream table");
    let small_snapshot: String = db
        .query_scalar(
            "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), \
                            'snapshot_' || source_stable_name) \
             FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'public.mv_small'::regclass",
        )
        .await;
    let small_before: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&small_snapshot)
    .fetch_one(&db.pool)
    .await
    .expect("inspect small snapshot before unchanged polls");
    db.execute("SELECT pg_stat_statements_reset()").await;
    let mut small_poll_ms = Vec::new();
    for _ in 0..2 {
        let started = Instant::now();
        db.try_execute_with_config(
            &["SET pg_trickle.matview_polling = on"],
            "SELECT pgtrickle.refresh_stream_table('mv_small_st')",
        )
        .await
        .expect("refresh unchanged small polling stream table");
        small_poll_ms.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    let small_after: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&small_snapshot)
    .fetch_one(&db.pool)
    .await
    .expect("inspect small snapshot after unchanged polls");
    let small_metrics = polling_snapshot_metrics(&db, &small_snapshot).await;
    eprintln!(
        "polling-snapshot-1677 case=small-narrow rows=100 width=~8B polls=2 source_rows={} source_ms={:.2} delta_rows={} delta_wal_bytes={} delta_ms={:.2} snapshot_insert_rows={} snapshot_insert_wal_bytes={} truncate_calls={} truncate_wal_bytes={} proof_ms={:.2} total_wal_bytes={} temp_read={} temp_written={} refresh_ms={:?} snapshot_before={:?} snapshot_after={:?}",
        small_metrics.0,
        small_metrics.1,
        small_metrics.6,
        small_metrics.7,
        small_metrics.8,
        small_metrics.2,
        small_metrics.3,
        small_metrics.4,
        small_metrics.5,
        small_metrics.11 + small_metrics.12,
        small_metrics.13,
        small_metrics.14,
        small_metrics.15,
        small_poll_ms,
        small_before,
        small_after,
    );
    assert_eq!(small_metrics.0, 200);
    assert_eq!(small_metrics.2, if expect_skip { 0 } else { 200 });
    assert_eq!(small_metrics.4, if expect_skip { 0 } else { 2 });
    assert_eq!(small_after == small_before, expect_skip);

    let large_before: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&snapshot_table)
    .fetch_one(&db.pool)
    .await
    .expect("inspect large snapshot before mostly unchanged poll");
    db.execute("UPDATE mv_in SET v = v + 100000 WHERE id = 1")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv")
        .await;
    db.execute("SELECT pg_stat_statements_reset()").await;
    let mostly_started = Instant::now();
    db.try_execute_with_config(
        &[
            "SET pg_trickle.matview_polling = on",
            "SET pg_trickle.differential_max_change_ratio = 1",
        ],
        "SELECT pgtrickle.refresh_stream_table('mv_st')",
    )
    .await
    .expect("refresh mostly unchanged polling stream table");
    let mostly_ms = mostly_started.elapsed().as_secs_f64() * 1000.0;
    let mostly_metrics = polling_snapshot_metrics(&db, &snapshot_table).await;
    let large_after: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&snapshot_table)
    .fetch_one(&db.pool)
    .await
    .expect("inspect large snapshot after mostly unchanged poll");
    eprintln!(
        "polling-snapshot-1677 case=mostly-changed rows=25000 width=~272B changed_source_rows=1 source_rows={} source_ms={:.2} delta_rows={} delta_wal_bytes={} delta_ms={:.2} snapshot_insert_rows={} snapshot_insert_wal_bytes={} truncate_calls={} truncate_wal_bytes={} proof_ms={:.2} total_wal_bytes={} temp_read={} temp_written={} refresh_ms={:.2} snapshot_before={:?} snapshot_after={:?}",
        mostly_metrics.0,
        mostly_metrics.1,
        mostly_metrics.6,
        mostly_metrics.7,
        mostly_metrics.8,
        mostly_metrics.2,
        mostly_metrics.3,
        mostly_metrics.4,
        mostly_metrics.5,
        mostly_metrics.11 + mostly_metrics.12,
        mostly_metrics.13,
        mostly_metrics.14,
        mostly_metrics.15,
        mostly_ms,
        large_before,
        large_after,
    );
    assert_eq!(mostly_metrics.0, 25_000);
    assert_eq!(mostly_metrics.6, 2);
    assert_eq!(mostly_metrics.2, 25_000);
    assert_eq!(mostly_metrics.4, 1);
    assert_eq!(mostly_metrics.11 + mostly_metrics.12, 0.0);
    assert_ne!(large_after, large_before);
    let first_change_action: String = db
        .query_scalar(
            "SELECT action::text FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'mv_st' AND h.initiated_by = 'MANUAL' \
             ORDER BY refresh_id DESC LIMIT 1",
        )
        .await;
    assert_eq!(first_change_action, "DIFFERENTIAL");
    db.try_execute_with_config(
        &[
            "SET pg_trickle.matview_polling = on",
            "SET pg_trickle.differential_max_change_ratio = 1",
        ],
        "SELECT pgtrickle.refresh_stream_table('mv_st')",
    )
    .await
    .expect("repeat refresh after a single captured mutation");
    let after_change_action: String = db
        .query_scalar(
            "SELECT action::text FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) \
             WHERE st.pgt_name = 'mv_st' AND h.initiated_by = 'MANUAL' \
             ORDER BY refresh_id DESC LIMIT 1",
        )
        .await;
    assert_eq!(after_change_action, "NO_DATA");
    assert_eq!(
        sqlx::query_as::<_, (i32, i64)>("SELECT mx, n FROM mv_st")
            .fetch_one(&db.pool)
            .await
            .expect("read result after one captured mutation"),
        (100_001, 25_000)
    );

    db.execute("UPDATE mv_in SET v = v + 100000").await;
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv")
        .await;
    db.execute("SELECT pg_stat_statements_reset()").await;
    let changed_started = Instant::now();
    db.try_execute_with_config(
        &[
            "SET pg_trickle.matview_polling = on",
            "SET pg_trickle.differential_max_change_ratio = 1",
        ],
        "SELECT pgtrickle.refresh_stream_table('mv_st')",
    )
    .await
    .expect("refresh fully changed polling stream table");
    let changed_ms = changed_started.elapsed().as_secs_f64() * 1000.0;
    let changed_metrics = polling_snapshot_metrics(&db, &snapshot_table).await;
    let changed_snapshot: (i64, i64) = sqlx::query_as(
        "SELECT pg_relation_filenode($1::regclass)::bigint, pg_relation_size($1::regclass)::bigint",
    )
    .bind(&snapshot_table)
    .fetch_one(&db.pool)
    .await
    .expect("inspect large snapshot after changed poll");
    eprintln!(
        "polling-snapshot-1677 case=changed rows=25000 width=~272B changed_source_rows=25000 source_rows={} source_ms={:.2} delta_rows={} delta_wal_bytes={} delta_ms={:.2} snapshot_insert_rows={} snapshot_insert_wal_bytes={} truncate_calls={} truncate_wal_bytes={} proof_ms={:.2} total_wal_bytes={} temp_read={} temp_written={} refresh_ms={:.2} snapshot_before={:?} snapshot_after={:?}",
        changed_metrics.0,
        changed_metrics.1,
        changed_metrics.6,
        changed_metrics.7,
        changed_metrics.8,
        changed_metrics.2,
        changed_metrics.3,
        changed_metrics.4,
        changed_metrics.5,
        changed_metrics.11 + changed_metrics.12,
        changed_metrics.13,
        changed_metrics.14,
        changed_metrics.15,
        changed_ms,
        large_after,
        changed_snapshot,
    );
    assert_eq!(changed_metrics.0, 25_000);
    assert_eq!(changed_metrics.6, 50_000);
    assert_eq!(changed_metrics.2, 25_000);
    assert_eq!(changed_metrics.4, 1);
    assert_eq!(changed_metrics.11 + changed_metrics.12, 0.0);
    assert_ne!(changed_snapshot.0, large_after.0);
    assert_eq!(
        sqlx::query_as::<_, (i32, i64)>("SELECT mx, n FROM mv_st")
            .fetch_one(&db.pool)
            .await
            .expect("read result after fully changed poll"),
        (200_001, 25_000)
    );

    if let Ok(path) = std::env::var("PGS_RELEASE_MEASUREMENT_JSON") {
        let evidence = serde_json::json!({
            "schema_version": 1,
            "candidate_commit": std::env::var("PGT_RELEASE_CANDIDATE_COMMIT").ok(),
            "candidate_archive_sha256": std::env::var("PGT_RELEASE_ARTIFACT_SHA256").ok(),
            "server_version": db.query_scalar::<String>("SELECT version()").await,
            "extension_version": db.query_scalar::<String>("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'").await,
            "cases": [
                {
                    "id": "wide-unchanged",
                    "source_rows": metrics.0,
                    "source_capture_ms": metrics.1,
                    "delta_rows": metrics.6,
                    "delta_wal_bytes": metrics.7,
                    "delta_scan_ms": metrics.8,
                    "snapshot_insert_rows": metrics.2,
                    "snapshot_insert_wal_bytes": metrics.3,
                    "snapshot_truncate_calls": metrics.4,
                    "snapshot_truncate_wal_bytes": metrics.5,
                    "representation_support_ms": metrics.12,
                    "exact_image_ms": metrics.11,
                    "total_wal_bytes": metrics.13,
                    "refresh_ms": [first_ms, second_ms],
                    "snapshot_before": snapshot_before,
                    "snapshot_after": snapshot_after,
                },
                {
                    "id": "small-unchanged",
                    "source_rows": small_metrics.0,
                    "source_capture_ms": small_metrics.1,
                    "snapshot_insert_rows": small_metrics.2,
                    "snapshot_insert_wal_bytes": small_metrics.3,
                    "snapshot_truncate_calls": small_metrics.4,
                    "snapshot_truncate_wal_bytes": small_metrics.5,
                    "refresh_ms": small_poll_ms,
                    "snapshot_before": small_before,
                    "snapshot_after": small_after,
                },
                {
                    "id": "one-row-changed",
                    "source_rows": mostly_metrics.0,
                    "source_capture_ms": mostly_metrics.1,
                    "delta_rows": mostly_metrics.6,
                    "delta_scan_ms": mostly_metrics.8,
                    "snapshot_insert_rows": mostly_metrics.2,
                    "snapshot_insert_wal_bytes": mostly_metrics.3,
                    "snapshot_truncate_calls": mostly_metrics.4,
                    "refresh_ms": mostly_ms,
                    "snapshot_before": large_before,
                    "snapshot_after": large_after,
                },
                {
                    "id": "all-rows-changed",
                    "source_rows": changed_metrics.0,
                    "source_capture_ms": changed_metrics.1,
                    "delta_rows": changed_metrics.6,
                    "delta_scan_ms": changed_metrics.8,
                    "snapshot_insert_rows": changed_metrics.2,
                    "snapshot_insert_wal_bytes": changed_metrics.3,
                    "snapshot_truncate_calls": changed_metrics.4,
                    "refresh_ms": changed_ms,
                    "snapshot_before": large_after,
                    "snapshot_after": changed_snapshot,
                },
            ],
        });
        std::fs::write(
            path,
            serde_json::to_vec_pretty(&evidence).expect("serialize polling evidence"),
        )
        .expect("write polling snapshot measurement evidence");
    }
}

#[tokio::test]
async fn polling_snapshot_proof_preserves_numeric_scale_and_replaces_unsupported_types() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE poll_repr_src(id int PRIMARY KEY, amount numeric)")
        .await;
    db.execute("INSERT INTO poll_repr_src VALUES (1, 1.0)")
        .await;
    db.execute("CREATE MATERIALIZED VIEW poll_repr_mv AS SELECT * FROM poll_repr_src")
        .await;
    db.execute("CREATE UNIQUE INDEX ON poll_repr_mv(id)").await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.create_stream_table(\
            'poll_repr_st', 'SELECT count(*) AS n FROM poll_repr_mv', '1h', 'DIFFERENTIAL')",
    )
    .await
    .expect("create stream table over numeric materialized view");
    let numeric_snapshot: String = db
        .query_scalar(
            "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), \
                            'snapshot_' || source_stable_name) \
             FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'poll_repr_mv'::regclass",
        )
        .await;
    let numeric_filenode_before: i64 =
        sqlx::query_scalar("SELECT pg_relation_filenode($1::regclass)::bigint")
            .bind(&numeric_snapshot)
            .fetch_one(&db.pool)
            .await
            .expect("inspect numeric snapshot before scale change");
    db.execute("UPDATE poll_repr_src SET amount = 1.00 WHERE id = 1")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW poll_repr_mv").await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.refresh_stream_table('poll_repr_st')",
    )
    .await
    .expect("poll changed numeric representation");
    let numeric_filenode_after: i64 =
        sqlx::query_scalar("SELECT pg_relation_filenode($1::regclass)::bigint")
            .bind(&numeric_snapshot)
            .fetch_one(&db.pool)
            .await
            .expect("inspect numeric snapshot after scale change");
    let captured_scale: String = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT amount::text FROM {numeric_snapshot} WHERE id = 1"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read current numeric representation from durable snapshot");
    assert_ne!(
        numeric_filenode_after, numeric_filenode_before,
        "numeric scale changes are not representation-equivalent"
    );
    assert_eq!(captured_scale, "1.00");

    db.execute("CREATE TYPE poll_unsupported_value AS (amount numeric, label text)")
        .await;
    db.execute(
        "CREATE TABLE poll_unsupported_src(id int PRIMARY KEY, value poll_unsupported_value)",
    )
    .await;
    db.execute(
        "INSERT INTO poll_unsupported_src VALUES (1, ROW(1.0, 'a')::poll_unsupported_value)",
    )
    .await;
    db.execute(
        "CREATE MATERIALIZED VIEW poll_unsupported_mv AS SELECT * FROM poll_unsupported_src",
    )
    .await;
    db.execute("CREATE UNIQUE INDEX ON poll_unsupported_mv(id)")
        .await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.create_stream_table(\
            'poll_unsupported_st', 'SELECT count(*) AS n FROM poll_unsupported_mv', \
            '1h', 'DIFFERENTIAL')",
    )
    .await
    .expect("create stream table over composite materialized view");
    let unsupported_snapshot: String = db
        .query_scalar(
            "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), \
                            'snapshot_' || source_stable_name) \
             FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'poll_unsupported_mv'::regclass",
        )
        .await;
    let unsupported_before: i64 =
        sqlx::query_scalar("SELECT pg_relation_filenode($1::regclass)::bigint")
            .bind(&unsupported_snapshot)
            .fetch_one(&db.pool)
            .await
            .expect("inspect unsupported snapshot before no-op poll");
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.refresh_stream_table('poll_unsupported_st')",
    )
    .await
    .expect("poll unsupported comparison type conservatively");
    let unsupported_after: i64 =
        sqlx::query_scalar("SELECT pg_relation_filenode($1::regclass)::bigint")
            .bind(&unsupported_snapshot)
            .fetch_one(&db.pool)
            .await
            .expect("inspect unsupported snapshot after no-op poll");
    assert_ne!(
        unsupported_after, unsupported_before,
        "types outside the safe binary-send set must retain replacement behavior"
    );
}

#[tokio::test]
async fn polling_snapshot_and_cdc_roll_back_with_failed_differential_refresh() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE poll_rollback_src(id int PRIMARY KEY, divisor int NOT NULL)")
        .await;
    db.execute("INSERT INTO poll_rollback_src SELECT i, 10 FROM generate_series(1, 10) i")
        .await;
    db.execute("CREATE MATERIALIZED VIEW poll_rollback_mv AS SELECT * FROM poll_rollback_src")
        .await;
    db.execute("CREATE UNIQUE INDEX ON poll_rollback_mv(id)")
        .await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.create_stream_table(\
            'poll_rollback_st', 'SELECT id, 100 / divisor AS quotient FROM poll_rollback_mv', \
            '1h', 'DIFFERENTIAL')",
    )
    .await
    .expect("create stream table for polling rollback test");
    let (snapshot_table, change_table): (String, String) = sqlx::query_as(
        "SELECT format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), 'snapshot_' || source_stable_name), \
                format('%I.%I', current_setting('pg_trickle.change_buffer_schema'), 'changes_' || source_stable_name) \
         FROM pgtrickle.pgt_change_tracking WHERE source_relid = 'poll_rollback_mv'::regclass",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read polling snapshot and buffer relations");
    let snapshot_before: i64 =
        sqlx::query_scalar("SELECT pg_relation_filenode($1::regclass)::bigint")
            .bind(&snapshot_table)
            .fetch_one(&db.pool)
            .await
            .expect("read snapshot filenode before failure");
    let cdc_before: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM {change_table}"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read change buffer before failure");

    db.execute("UPDATE poll_rollback_src SET divisor = 0 WHERE id = 1")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW poll_rollback_mv")
        .await;
    let failed = db
        .try_execute_with_config(
            &[
                "SET pg_trickle.matview_polling = on",
                "SET pg_trickle.differential_max_change_ratio = 1",
            ],
            "SELECT pgtrickle.refresh_stream_table('poll_rollback_st')",
        )
        .await;
    assert!(
        failed.is_err(),
        "division by zero must fail differential refresh"
    );
    let snapshot_after_failure: i64 =
        sqlx::query_scalar("SELECT pg_relation_filenode($1::regclass)::bigint")
            .bind(&snapshot_table)
            .fetch_one(&db.pool)
            .await
            .expect("read snapshot filenode after refresh rollback");
    let cdc_after_failure: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM {change_table}"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read change buffer after refresh rollback");
    assert_eq!(snapshot_after_failure, snapshot_before);
    assert_eq!(
        cdc_after_failure, cdc_before,
        "polling CDC must roll back with the refresh"
    );

    db.execute("UPDATE poll_rollback_src SET divisor = 20 WHERE id = 1")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW poll_rollback_mv")
        .await;
    db.try_execute_with_config(
        &[
            "SET pg_trickle.matview_polling = on",
            "SET pg_trickle.differential_max_change_ratio = 1",
        ],
        "SELECT pgtrickle.refresh_stream_table('poll_rollback_st')",
    )
    .await
    .expect("retry mutation after rollback");
    db.assert_st_matches_query(
        "poll_rollback_st",
        "SELECT id, 100 / divisor AS quotient FROM poll_rollback_mv",
    )
    .await;
    let (rows, quotient): (i64, i32) = sqlx::query_as(
        "SELECT count(*)::bigint, COALESCE(max(quotient) FILTER (WHERE id = 1), 0)::int \
         FROM poll_rollback_st",
    )
    .fetch_one(&db.pool)
    .await
    .expect("read result after retrying the rolled back mutation");
    assert_eq!((rows, quotient), (10, 5));
}

#[tokio::test]
async fn polling_multiset_preserves_duplicate_and_null_deltas() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE poll_multiset_src(id int PRIMARY KEY, val int)")
        .await;
    db.execute("INSERT INTO poll_multiset_src VALUES (1, NULL), (2, NULL), (3, 5), (4, 5)")
        .await;
    db.execute("CREATE MATERIALIZED VIEW poll_multiset_mv AS SELECT val FROM poll_multiset_src")
        .await;
    let query = "SELECT val, count(*) AS n FROM poll_multiset_mv GROUP BY val";
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        &format!(
            "SELECT pgtrickle.create_stream_table('poll_multiset_st', $${query}$$, '1h', 'DIFFERENTIAL')"
        ),
    )
    .await
    .expect("create stream table over duplicate and NULL source rows");

    db.execute("DELETE FROM poll_multiset_src WHERE id = 1")
        .await;
    db.execute("UPDATE poll_multiset_src SET val = 7 WHERE id = 4")
        .await;
    db.execute("INSERT INTO poll_multiset_src VALUES (5, 5)")
        .await;
    db.execute("REFRESH MATERIALIZED VIEW poll_multiset_mv")
        .await;
    db.try_execute_with_config(
        &["SET pg_trickle.matview_polling = on"],
        "SELECT pgtrickle.refresh_stream_table('poll_multiset_st')",
    )
    .await
    .expect("apply duplicate and NULL polling deltas");
    db.assert_st_matches_query("poll_multiset_st", query).await;
    let rows: Vec<(Option<i32>, i64)> =
        sqlx::query_as("SELECT val, n FROM poll_multiset_st ORDER BY val NULLS FIRST")
            .fetch_all(&db.pool)
            .await
            .expect("read exact duplicate and NULL multiset result");
    assert_eq!(rows, vec![(None, 1), (Some(5), 2), (Some(7), 1)]);
}

#[tokio::test]
async fn phantom_reconciliation_does_not_publish_rows_past_its_cut() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_recon_left(k int, v int)")
        .await;
    db.execute("CREATE TABLE bound_recon_right(k int, v int)")
        .await;
    db.execute("INSERT INTO bound_recon_left VALUES (1, 10), (1, 10)")
        .await;
    db.execute("INSERT INTO bound_recon_right VALUES (1, 20)")
        .await;
    let query = "SELECT l.k, l.v AS lv, r.v AS rv FROM bound_recon_left l JOIN bound_recon_right r ON l.k = r.k";
    db.create_st("bound_recon_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("INSERT INTO bound_recon_left VALUES (1, 11)")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_recon_st").await;
    db.execute("INSERT INTO bound_recon_right VALUES (1, 21)")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let fallback: bool = db.query_scalar(
        "SELECT was_full_fallback FROM pgtrickle.pgt_refresh_history WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'bound_recon_st') AND status = 'COMPLETED' ORDER BY refresh_id DESC LIMIT 1",
    ).await;
    assert!(
        fallback,
        "live reconciliation must move to a protected baseline"
    );
    db.assert_st_matches_query("bound_recon_st", query).await;
    refresh_normally(&db, "bound_recon_st").await;
    db.assert_st_matches_query("bound_recon_st", query).await;
}

/// A plain view has no CDC buffer/frontier of its own. Its physical join
/// sources must be fenced without rejecting the ordinary differential path.
#[tokio::test]
async fn phantom_reconciliation_accepts_view_over_synchronous_sources() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE bound_view_left(k int, v int)")
        .await;
    db.execute("CREATE TABLE bound_view_right(k int, v int)")
        .await;
    db.execute("INSERT INTO bound_view_left VALUES (1, 10), (1, 10)")
        .await;
    db.execute("INSERT INTO bound_view_right VALUES (1, 20)")
        .await;
    db.execute(
        "CREATE VIEW bound_join_view AS SELECT l.k, l.v AS lv, r.v AS rv \
         FROM bound_view_left l JOIN bound_view_right r ON l.k = r.k",
    )
    .await;
    let query = "SELECT * FROM bound_join_view";
    db.create_st("bound_view_join_st", query, "1h", "DIFFERENTIAL")
        .await;
    let view_and_leaves: bool = db
        .query_scalar(
            "SELECT count(*) FILTER (WHERE d.source_type = 'VIEW') = 1 \
                 AND count(*) FILTER (WHERE d.source_type = 'TABLE' \
                     AND d.cdc_mode = 'TRIGGER') = 2 \
             FROM pgtrickle.pgt_dependencies d \
             JOIN pgtrickle.pgt_stream_tables s USING (pgt_id) \
             WHERE s.pgt_name = 'bound_view_join_st'",
        )
        .await;
    assert!(
        view_and_leaves,
        "fixture must register a view and both physical sources"
    );
    db.execute("INSERT INTO bound_view_left VALUES (1, 11)")
        .await;
    refresh_normally(&db, "bound_view_join_st").await;
    db.assert_st_matches_query("bound_view_join_st", query)
        .await;
    assert_no_full_fallback(&db, "bound_view_join_st").await;
}

/// A future replacement of a deferred primary key may publish I(new) before
/// D(old). The old bounded image must still be visible to a MAX rescan.
#[tokio::test]
async fn test_bound_deferred_primary_key_replacement_preserves_old_image() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute(
        "CREATE TABLE bound_deferred_src (
            id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, g int, v int
        )",
    )
    .await;
    db.execute("INSERT INTO bound_deferred_src SELECT i, 1, i FROM generate_series(1, 30) i")
        .await;
    let query = "SELECT g, max(v) AS ex, count(*) AS n FROM bound_deferred_src GROUP BY g";
    db.create_st("bound_deferred_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("DELETE FROM bound_deferred_src WHERE id = 30")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_deferred_st").await;
    let mut writer = db.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO bound_deferred_src VALUES (29, 1, 1000)")
        .execute(&mut *writer)
        .await
        .unwrap();
    sqlx::query("DELETE FROM bound_deferred_src WHERE id = 29 AND v = 29")
        .execute(&mut *writer)
        .await
        .unwrap();
    writer.commit().await.unwrap();
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_deferred_st WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read bounded deferred-key aggregate");
    assert_eq!(bounded, (29, 29));
    refresh_normally(&db, "bound_deferred_st").await;
    db.assert_st_matches_query("bound_deferred_st", query).await;
    assert_no_full_fallback(&db, "bound_deferred_st").await;
}

/// Use the installed synchronous publisher for the racing producer. A second
/// manual refresh can wait on catalog/refresh locks held by the paused reader;
/// that tests refresh coordination rather than historical bag reconstruction.
/// Bound the SQL transaction itself so a broken interleaving never hangs CI.
async fn publish_future_bag_write(db: &E2eDb, sql: &str) -> Result<(), sqlx::Error> {
    let mut writer = db.pool.begin().await?;
    sqlx::query("SET LOCAL lock_timeout = '10s'")
        .execute(&mut *writer)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '20s'")
        .execute(&mut *writer)
        .await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut *writer)
        .await?;
    writer.commit().await
}

async fn bag_capture_cut(db: &E2eDb, upstream: &'static str) -> (String, String) {
    let upstream_id = pgt_id(db, upstream).await;
    let buffer = format!("pgtrickle_changes.changes_pgt_{upstream_id}");
    let cut: String = db
        .query_scalar(&format!("SELECT MAX(lsn)::text FROM {buffer}"))
        .await;
    assert!(
        db.query_scalar::<bool>(&format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE action = 'D' AND v = 30)"
        ))
        .await,
        "the synchronous publisher must capture the eligible deletion"
    );
    (buffer, cut)
}

/// At the selected downstream cut two equal maxima remain. Publishing one
/// more occurrence after the cut must not remove the earlier copies.
#[tokio::test]
async fn test_bound_duplicate_stream_table_occurrences_preserve_extrema() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE bound_bag_src(g int, v int)").await;
    db.execute("INSERT INTO bound_bag_src VALUES (1, 30), (1, 20), (1, 20), (1, 10)")
        .await;
    let up_query = "SELECT g, v FROM bound_bag_src";
    let down_query = "SELECT g, max(v) AS ex, count(*) AS n FROM bound_bag_up GROUP BY g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('bound_bag_up', '{up_query}', NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("bound_bag_down", down_query, "1h", "DIFFERENTIAL")
        .await;
    assert!(
        db.query_scalar::<bool>(
            "SELECT EXISTS (SELECT 1 FROM bound_bag_up GROUP BY __pgt_row_id HAVING count(*) > 1)"
        )
        .await,
        "fixture must have duplicate stored identities"
    );
    db.execute("DELETE FROM bound_bag_src WHERE v = 30").await;
    db.assert_st_matches_query("bound_bag_up", up_query).await;
    let (buffer, cut) = bag_capture_cut(&db, "bound_bag_up").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_bag_down").await;
    let publication = tokio::time::timeout(
        Duration::from_secs(30),
        publish_future_bag_write(&db, "INSERT INTO bound_bag_src VALUES (1, 20)"),
    )
    .await;
    if !matches!(&publication, Ok(Ok(()))) {
        release_boundary(&mut blocker, id).await;
        refresh.abort();
        panic!(
            "future duplicate insert did not commit during the bounded refresh: {publication:?}"
        );
    }
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    assert_eq!(
        db.query_scalar::<i64>(&format!(
            "SELECT count(*) FROM {buffer} WHERE action = 'I' AND v = 20 AND lsn > '{cut}'::pg_lsn"
        ))
        .await,
        1,
        "one real future insert must be present in persistent CDC"
    );
    db.assert_st_matches_query("bound_bag_up", up_query).await;
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_bag_down WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read downstream at its old cut");
    assert_eq!(bounded, (20, 3));
    refresh_normally(&db, "bound_bag_down").await;
    db.assert_st_matches_query("bound_bag_down", down_query)
        .await;
    assert_no_full_fallback(&db, "bound_bag_down").await;
}

/// Undoing multiple future deletions must restore every missing occurrence,
/// not just the first D image for the logical row identity.
#[tokio::test]
async fn test_bound_duplicate_stream_table_deletes_restore_every_occurrence() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE bound_bag_delete_src(g int, v int)")
        .await;
    db.execute(
        "INSERT INTO bound_bag_delete_src VALUES (1, 30), (1, 20), (1, 20), (1, 20), (1, 10)",
    )
    .await;
    let up_query = "SELECT g, v FROM bound_bag_delete_src";
    let down_query = "SELECT g, max(v) AS ex, count(*) AS n FROM bound_bag_delete_up GROUP BY g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('bound_bag_delete_up', '{up_query}', NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("bound_bag_delete_down", down_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("DELETE FROM bound_bag_delete_src WHERE v = 30")
        .await;
    db.assert_st_matches_query("bound_bag_delete_up", up_query)
        .await;
    let (buffer, cut) = bag_capture_cut(&db, "bound_bag_delete_up").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bound_bag_delete_down").await;
    let publication = tokio::time::timeout(
        Duration::from_secs(30),
        publish_future_bag_write(
            &db,
            "DELETE FROM bound_bag_delete_src WHERE ctid IN (
                SELECT ctid FROM bound_bag_delete_src WHERE v = 20 LIMIT 2
            )",
        ),
    )
    .await;
    if !matches!(&publication, Ok(Ok(()))) {
        release_boundary(&mut blocker, id).await;
        refresh.abort();
        panic!(
            "future duplicate deletes did not commit during the bounded refresh: {publication:?}"
        );
    }
    // The barrier helper inspects the materialized historical stage:
    // all three copies must be restored there even though live has one.
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    assert_eq!(
        db.query_scalar::<i64>(&format!(
            "SELECT count(*) FROM {buffer} WHERE action = 'D' AND v = 20 AND lsn > '{cut}'::pg_lsn"
        ))
        .await,
        2,
        "both future delete images must be present in persistent CDC"
    );
    assert_eq!(
        db.query_scalar::<i64>("SELECT count(*) FROM bound_bag_delete_up WHERE v = 20")
            .await,
        1
    );
    db.assert_st_matches_query("bound_bag_delete_up", up_query)
        .await;
    let bounded: (i32, i64) = sqlx::query_as("SELECT ex, n FROM bound_bag_delete_down WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read downstream at its old cut");
    assert_eq!(bounded, (20, 4));
    refresh_normally(&db, "bound_bag_delete_down").await;
    db.assert_st_matches_query("bound_bag_delete_down", down_query)
        .await;
    assert_no_full_fallback(&db, "bound_bag_delete_down").await;
}

/// A writer on an unrelated tracked source must not freeze this stream's
/// manual cut. Keep that transaction open across the refresh.
#[tokio::test]
async fn test_manual_writer_fence_ignores_unrelated_capture_relation() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE fence1486_a (id int PRIMARY KEY, v int)")
        .await;
    db.execute("CREATE TABLE fence1486_b (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO fence1486_a VALUES (1,1)").await;
    db.execute("INSERT INTO fence1486_b VALUES (1,1)").await;
    let query = "SELECT id,v FROM fence1486_a";
    db.create_st("fence1486_st_a", query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "fence1486_st_b",
        "SELECT id,v FROM fence1486_b",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['public.fence1486_st_a','public.fence1486_st_b'])",
    )
    .await;
    db.execute("UPDATE fence1486_a SET v=2 WHERE id=1").await;
    let mut writer = db.pool.begin().await.expect("unrelated writer transaction");
    sqlx::query("INSERT INTO fence1486_b VALUES (2,2)")
        .execute(&mut *writer)
        .await
        .expect("hold captured source and buffer locks");
    let has_xid: bool = sqlx::query_scalar("SELECT pg_current_xact_id_if_assigned() IS NOT NULL")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert!(has_xid);
    db.try_execute_with_config(
        &["SET pg_trickle.refresh_strategy = 'differential'"],
        "SELECT pgtrickle.refresh_stream_table('fence1486_st_a')",
    )
    .await
    .expect("unrelated writer does not block manual refresh");
    db.assert_st_matches_query("fence1486_st_a", query).await;
    let value: i32 = db
        .query_scalar("SELECT v FROM fence1486_st_a WHERE id=1")
        .await;
    assert_eq!(value, 2);
    let action: String = db
        .query_scalar(
            "SELECT h.action FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING(pgt_id)
         WHERE t.pgt_name='fence1486_st_a' AND h.initiated_by='MANUAL'
         ORDER BY h.refresh_id DESC LIMIT 1",
        )
        .await;
    assert_eq!(action, "DIFFERENTIAL");
    writer.commit().await.unwrap();
    db.refresh_st_until_converged("fence1486_st_b").await;
    db.assert_st_matches_query("fence1486_st_b", "SELECT id,v FROM fence1486_b")
        .await;
}

/// The ratio threshold is deliberately below 100 events; it must not
/// truncate the cardinality used by a forced differential refresh.
#[tokio::test]
async fn test_issue_1486_forced_diff_counts_the_complete_window() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE cardinality1486_src (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO cardinality1486_src SELECT g, g FROM generate_series(1, 1000) g")
        .await;
    db.execute("ANALYZE cardinality1486_src").await;
    let query = "SELECT id, v FROM cardinality1486_src";
    db.create_st("cardinality1486_st", query, "1h", "DIFFERENTIAL")
        .await;
    #[cfg(not(feature = "light-e2e"))]
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.cardinality1486_st'])")
        .await;
    db.execute(
        "UPDATE pgtrickle.pgt_stream_tables SET auto_threshold = 0.01
          WHERE pgt_name = 'cardinality1486_st'",
    )
    .await;
    // Use UPDATE, not the append-only fast path, to produce cost evidence.
    db.execute("UPDATE cardinality1486_src SET v = -v WHERE id <= 500")
        .await;

    let mut tx = db.pool.begin().await.expect("begin inspectable refresh");
    sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
        .execute(&mut *tx)
        .await
        .expect("force differential");
    sqlx::query("SELECT pgtrickle.refresh_stream_table('cardinality1486_st')")
        .execute(&mut *tx)
        .await
        .expect("apply complete CDC window");

    let stage: String = sqlx::query_scalar(
        "SELECT relname::text FROM pg_catalog.pg_class
          WHERE relnamespace = pg_my_temp_schema() AND relname LIKE '__pgt_cdc_%'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("staged input relation");
    let input_rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM pg_temp.\"{stage}\""
    )))
    .fetch_one(&mut *tx)
    .await
    .expect("count actual staged input");
    let (action, recorded_input, incomplete): (String, i64, bool) = sqlx::query_as(
        "SELECT h.action::text,
                (h.refresh_reason_detail::jsonb->>'input_delta_rows')::bigint,
                (h.refresh_reason_detail::jsonb->>'input_delta_rows_may_be_incomplete')::bool
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = 'cardinality1486_st'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("inspect real refresh evidence");
    assert_eq!(action, "DIFFERENTIAL");
    assert!(input_rows >= 500, "test must exceed the 11-row ratio cap");
    assert_eq!(recorded_input, input_rows);
    assert!(!incomplete);
    tx.commit().await.expect("commit refresh");
    db.assert_st_matches_query("cardinality1486_st", query)
        .await;
}

/// Witness the actual nested MERGE plan, not just the elapsed time or final
/// result. A sparse pipeline batch must probe the indexed large target.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_issue_1486_pipeline_apply_uses_indexed_target_probes() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE plan1486_src (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO plan1486_src SELECT g, g FROM generate_series(1, 100000) g")
        .await;
    db.execute("ANALYZE plan1486_src").await;
    let query = "SELECT id, v FROM plan1486_src";
    db.create_st("plan1486_st", query, "1h", "DIFFERENTIAL")
        .await;
    db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['public.plan1486_st'])")
        .await;
    db.execute("ANALYZE plan1486_st").await;
    db.execute("UPDATE plan1486_src SET v = -v WHERE id <= 600")
        .await;

    let mut tx = db.pool.begin().await.expect("begin inspected refresh");
    for statement in [
        "LOAD 'auto_explain'",
        "SET LOCAL auto_explain.log_min_duration = 0",
        "SET LOCAL auto_explain.log_analyze = on",
        "SET LOCAL auto_explain.log_timing = off",
        "SET LOCAL auto_explain.log_nested_statements = on",
        "SET LOCAL auto_explain.log_format = 'text'",
        "SET LOCAL pg_trickle.refresh_strategy = 'differential'",
        "SET LOCAL pg_trickle.merge_strategy = 'merge'",
        "SET LOCAL pg_trickle.merge_join_strategy = 'auto'",
        "SET LOCAL pg_trickle.planner_aggressive = on",
        "SET LOCAL pg_trickle.analyze_before_delta = on",
        "SET LOCAL pg_trickle.pipeline_batch_size = 128",
        "SET LOCAL pg_trickle.merge_seqscan_threshold = 0.01",
        "SET LOCAL enable_nestloop = on",
        "SET LOCAL enable_seqscan = on",
    ] {
        sqlx::query(statement)
            .execute(&mut *tx)
            .await
            .expect("configure production plan witness");
    }
    sqlx::query("SELECT pgtrickle.refresh_stream_table('plan1486_st')")
        .execute(&mut *tx)
        .await
        .expect("refresh through the bounded pipeline");
    let (action, strategy): (String, String) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
          WHERE t.pgt_name = 'plan1486_st'
          ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("verify actual refresh strategy");
    assert_eq!(action, "DIFFERENTIAL");
    assert_eq!(strategy, "pipeline");
    let settings: (String, String) = sqlx::query_as(
        "SELECT current_setting('enable_nestloop'), current_setting('enable_seqscan')",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read caller planner settings");
    assert_eq!(settings, ("on".to_string(), "on".to_string()));
    tx.commit().await.expect("commit pipeline refresh");
    db.assert_st_matches_query("plan1486_st", query).await;

    let logs = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("read installed PostgreSQL container logs");
    assert!(logs.status.success(), "docker logs failed");
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    let plans: Vec<_> = logs
        .split("Query Text: ")
        .filter(|plan| {
            plan.lines().next().is_some_and(|sql| {
                sql.contains("MERGE INTO")
                    && sql.contains("plan1486_st")
                    && sql.contains("__pgt_pipeline_")
            })
        })
        .collect();
    assert!(
        plans.len() > 1,
        "expected several actual pipeline MERGE plans"
    );
    for plan in plans {
        let indexed_target = plan.lines().any(|line| {
            (line.contains("Index Scan using") || line.contains("Bitmap Heap Scan on"))
                && line.contains("plan1486_st")
        });
        let sequential_target = plan
            .lines()
            .any(|line| line.contains("Seq Scan on") && line.contains("plan1486_st"));
        assert!(
            indexed_target && !sequential_target,
            "sparse batch plan: {plan}"
        );
    }
}

/// Witness the downstream CDC publication plan (`INSERT INTO changes_pgt_*`)
/// when `planner_aggressive = on` triggers delta-generation hints. Restoring
/// apply-phase planner settings must survive `with_stream_owner` exit so
/// publishing to a downstream consumer probes the indexed stream table rather
/// than scanning it sequentially.
#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_issue_1486_downstream_capture_uses_indexed_target_probes() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE src1486_pub (id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO src1486_pub SELECT g, g FROM generate_series(1, 100000) g")
        .await;
    db.execute("ANALYZE src1486_pub").await;
    let silver_query = "SELECT id, v FROM src1486_pub";
    let gold_query =
        "SELECT count(*)::bigint AS cnt, COALESCE(sum(v), 0)::bigint AS total FROM silver1486_st";
    db.create_st("silver1486_st", silver_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("gold1486_st", gold_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute(
        "SELECT pgtrickle.pause_scheduler(ARRAY['public.silver1486_st', 'public.gold1486_st'])",
    )
    .await;
    db.execute("ANALYZE silver1486_st").await;
    db.execute("ANALYZE gold1486_st").await;
    db.execute("UPDATE src1486_pub SET v = -v WHERE id <= 500")
        .await;

    let mut tx = db.pool.begin().await.expect("begin inspected refresh");
    for statement in [
        "LOAD 'auto_explain'",
        "SET LOCAL auto_explain.log_min_duration = 0",
        "SET LOCAL auto_explain.log_analyze = on",
        "SET LOCAL auto_explain.log_timing = off",
        "SET LOCAL auto_explain.log_nested_statements = on",
        "SET LOCAL auto_explain.log_format = 'text'",
        "SET LOCAL pg_trickle.refresh_strategy = 'differential'",
        "SET LOCAL pg_trickle.merge_join_strategy = 'auto'",
        "SET LOCAL pg_trickle.planner_aggressive = on",
        "SET LOCAL pg_trickle.analyze_before_delta = on",
        "SET LOCAL pg_trickle.merge_seqscan_threshold = 0.01",
        "SET LOCAL enable_nestloop = on",
        "SET LOCAL enable_seqscan = on",
    ] {
        sqlx::query(statement)
            .execute(&mut *tx)
            .await
            .expect("configure production plan witness");
    }
    sqlx::query("SELECT pgtrickle.refresh_stream_table('silver1486_st')")
        .execute(&mut *tx)
        .await
        .expect("refresh stream table with downstream consumer");
    let (action, strategy): (String, String) = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used
           FROM pgtrickle.pgt_refresh_history h
           JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
          WHERE t.pgt_name = 'silver1486_st'
          ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("verify actual refresh strategy");
    assert_eq!(action, "DIFFERENTIAL");
    assert_eq!(strategy, "explicit_dml");
    let settings: (String, String) = sqlx::query_as(
        "SELECT current_setting('enable_nestloop'), current_setting('enable_seqscan')",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read caller planner settings");
    assert_eq!(settings, ("on".to_string(), "on".to_string()));
    tx.commit().await.expect("commit upstream refresh");

    db.refresh_st("gold1486_st").await;
    db.assert_st_matches_query("silver1486_st", silver_query)
        .await;
    db.assert_st_matches_query("gold1486_st", gold_query).await;

    let logs = std::process::Command::new("docker")
        .args(["logs", db.container_id()])
        .output()
        .expect("read installed PostgreSQL container logs");
    assert!(logs.status.success(), "docker logs failed");
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&logs.stdout),
        String::from_utf8_lossy(&logs.stderr)
    );
    let plans: Vec<_> = logs
        .split("Query Text: ")
        .filter(|plan| {
            plan.lines().next().is_some_and(|sql| {
                sql.contains("INSERT INTO")
                    && sql.contains("changes_pgt_")
                    && sql.contains("silver1486_st")
            })
        })
        .collect();
    assert!(
        plans.len() >= 2,
        "expected delete and insert downstream CDC capture plans, got {}:\n{logs}",
        plans.len()
    );
    for plan in plans {
        let indexed_target = plan.lines().any(|line| {
            (line.contains("Index Scan using") || line.contains("Bitmap Heap Scan on"))
                && line.contains("silver1486_st")
        });
        let sequential_target = plan
            .lines()
            .any(|line| line.contains("Seq Scan on") && line.contains("silver1486_st"));
        assert!(
            indexed_target && !sequential_target,
            "downstream CDC capture scanned target sequentially: {plan}"
        );
    }
}

async fn last_bounded_sources_staged(db: &E2eDb, st: &str) -> i64 {
    sqlx::query_scalar(
        // REINITIALIZE details are prose. Cast only the selected window.
        "SELECT COALESCE((detail::jsonb->>'bounded_sources_staged')::bigint, -1)
         FROM (SELECT h.refresh_reason_detail AS detail
               FROM pgtrickle.pgt_refresh_history h
               JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
               WHERE t.pgt_name = $1
               ORDER BY h.refresh_id DESC LIMIT 1) latest",
    )
    .bind(st)
    .fetch_one(&db.pool)
    .await
    .expect("read bounded_sources_staged from refresh history")
}

async fn last_cache_paths(db: &E2eDb, st: &str) -> (String, String) {
    sqlx::query_as(
        "SELECT
           h.refresh_reason_detail::jsonb->>'cache_path',
           h.refresh_reason_detail::jsonb->>'delta_cache_path'
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = $1
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(st)
    .fetch_one(&db.pool)
    .await
    .expect("read cache paths from refresh history")
}

/// Regression for #1552 (compile-time laziness): an integer SUM/COUNT over an
/// upstream UNION ALL stream table must NOT stage any bounded source relation
/// and must NOT scan the upstream stream table even when future CDC rows exist
/// above the captured frontier, on both cold and cached template runs.
#[tokio::test]
async fn test_issue_1552_fused_union_all_integer_sum_skips_bounded_staging() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE u1552_int_a(id int PRIMARY KEY, g int NOT NULL, v int NOT NULL)")
        .await;
    db.execute("CREATE TABLE u1552_int_b(id int PRIMARY KEY, g int NOT NULL, v int NOT NULL)")
        .await;
    db.execute("INSERT INTO u1552_int_a SELECT i, i % 5, i FROM generate_series(1, 50) i")
        .await;
    db.execute("INSERT INTO u1552_int_b SELECT i, i % 5, i * 2 FROM generate_series(1, 50) i")
        .await;

    let silver_query =
        "SELECT id, g, v FROM u1552_int_a UNION ALL SELECT id, g, v FROM u1552_int_b";
    let gold_query = "SELECT g, sum(v) AS total, count(*) AS cnt FROM silver_1552_int GROUP BY g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('silver_1552_int', $${silver_query}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("gold_1552_int", gold_query, "1h", "DIFFERENTIAL")
        .await;

    // Batch 1 (inside frontier) + future batch 2 (above frontier) on cold miss.
    db.execute("INSERT INTO u1552_int_a VALUES (101, 1, 100)")
        .await;
    let refresh_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(db.connection_string())
        .await
        .expect("open cold refresh backend");
    let refresh_connection = refresh_pool
        .acquire()
        .await
        .expect("acquire cold refresh backend");
    let (mut blocker, id, refresh) = start_bounded_refresh_on_connection(
        &db,
        "gold_1552_int",
        refresh_connection,
        Some("silver_1552_int"),
    )
    .await;
    publish_future_bag_write(&db, "INSERT INTO u1552_int_a VALUES (102, 1, 5000)")
        .await
        .expect("commit future upstream write");
    let (refresh_connection, scans) =
        finish_bounded_refresh_on_connection(&mut blocker, id, refresh).await;
    let (_, _, seq_tup_read, idx_tup_fetch) = scans.expect("cold refresh scan evidence");
    assert_eq!(
        (seq_tup_read, idx_tup_fetch),
        (0, 0),
        "delta-only gold refresh must not read upstream silver rows"
    );
    assert_eq!(
        last_cache_paths(&db, "gold_1552_int").await,
        ("cache_miss".to_string(), "l2_hit".to_string())
    );

    assert_eq!(
        last_bounded_sources_staged(&db, "gold_1552_int").await,
        0,
        "delta-only integer SUM/COUNT must stage zero bounded sources"
    );
    // Batch 1 (+100) included; future batch 2 (+5000) excluded at captured cut.
    let expected_g1: i64 = db
        .query_scalar(
            "SELECT sum(v)::bigint FROM (
                SELECT g, v FROM u1552_int_a WHERE id <> 102
                UNION ALL
                SELECT g, v FROM u1552_int_b
             ) s WHERE g = 1",
        )
        .await;
    let observed_g1: i64 = db
        .query_scalar("SELECT total FROM gold_1552_int WHERE g = 1")
        .await;
    assert_eq!(observed_g1, expected_g1);

    // Second refresh (cached template hit) with another future batch.
    let (mut blocker2, id2, refresh2) = start_bounded_refresh_on_connection(
        &db,
        "gold_1552_int",
        refresh_connection,
        Some("silver_1552_int"),
    )
    .await;
    publish_future_bag_write(&db, "INSERT INTO u1552_int_b VALUES (103, 1, 9000)")
        .await
        .expect("commit second future write");
    let (refresh_connection, scans) =
        finish_bounded_refresh_on_connection(&mut blocker2, id2, refresh2).await;
    let (_, _, seq_tup_read, idx_tup_fetch) = scans.expect("cached refresh scan evidence");
    assert_eq!(
        (seq_tup_read, idx_tup_fetch),
        (0, 0),
        "cached delta-only gold refresh must not read upstream silver rows"
    );
    assert_eq!(
        last_cache_paths(&db, "gold_1552_int").await,
        ("cache_hit".to_string(), "merge_l1_hit".to_string())
    );

    assert_eq!(
        last_bounded_sources_staged(&db, "gold_1552_int").await,
        0,
        "cached delta-only template must still stage zero bounded sources"
    );
    drop(refresh_connection);
    refresh_pool.close().await;
    refresh_normally(&db, "gold_1552_int").await;
    db.assert_st_matches_query("gold_1552_int", gold_query)
        .await;
    assert_no_full_fallback(&db, "gold_1552_int").await;
}

/// Regression for #1552 (execution-time laziness): exact reporter workload shape
/// with computed numeric SUM (`CASE WHEN satz_art = 4 THEN -ges_wert ELSE ges_wert END`)
/// over a non-unique UNION ALL stream table. With all finite values and future CDC
/// rows present, no temp table is materialized and the upstream stream table is
/// scanned ZERO times during gold's differential refresh.
#[tokio::test]
async fn test_issue_1552_computed_numeric_sum_finite_avoids_upstream_scan() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    for tbl in ["u1552_num_a", "u1552_num_b"] {
        db.execute(&format!(
            "CREATE TABLE {tbl}(
                id int PRIMARY KEY,
                fa_nr_src int NOT NULL,
                erst_ae_dat int NOT NULL,
                satz_art int NOT NULL,
                kto_nr int NOT NULL,
                stat_menge numeric(12,2) NOT NULL,
                ges_wert numeric(12,2) NOT NULL
            )"
        ))
        .await;
    }
    db.execute(
        "INSERT INTO u1552_num_a
         SELECT i, 1, 20260101, CASE WHEN i % 4 = 0 THEN 4 ELSE 1 END,
                i % 5, (i * 1.5)::numeric(12,2), (i * 10.25)::numeric(12,2)
         FROM generate_series(1, 40) i",
    )
    .await;
    db.execute(
        "INSERT INTO u1552_num_b
         SELECT i, 2, 20260201, 1, i % 5, (i * 2.0)::numeric(12,2), (i * 5.50)::numeric(12,2)
         FROM generate_series(1, 40) i",
    )
    .await;

    let silver_query = "SELECT fa_nr_src, erst_ae_dat, satz_art, kto_nr, stat_menge, ges_wert FROM u1552_num_a
                        UNION ALL
                        SELECT fa_nr_src, erst_ae_dat, satz_art, kto_nr, stat_menge, ges_wert FROM u1552_num_b";
    let gold_query = "SELECT u.fa_nr_src, u.jahrmonat, u.satz_art, u.kto_nr,
                             sum(u.stat_menge) AS menge, sum(u.wert) AS wert, count(*) AS saetze
                      FROM (SELECT fa_nr_src, erst_ae_dat / 100 AS jahrmonat, satz_art, kto_nr, stat_menge,
                                   CASE WHEN satz_art = 4 THEN -ges_wert ELSE ges_wert END AS wert
                            FROM silver_1552_num) u
                      GROUP BY u.fa_nr_src, u.jahrmonat, u.satz_art, u.kto_nr";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('silver_1552_num', $${silver_query}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("gold_1552_num", gold_query, "1h", "DIFFERENTIAL")
        .await;

    // Confirm silver_1552_num exercises the non-unique signed-bag identity path.
    let has_unique_rowid: bool = db
        .query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_attribute a
                  ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                WHERE i.indrelid = 'silver_1552_num'::regclass
                  AND a.attname = '__pgt_row_id'
                  AND i.indisunique AND i.indnkeyatts = 1 AND i.indexprs IS NULL
            )",
        )
        .await;
    assert!(
        !has_unique_rowid,
        "UNION ALL silver stream table should use the non-unique probe index"
    );

    // Batch 1 (inside frontier): includes satz_art = 4 negation.
    db.execute("INSERT INTO u1552_num_a VALUES (101, 1, 20260115, 4, 2, 3.00, 100.00)")
        .await;
    let refresh_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(db.connection_string())
        .await
        .expect("open cold refresh backend");
    let refresh_connection = refresh_pool
        .acquire()
        .await
        .expect("acquire cold refresh backend");
    let (mut blocker, id, refresh) = start_bounded_refresh_on_connection(
        &db,
        "gold_1552_num",
        refresh_connection,
        Some("silver_1552_num"),
    )
    .await;
    // Future batch 2 commits AFTER gold's frontier, making future CDC nonempty.
    publish_future_bag_write(
        &db,
        "INSERT INTO u1552_num_a VALUES (102, 1, 20260115, 4, 2, 99.00, 9999.00)",
    )
    .await
    .expect("commit future silver write");
    let (refresh_connection, scans) =
        finish_bounded_refresh_on_connection(&mut blocker, id, refresh).await;
    let (_, _, seq_tup_read, idx_tup_fetch) = scans.expect("finite SUM scan evidence");
    assert_eq!(
        (seq_tup_read, idx_tup_fetch),
        (0, 0),
        "finite numeric SUM must not execute lazy bounded view or read silver_1552_num rows"
    );
    assert_eq!(
        last_cache_paths(&db, "gold_1552_num").await,
        ("cache_miss".to_string(), "l2_hit".to_string())
    );
    let expected_wert: String = db
        .query_scalar(
            "SELECT sum(CASE WHEN satz_art = 4 THEN -ges_wert ELSE ges_wert END)::text
             FROM u1552_num_a
             WHERE id <> 102 AND fa_nr_src = 1 AND erst_ae_dat / 100 = 202601
               AND satz_art = 4 AND kto_nr = 2",
        )
        .await;
    let observed_wert: String = db
        .query_scalar(
            "SELECT wert::text FROM gold_1552_num
             WHERE fa_nr_src = 1 AND jahrmonat = 202601 AND satz_art = 4 AND kto_nr = 2",
        )
        .await;
    assert_eq!(observed_wert, expected_wert);

    // Warm cache hit refresh with another future write must also avoid scanning silver.
    let (mut blocker2, id2, refresh2) = start_bounded_refresh_on_connection(
        &db,
        "gold_1552_num",
        refresh_connection,
        Some("silver_1552_num"),
    )
    .await;
    publish_future_bag_write(
        &db,
        "INSERT INTO u1552_num_b VALUES (103, 2, 20260215, 1, 3, 7.00, 77.00)",
    )
    .await
    .expect("commit second future silver write");
    let (refresh_connection, scans) =
        finish_bounded_refresh_on_connection(&mut blocker2, id2, refresh2).await;
    let (_, _, seq_tup_read, idx_tup_fetch) = scans.expect("cached finite SUM scan evidence");
    assert_eq!(
        (seq_tup_read, idx_tup_fetch),
        (0, 0),
        "cached finite numeric SUM must not read silver_1552_num rows"
    );
    assert_eq!(
        last_cache_paths(&db, "gold_1552_num").await,
        ("cache_hit".to_string(), "merge_l1_hit".to_string())
    );
    drop(refresh_connection);
    refresh_pool.close().await;

    refresh_normally(&db, "gold_1552_num").await;
    db.assert_st_matches_query("gold_1552_num", gold_query)
        .await;
    assert_no_full_fallback(&db, "gold_1552_num").await;
}

/// Regression for #1552: when NaN/Infinity values actually enter and leave a
/// computed numeric SUM, the conditional special-value rescan executes against
/// the lazy bounded view and produces exact historical results even with future
/// CDC writes present.
#[tokio::test]
async fn test_issue_1552_computed_numeric_sum_nonfinite_rescans_bounded_history() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute(
        "CREATE TABLE u1552_nan_src(
            id int PRIMARY KEY,
            g int NOT NULL,
            satz_art int NOT NULL,
            ges_wert numeric NOT NULL
        )",
    )
    .await;
    db.execute(
        "INSERT INTO u1552_nan_src VALUES
            (1, 1, 1, 10.0),
            (2, 1, 4, 3.0),
            (3, 1, 1, 'Infinity'::numeric),
            (4, 2, 1, 5.0)",
    )
    .await;

    let silver_query = "SELECT id, g, satz_art, ges_wert FROM u1552_nan_src";
    let gold_query = "SELECT u.g, sum(u.wert) AS wert, count(*) AS cnt
                      FROM (SELECT g, CASE WHEN satz_art = 4 THEN -ges_wert ELSE ges_wert END AS wert
                            FROM silver_1552_nan) u
                      GROUP BY u.g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('silver_1552_nan', $${silver_query}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("gold_1552_nan", gold_query, "1h", "DIFFERENTIAL")
        .await;
    db.assert_st_matches_query("gold_1552_nan", gold_query)
        .await;

    // Deleting Infinity triggers the conditional special-value rescan for g = 1.
    db.execute("DELETE FROM u1552_nan_src WHERE id = 3").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "gold_1552_nan").await;
    // Commit a future NaN after gold's frontier: the rescan must NOT see it.
    publish_future_bag_write(
        &db,
        "INSERT INTO u1552_nan_src VALUES (99, 1, 1, 'NaN'::numeric)",
    )
    .await
    .expect("commit future NaN write");
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    let bounded_g1: (String, i64) =
        sqlx::query_as("SELECT wert::text, cnt FROM gold_1552_nan WHERE g = 1")
            .fetch_one(&db.pool)
            .await
            .expect("read bounded finite sum after Infinity removal");
    assert_eq!(bounded_g1, ("7.0".to_string(), 2));

    // Replaying the next window brings in the NaN, and deleting it restores 7.0.
    refresh_normally(&db, "gold_1552_nan").await;
    let nan_g1: String = db
        .query_scalar("SELECT wert::text FROM gold_1552_nan WHERE g = 1")
        .await;
    assert_eq!(nan_g1, "NaN");

    db.execute("DELETE FROM u1552_nan_src WHERE id = 99").await;
    refresh_normally(&db, "gold_1552_nan").await;
    db.assert_st_matches_query("gold_1552_nan", gold_query)
        .await;
    assert_no_full_fallback(&db, "gold_1552_nan").await;
}

/// Regression for #1552: an already-visible post-bound TRUNCATE marker must be
/// caught before a lazy inverse bounded view is created.
#[tokio::test]
async fn test_issue_1552_post_bound_truncate_marker_caught_before_lazy_view() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE trunc1552_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO trunc1552_src SELECT i, 1, i FROM generate_series(1, 20) i")
        .await;
    let query = "SELECT g, max(v) AS mx, count(*) AS n FROM trunc1552_src GROUP BY g";
    db.create_st("trunc1552_st", query, "1h", "DIFFERENTIAL")
        .await;
    let frontier_before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'trunc1552_st'",
        )
        .await;
    let target_before: (i32, i64) = sqlx::query_as("SELECT mx, n FROM trunc1552_st WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read target before early TRUNCATE guard");

    // Delete current max so a bounded rescan is required.
    db.execute("DELETE FROM trunc1552_src WHERE id = 20").await;
    let id = pgt_id(&db, "trunc1552_st").await;
    let (mut blocker, pid) = hold_boundary(&db, id).await;
    let pool = db.pool.clone();
    let task = tokio::spawn(async move {
        let mut conn = pool.begin().await.expect("begin tx");
        sqlx::query("SET LOCAL statement_timeout = '30s'")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("SET LOCAL pg_trickle.test_chaos_phase = 'input_boundary'")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("SET LOCAL pg_trickle.test_chaos_for_table = 'trunc1552_st'")
            .execute(&mut *conn)
            .await
            .unwrap();
        let res = sqlx::query("SELECT pgtrickle.refresh_stream_table('trunc1552_st')")
            .execute(&mut *conn)
            .await;
        match res {
            Ok(_) => {
                conn.commit().await.expect("commit");
                Ok(())
            }
            Err(e) => {
                let _ = conn.rollback().await;
                Err(e.to_string())
            }
        }
    });
    wait_for_input_boundary(&db, id, pid).await;

    // Inject the exact CDC row emitted by the TRUNCATE trigger after the
    // captured frontier. A real TRUNCATE cannot commit while relation locks
    // from frontier setup are held, so the marker isolates the guard itself.
    let source_oid = i64::from(db.table_oid("trunc1552_src").await);
    let buffer = db.change_buffer_table(source_oid).await;
    db.execute(&format!(
        "INSERT INTO {buffer} (lsn, action, __pgt_row_id)
         VALUES (pg_current_wal_insert_lsn() + 1, 'T',
                 pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)))"
    ))
    .await;
    release_boundary(&mut blocker, id).await;
    let outcome = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("refresh did not hang")
        .expect("task did not panic");

    // Because refresh_strategy='differential' forbids FULL fallback, the
    // post-bound TRUNCATE guard must reject the refresh rather than silently
    // publishing a corrupted/empty rescan under the old frontier.
    let error = outcome
        .expect_err("post-bound TRUNCATE must not silently succeed in forced differential mode");
    assert!(
        error.contains("post-bound TRUNCATE"),
        "unexpected refresh error: {error}"
    );
    let frontier_after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'trunc1552_st'",
        )
        .await;
    let target_after: (i32, i64) = sqlx::query_as("SELECT mx, n FROM trunc1552_st WHERE g = 1")
        .fetch_one(&db.pool)
        .await
        .expect("read target after early TRUNCATE guard");
    assert_eq!(frontier_after, frontier_before);
    assert_eq!(target_after, target_before);

    db.execute(&format!("DELETE FROM {buffer} WHERE action = 'T'"))
        .await;
    // A normal AUTO/FULL refresh subsequently converges cleanly.
    db.execute("SELECT pgtrickle.refresh_stream_table('trunc1552_st')")
        .await;
    db.assert_st_matches_query("trunc1552_st", query).await;
}

/// A TRUNCATE marker that becomes visible only after the initial bounded-view
/// probe must still be rejected by the final lazy-view guard.
#[tokio::test]
async fn test_issue_1552_post_probe_truncate_marker_rejected_by_final_view_guard() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE trunc1552_late_src(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO trunc1552_late_src SELECT i, 1, i FROM generate_series(1, 20) i")
        .await;
    let query = "SELECT g, max(v) AS mx, count(*) AS n FROM trunc1552_late_src GROUP BY g";
    db.create_st("trunc1552_late_st", query, "1h", "DIFFERENTIAL")
        .await;

    db.execute("DELETE FROM trunc1552_late_src WHERE id = 20")
        .await;
    let id = pgt_id(&db, "trunc1552_late_st").await;
    let frontier_before: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'trunc1552_late_st'",
        )
        .await;
    let target_before: (i32, i64) =
        sqlx::query_as("SELECT mx, n FROM trunc1552_late_st WHERE g = 1")
            .fetch_one(&db.pool)
            .await
            .expect("read target before final TRUNCATE guard");
    let (mut blocker, pid) =
        hold_phase(&db, id, "bounded_source_probed", BOUNDED_SOURCE_PROBED).await;
    let pool = db.pool.clone();
    let task = tokio::spawn(async move {
        let mut conn = pool.begin().await.expect("begin tx");
        sqlx::query("SET LOCAL statement_timeout = '30s'")
            .execute(&mut *conn)
            .await
            .expect("set statement timeout");
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *conn)
            .await
            .expect("set differential strategy");
        sqlx::query("SET LOCAL pg_trickle.test_chaos_phase = 'bounded_source_probed'")
            .execute(&mut *conn)
            .await
            .expect("set bounded source probe phase");
        sqlx::query("SET LOCAL pg_trickle.test_chaos_for_table = 'trunc1552_late_st'")
            .execute(&mut *conn)
            .await
            .expect("set bounded source probe table");
        let result = sqlx::query("SELECT pgtrickle.refresh_stream_table('trunc1552_late_st')")
            .execute(&mut *conn)
            .await
            .map_err(|error| error.to_string());
        if result.is_err() {
            conn.rollback().await.expect("rollback failed refresh");
        } else {
            conn.commit().await.expect("commit refresh");
        }
        result.map(|_| ())
    });
    wait_for_phase(&db, id, pid, "bounded_source_probed").await;

    let source_oid = i64::from(db.table_oid("trunc1552_late_src").await);
    let buffer = db.change_buffer_table(source_oid).await;
    db.execute(&format!(
        "INSERT INTO {buffer} (lsn, action, __pgt_row_id)
         VALUES (pg_current_wal_insert_lsn() + 1, 'T',
                 pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(0::int8)))"
    ))
    .await;
    release_phase(&mut blocker, id, BOUNDED_SOURCE_PROBED).await;
    let error = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("refresh did not hang")
        .expect("task did not panic")
        .expect_err("late TRUNCATE must be rejected");
    assert!(
        error.contains("post-bound TRUNCATE for source OID"),
        "unexpected refresh error: {error}"
    );

    let frontier_after: String = db
        .query_scalar(
            "SELECT frontier::text FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'trunc1552_late_st'",
        )
        .await;
    let target_after: (i32, i64) =
        sqlx::query_as("SELECT mx, n FROM trunc1552_late_st WHERE g = 1")
            .fetch_one(&db.pool)
            .await
            .expect("read target after final TRUNCATE guard");
    assert_eq!(frontier_after, frontier_before);
    assert_eq!(target_after, target_before);

    db.execute(&format!("DELETE FROM {buffer} WHERE action = 'T'"))
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('trunc1552_late_st')")
        .await;
    db.assert_st_matches_query("trunc1552_late_st", query).await;
}

/// Regression for #1552: affected-key signed-bag reconstruction must preserve
/// exact binary multiset semantics when duplicate identities, mixed future
/// inserts/deletes, and numeric-scale differences (1.0 vs 1.00) coexist.
#[tokio::test]
async fn test_issue_1552_signed_bag_affected_key_preserves_multiset_and_scale() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE scale1552_src(g int NOT NULL, v numeric NOT NULL)")
        .await;
    db.execute(
        "INSERT INTO scale1552_src VALUES
            (1, 30),
            (1, 20.0),
            (1, 20.00),
            (1, 20.00),
            (1, 10)",
    )
    .await;
    let up_query = "SELECT g, v FROM scale1552_src";
    let down_query = "SELECT g, max(v) AS mx, sum(v) AS sv, count(*) AS n,
                             count(*) FILTER (WHERE v::text = '20.0') AS n20_0,
                             count(*) FILTER (WHERE v::text = '20.00') AS n20_00,
                             count(*) FILTER (WHERE v::text = '999') AS n999
                      FROM scale1552_up GROUP BY g";
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('scale1552_up', $${up_query}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("scale1552_down", down_query, "1h", "DIFFERENTIAL")
        .await;

    // Delete 30 inside frontier so MAX rescan runs on g = 1.
    db.execute("DELETE FROM scale1552_src WHERE v = 30").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "scale1552_down").await;
    // Commit mixed future writes: insert 20.0 + 999 and delete one 10.
    publish_future_bag_write(
        &db,
        "INSERT INTO scale1552_src VALUES (1, 20.0), (1, 999);
         DELETE FROM scale1552_src WHERE ctid IN (
             SELECT ctid FROM scale1552_src WHERE v = 10 LIMIT 1
         );",
    )
    .await
    .expect("commit mixed future bag writes");
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    // At the captured frontier, preserving the binary images matters: one
    // 20.0 and two 20.00 values remain, while future 999 is excluded.
    let bounded: (String, i64, i64, i64, i64) =
        sqlx::query_as("SELECT sv::text, n, n20_0, n20_00, n999 FROM scale1552_down WHERE g = 1")
            .fetch_one(&db.pool)
            .await
            .expect("read bounded multiset aggregate");
    assert_eq!(
        bounded,
        ("70.00".to_string(), 4, 1, 2, 0),
        "historical numeric images must retain their multiplicity and scale"
    );

    refresh_normally(&db, "scale1552_down").await;
    db.assert_st_matches_query("scale1552_down", down_query)
        .await;
    assert_no_full_fallback(&db, "scale1552_down").await;
}

/// Regression for #1552: cached DVM/MERGE templates preserve exact bounded-source
/// staging requirements on warm cache hits for multi-dependency join queries.
#[tokio::test]
async fn test_issue_1552_cached_join_template_preserves_bounded_source_staging() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE j1552_a(id int PRIMARY KEY, k int, g int)")
        .await;
    db.execute("CREATE TABLE j1552_b(id int PRIMARY KEY, k int, w int)")
        .await;
    db.execute("INSERT INTO j1552_a SELECT i, i, i % 3 FROM generate_series(1, 20) i")
        .await;
    db.execute("INSERT INTO j1552_b SELECT i, i, 1 FROM generate_series(1, 20) i")
        .await;
    let query = "SELECT a.g, count(*) AS n, sum(b.w) AS sw
                 FROM j1552_a a JOIN j1552_b b ON a.k = b.k GROUP BY a.g";
    db.create_st("j1552_st", query, "1h", "DIFFERENTIAL").await;

    // Warm up the template cache on a normal refresh first.
    db.execute("INSERT INTO j1552_a VALUES (50, 50, 0)").await;
    db.execute("INSERT INTO j1552_b VALUES (50, 50, 2)").await;
    let refresh_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(db.connection_string())
        .await
        .expect("open fresh backend for MERGE cache qualification");
    let mut refresh_connection = refresh_pool
        .acquire()
        .await
        .expect("acquire pinned refresh backend");
    refresh_on_connection(&mut refresh_connection, "j1552_st", false, None).await;
    assert_eq!(last_bounded_sources_staged(&db, "j1552_st").await, 2);
    assert_eq!(
        last_cache_paths(&db, "j1552_st").await,
        ("cache_miss".to_string(), "l2_hit".to_string())
    );

    // Benign storage DDL must not invalidate the warmed delta/MERGE
    // templates. Execute it through a different session from the refresh.
    db.execute("ALTER TABLE j1552_st SET (fillfactor = 90)")
        .await;

    // Now exercise a warm cache hit with a future partner commit after the cut.
    db.execute("INSERT INTO j1552_a VALUES (100, 100, 0)").await;
    let (mut blocker, id, refresh) =
        start_bounded_refresh_on_connection(&db, "j1552_st", refresh_connection, None).await;
    db.execute("INSERT INTO j1552_b VALUES (100, 100, 5)").await;
    let (refresh_connection, _) =
        finish_bounded_refresh_on_connection(&mut blocker, id, refresh).await;

    assert_eq!(
        last_bounded_sources_staged(&db, "j1552_st").await,
        2,
        "cached join template must still stage both bounded sources"
    );
    assert_eq!(
        last_cache_paths(&db, "j1552_st").await,
        ("cache_hit".to_string(), "merge_l1_hit".to_string())
    );
    // Partner (100, 100, 5) was committed after cut and must NOT be counted yet.
    let expected_n: i64 = db
        .query_scalar(
            "SELECT count(*) FROM j1552_a a JOIN j1552_b b ON a.k = b.k WHERE a.g = 0 AND b.id <> 100",
        )
        .await;
    let expected_sw: i64 = db
        .query_scalar(
            "SELECT sum(b.w)::bigint FROM j1552_a a JOIN j1552_b b ON a.k = b.k WHERE a.g = 0 AND b.id <> 100",
        )
        .await;
    let observed_before: (i64, i64) =
        sqlx::query_as("SELECT n, sw::bigint FROM j1552_st WHERE g = 0")
            .fetch_one(&db.pool)
            .await
            .expect("read cached bounded join");
    assert_eq!(observed_before, (expected_n, expected_sw));

    // A fresh backend must reconstruct the same source requirements from the
    // catalog-backed L2 delta template rather than an L1 session cache.
    drop(refresh_connection);
    let l2_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(db.connection_string())
        .await
        .expect("open fresh backend for L2 cache verification");
    let mut l2_connection = l2_pool.acquire().await.expect("acquire fresh backend");
    refresh_on_connection(&mut l2_connection, "j1552_st", false, None).await;
    assert_eq!(
        last_cache_paths(&db, "j1552_st").await,
        ("cache_miss".to_string(), "l2_hit".to_string())
    );
    assert_eq!(
        last_bounded_sources_staged(&db, "j1552_st").await,
        2,
        "L2 promotion must reconstruct both required bounded sources"
    );
    refresh_on_connection(&mut l2_connection, "j1552_st", false, None).await;
    drop(l2_connection);
    l2_pool.close().await;
    refresh_pool.close().await;
    db.assert_st_matches_query("j1552_st", query).await;
    assert_no_full_fallback(&db, "j1552_st").await;
}

/// Exercise the real deferred scheduler path for the reported UNION ALL
/// silver -> gold shape rather than only simulating its frontier manually.
#[tokio::test]
async fn test_issue_1552_deferred_auto_union_all_gold_skips_bounded_staging() {
    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    db.execute("ALTER SYSTEM SET pg_trickle.scheduler_interval_ms = 100")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.min_schedule_seconds = 1")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.auto_backoff = off")
        .await;
    db.reload_config_and_wait().await;
    assert!(
        db.wait_for_scheduler(Duration::from_secs(90)).await,
        "scheduler did not start for deferred #1552 qualification"
    );

    db.execute("CREATE TABLE sched1552_a(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("CREATE TABLE sched1552_b(id int PRIMARY KEY, g int, v int)")
        .await;
    db.execute("INSERT INTO sched1552_a SELECT i, i % 5, i FROM generate_series(1, 100) i")
        .await;
    db.execute("INSERT INTO sched1552_b SELECT i, i % 5, i * 2 FROM generate_series(1, 100) i")
        .await;
    let silver_query = "SELECT id, g, v FROM sched1552_a
                        UNION ALL
                        SELECT id, g, v FROM sched1552_b";
    let gold_query = "SELECT g, sum(v) AS total, count(*) AS cnt
                      FROM silver1552_sched GROUP BY g";
    db.create_st("silver1552_sched", silver_query, "1s", "AUTO")
        .await;
    db.create_st("gold1552_sched", gold_query, "1s", "AUTO")
        .await;
    db.assert_st_matches_query("gold1552_sched", gold_query)
        .await;

    let previous: Option<String> = db
        .query_scalar_opt(
            "SELECT data_timestamp::text FROM pgtrickle.pgt_stream_tables
             WHERE pgt_name = 'gold1552_sched'",
        )
        .await;
    let previous_refresh: i64 = db
        .query_scalar(
            "SELECT COALESCE(max(h.refresh_id), 0)::bigint
             FROM pgtrickle.pgt_refresh_history h
             JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
             WHERE t.pgt_name = 'gold1552_sched'",
        )
        .await;
    db.execute("INSERT INTO sched1552_a VALUES (1001, 1, 777)")
        .await;
    assert!(
        db.wait_for_auto_refresh_since("gold1552_sched", previous, Duration::from_secs(60))
            .await,
        "deferred gold refresh did not consume the silver delta"
    );
    db.assert_st_matches_query("gold1552_sched", gold_query)
        .await;

    let outcome: (String, String, bool, i64) = sqlx::query_as(
        "SELECT h.initiated_by::text, h.action::text, h.was_full_fallback,
                COALESCE((h.refresh_reason_detail::jsonb->>'bounded_sources_staged')::bigint, -1)
         FROM pgtrickle.pgt_refresh_history h
         JOIN pgtrickle.pgt_stream_tables t USING (pgt_id)
         WHERE t.pgt_name = 'gold1552_sched'
           AND h.refresh_id > $1
           AND h.status = 'COMPLETED'
           AND h.action = 'DIFFERENTIAL'
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(previous_refresh)
    .fetch_one(&db.pool)
    .await
    .expect("read deferred refresh evidence");
    assert_eq!(
        outcome,
        (
            "SCHEDULER".to_string(),
            "DIFFERENTIAL".to_string(),
            false,
            0
        )
    );
}

/// Regression for #1566: repeated bounded differential refreshes across keyed
/// joins, ST-on-ST signed bags, keyless tables, and DISTINCT aggregates must
/// not create or drop catalog views (`pg_catalog.pg_rewrite` writes == 0).
#[tokio::test]
async fn test_issue_1566_bounded_refresh_writes_zero_pg_rewrite_rows() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute("CREATE TABLE r1566_a(id int PRIMARY KEY, g int NOT NULL, v int NOT NULL)")
        .await;
    db.execute("CREATE TABLE r1566_b(id int PRIMARY KEY, k int NOT NULL, w int NOT NULL)")
        .await;
    db.execute("CREATE TABLE r1566_bag(g int NOT NULL, v numeric NOT NULL)")
        .await;
    db.execute("CREATE TABLE r1566_keyless(g int NOT NULL, tag text NOT NULL)")
        .await;

    db.execute("INSERT INTO r1566_a SELECT i, i % 5, i FROM generate_series(1, 20) i")
        .await;
    db.execute("INSERT INTO r1566_b SELECT i, i, i * 2 FROM generate_series(1, 20) i")
        .await;
    db.execute("INSERT INTO r1566_bag VALUES (1, 10.0), (1, 20.00), (2, 30.0)")
        .await;
    db.execute("INSERT INTO r1566_keyless VALUES (1, 'a'), (1, 'a'), (2, 'b')")
        .await;

    let join_query = "SELECT a.g, count(*) AS cnt, sum(b.w) AS sw FROM r1566_a a JOIN r1566_b b ON a.id = b.k GROUP BY a.g";
    let up_query = "SELECT g, v FROM r1566_bag";
    let bag_query =
        "SELECT g, max(v) AS mx, sum(v) AS sv, count(*) AS cnt FROM r1566_up GROUP BY g";
    let keyless_query = "SELECT g, count(*) AS cnt FROM r1566_keyless GROUP BY g";
    let distinct_query = "SELECT g, count(DISTINCT v) AS dv FROM r1566_a GROUP BY g";

    db.create_st("r1566_join_st", join_query, "1h", "DIFFERENTIAL")
        .await;
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('r1566_up', $${up_query}$$, NULL, 'IMMEDIATE')"
    ))
    .await;
    db.create_st("r1566_bag_st", bag_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("r1566_keyless_st", keyless_query, "1h", "DIFFERENTIAL")
        .await;
    db.create_st("r1566_distinct_st", distinct_query, "1h", "DIFFERENTIAL")
        .await;

    // Warm up caches and ensure any setup-time catalog stats are flushed.
    db.execute("INSERT INTO r1566_a VALUES (100, 1, 100)").await;
    db.execute("INSERT INTO r1566_b VALUES (100, 100, 50)")
        .await;
    db.execute("INSERT INTO r1566_bag VALUES (1, 25.0)").await;
    db.execute("INSERT INTO r1566_keyless VALUES (1, 'c')")
        .await;
    for st in [
        "r1566_join_st",
        "r1566_bag_st",
        "r1566_keyless_st",
        "r1566_distinct_st",
    ] {
        refresh_normally(&db, st).await;
    }

    let mut conn = db
        .pool
        .acquire()
        .await
        .expect("acquire pinned test connection");

    // Measure transaction-local pg_rewrite writes during bounded differential refreshes.
    let mut tx = conn.begin().await.expect("begin xact measurement");
    sqlx::query("INSERT INTO r1566_a VALUES (999, 1, 999)")
        .execute(&mut *tx)
        .await
        .expect("insert xact measurement row a");
    sqlx::query("INSERT INTO r1566_b VALUES (999, 999, 99)")
        .execute(&mut *tx)
        .await
        .expect("insert xact measurement row b");
    sqlx::query("INSERT INTO r1566_bag VALUES (1, 99.00)")
        .execute(&mut *tx)
        .await
        .expect("insert xact measurement row bag");
    sqlx::query("DELETE FROM r1566_bag WHERE g = 1 AND v = 99.00")
        .execute(&mut *tx)
        .await
        .expect("delete xact measurement row bag");
    sqlx::query("INSERT INTO r1566_keyless VALUES (2, 'xact')")
        .execute(&mut *tx)
        .await
        .expect("insert xact measurement row keyless");
    sqlx::query(
        "DELETE FROM r1566_keyless WHERE ctid IN (SELECT ctid FROM r1566_keyless WHERE g = 2 AND tag = 'xact' LIMIT 1)",
    )
    .execute(&mut *tx)
    .await
    .expect("delete xact measurement row keyless");

    let (xact_ins_before, xact_upd_before, xact_del_before): (i64, i64, i64) = sqlx::query_as(
        "SELECT
            COALESCE((SELECT n_tup_ins FROM pg_stat_xact_sys_tables WHERE relname = 'pg_rewrite'), 0)::bigint,
            COALESCE((SELECT n_tup_upd FROM pg_stat_xact_sys_tables WHERE relname = 'pg_rewrite'), 0)::bigint,
            COALESCE((SELECT n_tup_del FROM pg_stat_xact_sys_tables WHERE relname = 'pg_rewrite'), 0)::bigint",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read pre-refresh xact pg_rewrite stats");

    for st in [
        "r1566_join_st",
        "r1566_bag_st",
        "r1566_keyless_st",
        "r1566_distinct_st",
    ] {
        sqlx::query("SET LOCAL pg_trickle.refresh_strategy = 'differential'")
            .execute(&mut *tx)
            .await
            .expect("force differential");
        sqlx::query("SELECT pgtrickle.refresh_stream_table($1)")
            .bind(st)
            .execute(&mut *tx)
            .await
            .expect("differential refresh inside xact");
    }

    let (xact_ins_after, xact_upd_after, xact_del_after): (i64, i64, i64) = sqlx::query_as(
        "SELECT
            COALESCE((SELECT n_tup_ins FROM pg_stat_xact_sys_tables WHERE relname = 'pg_rewrite'), 0)::bigint,
            COALESCE((SELECT n_tup_upd FROM pg_stat_xact_sys_tables WHERE relname = 'pg_rewrite'), 0)::bigint,
            COALESCE((SELECT n_tup_del FROM pg_stat_xact_sys_tables WHERE relname = 'pg_rewrite'), 0)::bigint",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("read post-refresh xact pg_rewrite stats");
    tx.commit().await.expect("commit xact measurement");

    assert_eq!(
        (
            xact_ins_after - xact_ins_before,
            xact_upd_after - xact_upd_before,
            xact_del_after - xact_del_before,
        ),
        (0, 0, 0),
        "differential bounded refreshes must perform zero tuple writes to pg_catalog.pg_rewrite"
    );

    let (size_before, rows_before): (i64, i64) = sqlx::query_as(
        "SELECT
            pg_total_relation_size('pg_catalog.pg_rewrite')::bigint,
            (SELECT count(*)::bigint FROM pg_catalog.pg_rewrite)",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read baseline pg_rewrite size");

    // Execute 30 differential refresh cycles exercising bounded-source staging
    // (keyed join, ST-on-ST signed-bag MAX rescan, keyless delete, DISTINCT).
    for cycle in 1..=30_i32 {
        let id = 1000 + cycle;
        db.execute(&format!(
            "INSERT INTO r1566_a VALUES ({id}, {g}, {v})",
            g = cycle % 5,
            v = cycle * 10
        ))
        .await;
        db.execute(&format!(
            "INSERT INTO r1566_b VALUES ({id}, {id}, {w})",
            w = cycle * 3
        ))
        .await;
        db.execute(&format!("INSERT INTO r1566_bag VALUES (1, {cycle}.00)"))
            .await;
        db.execute(&format!(
            "DELETE FROM r1566_bag WHERE g = 1 AND v = {cycle}.00"
        ))
        .await;
        db.execute("INSERT INTO r1566_keyless VALUES (2, 'cycle')")
            .await;
        db.execute(
            "DELETE FROM r1566_keyless WHERE ctid IN (SELECT ctid FROM r1566_keyless WHERE g = 2 AND tag = 'cycle' LIMIT 1)",
        )
        .await;

        for st in [
            "r1566_join_st",
            "r1566_bag_st",
            "r1566_keyless_st",
            "r1566_distinct_st",
        ] {
            refresh_normally(&db, st).await;
        }
    }

    // Confirm bounded staging was actually exercised (not skipped).
    assert!(
        last_bounded_sources_staged(&db, "r1566_join_st").await > 0,
        "join ST must have exercised bounded-source staging"
    );

    let (size_after, rows_after): (i64, i64) = sqlx::query_as(
        "SELECT
            pg_total_relation_size('pg_catalog.pg_rewrite')::bigint,
            (SELECT count(*)::bigint FROM pg_catalog.pg_rewrite)",
    )
    .fetch_one(&mut *conn)
    .await
    .expect("read post-refresh pg_rewrite size");

    assert_eq!(
        size_after, size_before,
        "pg_catalog.pg_rewrite must not grow across bounded refreshes"
    );
    assert_eq!(rows_after, rows_before);

    db.assert_st_matches_query("r1566_join_st", join_query)
        .await;
    db.assert_st_matches_query("r1566_bag_st", bag_query).await;
    db.assert_st_matches_query("r1566_keyless_st", keyless_query)
        .await;
    db.assert_st_matches_query("r1566_distinct_st", distinct_query)
        .await;
    for st in [
        "r1566_join_st",
        "r1566_bag_st",
        "r1566_keyless_st",
        "r1566_distinct_st",
    ] {
        assert_no_full_fallback(&db, st).await;
    }
}

/// Regression for #1566: `_bounded_stage_scan` must reject direct calls outside
/// an active refresh boundary and forged LSN arguments during a refresh.
#[tokio::test]
async fn test_issue_1566_bounded_stage_scan_rejects_unauthorized_calls() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute(
        "DO $$ BEGIN CREATE ROLE r1566_sec_owner LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO r1566_sec_owner")
        .await;
    db.execute("GRANT CREATE ON SCHEMA public TO r1566_sec_owner")
        .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.create_stream_table(\
         text, text, text, text, boolean, text, text, text, boolean, boolean, \
         text, integer, double precision, text, boolean, text, integer, text, text) TO r1566_sec_owner",
    )
    .await;

    db.execute("CREATE TABLE r1566_sec_src(id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO r1566_sec_src VALUES (1, 10), (2, 20)")
        .await;
    db.execute("GRANT SELECT ON r1566_sec_src TO r1566_sec_owner")
        .await;

    // 1. Direct call outside any active refresh must fail.
    let outside = db
        .try_execute_with_role(
            "SET ROLE r1566_sec_owner",
            "SELECT * FROM pgtrickle._bounded_stage_scan(1::bigint, 'r1566_sec_src'::regclass::oid, '0/0'::pg_lsn, 0::smallint) \
             AS t(__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 int, __pgt_c1 int)",
            "RESET ROLE",
        )
        .await;
    assert!(
        outside.is_err(),
        "direct _bounded_stage_scan outside active refresh must fail"
    );

    // 2. Malicious UDF inside a stream table trying to forge '0/0' LSN during
    // a bounded refresh must fail and roll back cleanly.
    // Pass row `id` so the IMMUTABLE probe is only evaluated when row 99 exists.
    let src_oid: i64 = db
        .query_scalar("SELECT 'r1566_sec_src'::regclass::oid::bigint")
        .await;
    db.execute(&format!(
        "CREATE FUNCTION r1566_forge_lsn(row_id int, target_pgt_id bigint) RETURNS int \
         LANGUAGE plpgsql IMMUTABLE SECURITY INVOKER AS $fn$ \
         DECLARE cnt bigint; BEGIN \
           IF row_id = 99 THEN \
             EXECUTE format(
               'SELECT count(*) FROM pgtrickle._bounded_stage_scan(%s::bigint, %s::oid, %L::pg_lsn, 0::smallint) \
                AS t(__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 int, __pgt_c1 int)',
               target_pgt_id, {src_oid}, '0/0'
             ) INTO cnt; \
             RETURN cnt::int; \
           END IF; \
           RETURN 0; \
         END $fn$"
    ))
    .await;

    let created = db
        .try_execute_with_role(
            "SET ROLE r1566_sec_owner",
            "SELECT pgtrickle.create_stream_table(\
                'r1566_sec_st', \
                'SELECT id, v FROM r1566_sec_src', \
                refresh_mode => 'DIFFERENTIAL')",
            "RESET ROLE",
        )
        .await;
    assert!(created.is_ok(), "create_stream_table failed: {created:?}");
    let target_id = pgt_id(&db, "r1566_sec_st").await;
    let probe_res = db
        .try_execute(&format!("SELECT r1566_forge_lsn(99, {target_id}::bigint)"))
        .await;
    assert!(
        probe_res.is_err(),
        "forged LSN probe outside refresh must fail"
    );

    // Create an ST whose defining query invokes r1566_forge_lsn only on new row id = 99
    // alongside a self-join/aggregate that triggers bounded-source staging.
    let created_evil = db
        .try_execute_with_role(
            "SET ROLE r1566_sec_owner",
            &format!(
                "SELECT pgtrickle.create_stream_table(\
                    'r1566_evil_st', \
                    'SELECT a.id, max(CASE WHEN b.id = 99 THEN r1566_forge_lsn(b.id, {target_id}) ELSE b.v END) AS mv \
                     FROM r1566_sec_src a JOIN r1566_sec_src b ON a.id = b.id GROUP BY a.id', \
                    refresh_mode => 'DIFFERENTIAL')"
            ),
            "RESET ROLE",
        )
        .await;
    assert!(
        created_evil.is_ok(),
        "create_stream_table evil_st failed: {created_evil:?}"
    );
    let evil_id = pgt_id(&db, "r1566_evil_st").await;
    // Update the UDF to target evil_id itself with forged '0/0' LSN.
    db.execute(&format!(
        "CREATE OR REPLACE FUNCTION r1566_forge_lsn(row_id int, target_pgt_id bigint) RETURNS int \
         LANGUAGE plpgsql IMMUTABLE SECURITY INVOKER AS $fn$ \
         DECLARE cnt bigint; BEGIN \
           IF row_id = 99 THEN \
             EXECUTE format(
               'SELECT count(*) FROM pgtrickle._bounded_stage_scan(%s::bigint, %s::oid, %L::pg_lsn, 0::smallint) \
                AS t(__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 int, __pgt_c1 int)',
               {evil_id}, {src_oid}, '0/0'
             ) INTO cnt; \
             RETURN cnt::int; \
           END IF; \
           RETURN 0; \
         END $fn$"
    ))
    .await;

    db.execute("INSERT INTO r1566_sec_src VALUES (99, 990)")
        .await;
    let forged = db
        .try_execute("SELECT pgtrickle.refresh_stream_table('r1566_evil_st')")
        .await;
    assert!(
        forged.is_err(),
        "forged LSN inside active bounded refresh must fail"
    );

    // After the failed refresh, the capability must be disarmed even in the same session.
    let post_fail = db
        .try_execute(&format!(
            "SELECT * FROM pgtrickle._bounded_stage_scan({evil_id}::bigint, {src_oid}::oid, '0/0'::pg_lsn, 0::smallint) \
             AS t(__pgt_event_identity bytea, __pgt_event_action character(1), __pgt_event_sequence bigint, __pgt_c0 int, __pgt_c1 int)"
        ))
        .await;
    assert!(
        post_fail.is_err(),
        "armed capability must be cleared after failed refresh"
    );
}

/// Regression for #1566: non-superuser owner executing a bounded join refresh
/// with concurrent future writes must isolate the captured frontier under the
/// owner role without `pgtrickle_changes` privileges or `pg_rewrite` writes.
#[tokio::test]
async fn test_issue_1566_non_superuser_bounded_join_excludes_future_writes() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;

    db.execute(
        "DO $$ BEGIN CREATE ROLE r1566_join_owner LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO r1566_join_owner")
        .await;
    db.execute("GRANT CREATE ON SCHEMA public TO r1566_join_owner")
        .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.create_stream_table(\
         text, text, text, text, boolean, text, text, text, boolean, boolean, \
         text, integer, double precision, text, boolean, text, integer, text, text) TO r1566_join_owner",
    )
    .await;

    db.execute("CREATE TABLE r1566_own_a(id int PRIMARY KEY, k int NOT NULL, v int NOT NULL)")
        .await;
    db.execute("CREATE TABLE r1566_own_b(id int PRIMARY KEY, k int NOT NULL, w int NOT NULL)")
        .await;
    db.execute("INSERT INTO r1566_own_a VALUES (1, 1, 10)")
        .await;
    db.execute("INSERT INTO r1566_own_b VALUES (1, 1, 5)").await;
    db.execute("GRANT SELECT ON r1566_own_a, r1566_own_b TO r1566_join_owner")
        .await;

    let query = "SELECT a.k, count(*) AS cnt, sum(b.w) AS sw FROM r1566_own_a a JOIN r1566_own_b b ON a.k = b.k GROUP BY a.k";
    let created = db
        .try_execute_with_role(
            "SET ROLE r1566_join_owner",
            &format!(
                "SELECT pgtrickle.create_stream_table('r1566_own_st', $${query}$$, '1h', 'DIFFERENTIAL')"
            ),
            "RESET ROLE",
        )
        .await;
    assert!(created.is_ok(), "create owned join ST failed: {created:?}");

    db.execute("INSERT INTO r1566_own_a VALUES (2, 2, 20)")
        .await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "r1566_own_st").await;
    // Concurrent partner insert committed after frontier cut.
    db.execute("INSERT INTO r1566_own_b VALUES (2, 2, 77)")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;

    // Future partner row must NOT be visible at the captured cut.
    let count_k2: i64 = db
        .query_scalar("SELECT count(*) FROM r1566_own_st WHERE k = 2")
        .await;
    assert_eq!(count_k2, 0);

    refresh_normally(&db, "r1566_own_st").await;
    db.assert_st_matches_query("r1566_own_st", query).await;
    assert_no_full_fallback(&db, "r1566_own_st").await;
}

#[tokio::test]
async fn test_issue_1642_keyless_inverse_preserves_scale() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE bag1642(k int, n numeric)").await;
    db.execute("INSERT INTO bag1642 VALUES (1,1.0),(1,1.0),(1,1.00),(1,30)")
        .await;
    db.execute("INSERT INTO bag1642 SELECT i,1 FROM generate_series(2,100) i")
        .await;
    let q = "SELECT k,min(scale(n)) AS least_scale,count(*) AS copies,
             count(*) FILTER (WHERE n::text='1.0') AS short_count,
             count(*) FILTER (WHERE n::text='1.00') AS long_count
             FROM bag1642 GROUP BY k";
    db.create_st("bag1642_st", q, "1h", "DIFFERENTIAL").await;
    // Deleting the minimum scale requires a bounded rescan of the surviving bag.
    db.execute("DELETE FROM bag1642 WHERE n=30").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "bag1642_st").await;
    db.execute("UPDATE bag1642 SET n=1.00 WHERE n::text='1.0'")
        .await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let observed = "SELECT jsonb_build_array(least_scale,copies,short_count,long_count)::text FROM bag1642_st WHERE k=1";
    assert_eq!(db.query_scalar::<String>(observed).await, "[1, 3, 2, 1]");
    assert_no_full_fallback(&db, "bag1642_st").await;
    assert_eq!(last_bounded_sources_staged(&db, "bag1642_st").await, 1);
    refresh_normally(&db, "bag1642_st").await;
    assert_eq!(db.query_scalar::<String>(observed).await, "[2, 3, 0, 3]");
    assert_no_full_fallback(&db, "bag1642_st").await;
}

#[tokio::test]
async fn test_issue_1642_ignore_pre_fix_l2_sql() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE old1642(id int PRIMARY KEY, v int)")
        .await;
    db.execute("INSERT INTO old1642 SELECT i,i FROM generate_series(1,100) i")
        .await;
    db.create_st(
        "old1642_st",
        "SELECT id,v FROM old1642",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    // V2 predates keyed capture ordering, V3 predates exact join endpoint images.
    for (version, expected) in [(2, 5), (3, 6)] {
        let planted = sqlx::query(
            "UPDATE pgtrickle.pgt_template_cache SET planning_version=$1, delta_sql='stale_template_sql' \
             WHERE pgt_id=(SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='old1642_st')",
        )
        .bind(version)
        .execute(&db.pool)
        .await
        .expect("plant stale template");
        assert_eq!(planted.rows_affected(), 1);
        db.execute("UPDATE old1642 SET v=v+1 WHERE id=4").await;
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(db.connection_string())
            .await
            .unwrap();
        let mut fresh = pool.acquire().await.unwrap();
        refresh_on_connection(&mut fresh, "old1642_st", false, None).await;
        assert_eq!(
            db.query_scalar::<i32>("SELECT v FROM old1642_st WHERE id=4")
                .await,
            expected
        );
        let regenerated: bool = db
            .query_scalar(
                "SELECT planning_version>=4 AND delta_sql <> 'stale_template_sql' \
             FROM pgtrickle.pgt_template_cache JOIN pgtrickle.pgt_stream_tables USING(pgt_id) \
             WHERE pgt_name='old1642_st'",
            )
            .await;
        assert!(regenerated, "stale V{version} SQL survived refresh");
        assert_no_full_fallback(&db, "old1642_st").await;
    }
}

// The inner INSERT's statement trigger runs before the outer DELETE's.
#[tokio::test]
async fn test_issue_1642_nested_ordinary() {
    let db = E2eDb::new_dedicated_instance().await.with_extension().await;
    db.execute("CREATE TABLE nested_src(id bigint PRIMARY KEY, val numeric, flag int)")
        .await;
    db.execute("INSERT INTO nested_src SELECT i,1.0,1 FROM generate_series(1,400) i")
        .await;
    db.execute("CREATE FUNCTION reinsert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO nested_src VALUES (OLD.id,88,1); RETURN NULL; END $$").await;
    db.execute("CREATE TRIGGER a_reinsert AFTER DELETE ON nested_src FOR EACH ROW WHEN(OLD.id<>800) EXECUTE FUNCTION reinsert()").await;
    db.execute("CREATE TABLE nested_aux(id bigint PRIMARY KEY, val numeric)")
        .await;
    db.create_st(
        "aux_live",
        "SELECT id,val FROM nested_aux",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute(
        "CREATE FUNCTION adjust() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF TG_WHEN='BEFORE' THEN IF NEW.val=7 THEN NEW.val:=8; END IF; RETURN NEW; END IF;
        IF NEW.val IN (8,9) THEN UPDATE nested_src SET val=NEW.val+1 WHERE id=NEW.id;
        ELSIF NEW.val=10 THEN INSERT INTO nested_aux VALUES(NEW.id,NEW.val); END IF;
        RETURN NULL; END $$",
    )
    .await;
    db.execute("CREATE TRIGGER adjust_before BEFORE UPDATE ON nested_src FOR EACH ROW EXECUTE FUNCTION adjust()").await;
    db.execute("CREATE TRIGGER adjust_after AFTER UPDATE ON nested_src FOR EACH ROW EXECUTE FUNCTION adjust()").await;
    db.create_st(
        "nested_live",
        "SELECT id,val,flag FROM nested_src WHERE flag>0",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st(
        "nested_gold",
        "SELECT id,val FROM nested_live",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    e2e::disable_scheduler(&db).await;
    db.execute("DELETE FROM nested_src WHERE id=4").await;
    let cb:String=db.query_scalar("SELECT source_stable_name::text FROM pgtrickle.pgt_change_tracking WHERE source_relid='nested_src'::regclass").await;
    let history:String=db.query_scalar(&format!("SELECT string_agg(action||val::text, ',' ORDER BY change_id) FROM pgtrickle_changes.changes_{cb} WHERE id=4")).await;
    assert_eq!(history, "I88,D1.0");
    // A second transaction commits while another writer is open. There is
    // no arbitrary LSN cut inside either transaction.
    let mut writer = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE nested_src SET val=7 WHERE id IN (7,8)")
        .execute(&mut *writer)
        .await
        .unwrap();
    sqlx::raw_sql(AssertSqlSafe(
        "BEGIN; UPDATE nested_src SET id=505,val=NULL WHERE id=5;
        UPDATE nested_src SET flag=0 WHERE id=6;
        INSERT INTO nested_src VALUES(506,1,NULL);
        UPDATE nested_src SET flag=1 WHERE id=506;
        SAVEPOINT discarded; DELETE FROM nested_src WHERE id=9; ROLLBACK TO discarded;
        UPDATE nested_src SET val=1.00 WHERE id=12; COMMIT"
            .to_owned(),
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    writer.commit().await.unwrap();
    sqlx::raw_sql("BEGIN; DELETE FROM nested_src WHERE id=10; ROLLBACK")
        .execute(&db.pool)
        .await
        .unwrap();
    for (key, decision) in [(20, "COMMIT"), (21, "ROLLBACK")] {
        sqlx::raw_sql(AssertSqlSafe(format!(
            "BEGIN; DELETE FROM nested_src WHERE id={key}; PREPARE TRANSACTION 'n{key}'"
        )))
        .execute(&db.pool)
        .await
        .unwrap();
        db.execute(&format!("{decision} PREPARED 'n{key}'")).await;
    }
    refresh_nested(&db, "nested_live").await;
    refresh_nested(&db, "nested_gold").await;
    refresh_nested(&db, "aux_live").await;
    assert!(
        db.query_scalar::<bool>(
            "SELECT count(*)=2 AND bool_and(val=10 AND id IN (7,8)) FROM aux_live"
        )
        .await
    );
    let result:String=db.query_scalar("SELECT jsonb_build_array((SELECT val FROM nested_src WHERE id=4),(SELECT val FROM nested_live WHERE id=4),(SELECT val FROM nested_gold WHERE id=4))::text").await;
    assert_eq!(result, "[88, 88, 88]", "CDC {history}");
    check_nested_oracle(&db).await;
    // A later window consumes a new negative and positive for the same key.
    sqlx::raw_sql(
        "BEGIN; UPDATE nested_src SET val=42 WHERE id=4;
        UPDATE nested_src SET flag=1 WHERE id=6;
        INSERT INTO nested_src VALUES (800,1,1); UPDATE nested_src SET val=NULL WHERE id=800;
        DELETE FROM nested_src WHERE id=800; COMMIT",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    for name in ["nested_live", "nested_gold"] {
        refresh_nested(&db, name).await;
    }
    check_nested_oracle(&db).await;
}

async fn refresh_nested(db: &E2eDb, name: &str) {
    db.try_execute_with_config(
        &[
            "SET pg_trickle.refresh_strategy='differential'",
            "SET pg_trickle.differential_max_change_ratio=0",
            "SET pg_trickle.compact_threshold=1",
        ],
        &format!("SELECT pgtrickle.refresh_stream_table('{name}')"),
    )
    .await
    .unwrap();
    assert!(db.query_scalar::<bool>(&format!("SELECT action='DIFFERENTIAL' AND h.status='COMPLETED' AND NOT was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables USING(pgt_id) WHERE pgt_name='{name}' ORDER BY refresh_id DESC LIMIT 1")).await);
}

async fn check_nested_oracle(db: &E2eDb) {
    for (actual, expected) in [
        (
            "SELECT record_send(ROW(id,val,flag,__pgt_row_id)) FROM nested_live",
            "SELECT record_send(ROW(id,val,flag,pgtrickle.encode_row_id_v3('SCAN_KEY',ROW(id)))) FROM nested_src WHERE flag>0",
        ),
        (
            "SELECT record_send(ROW(id,val)) FROM nested_gold",
            "SELECT record_send(ROW(id,val)) FROM nested_src WHERE flag>0",
        ),
    ] {
        let difference:String=db.query_scalar(&format!("WITH a AS ({actual}),e AS ({expected}) SELECT coalesce(json_agg(d)::text,'[]') FROM ((TABLE a EXCEPT ALL TABLE e) UNION ALL (TABLE e EXCEPT ALL TABLE a)) d")).await;
        assert_eq!(difference, "[]", "{actual}");
    }
}

#[tokio::test]
async fn test_issue_1642_incomplete_window_is_rejected() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE trr_src(k int PRIMARY KEY,v int)")
        .await;
    db.execute("INSERT INTO trr_src SELECT i,1 FROM generate_series(1,400)i")
        .await;
    db.execute(
        "CREATE FUNCTION trr_restore() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       INSERT INTO trr_src VALUES(old.k,88);
       BEGIN
         PERFORM pgtrickle.refresh_stream_table('trr_live');
         RAISE EXCEPTION 'inner refresh consumed partial capture';
       EXCEPTION WHEN OTHERS THEN
         IF SQLERRM NOT LIKE '%unfinished source capture%' THEN RAISE; END IF;
       END;
       RETURN NULL;
     END$$",
    )
    .await;
    db.execute("CREATE TRIGGER a_restore AFTER DELETE ON trr_src FOR EACH ROW EXECUTE FUNCTION trr_restore()").await;
    db.create_st(
        "trr_live",
        "SELECT k,v FROM trr_src WHERE v>0",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.create_st("trr_gold", "SELECT k,v FROM trr_live", "1h", "DIFFERENTIAL")
        .await;
    let witness="SELECT jsonb_agg(jsonb_build_array(frontier,
      (SELECT count(*) FROM pgtrickle.pgt_refresh_history h WHERE h.pgt_id=s.pgt_id)) ORDER BY pgt_id)::text
      FROM pgtrickle.pgt_stream_tables s WHERE pgt_name IN ('trr_live','trr_gold')";
    let original = db.query_scalar::<String>(witness).await;
    let cb:String=db.query_scalar("SELECT source_stable_name::text FROM pgtrickle.pgt_change_tracking WHERE source_relid='trr_src'::regclass").await;
    db.execute("DELETE FROM trr_src WHERE k=4").await;
    assert_eq!(db.query_scalar::<String>(witness).await, original);
    assert_eq!(db.query_scalar::<String>(&format!("SELECT string_agg(action||v,',' ORDER BY change_id) FROM pgtrickle_changes.changes_{cb} WHERE k=4")).await,"I88,D1");
    let triple = "SELECT ARRAY[(SELECT v FROM trr_src WHERE k=4),(SELECT v FROM trr_live WHERE k=4),(SELECT v FROM trr_gold WHERE k=4)]";
    assert_eq!(db.query_scalar::<Vec<i32>>(triple).await, vec![88, 1, 1]);
    for name in ["trr_live", "trr_gold"] {
        refresh_normally(&db, name).await;
        assert_no_full_fallback(&db, name).await;
    }
    assert_eq!(db.query_scalar::<Vec<i32>>(triple).await, vec![88, 88, 88]);
    for sql in [
        "UPDATE trr_src SET v=22 WHERE k=4 RETURNING pgtrickle.refresh_stream_table('trr_live')",
        "WITH w AS (DELETE FROM trr_src WHERE k=4 RETURNING k) SELECT pgtrickle.refresh_stream_table('trr_live') FROM w",
        "UPDATE trr_src SET v=22 WHERE k=4 RETURNING (SELECT count(*) FROM pgtrickle.refresh_graph_strict(ARRAY['trr_live'::regclass::oid], ''::bytea))",
    ] {
        let err = db
            .try_execute_with_config(&["SET pg_trickle.refresh_strategy='full'"], sql)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unfinished source capture"),
            "{sql}: {err}"
        );
    }
    let before = db.query_scalar::<String>(witness).await;
    sqlx::raw_sql("BEGIN; UPDATE trr_src SET v=58 WHERE k=4; SELECT pgtrickle.refresh_stream_table('trr_live'); ROLLBACK;").execute(&db.pool).await.unwrap();
    assert_eq!(db.query_scalar::<String>(witness).await, before);
    assert_eq!(db.query_scalar::<Vec<i32>>(triple).await, vec![88, 88, 88]);
    // A caught writer ERROR must restore the enclosing execution state.
    sqlx::raw_sql("BEGIN; SET LOCAL pg_trickle.refresh_strategy='differential';
      DO $$ BEGIN BEGIN INSERT INTO trr_src VALUES(4,1); EXCEPTION WHEN unique_violation THEN NULL; END; END $$;
      SAVEPOINT dropped; DELETE FROM trr_src WHERE k=4; ROLLBACK TO dropped;
      UPDATE trr_src SET v=99 WHERE k=4;
      SELECT pgtrickle.refresh_stream_table('trr_live');
      SELECT pgtrickle.refresh_stream_table('trr_gold'); COMMIT;").execute(&db.pool).await.unwrap();
    assert_eq!(db.query_scalar::<Vec<i32>>(triple).await, vec![99, 99, 99]);
}

#[tokio::test]
async fn test_issue_1642_keyless_aliases() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE cbag(k int,n numeric,content_hash int,delta_sign int,net_count int,payload_identity int,v0 int)").await;
    db.execute("INSERT INTO cbag SELECT i,1.0,1,2,3,4,5 FROM generate_series(1,400)i")
        .await;
    db.execute("INSERT INTO cbag SELECT * FROM cbag WHERE k=1")
        .await;
    db.create_st(
        "cbagst",
        "SELECT k,n,content_hash,delta_sign,net_count,payload_identity,v0 FROM cbag",
        "1h",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("UPDATE cbag SET n=1.00 WHERE k=1").await;
    refresh_normally(&db, "cbagst").await;
    assert_no_full_fallback(&db, "cbagst").await;
    assert!(db.query_scalar::<bool>("SELECT count(*)=2 AND bool_and(n::text='1.00' AND ROW(content_hash,delta_sign,net_count,payload_identity,v0)=ROW(1,2,3,4,5)) FROM cbagst WHERE k=1").await);
}

#[tokio::test]
async fn test_issue_1642_keyless_add_requires_new_generation() {
    let db = E2eDb::new().await.with_extension().await;
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE TABLE evo2(k int,n numeric,calc int GENERATED ALWAYS AS (k+1) STORED)")
        .await;
    db.execute("INSERT INTO evo2 VALUES (1,1.00),(1,1.00),(1,1.00),(1,30)")
        .await;
    db.execute("INSERT INTO evo2 SELECT i,1 FROM generate_series(2,100)i")
        .await;
    let q = "SELECT k,min(scale(n)) AS least_scale,count(*) AS copies,count(*) FILTER (WHERE n::text='1.0') AS short_count,count(*) FILTER (WHERE n::text='1.00') AS long_count FROM evo2 GROUP BY k";
    db.create_st("evo2_st", q, "1h", "DIFFERENTIAL").await;
    let cached = "SELECT EXISTS(SELECT FROM pgtrickle.pgt_template_cache JOIN pgtrickle.pgt_stream_tables USING(pgt_id) WHERE pgt_name='evo2_st')";
    assert!(db.query_scalar::<bool>(cached).await);
    db.execute("INSERT INTO evo2 VALUES (101, 4.50)").await;
    db.try_execute_with_config(
        &["SET pg_trickle.block_source_ddl=false"],
        "ALTER TABLE evo2 ADD COLUMN __pgt_event_payload int DEFAULT 9, ADD COLUMN __pgt_bound_rn int DEFAULT 7",
    )
    .await
    .unwrap();
    assert!(
        db.query_scalar::<bool>(
            "SELECT needs_reinit FROM pgtrickle.pgt_stream_tables WHERE pgt_name='evo2_st'"
        )
        .await
    );
    assert!(!db.query_scalar::<bool>(cached).await);
    db.execute("SELECT pgtrickle.refresh_stream_table('evo2_st')")
        .await;
    assert!(db.query_scalar::<bool>("SELECT NOT needs_reinit AND (SELECT copies=1 FROM evo2_st WHERE k=101) FROM pgtrickle.pgt_stream_tables WHERE pgt_name='evo2_st'").await);
    db.execute("DELETE FROM evo2 WHERE n=30").await;
    let (mut blocker, id, refresh) = start_bounded_refresh(&db, "evo2_st").await;
    db.execute("UPDATE evo2 SET n=1.0 WHERE k=1").await;
    finish_bounded_refresh(&mut blocker, id, refresh).await;
    let observed = "SELECT jsonb_build_array(least_scale,copies,short_count,long_count)::text FROM evo2_st WHERE k=1";
    assert_eq!(db.query_scalar::<String>(observed).await, "[2, 3, 0, 3]");
    assert_no_full_fallback(&db, "evo2_st").await;
    assert_eq!(last_bounded_sources_staged(&db, "evo2_st").await, 1);
    refresh_normally(&db, "evo2_st").await;
    assert_eq!(db.query_scalar::<String>(observed).await, "[1, 3, 3, 0]");
    assert_no_full_fallback(&db, "evo2_st").await;
}
