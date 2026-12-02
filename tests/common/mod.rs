//! Shared test helpers for integration tests using Testcontainers.
#![allow(dead_code)]

use sqlx::{PgPool, postgres::PgPoolOptions};
use std::sync::{
    Mutex, OnceLock,
    atomic::{AtomicUsize, Ordering},
};
use testcontainers::{ContainerAsync, GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres;

/// SQL to create the pgtrickle catalog schema and tables.
/// Generated from `sql/archive/pg_trickle--<version>.sql` by `scripts/gen_test_schema.py`.
/// Regenerate: `mkdir -p tests/generated && python3 scripts/gen_test_schema.py > tests/generated/schema.rs`
#[allow(dead_code)]
pub const CATALOG_DDL: &str = include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/generated/schema.rs"
));

/// SQL stand-in identity helpers for execution-backed DVM component tests.
///
/// NOTE: These functions are lightweight SQL substitutes for running generated
/// delta SQL in standalone PostgreSQL containers without loading `pg_trickle.so`.
/// They MUST NOT be treated as equivalent to the production `encode_row_id_v2`/
/// `encode_row_id_v3` implementation, parser, or catalog wiring (which stay
/// covered by `e2e_row_id_v2_tests` and the installed-extension E2E suites).
const SHARED_IDENTITY_HELPER_SQL: &str = r#"
CREATE SCHEMA IF NOT EXISTS pgtrickle;
CREATE OR REPLACE FUNCTION pgtrickle.encode_row_id_v2(domain TEXT, value ANYELEMENT)
RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT decode(md5(domain || ':' || value::text), 'hex') $$;
CREATE OR REPLACE FUNCTION pgtrickle.encode_row_id_v3(domain TEXT, value ANYELEMENT)
RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT decode(md5(domain || ':' || value::text), 'hex') $$;
CREATE OR REPLACE FUNCTION pgtrickle.row_probe_v1(value BYTEA)
RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT substring(value FROM 1 FOR 128) $$;
CREATE OR REPLACE FUNCTION pgtrickle.test_int_to_row_id(value INTEGER)
RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT
AS $$ SELECT decode(md5('SCAN_KEY:(' || value::text || ')'), 'hex') $$;
CREATE OR REPLACE FUNCTION pgtrickle.test_bigint_to_row_id(value BIGINT)
RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT
AS $$ SELECT decode(md5('SCAN_KEY:(' || value::text || ')'), 'hex') $$;
DO $$ BEGIN
    CREATE CAST (INTEGER AS BYTEA)
        WITH FUNCTION pgtrickle.test_int_to_row_id(INTEGER) AS IMPLICIT;
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
DO $$ BEGIN
    CREATE CAST (BIGINT AS BYTEA)
        WITH FUNCTION pgtrickle.test_bigint_to_row_id(BIGINT) AS IMPLICIT;
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
"#;

static SHARED_INT_DB_COUNTER: AtomicUsize = AtomicUsize::new(1);
static SHARED_INT_CONTAINER: tokio::sync::OnceCell<SharedIntContainer> =
    tokio::sync::OnceCell::const_new();
static SHARED_INT_CLEANUP_ID: OnceLock<String> = OnceLock::new();

struct SharedIntContainer {
    admin_connection_string: String,
    port: u16,
    base_template_db: String,
    catalog_template_db: tokio::sync::OnceCell<String>,
    external: bool,
    _container: Option<Mutex<ContainerAsync<Postgres>>>,
}

enum IntegrationLease {
    Shared {
        _shared: &'static SharedIntContainer,
    },
    Dedicated {
        _container: Box<ContainerAsync<Postgres>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestIsolation {
    SharedDatabase,
    DedicatedInstance,
}

fn int_connection_string(port: u16, db_name: &str) -> String {
    format!("postgres://postgres:postgres@127.0.0.1:{port}/{db_name}")
}

fn next_shared_int_db_name(prefix: &str) -> String {
    let seq = SHARED_INT_DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}_{}_{}", std::process::id(), seq)
}

pub fn is_cluster_global_sql(sql: &str) -> bool {
    let normalized = sql
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    normalized.starts_with("ALTER SYSTEM ")
        || normalized == "ALTER SYSTEM"
        || normalized.contains("; ALTER SYSTEM ")
        || normalized.contains(";ALTER SYSTEM ")
}

async fn ensure_base_template(admin_cs: &str, port: u16) -> String {
    if let Ok(name) = std::env::var("PGT_INTEGRATION_TEMPLATE_BASE")
        && !name.is_empty()
    {
        return name;
    }

    let lock_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(admin_cs)
        .await
        .unwrap_or_else(|e| panic!("Failed to connect for integration base template lock: {e}"));
    let mut lock_conn = lock_pool
        .acquire()
        .await
        .expect("Failed to acquire integration base template lock");
    sqlx::query("SELECT pg_advisory_lock($1::bigint)")
        .bind(7_102_020_i64)
        .execute(&mut *lock_conn)
        .await
        .expect("Failed to acquire pg_advisory_lock for base template");

    let template_name = "pgt_int_template_base".to_string();
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&template_name)
            .fetch_one(&mut *lock_conn)
            .await
            .expect("Failed to probe base template database");
    if !exists {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{template_name}\""
        )))
        .execute(&mut *lock_conn)
        .await
        .unwrap_or_else(|e| {
            panic!("Failed to create integration base template {template_name}: {e}")
        });
        let tpl_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&int_connection_string(port, &template_name))
            .await
            .unwrap_or_else(|e| panic!("Failed to connect to {template_name}: {e}"));
        sqlx::raw_sql(SHARED_IDENTITY_HELPER_SQL)
            .execute(&tpl_pool)
            .await
            .expect("Failed to initialize integration base template helpers");
        tpl_pool.close().await;
    }

    let _ = sqlx::query("SELECT pg_advisory_unlock($1::bigint)")
        .bind(7_102_020_i64)
        .execute(&mut *lock_conn)
        .await;
    drop(lock_conn);
    lock_pool.close().await;
    template_name
}

async fn ensure_catalog_template(shared: &SharedIntContainer) -> String {
    shared
        .catalog_template_db
        .get_or_init(|| async {
            if let Ok(name) = std::env::var("PGT_INTEGRATION_TEMPLATE_CATALOG")
                && !name.is_empty()
            {
                return name;
            }
            let lock_pool = PgPoolOptions::new()
                .max_connections(1)
                .connect(&shared.admin_connection_string)
                .await
                .unwrap_or_else(|e| panic!("Failed to connect for catalog template lock: {e}"));
            let mut lock_conn = lock_pool
                .acquire()
                .await
                .expect("Failed to acquire catalog template lock");
            sqlx::query("SELECT pg_advisory_lock($1::bigint)")
                .bind(7_102_021_i64)
                .execute(&mut *lock_conn)
                .await
                .expect("Failed to acquire pg_advisory_lock for catalog template");

            let template_name = "pgt_int_template_catalog".to_string();
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
                    .bind(&template_name)
                    .fetch_one(&mut *lock_conn)
                    .await
                    .expect("Failed to probe catalog template database");
            if !exists {
                let _ = sqlx::query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                     WHERE datname = $1 AND pid <> pg_backend_pid()",
                )
                .bind(&shared.base_template_db)
                .execute(&mut *lock_conn)
                .await;
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "CREATE DATABASE \"{template_name}\" TEMPLATE \"{}\"",
                    shared.base_template_db
                )))
                .execute(&mut *lock_conn)
                .await
                .unwrap_or_else(|e| {
                    panic!("Failed to clone catalog template {template_name}: {e}")
                });
                let tpl_pool = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&int_connection_string(shared.port, &template_name))
                    .await
                    .unwrap_or_else(|e| panic!("Failed to connect to {template_name}: {e}"));
                sqlx::raw_sql(CATALOG_DDL)
                    .execute(&tpl_pool)
                    .await
                    .expect("Failed to initialize integration catalog template");
                tpl_pool.close().await;
            }

            let _ = sqlx::query("SELECT pg_advisory_unlock($1::bigint)")
                .bind(7_102_021_i64)
                .execute(&mut *lock_conn)
                .await;
            drop(lock_conn);
            lock_pool.close().await;
            template_name
        })
        .await
        .clone()
}

async fn clone_database_from_template(admin_cs: &str, db_name: &str, template: &str) {
    let lock_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(admin_cs)
        .await
        .unwrap_or_else(|e| panic!("Failed to connect for clone lock {db_name}: {e}"));
    let mut clone_lock = lock_pool
        .acquire()
        .await
        .unwrap_or_else(|e| panic!("Failed to acquire clone lock {db_name}: {e}"));
    sqlx::query("SELECT pg_advisory_lock($1::bigint)")
        .bind(7_102_022_i64)
        .execute(&mut *clone_lock)
        .await
        .unwrap_or_else(|e| panic!("Failed to acquire clone advisory lock {db_name}: {e}"));

    for attempt in 0u64..6 {
        if attempt > 0 {
            let _ = sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = $1 AND pid <> pg_backend_pid()",
            )
            .bind(template)
            .execute(&mut *clone_lock)
            .await;
            tokio::time::sleep(std::time::Duration::from_millis(50 * attempt)).await;
        }
        if sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{db_name}\" TEMPLATE \"{template}\""
        )))
        .execute(&mut *clone_lock)
        .await
        .is_ok()
        {
            let _ = sqlx::query("SELECT pg_advisory_unlock($1::bigint)")
                .bind(7_102_022_i64)
                .execute(&mut *clone_lock)
                .await;
            drop(clone_lock);
            lock_pool.close().await;
            return;
        }
    }
    let _ = sqlx::query("SELECT pg_advisory_unlock($1::bigint)")
        .bind(7_102_022_i64)
        .execute(&mut *clone_lock)
        .await;
    panic!("Failed to create integration database {db_name} from template {template}");
}

async fn drop_int_database_if_exists(admin_cs: &str, db_name: &str) {
    let Ok(pool) = PgPoolOptions::new()
        .max_connections(1)
        .connect(admin_cs)
        .await
    else {
        return;
    };
    for attempt in 0u64..4 {
        let _ = sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = $1 AND pid <> pg_backend_pid()",
        )
        .bind(db_name)
        .execute(&pool)
        .await;
        if sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS \"{db_name}\""
        )))
        .execute(&pool)
        .await
        .is_ok()
        {
            break;
        }
        if attempt < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(50 * (attempt + 1))).await;
        }
    }
    pool.close().await;
}

async fn shared_int_container() -> &'static SharedIntContainer {
    SHARED_INT_CONTAINER
        .get_or_init(|| async {
            if let Ok(port_str) = std::env::var("PGT_INTEGRATION_PORT") {
                let port: u16 = port_str
                    .parse()
                    .expect("PGT_INTEGRATION_PORT must be a valid port");
                let admin_connection_string = int_connection_string(port, "postgres");
                let base_template_db = ensure_base_template(&admin_connection_string, port).await;
                return SharedIntContainer {
                    admin_connection_string,
                    port,
                    base_template_db,
                    catalog_template_db: tokio::sync::OnceCell::const_new(),
                    external: true,
                    _container: None,
                };
            }

            let container = Postgres::default()
                .with_tag("18.6-alpine")
                .start()
                .await
                .expect("Failed to start PostgreSQL 18.6 container");
            {
                let _ = SHARED_INT_CLEANUP_ID.set(container.id().to_string());
                unsafe extern "C" fn rm_shared_int_container_at_exit() {
                    if let Some(id) = SHARED_INT_CLEANUP_ID.get() {
                        let _ = std::process::Command::new("docker")
                            .args(["rm", "-fv", id])
                            .stdout(std::process::Stdio::null())
                            .stderr(std::process::Stdio::null())
                            .status();
                    }
                }
                unsafe extern "C" {
                    fn atexit(func: unsafe extern "C" fn()) -> i32;
                }
                // SAFETY: `rm_shared_int_container_at_exit` only reads `SHARED_INT_CLEANUP_ID`
                // and invokes async-signal-safe process teardown via Command.
                unsafe {
                    atexit(rm_shared_int_container_at_exit);
                }
            }
            let port = container
                .get_host_port_ipv4(5432)
                .await
                .expect("Failed to get mapped port");
            let admin_connection_string = int_connection_string(port, "postgres");
            let base_template_db = ensure_base_template(&admin_connection_string, port).await;
            SharedIntContainer {
                admin_connection_string,
                port,
                base_template_db,
                catalog_template_db: tokio::sync::OnceCell::const_new(),
                external: false,
                _container: Some(Mutex::new(container)),
            }
        })
        .await
}

/// A test database backed by a Testcontainers PostgreSQL 18.6 instance.
///
/// Each test receives its own clean database inside the shared integration
/// instance (or a dedicated container via [`TestDb::new_dedicated`]).
/// The database or container is automatically cleaned up when `TestDb` is dropped.
pub struct TestDb {
    pub pool: PgPool,
    admin_connection_string: Option<String>,
    db_name: Option<String>,
    isolation: TestIsolation,
    _container: IntegrationLease,
}

impl Drop for TestDb {
    fn drop(&mut self) {
        if self.isolation != TestIsolation::SharedDatabase {
            return;
        }
        let (Some(admin_cs), Some(db_name)) =
            (self.admin_connection_string.clone(), self.db_name.clone())
        else {
            return;
        };
        let join_cleanup = matches!(
            self._container,
            IntegrationLease::Shared { _shared } if _shared.external
        );
        let handle = std::thread::spawn(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                rt.block_on(drop_int_database_if_exists(&admin_cs, &db_name));
            }
        });
        if join_cleanup {
            let _ = handle.join();
        }
    }
}

#[allow(dead_code)]
impl TestDb {
    /// Provision an isolated database in the shared PostgreSQL 18.6 container.
    pub async fn new() -> Self {
        let shared = shared_int_container().await;
        let db_name = next_shared_int_db_name("pgt_int");
        clone_database_from_template(
            &shared.admin_connection_string,
            &db_name,
            &shared.base_template_db,
        )
        .await;
        let pool = PgPool::connect(&int_connection_string(shared.port, &db_name))
            .await
            .expect("Failed to connect to shared test database");
        TestDb {
            pool,
            admin_connection_string: Some(shared.admin_connection_string.clone()),
            db_name: Some(db_name),
            isolation: TestIsolation::SharedDatabase,
            _container: IntegrationLease::Shared { _shared: shared },
        }
    }

    /// Provision a dedicated PostgreSQL 18.6 container for tests that alter server-global state.
    pub async fn new_dedicated() -> Self {
        let _ = WaitFor::Nothing;
        let _ = std::marker::PhantomData::<GenericImage>;
        let container = Postgres::default()
            .with_tag("18.6-alpine")
            .start()
            .await
            .expect("Failed to start dedicated PostgreSQL 18.6 container");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("Failed to get mapped port");
        let pool = PgPool::connect(&int_connection_string(port, "postgres"))
            .await
            .expect("Failed to connect to dedicated test database");
        sqlx::raw_sql(SHARED_IDENTITY_HELPER_SQL)
            .execute(&pool)
            .await
            .expect("Failed to create standalone test identity helpers");
        TestDb {
            pool,
            admin_connection_string: None,
            db_name: None,
            isolation: TestIsolation::DedicatedInstance,
            _container: IntegrationLease::Dedicated {
                _container: Box::new(container),
            },
        }
    }

    /// Provision a clean database with the pg_trickle catalog schema pre-created.
    pub async fn with_catalog() -> Self {
        let shared = shared_int_container().await;
        let catalog_tpl = ensure_catalog_template(shared).await;
        let db_name = next_shared_int_db_name("pgt_cat");
        clone_database_from_template(&shared.admin_connection_string, &db_name, &catalog_tpl).await;
        let pool = PgPool::connect(&int_connection_string(shared.port, &db_name))
            .await
            .expect("Failed to connect to shared catalog test database");
        TestDb {
            pool,
            admin_connection_string: Some(shared.admin_connection_string.clone()),
            db_name: Some(db_name),
            isolation: TestIsolation::SharedDatabase,
            _container: IntegrationLease::Shared { _shared: shared },
        }
    }

    pub fn isolation_level(&self) -> TestIsolation {
        self.isolation
    }

    /// Execute a SQL statement.
    pub async fn execute(&self, sql: &str) {
        if self.isolation == TestIsolation::SharedDatabase && is_cluster_global_sql(sql) {
            panic!(
                "TestDb SharedDatabase isolation violation: ALTER SYSTEM requires TestDb::new_dedicated():\n{sql}"
            );
        }
        sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(&self.pool)
            .await
            .unwrap_or_else(|e| panic!("SQL execution failed: {}\nSQL: {}", e, sql));
    }

    /// Execute a SQL statement, returning Ok/Err instead of panicking.
    pub async fn try_execute(&self, sql: &str) -> Result<(), sqlx::Error> {
        if self.isolation == TestIsolation::SharedDatabase && is_cluster_global_sql(sql) {
            panic!(
                "TestDb SharedDatabase isolation violation: ALTER SYSTEM requires TestDb::new_dedicated():\n{sql}"
            );
        }
        sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(&self.pool)
            .await
            .map(|_| ())
    }

    /// Get a single scalar value from a query.
    pub async fn query_scalar<T>(&self, sql: &str) -> T
    where
        T: for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send + Unpin,
        (T,): for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow>,
    {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_one(&self.pool)
            .await
            .unwrap_or_else(|e| panic!("Scalar query failed: {}\nSQL: {}", e, sql))
    }

    /// Get an optional scalar value from a query.
    ///
    /// Returns `None` both when no rows are returned *and* when the single
    /// returned value is `NULL` (e.g. `max()` / `min()` over an empty set).
    pub async fn query_scalar_opt<T>(&self, sql: &str) -> Option<T>
    where
        T: for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send + Unpin,
        (T,): for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow>,
    {
        sqlx::query_scalar::<_, Option<T>>(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_optional(&self.pool)
            .await
            .unwrap_or_else(|e| panic!("Scalar query failed: {}\nSQL: {}", e, sql))
            .flatten()
    }

    /// Count rows in a table.
    pub async fn count(&self, table: &str) -> i64 {
        self.query_scalar::<i64>(&format!("SELECT count(*) FROM {}", table))
            .await
    }

    /// Compare two relations or subqueries for exact multiset equality
    /// (supporting NULLs and duplicate multiplicities via symmetric `EXCEPT ALL`).
    pub async fn sets_equal(&self, table_a: &str, table_b: &str, cols: &[&str]) -> bool {
        let col_list = cols.join(", ");
        let sql = format!(
            "SELECT NOT EXISTS (
                (SELECT {col_list} FROM {a} EXCEPT ALL SELECT {col_list} FROM {b})
                UNION ALL
                (SELECT {col_list} FROM {b} EXCEPT ALL SELECT {col_list} FROM {a})
            )",
            col_list = col_list,
            a = table_a,
            b = table_b
        );
        self.query_scalar(&sql).await
    }

    /// Assert that two tables/subqueries contain exactly the same multiset of rows.
    ///
    /// Uses the symmetric set-difference pattern:
    /// ```sql
    /// SELECT NOT EXISTS (
    ///   (SELECT cols FROM a EXCEPT ALL SELECT cols FROM b)
    ///   UNION ALL
    ///   (SELECT cols FROM b EXCEPT ALL SELECT cols FROM a)
    /// )
    /// ```
    /// This catches: missing rows, extra rows, duplicate discrepancies, and column
    /// value mutations. Both `table_a` and `table_b` can be table names or
    /// parenthesized subqueries.
    pub async fn assert_sets_equal(&self, table_a: &str, table_b: &str, cols: &[&str]) {
        assert!(
            self.sets_equal(table_a, table_b, cols).await,
            "Set mismatch between {} and {} (columns: {})",
            table_a,
            table_b,
            cols.join(", ")
        );
    }

    /// Evaluate a generated signed delta (`__pgt_action` in `('I', 'D')`) against
    /// an independent pre-change query (`before_sql`) and post-change defining
    /// query (`expected_after_sql`).
    ///
    /// Returns `Ok(())` when `before_sql + delta_sql` has no negative-weight
    /// tuples and matches `expected_after_sql` as an exact multiset.
    /// Returns `Err(SignedDeltaOracleError::SqlError(..))` if SQL fails to
    /// execute, or `Err(SignedDeltaOracleError::MultisetMismatch(..))` if the
    /// applied multiset disagrees.
    pub async fn check_signed_delta_against_after_query(
        &self,
        delta_sql: &str,
        before_sql: &str,
        expected_after_sql: &str,
        cols: &[&str],
    ) -> Result<(), SignedDeltaOracleError> {
        let col_list = cols.join(", ");
        let sql = format!(
            "WITH before_rows AS (
                SELECT {col_list}, 1::bigint AS __w FROM ({before_sql}) _b
            ),
            delta_rows AS (
                SELECT {col_list},
                       CASE
                           WHEN __pgt_action = 'I' THEN 1::bigint
                           WHEN __pgt_action = 'D' THEN -1::bigint
                           ELSE 0::bigint
                       END AS __w
                FROM ({delta_sql}) _d
            ),
            applied AS (
                SELECT {col_list}, SUM(__w)::bigint AS __net_w
                FROM (SELECT * FROM before_rows UNION ALL SELECT * FROM delta_rows) _u
                GROUP BY {col_list}
            ),
            reconstructed AS (
                SELECT {col_list}
                FROM applied, generate_series(1, GREATEST(0, __net_w))
                WHERE __net_w > 0
            ),
            expected AS (
                SELECT {col_list} FROM ({expected_after_sql}) _e
            )
            SELECT
                (SELECT COUNT(*)::bigint FROM applied WHERE __net_w < 0) AS neg_groups,
                (SELECT COUNT(*)::bigint FROM ((SELECT {col_list} FROM reconstructed) EXCEPT ALL (SELECT {col_list} FROM expected)) _extra) AS extra_rows,
                (SELECT COUNT(*)::bigint FROM ((SELECT {col_list} FROM expected) EXCEPT ALL (SELECT {col_list} FROM reconstructed)) _missing) AS missing_rows"
        );
        let (neg_groups, extra_rows, missing_rows): (i64, i64, i64) =
            sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .fetch_one(&self.pool)
                .await
                .map_err(|e| SignedDeltaOracleError::SqlError(e.to_string()))?;

        if neg_groups > 0 || extra_rows > 0 || missing_rows > 0 {
            return Err(SignedDeltaOracleError::MultisetMismatch(format!(
                "neg_groups={neg_groups}, extra_rows={extra_rows}, missing_rows={missing_rows}"
            )));
        }
        Ok(())
    }

    /// Assert that `before_sql + delta_sql` matches `expected_after_sql` as an
    /// exact multiset.
    pub async fn assert_signed_delta_matches_after_query(
        &self,
        delta_sql: &str,
        before_sql: &str,
        expected_after_sql: &str,
        cols: &[&str],
        context: &str,
    ) {
        if let Err(err) = self
            .check_signed_delta_against_after_query(delta_sql, before_sql, expected_after_sql, cols)
            .await
        {
            panic!("Signed delta oracle failed for {context}: {err:?}");
        }
    }

    /// Negative control: assert that an executable SQL mutant executes cleanly
    /// and is rejected as a `MultisetMismatch` by the independent oracle.
    pub async fn assert_mutant_rejected_by_signed_delta_oracle(
        &self,
        mutant_delta_sql: &str,
        before_sql: &str,
        expected_after_sql: &str,
        cols: &[&str],
        mutant_name: &str,
    ) {
        match self
            .check_signed_delta_against_after_query(
                mutant_delta_sql,
                before_sql,
                expected_after_sql,
                cols,
            )
            .await
        {
            Ok(()) => {
                panic!("Semantic mutant '{mutant_name}' escaped the independent multiset oracle")
            }
            Err(SignedDeltaOracleError::SqlError(err)) => panic!(
                "Semantic mutant '{mutant_name}' failed with SQL error instead of multiset mismatch (invalid control): {err}"
            ),
            Err(SignedDeltaOracleError::MultisetMismatch(_)) => {}
        }
    }
}

/// Outcome error for the component signed-delta multiset oracle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignedDeltaOracleError {
    SqlError(String),
    MultisetMismatch(String),
}

// ── A42-9: State-polling helpers (replace fixed sleeps) ──────────────────────

use std::time::Duration;

/// Poll until the refresh history for `st_name` has at least `min_count` rows,
/// or until `timeout` elapses.
///
/// Returns `true` if the condition was met before the timeout.
///
/// Use this instead of `tokio::time::sleep(...)` in tests that wait for the
/// background worker to complete at least one refresh cycle.
pub async fn wait_for_refresh_history(
    pool: &sqlx::PgPool,
    st_name: &str,
    min_count: i64,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    let (schema, name) = if let Some(dot) = st_name.rfind('.') {
        (&st_name[..dot], &st_name[dot + 1..])
    } else {
        ("public", st_name)
    };
    loop {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables s ON s.pgt_id = h.pgt_id \
             WHERE s.pgt_schema = $1 AND s.pgt_name = $2 \
               AND h.status = 'COMPLETED'",
        )
        .bind(schema)
        .bind(name)
        .fetch_one(pool)
        .await
        .unwrap_or(0);

        if count >= min_count {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Poll until the stream table `st_name` has `last_refresh_at IS NOT NULL`
/// (i.e., at least one refresh has completed), or until `timeout` elapses.
///
/// Returns `true` if the condition was met before the timeout.
pub async fn wait_for_first_refresh(pool: &sqlx::PgPool, st_name: &str, timeout: Duration) -> bool {
    wait_for_refresh_history(pool, st_name, 1, timeout).await
}

/// Poll until a SQL query returning a count reaches at least `min_count`,
/// or until `timeout` elapses.
///
/// Returns `true` if the condition was met before the timeout.
///
/// This helper replaces common polling loops like:
/// ```ignore
/// loop {
///     if start.elapsed() > timeout { break; }
///     tokio::time::sleep(Duration::from_millis(500)).await;
///     if db.count("table").await >= N { break; }
/// }
/// ```
pub async fn wait_for_query_count(
    pool: &sqlx::PgPool,
    sql: &str,
    min_count: i64,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_one(pool)
            .await
            .unwrap_or(0);
        if count >= min_count {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}
