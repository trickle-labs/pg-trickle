//! TEST-6: Ownership-check privilege E2E tests (SEC-1).
//!
//! Validates that non-owner, non-superuser roles cannot drop or alter
//! stream tables they don't own, while superusers can operate on any ST.
//!
//! Uses two roles:
//! - `sec1_owner`: creates the stream table (becomes owner)
//! - `sec1_other`: a regular role that should be denied access
//! - postgres (superuser): should bypass ownership checks
//!
//! Runs in both the light and full E2E harnesses.

mod e2e;

use e2e::E2eDb;

#[tokio::test]
async fn test_distinct_aggregate_refresh_without_private_catalog_grants() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE ROLE r1366_owner LOGIN").await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO r1366_owner")
        .await;
    db.execute("GRANT CREATE ON SCHEMA public TO r1366_owner")
        .await;
    db.execute("GRANT EXECUTE ON FUNCTION pgtrickle.create_stream_table(text, text, text, text, boolean, text, text, text, boolean, boolean, text, integer, double precision, text, boolean, text, integer, text, text) TO r1366_owner").await;
    db.execute("CREATE TABLE r1366_source (id int PRIMARY KEY, grp int, val int)")
        .await;
    db.execute("GRANT SELECT ON r1366_source TO r1366_owner")
        .await;
    db.try_execute_with_role(
        "SET ROLE r1366_owner",
        "SELECT pgtrickle.create_stream_table('r1366_stream', 'SELECT grp, count(DISTINCT val) AS n FROM public.r1366_source GROUP BY grp', '1h', 'DIFFERENTIAL')",
        "RESET ROLE",
    ).await.expect("owner creates stream");
    for catalog in ["pgt_dependencies", "pgt_stream_tables"] {
        let allowed: bool = db
            .query_scalar(&format!(
                "SELECT has_table_privilege('r1366_owner', 'pgtrickle.{catalog}', 'SELECT')"
            ))
            .await;
        assert!(!allowed, "owner must not read {catalog}");
    }
    db.execute("INSERT INTO r1366_source VALUES (1, 1, 10), (2, 1, 20)")
        .await;
    db.execute("SELECT pgtrickle.refresh_stream_table('r1366_stream')")
        .await;
    let count: i64 = db
        .query_scalar("SELECT n FROM r1366_stream WHERE grp = 1")
        .await;
    assert_eq!(count, 2);
    db.execute("INSERT INTO r1366_source VALUES (3, 1, 30)")
        .await;
    db.try_execute_with_config(
        &["SET pg_trickle.distinct_agg_max_values_per_group = 2"],
        "SELECT pgtrickle.refresh_stream_table('r1366_stream')",
    )
    .await
    .expect("the bound check falls back to FULL");
    let count: i64 = db
        .query_scalar("SELECT n FROM r1366_stream WHERE grp = 1")
        .await;
    assert_eq!(count, 3);
    let fallback: bool = db.query_scalar("SELECT was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) WHERE st.pgt_name = 'r1366_stream' ORDER BY refresh_id DESC LIMIT 1").await;
    assert!(fallback, "the DISTINCT safety limit must still be enforced");
}

/// #1263: a changed upstream group must update cast and uncast SUM results.
#[tokio::test]
async fn test_full_owner_downstream_cast_sum_matches_query() {
    let db = E2eDb::new().await.with_extension().await;
    // Every refresh here is manual; a scheduled one would hold the table's lock
    // and make the manual call skip it.
    e2e::disable_scheduler(&db).await;
    db.execute("CREATE ROLE r1263_owner LOGIN").await;
    db.execute("GRANT pgtrickle_admin, pgtrickle_operator TO r1263_owner")
        .await;
    db.execute("CREATE SCHEMA r1263 AUTHORIZATION r1263_owner")
        .await;
    let as_owner = async |sql: &str| {
        db.try_execute_with_role("SET ROLE r1263_owner", sql, "RESET ROLE")
            .await
            .expect("owner operation succeeds");
    };
    as_owner("CREATE TABLE r1263.ev (id bigint PRIMARY KEY, org text, usr text)").await;
    as_owner("SELECT pgtrickle.create_stream_table('r1263.st1', 'SELECT org, usr, count(*) AS n FROM r1263.ev GROUP BY org, usr', '1h', refresh_mode => 'FULL')").await;
    for (name, sum) in [("casted", "sum(n)::bigint"), ("control", "sum(n)")] {
        as_owner(&format!("SELECT pgtrickle.create_stream_table('r1263.{name}', 'SELECT org, {sum} AS n, count(*) AS users FROM r1263.st1 GROUP BY org', 'calculated', refresh_mode => 'DIFFERENTIAL')")).await;
    }
    for catalog in ["pgt_dependencies", "pgt_stream_tables"] {
        let allowed: bool = db
            .query_scalar(&format!(
                "SELECT has_table_privilege('r1263_owner', 'pgtrickle.{catalog}', 'SELECT')"
            ))
            .await;
        assert!(!allowed, "owner must not read {catalog}");
    }
    for mutation in [
        "INSERT INTO r1263.ev VALUES (1, 'a', 'u1'), (2, 'a', 'u2')",
        "INSERT INTO r1263.ev VALUES (3, 'a', 'u1')",
        "DELETE FROM r1263.ev WHERE id = 3",
        "UPDATE r1263.ev SET org = 'b' WHERE id = 2",
    ] {
        as_owner(mutation).await;
        for table in ["st1", "casted", "control"] {
            as_owner(&format!(
                "SELECT pgtrickle.refresh_stream_table('r1263.{table}')"
            ))
            .await;
        }
        for table in ["control", "casted"] {
            let matches: bool = db.query_scalar(&format!("SELECT NOT EXISTS ((SELECT org, n::bigint, users FROM r1263.{table} EXCEPT ALL SELECT org, sum(n)::bigint, count(*) FROM r1263.st1 GROUP BY org) UNION ALL (SELECT org, sum(n)::bigint, count(*) FROM r1263.st1 GROUP BY org EXCEPT ALL SELECT org, n::bigint, users FROM r1263.{table}))")).await;
            assert!(
                matches,
                "{table} must match its defining query after {mutation}"
            );
        }
    }

    // Model a stale result left by a pre-fix refresh.
    db.execute_seq(&[
        "SET pg_trickle.internal_refresh = 'true'",
        "UPDATE r1263.casted SET n = 99 WHERE org = 'a'",
        "RESET pg_trickle.internal_refresh",
    ])
    .await;
    as_owner("SELECT pgtrickle.reinitialize_stream_table('r1263.casted')").await;
    as_owner("SELECT pgtrickle.refresh_stream_table('r1263.casted')").await;
    let repaired: i64 = db
        .query_scalar("SELECT n FROM r1263.casted WHERE org = 'a'")
        .await;
    assert_eq!(repaired, 1, "reinitialization must repair the stale group");
    as_owner("INSERT INTO r1263.ev VALUES (4, 'a', 'u1')").await;
    as_owner("SELECT pgtrickle.refresh_stream_table('r1263.st1')").await;
    as_owner("SELECT pgtrickle.refresh_stream_table('r1263.casted')").await;
    let updated: i64 = db
        .query_scalar("SELECT n FROM r1263.casted WHERE org = 'a'")
        .await;
    assert_eq!(updated, 2, "incremental maintenance must work after repair");
}

/// #1263: repair must expand an older selective CDC buffer before new writes.
#[tokio::test]
async fn test_reinitialize_cast_sum_expands_old_cdc_buffer() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE TABLE r1263_source (id bigint PRIMARY KEY, grp text, val bigint)")
        .await;
    db.execute("INSERT INTO r1263_source VALUES (1, 'a', 1)")
        .await;
    db.execute("SELECT pgtrickle.create_stream_table('r1263_direct', 'SELECT grp, sum(val)::bigint AS total FROM r1263_source GROUP BY grp', '1h', refresh_mode => 'DIFFERENTIAL', cdc_mode => 'trigger')").await;
    db.execute("SELECT pgtrickle.create_stream_table('r1263_peer', 'SELECT grp, count(*) AS n FROM r1263_source GROUP BY grp', '1h', refresh_mode => 'DIFFERENTIAL', cdc_mode => 'trigger')").await;
    let oid: i64 = db
        .query_scalar("SELECT 'r1263_source'::regclass::oid::bigint")
        .await;
    let buffer = db.change_buffer_table(oid).await;
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies SET columns_used = ARRAY['grp'] \
         WHERE source_relid = {oid}::oid AND pgt_id = \
         (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'r1263_direct')"
    ))
    .await;
    db.execute("SELECT pgtrickle.rebuild_cdc_triggers()").await;
    let missing: bool = db
        .query_scalar(&format!("SELECT NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = '{buffer}'::regclass AND attname = 'val' AND NOT attisdropped)"))
        .await;
    assert!(missing, "fixture must reproduce the old selective buffer");

    db.execute("UPDATE r1263_source SET val = 3 WHERE id = 1")
        .await;
    db.refresh_st("r1263_peer").await;
    db.execute("SELECT pgtrickle.reinitialize_stream_table('r1263_direct')")
        .await;
    db.refresh_st("r1263_direct").await;
    db.execute("UPDATE r1263_source SET val = 4 WHERE id = 1")
        .await;
    db.refresh_st("r1263_direct").await;
    db.assert_st_matches_query(
        "r1263_direct",
        "SELECT grp, sum(val)::bigint AS total FROM r1263_source GROUP BY grp",
    )
    .await;
    db.refresh_st("r1263_peer").await;
    db.assert_st_matches_query(
        "r1263_peer",
        "SELECT grp, count(*) AS n FROM r1263_source GROUP BY grp",
    )
    .await;
}

#[tokio::test]
async fn test_reinitialize_expands_cdc_after_trigger_mode_change() {
    let db = E2eDb::new().await.with_extension().await;
    db.execute("CREATE ROLE r1263_mode_owner LOGIN").await;
    db.execute("GRANT pgtrickle_admin, pgtrickle_operator TO r1263_mode_owner")
        .await;
    db.execute("GRANT CREATE ON SCHEMA public TO r1263_mode_owner")
        .await;
    db.execute("CREATE TABLE r1263_row_source (id bigint PRIMARY KEY, grp text, val bigint)")
        .await;
    db.execute("ALTER TABLE r1263_row_source OWNER TO r1263_mode_owner")
        .await;
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SET ROLE r1263_mode_owner",
        "SELECT pgtrickle.create_stream_table('r1263_row_st', 'SELECT grp, sum(val)::bigint AS total FROM r1263_row_source GROUP BY grp', '1h', refresh_mode => 'DIFFERENTIAL', cdc_mode => 'trigger')",
        "RESET ROLE",
        "RESET pg_trickle.cdc_trigger_mode",
    ])
    .await;
    let oid = db.table_oid("r1263_row_source").await;
    let buffer = db.change_buffer_table(i64::from(oid)).await;
    db.execute(&format!(
        "UPDATE pgtrickle.pgt_dependencies SET columns_used = ARRAY['grp'] \
         WHERE source_relid = {oid}::oid"
    ))
    .await;
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'row'",
        "SELECT pgtrickle.rebuild_cdc_triggers()",
        "RESET pg_trickle.cdc_trigger_mode",
    ])
    .await;
    db.execute("INSERT INTO r1263_row_source VALUES (1, 'a', 1)")
        .await;
    db.execute_seq(&[
        "SET pg_trickle.cdc_trigger_mode = 'statement'",
        "SET ROLE r1263_mode_owner",
        "SELECT pgtrickle.reinitialize_stream_table('r1263_row_st')",
        "RESET ROLE",
        "RESET pg_trickle.cdc_trigger_mode",
    ])
    .await;
    db.refresh_st("r1263_row_st").await;
    db.execute("UPDATE r1263_row_source SET val = 7 WHERE id = 1")
        .await;
    let captured: bool = db
        .query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE action = 'I' AND val = 7)"
        ))
        .await;
    assert!(
        captured,
        "the active CDC trigger must capture the added column"
    );
    let diagnostic: String = db
        .query_scalar(&format!(
            "SELECT coalesce(jsonb_agg(to_jsonb(b))::text, '[]') FROM {buffer} b"
        ))
        .await;
    println!("r1263 mode-change buffer before refresh: {diagnostic}");
    let before: String = db
        .query_scalar("SELECT coalesce(frontier::text, 'null') FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'r1263_row_st'")
        .await;
    println!("r1263 mode-change frontier before refresh: {before}");
    let before_lsn: String = db
        .query_scalar(&format!("SELECT frontier->'sources'->'{oid}'->>'lsn' FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'r1263_row_st'"))
        .await;
    let mut writer = db.pool.begin().await.expect("begin buffer writer");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {buffer} IN ROW EXCLUSIVE MODE"
    )))
    .execute(&mut *writer)
    .await
    .expect("hold the change-buffer writer lock");
    db.refresh_st("r1263_row_st").await;
    let held_lsn: String = db
        .query_scalar(&format!("SELECT frontier->'sources'->'{oid}'->>'lsn' FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'r1263_row_st'"))
        .await;
    assert_eq!(
        held_lsn, before_lsn,
        "a held-back refresh must not advance the frontier"
    );
    let held_total: i64 = db
        .query_scalar("SELECT total FROM r1263_row_st WHERE grp = 'a'")
        .await;
    assert_eq!(held_total, 1, "the pending update must remain held back");
    writer.commit().await.expect("release buffer writer lock");
    db.refresh_st_until_converged("r1263_row_st").await;
    let diagnostic: String = db.query_scalar("SELECT row_to_json(s)::text FROM pgtrickle.pgt_stream_tables s WHERE pgt_name = 'r1263_row_st'").await;
    println!("r1263 mode-change catalog after refresh: {diagnostic}");
    db.assert_st_matches_query(
        "r1263_row_st",
        "SELECT grp, sum(val)::bigint AS total FROM r1263_row_source GROUP BY grp",
    )
    .await;
}

/// Helper: create the two test roles and a source table owned by sec1_owner.
async fn setup_ownership_test(db: &E2eDb) {
    // Create roles — use EXCEPTION to handle the race where parallel tests try
    // to create the same cluster-level role simultaneously.  IF NOT EXISTS inside
    // a DO block is not atomic; we catch both duplicate_object (42710, role
    // already exists) and unique_violation (23505, concurrent INSERT race).
    db.execute(
        "DO $$ BEGIN CREATE ROLE sec1_owner LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute(
        "DO $$ BEGIN CREATE ROLE sec1_other LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;

    // Grant usage on extension schemas to both roles
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO sec1_owner, sec1_other")
        .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle_changes TO sec1_owner, sec1_other")
        .await;
    db.execute("GRANT SELECT ON ALL TABLES IN SCHEMA pgtrickle TO sec1_owner, sec1_other")
        .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.drop_stream_table(text, boolean) \
         TO sec1_owner, sec1_other",
    )
    .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.alter_stream_table(\
            text, text, text, text, text, text, text, text, boolean, boolean, text, text, \
            bigint, integer, text, integer, double precision, text, double precision, text) \
         TO sec1_owner, sec1_other",
    )
    .await;

    // Create source table and grant access
    db.execute("CREATE TABLE sec1_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO sec1_src VALUES (1, 'a'), (2, 'b')")
        .await;
    db.execute("GRANT ALL ON TABLE sec1_src TO sec1_owner, sec1_other")
        .await;

    // Create stream table as superuser, then transfer ownership to sec1_owner
    db.execute("SELECT pgtrickle.create_stream_table('sec1_st', 'SELECT id, val FROM sec1_src')")
        .await;
    db.execute("ALTER TABLE sec1_st OWNER TO sec1_owner").await;
}

/// TEST-6a: Non-owner cannot drop a stream table.
#[tokio::test]
async fn test_ownership_nonowner_drop_denied() {
    let db = E2eDb::new().await.with_extension().await;
    setup_ownership_test(&db).await;

    // Attempt to drop as sec1_other (non-owner, non-superuser).
    // Use try_execute_with_role to run SET ROLE / target / RESET ROLE on the
    // same connection (sqlx rejects multi-statement prepared statements).
    let result = db
        .try_execute_with_role(
            "SET ROLE sec1_other",
            "SELECT pgtrickle.drop_stream_table('sec1_st')",
            "RESET ROLE",
        )
        .await;

    assert!(
        result.is_err(),
        "Non-owner should not be able to drop a stream table"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("must be owner"),
        "Error should mention ownership: {err}"
    );
}

/// TEST-6b: Non-owner cannot alter a stream table.
#[tokio::test]
async fn test_ownership_nonowner_alter_denied() {
    let db = E2eDb::new().await.with_extension().await;
    setup_ownership_test(&db).await;

    // Attempt to alter as sec1_other (non-owner, non-superuser).
    // Use try_execute_with_role to avoid multi-statement prepared-statement error.
    let result = db
        .try_execute_with_role(
            "SET ROLE sec1_other",
            "SELECT pgtrickle.alter_stream_table('sec1_st', schedule => '30s')",
            "RESET ROLE",
        )
        .await;

    assert!(
        result.is_err(),
        "Non-owner should not be able to alter a stream table"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("must be owner"),
        "Error should mention ownership: {err}"
    );
}

/// TEST-6c: Superuser can drop any stream table regardless of ownership.
#[tokio::test]
async fn test_ownership_superuser_override() {
    let db = E2eDb::new().await.with_extension().await;
    setup_ownership_test(&db).await;

    // Verify the ST is owned by sec1_owner, not the superuser
    let owner: String = db
        .query_scalar(
            "SELECT pg_catalog.pg_get_userbyid(relowner) \
             FROM pg_catalog.pg_class \
             WHERE relname = 'sec1_st'",
        )
        .await;
    assert_eq!(owner, "sec1_owner", "ST should be owned by sec1_owner");

    // Superuser (default role, postgres) should be able to drop it
    let result = db
        .try_execute("SELECT pgtrickle.drop_stream_table('sec1_st')")
        .await;
    assert!(
        result.is_ok(),
        "Superuser should be able to drop any stream table: {:?}",
        result.err()
    );

    // Verify it's gone
    let exists: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'sec1_st')",
        )
        .await;
    assert!(!exists, "Stream table should be dropped");
}

/// #903: A role with documented source/output privileges can create a stream
/// table without access to pg_trickle's private catalog or change-buffer schema.
#[tokio::test]
async fn test_ownership_nonsuperuser_create_uses_private_infrastructure() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "DO $$ BEGIN CREATE ROLE sec903_author LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("CREATE SCHEMA sec903_author AUTHORIZATION sec903_author")
        .await;
    db.execute("CREATE TABLE sec903_author.source (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO sec903_author.source VALUES (1, 'one'), (2, 'two')")
        .await;
    db.execute("ALTER TABLE sec903_author.source OWNER TO sec903_author")
        .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle, sec903_author TO sec903_author")
        .await;
    db.execute("GRANT USAGE, CREATE ON SCHEMA public TO sec903_author")
        .await;
    db.execute("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO sec903_author")
        .await;

    let result = db
        .try_execute_with_role(
            "SET ROLE sec903_author",
            "SELECT pgtrickle.create_stream_table(\
                 'sec903_stream', \
                 'SELECT id, val FROM source', \
                 '1m'\
             )",
            "RESET ROLE",
        )
        .await;
    assert!(
        result.is_ok(),
        "Documented non-superuser creation should succeed: {:?}",
        result.err()
    );

    let secured_api: bool = db
        .query_scalar(
            "SELECT prosecdef \
             FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'pgtrickle' \
               AND p.proname = 'create_stream_table' \
               AND p.pronargs = 19",
        )
        .await;
    assert!(secured_api, "creation API must be SECURITY DEFINER");

    let locked_search_path: bool = db
        .query_scalar(
            "SELECT EXISTS ( \
             SELECT 1 FROM pg_proc p \
             JOIN pg_namespace n ON n.oid = p.pronamespace, \
             unnest(p.proconfig) AS setting \
             WHERE n.nspname = 'pgtrickle' \
               AND p.proname = 'create_stream_table' \
               AND p.pronargs = 19 \
               AND setting = 'search_path=pgtrickle, pg_catalog, pg_temp' \
             )",
        )
        .await;
    assert!(
        locked_search_path,
        "SECURITY DEFINER creation API must use a locked search_path"
    );

    let secured_hook: bool = db
        .query_scalar(
            "SELECT prosecdef \
             FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'pgtrickle' \
               AND p.proname = '_on_ddl_end' \
               AND p.pronargs = 0",
        )
        .await;
    assert!(
        secured_hook,
        "DDL hook must retain private catalog privileges during caller-owned DDL"
    );

    // LSEC-7 (v0.87.9): the unqualified target name now resolves under the
    // caller's own search_path ("$user", public by default) instead of a
    // hard-coded `public` default — since a schema named `sec903_author`
    // exists and is owned by the caller, `$user` resolves to it first, so
    // the new stream table lands in `sec903_author.sec903_stream`.
    let owner: String = db
        .query_scalar(
            "SELECT pg_get_userbyid(relowner) \
             FROM pg_class WHERE oid = 'sec903_author.sec903_stream'::regclass",
        )
        .await;
    assert_eq!(owner, "sec903_author");

    let catalog_access: bool = db
        .query_scalar(
            "SELECT has_table_privilege('sec903_author', \
             'pgtrickle.pgt_stream_tables', 'SELECT')",
        )
        .await;
    assert!(!catalog_access, "catalog tables must remain private");

    let change_schema_usage: bool = db
        .query_scalar(
            "SELECT has_schema_privilege('sec903_author', \
             'pgtrickle_changes', 'USAGE')",
        )
        .await;
    assert!(
        !change_schema_usage,
        "authors must not receive change-buffer schema access"
    );
}

/// A cache miss during public refresh must resolve private CDC dependencies
/// with extension privileges while defining-query SQL still runs as the owner.
#[tokio::test]
async fn test_refresh_resolves_private_dependencies_for_stream_owner() {
    let db = E2eDb::new().await.with_extension().await;
    let runner = "mdm_s1_runner";
    let runtime = "mdm_s1_runtime";
    let schema = format!("r53perm_{}", std::process::id());
    let source = format!("{schema}.source");
    let stream = format!("{schema}.st");

    db.execute(&format!("CREATE ROLE {runner} NOLOGIN")).await;
    db.execute(&format!("CREATE ROLE {runtime} NOLOGIN")).await;
    db.execute(&format!("CREATE SCHEMA {schema} AUTHORIZATION {runner}"))
        .await;
    db.execute(&format!(
        "CREATE TABLE {source} (id INT PRIMARY KEY, value TEXT)"
    ))
    .await;
    db.execute(&format!("ALTER TABLE {source} OWNER TO {runner}"))
        .await;
    db.execute(&format!("INSERT INTO {source} VALUES (1, 'before')"))
        .await;
    db.execute(&format!("GRANT SELECT ON {source} TO {runner}"))
        .await;
    db.execute(&format!("GRANT USAGE ON SCHEMA pgtrickle TO {runner}"))
        .await;
    db.execute(&format!(
        "GRANT EXECUTE ON FUNCTION pgtrickle.refresh_stream_table(text) TO {runner}"
    ))
    .await;
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table(\
            name => '{stream}', query => 'SELECT id, value FROM {source}', \
            schedule => '1h', refresh_mode => 'DIFFERENTIAL', \
            cdc_mode => 'trigger', initialize => true)"
    ))
    .await;
    db.execute(&format!("ALTER TABLE {stream} OWNER TO {runner}"))
        .await;

    let (owner_oid, owner_name): (i64, String) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT c.relowner::bigint, r.rolname::text \
         FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner \
         WHERE c.oid = '{stream}'::regclass"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("read the stream relation owner");
    assert!(owner_oid > 0);
    assert_eq!(owner_name, runner);

    let mut privilege_results = Vec::new();
    for role in [runner, runtime] {
        let can_read_dependencies: bool = db
            .query_scalar(&format!(
                "SELECT has_table_privilege('{role}', \
                 'pgtrickle.pgt_dependencies', 'SELECT')"
            ))
            .await;
        privilege_results.push((role, can_read_dependencies));
    }
    assert_eq!(
        privilege_results,
        vec![(runner, false), (runtime, false)],
        "the named S1 roles must not read private dependencies"
    );
    println!(
        "R53_PERMISSION_ORACLE owner_oid={owner_oid} owner_role={owner_name} direct_select_before={privilege_results:?}"
    );

    db.execute(&format!("INSERT INTO {source} VALUES (2, 'after')"))
        .await;
    db.execute("SELECT pgtrickle.clear_caches()").await;
    let l2_entries: i64 = db
        .query_scalar(&format!(
            "SELECT COUNT(*) FROM pgtrickle.pgt_template_cache \
             WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                             WHERE pgt_name = 'st' AND pgt_schema = '{schema}')"
        ))
        .await;
    assert_eq!(
        l2_entries, 0,
        "refresh must exercise the DVM cache-miss path"
    );

    db.try_execute_with_config(
        &["SET pg_trickle.differential_max_change_ratio = 1.0"],
        &format!("SELECT pgtrickle.refresh_stream_table('{stream}')"),
    )
    .await
    .expect("public cache-miss refresh keeps private catalog reads privileged");
    let action: String = db
        .query_scalar(&format!(
            "SELECT h.action FROM pgtrickle.pgt_refresh_history h \
             JOIN pgtrickle.pgt_stream_tables t USING (pgt_id) \
             WHERE t.pgt_name = 'st' AND t.pgt_schema = '{schema}' \
             ORDER BY h.refresh_id DESC LIMIT 1"
        ))
        .await;
    assert_eq!(action, "DIFFERENTIAL");

    let rows: Vec<(i32, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, value FROM {stream} ORDER BY id"
    )))
    .fetch_all(&db.pool)
    .await
    .expect("read refreshed stream rows");
    assert_eq!(
        rows,
        vec![(1, "before".to_string()), (2, "after".to_string())],
        "public refresh must preserve all rows visible to the stream owner"
    );

    let mut privilege_results_after = Vec::new();
    for role in [runner, runtime] {
        let can_read_dependencies: bool = db
            .query_scalar(&format!(
                "SELECT has_table_privilege('{role}', \
                 'pgtrickle.pgt_dependencies', 'SELECT')"
            ))
            .await;
        privilege_results_after.push((role, can_read_dependencies));
    }
    assert_eq!(
        privilege_results_after,
        vec![(runner, false), (runtime, false)],
        "the named S1 roles must not read private dependencies after refresh"
    );
    println!(
        "R53_PERMISSION_ORACLE owner_oid={owner_oid} owner_role={owner_name} direct_select_after={privilege_results_after:?}"
    );

    db.execute(&format!("SELECT pgtrickle.drop_stream_table('{stream}')"))
        .await;
    db.execute(&format!("DROP SCHEMA {schema} CASCADE")).await;
    db.execute(&format!("DROP OWNED BY {runtime}, {runner}"))
        .await;
    db.execute(&format!("DROP ROLE {runtime}, {runner}")).await;
}

/// #1250: FULL upstream refreshes must work without private catalog grants.
async fn setup_full_refresh_owner(
    db: &E2eDb,
    scenario: &str,
    schedule: &str,
) -> (String, String, String, String) {
    let suffix = format!("{}_{}", std::process::id(), scenario);
    let owner = format!("r1250_owner_{suffix}");
    let schema = format!("r1250_{suffix}");
    let source = format!("{schema}.ev");
    let upstream = format!("{schema}.st1");
    let downstream = format!("{schema}.st2");

    db.execute(&format!("CREATE ROLE {owner} LOGIN")).await;
    db.execute(&format!(
        "GRANT pgtrickle_admin, pgtrickle_operator TO {owner}"
    ))
    .await;
    db.execute(&format!("CREATE SCHEMA {schema} AUTHORIZATION {owner}"))
        .await;

    db.try_execute_with_role(
        &format!("SET ROLE {owner}"),
        &format!(
            "CREATE TABLE {source} (id BIGINT PRIMARY KEY, org TEXT NOT NULL, usr TEXT NOT NULL)"
        ),
        "RESET ROLE",
    )
    .await
    .expect("stream owner creates its source table");

    db.try_execute_with_role(
        &format!("SET ROLE {owner}"),
        &format!(
            "SELECT pgtrickle.create_stream_table(\
                 name => '{upstream}', \
                 query => 'SELECT org, usr, count(*) AS n FROM {source} GROUP BY org, usr', \
                 schedule => '{schedule}', refresh_mode => 'FULL')"
        ),
        "RESET ROLE",
    )
    .await
    .expect("owner creates FULL upstream stream table");

    db.try_execute_with_role(
        &format!("SET ROLE {owner}"),
        &format!(
            "SELECT pgtrickle.create_stream_table(\
                 name => '{downstream}', \
                 query => 'SELECT org, sum(n) AS n, count(*) AS users \
                           FROM {upstream} GROUP BY org', \
                 schedule => 'calculated', refresh_mode => 'DIFFERENTIAL')"
        ),
        "RESET ROLE",
    )
    .await
    .expect("owner creates downstream consumer");

    for private_catalog in ["pgt_dependencies", "pgt_stream_tables"] {
        let can_select: bool = db
            .query_scalar(&format!(
                "SELECT has_table_privilege('{owner}', \
                 'pgtrickle.{private_catalog}', 'SELECT')"
            ))
            .await;
        assert!(
            !can_select,
            "the stream owner must not need SELECT on {private_catalog}"
        );
    }

    (owner, source, upstream, downstream)
}

#[tokio::test]
async fn test_full_refresh_non_superuser_owner_with_downstream() {
    let db = E2eDb::new().await.with_extension().await;
    let (owner, source, upstream, downstream) = setup_full_refresh_owner(&db, "manual", "1h").await;

    db.try_execute_with_role(
        &format!("SET ROLE {owner}"),
        &format!(
            "INSERT INTO {source} VALUES \
             (1, 'a', 'u1'), (2, 'a', 'u2')"
        ),
        "RESET ROLE",
    )
    .await
    .expect("owner inserts initial source rows");

    for name in [&upstream, &downstream] {
        db.try_execute_with_role(
            &format!("SET ROLE {owner}"),
            &format!("SELECT pgtrickle.refresh_stream_table('{name}')"),
            "RESET ROLE",
        )
        .await
        .unwrap_or_else(|e| panic!("owner refresh of {name} failed: {e}"));
    }

    let rows: Vec<(String, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT org, n::bigint, users FROM {downstream} ORDER BY org"
    )))
    .fetch_all(&db.pool)
    .await
    .expect("read downstream aggregate after first FULL refresh");
    assert_eq!(rows, vec![("a".to_string(), 2, 2)]);

    // Exercise a second FULL replacement: a changed existing aggregate row
    // must produce a D/I pair for the differential downstream consumer.
    db.try_execute_with_role(
        &format!("SET ROLE {owner}"),
        &format!("INSERT INTO {source} VALUES (3, 'a', 'u1')"),
        "RESET ROLE",
    )
    .await
    .expect("owner inserts a second row for an existing group");

    for name in [&upstream, &downstream] {
        db.try_execute_with_role(
            &format!("SET ROLE {owner}"),
            &format!("SELECT pgtrickle.refresh_stream_table('{name}')"),
            "RESET ROLE",
        )
        .await
        .unwrap_or_else(|e| panic!("second owner refresh of {name} failed: {e}"));
    }

    let rows: Vec<(String, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT org, n::bigint, users FROM {downstream} ORDER BY org"
    )))
    .fetch_all(&db.pool)
    .await
    .expect("read downstream aggregate after second FULL refresh");
    assert_eq!(rows, vec![("a".to_string(), 3, 2)]);
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_scheduled_union_refresh_without_private_catalog_grants() {
    use std::time::Duration;

    let db = E2eDb::new_on_postgres_db().await.with_extension().await;
    db.execute("ALTER SYSTEM SET pg_trickle.scheduler_interval_ms = 100")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.min_schedule_seconds = 1")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.auto_backoff = off")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.cdc_trigger_mode = 'row'")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.cleanup_use_truncate = off")
        .await;
    db.execute("ALTER SYSTEM SET pg_trickle.refresh_strategy = 'differential'")
        .await;
    db.reload_config_and_wait().await;
    assert!(db.wait_for_scheduler(Duration::from_secs(90)).await);
    db.execute("CREATE ROLE r1366_scheduled_owner LOGIN").await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO r1366_scheduled_owner")
        .await;
    db.execute("GRANT CREATE ON SCHEMA public TO r1366_scheduled_owner")
        .await;
    db.execute("GRANT EXECUTE ON FUNCTION pgtrickle.create_stream_table(text, text, text, text, boolean, text, text, text, boolean, boolean, text, integer, double precision, text, boolean, text, integer, text, text) TO r1366_scheduled_owner").await;
    db.execute("CREATE TABLE r1366_a (id int PRIMARY KEY, val int)")
        .await;
    db.execute("CREATE TABLE r1366_b (id int PRIMARY KEY, val int)")
        .await;
    db.execute("GRANT SELECT ON r1366_a, r1366_b TO r1366_scheduled_owner")
        .await;
    let query = "SELECT id, val FROM public.r1366_a UNION ALL SELECT id, val FROM public.r1366_b";
    db.try_execute_with_role("SET ROLE r1366_scheduled_owner", &format!("SELECT pgtrickle.create_stream_table('r1366_scheduled', '{query}', '1s', 'DIFFERENTIAL')"), "RESET ROLE").await.expect("owner creates scheduled stream");
    db.execute(&format!(
        "SELECT pgtrickle.create_stream_table('r1366_peer', '{query}', '1s', 'DIFFERENTIAL')"
    ))
    .await;
    for catalog in ["pgt_dependencies", "pgt_stream_tables"] {
        let allowed: bool = db.query_scalar(&format!("SELECT has_table_privilege('r1366_scheduled_owner', 'pgtrickle.{catalog}', 'SELECT')")).await;
        assert!(!allowed, "owner must not read {catalog}");
    }
    for (mutation, expected) in [
        ("INSERT INTO r1366_a VALUES (1, 10)", 10),
        ("UPDATE r1366_a SET val = 20 WHERE id = 1", 20),
    ] {
        db.execute("SELECT pgtrickle.clear_caches()").await;
        db.execute(mutation).await;
        let converged = db.wait_for_condition("scheduled union refresh", &format!("SELECT COALESCE((SELECT val = {expected} FROM r1366_scheduled WHERE id = 1), false) AND COALESCE((SELECT val = {expected} FROM r1366_peer WHERE id = 1), false)"), Duration::from_secs(45), Duration::from_millis(100)).await;
        assert!(converged, "scheduled stream did not reflect {mutation}");
    }
    let (active, completed): (bool, i64) = sqlx::query_as("SELECT st.status = 'ACTIVE', count(*) FILTER (WHERE h.initiated_by = 'SCHEDULER' AND h.action = 'DIFFERENTIAL' AND h.status = 'COMPLETED') FROM pgtrickle.pgt_stream_tables st JOIN pgtrickle.pgt_refresh_history h USING (pgt_id) WHERE st.pgt_name = 'r1366_scheduled' GROUP BY st.status").fetch_one(&db.pool).await.expect("read scheduler history");
    assert!(
        active && completed >= 1,
        "a scheduled differential refresh must succeed"
    );
}

#[cfg(not(feature = "light-e2e"))]
#[tokio::test]
async fn test_scheduled_full_refresh_non_superuser_owner_with_downstream() {
    use std::time::Duration;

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
        "scheduler should be running"
    );

    let (owner, source, upstream, downstream) =
        setup_full_refresh_owner(&db, "scheduled", "1s").await;
    for (values, expected) in [
        ("(1, 'a', 'u1'), (2, 'a', 'u2')", 2_i64),
        ("(3, 'a', 'u1')", 3_i64),
    ] {
        db.try_execute_with_role(
            &format!("SET ROLE {owner}"),
            &format!("INSERT INTO {source} VALUES {values}"),
            "RESET ROLE",
        )
        .await
        .expect("stream owner inserts source rows");

        let result = tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                let rows: Vec<(String, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT org, n::bigint, users FROM {downstream} ORDER BY org"
                )))
                .fetch_all(&db.pool)
                .await
                .expect("read scheduled downstream aggregate");
                if rows == vec![("a".to_string(), expected, 2)] {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await;
        if result.is_err() {
            let errors: Vec<(String, String, String)> =
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT pgt_name::text, status::text, COALESCE(last_error_message, '') \
                 FROM pgtrickle.pgt_stream_tables \
                 WHERE pgt_relid IN ('{upstream}'::regclass, '{downstream}'::regclass)"
                )))
                .fetch_all(&db.pool)
                .await
                .expect("read stream table errors");
            panic!("scheduled downstream refresh did not reach {expected}: {errors:?}");
        }
    }

    let (full, differential, active): (i64, i64, bool) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FILTER (WHERE st.pgt_name = 'st1' AND h.action = 'FULL' AND h.initiated_by = 'SCHEDULER' AND h.status = 'COMPLETED'),
                COUNT(*) FILTER (WHERE st.pgt_name = 'st2' AND h.action = 'DIFFERENTIAL' AND h.initiated_by = 'SCHEDULER' AND h.status = 'COMPLETED'),
                bool_and(st.status = 'ACTIVE')
         FROM pgtrickle.pgt_stream_tables st JOIN pgtrickle.pgt_refresh_history h USING (pgt_id)
         WHERE st.pgt_relid IN ('{upstream}'::regclass, '{downstream}'::regclass)"
    ))).fetch_one(&db.pool).await.expect("read scheduler refresh history");
    assert!(
        full >= 2,
        "both upstream cycles must run as scheduled FULL refreshes"
    );
    assert!(
        differential >= 1,
        "downstream must run a scheduled DIFFERENTIAL refresh"
    );
    assert!(active, "both stream tables must remain active");
}

/// #903: The elevated creation API must not grant its owner privileges to the
/// defining query; PostgreSQL should return a normal permission error instead.
#[tokio::test]
async fn test_ownership_nonsuperuser_create_requires_source_select() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "DO $$ BEGIN CREATE ROLE sec903_no_select LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("CREATE SCHEMA sec903_denied").await;
    db.execute("CREATE TABLE sec903_denied.source (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO sec903_denied.source VALUES (1, 'secret')")
        .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle, sec903_denied TO sec903_no_select")
        .await;
    db.execute("GRANT USAGE, CREATE ON SCHEMA public TO sec903_no_select")
        .await;
    db.execute("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtrickle TO sec903_no_select")
        .await;

    let result = db
        .try_execute_with_role(
            "SET ROLE sec903_no_select",
            "SELECT pgtrickle.create_stream_table(\
                 'sec903_denied_stream', \
                 'SELECT id, val FROM sec903_denied.source', \
                 '1m', \
                 initialize => false\
             )",
            "RESET ROLE",
        )
        .await;
    let err = result
        .expect_err("source SELECT must not be bypassed")
        .to_string();
    assert!(
        err.contains("permission denied"),
        "Expected a PostgreSQL permission error, got: {err}"
    );

    let backend_still_usable: i32 = db.query_scalar("SELECT 1").await;
    assert_eq!(
        backend_still_usable, 1,
        "permission errors must not crash PostgreSQL"
    );
}

// ── v0.87.9 (issue #941 core APIs): create-or-replace, alter, drop ─────────

/// v0.87.9: A non-superuser owner with only the documented public-API grants
/// (no `pgtrickle_changes` grants, no private catalog SELECT, no
/// `EXECUTE ON ALL FUNCTIONS`) can create, create-or-replace, alter — both a
/// query-incompatible change and a partition-key change — and drop their own
/// stream table. Also verifies the merge-gate invariant that a
/// query-changing or partition-changing ALTER preserves the *exact* original
/// storage owner and that data survives every step.
#[tokio::test]
async fn test_ownership_nonsuperuser_lifecycle_without_private_grants() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "DO $$ BEGIN CREATE ROLE sec941_owner LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("CREATE SCHEMA IF NOT EXISTS sec941_owner AUTHORIZATION sec941_owner")
        .await;
    db.execute("CREATE TABLE sec941_owner.src (id INT PRIMARY KEY, val TEXT, num NUMERIC)")
        .await;
    db.execute("INSERT INTO sec941_owner.src VALUES (1, 'a', 10), (2, 'b', 20)")
        .await;
    db.execute("ALTER TABLE sec941_owner.src OWNER TO sec941_owner")
        .await;

    // Exact documented public-API grants only — no pgtrickle_changes, no
    // private catalog access, no EXECUTE ON ALL FUNCTIONS.
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO sec941_owner")
        .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.create_or_replace_stream_table(\
            text, text, text, text, boolean, text, text, text, boolean, boolean, \
            text, integer, double precision, text, boolean, text, text) \
         TO sec941_owner",
    )
    .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.alter_stream_table(\
            text, text, text, text, text, text, text, text, boolean, boolean, text, text, \
            bigint, integer, text, integer, double precision, text, double precision, text) \
         TO sec941_owner",
    )
    .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.drop_stream_table(text, boolean) TO sec941_owner",
    )
    .await;

    // Create path — SET ROLE for the whole scenario via repeated
    // try_execute_with_role calls (one target statement per call, same
    // pattern already used by the ownership-check tests above).
    db.try_execute_with_role(
        "SET ROLE sec941_owner",
        "SELECT pgtrickle.create_or_replace_stream_table(\
             'sec941_owner.sec941_st', \
             'SELECT id, val FROM sec941_owner.src', \
             '1m', 'DIFFERENTIAL')",
        "RESET ROLE",
    )
    .await
    .expect("non-superuser create-or-replace (create path) should succeed");

    let owner_after_create: String = db
        .query_scalar(
            "SELECT pg_get_userbyid(relowner) FROM pg_class \
             WHERE oid = 'sec941_owner.sec941_st'::regclass",
        )
        .await;
    assert_eq!(owner_after_create, "sec941_owner");

    let count_after_create = db.count("sec941_owner.sec941_st").await;
    assert_eq!(count_after_create, 2);

    // Confirm no private-infrastructure access was needed to get here.
    let catalog_access: bool = db
        .query_scalar(
            "SELECT has_table_privilege('sec941_owner', \
             'pgtrickle.pgt_stream_tables', 'SELECT')",
        )
        .await;
    assert!(!catalog_access, "catalog tables must remain private");
    let change_schema_usage: bool = db
        .query_scalar("SELECT has_schema_privilege('sec941_owner', 'pgtrickle_changes', 'USAGE')")
        .await;
    assert!(
        !change_schema_usage,
        "authors must not receive change-buffer schema access"
    );

    // Replace path (config-only: schedule change, query unchanged) —
    // delegates internally to alter_stream_table_impl without a second SQL-
    // level EXECUTE grant.
    db.try_execute_with_role(
        "SET ROLE sec941_owner",
        "SELECT pgtrickle.create_or_replace_stream_table(\
             'sec941_owner.sec941_st', \
             'SELECT id, val FROM sec941_owner.src', \
             '5m', 'DIFFERENTIAL')",
        "RESET ROLE",
    )
    .await
    .expect("non-superuser create-or-replace (replace path) should succeed");

    let schedule_after_replace: String = db
        .query_scalar(
            "SELECT schedule FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'sec941_owner' AND pgt_name = 'sec941_st'",
        )
        .await;
    assert_eq!(schedule_after_replace, "5m");

    // Direct ALTER with an incompatible query change (TEXT -> INTEGER on the
    // same output column) forces a full storage rebuild — the new physical
    // table must come back owned by sec941_owner, not the extension owner.
    let relid_before_query_alter: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'sec941_owner' AND pgt_name = 'sec941_st'",
        )
        .await;

    db.try_execute_with_role(
        "SET ROLE sec941_owner",
        "SELECT pgtrickle.alter_stream_table(\
             'sec941_owner.sec941_st', \
             query => 'SELECT id, num::integer AS val FROM sec941_owner.src')",
        "RESET ROLE",
    )
    .await
    .expect("non-superuser query-changing ALTER should succeed");

    let relid_after_query_alter: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'sec941_owner' AND pgt_name = 'sec941_st'",
        )
        .await;
    assert_ne!(
        relid_before_query_alter, relid_after_query_alter,
        "incompatible query change must rebuild storage (new OID)"
    );

    let owner_after_query_alter: String = db
        .query_scalar(
            "SELECT pg_get_userbyid(relowner) FROM pgtrickle.pgt_stream_tables st \
             JOIN pg_class c ON c.oid = st.pgt_relid \
             WHERE st.pgt_schema = 'sec941_owner' AND st.pgt_name = 'sec941_st'",
        )
        .await;
    assert_eq!(
        owner_after_query_alter, "sec941_owner",
        "query-changing ALTER must preserve the exact original storage owner"
    );

    let val: i64 = db
        .query_scalar("SELECT val::bigint FROM sec941_owner.sec941_st WHERE id = 1")
        .await;
    assert_eq!(val, 10, "data must survive the query-changing ALTER");
    let count_after_query_alter = db.count("sec941_owner.sec941_st").await;
    assert_eq!(count_after_query_alter, 2);

    // Direct ALTER changing the partition key — also a full storage rebuild
    // that must preserve the original owner.
    let relid_before_partition_alter = relid_after_query_alter;

    db.try_execute_with_role(
        "SET ROLE sec941_owner",
        "SELECT pgtrickle.alter_stream_table('sec941_owner.sec941_st', partition_by => 'id')",
        "RESET ROLE",
    )
    .await
    .expect("non-superuser partition-key ALTER should succeed");

    let relid_after_partition_alter: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'sec941_owner' AND pgt_name = 'sec941_st'",
        )
        .await;
    assert_ne!(
        relid_before_partition_alter, relid_after_partition_alter,
        "partition-key change must rebuild storage (new OID)"
    );

    let owner_after_partition_alter: String = db
        .query_scalar(
            "SELECT pg_get_userbyid(relowner) FROM pgtrickle.pgt_stream_tables st \
             JOIN pg_class c ON c.oid = st.pgt_relid \
             WHERE st.pgt_schema = 'sec941_owner' AND st.pgt_name = 'sec941_st'",
        )
        .await;
    assert_eq!(
        owner_after_partition_alter, "sec941_owner",
        "partition-key ALTER must preserve the exact original storage owner"
    );

    let count_after_partition_alter = db.count("sec941_owner.sec941_st").await;
    assert_eq!(
        count_after_partition_alter, 2,
        "data must survive the partition-key ALTER"
    );

    // Drop path.
    db.try_execute_with_role(
        "SET ROLE sec941_owner",
        "SELECT pgtrickle.drop_stream_table('sec941_owner.sec941_st')",
        "RESET ROLE",
    )
    .await
    .expect("non-superuser drop should succeed");

    let exists: bool = db
        .query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_schema = 'sec941_owner' AND pgt_name = 'sec941_st')",
        )
        .await;
    assert!(!exists, "stream table should be dropped");
}

/// v0.87.9 (LSEC-9): a cascade drop that would touch a stream table the
/// caller does not own is rejected in full — every affected stream table
/// (root and every transitively cascaded dependent) is authorized before
/// the first mutation, so a mixed-owner cascade leaves zero mutations.
#[tokio::test]
async fn test_ownership_mixed_owner_cascade_drop_denied_zero_mutations() {
    let db = E2eDb::new().await.with_extension().await;

    db.execute(
        "DO $$ BEGIN CREATE ROLE sec941_cascade_a LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute(
        "DO $$ BEGIN CREATE ROLE sec941_cascade_b LOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .await;
    db.execute("GRANT USAGE ON SCHEMA pgtrickle TO sec941_cascade_a, sec941_cascade_b")
        .await;
    db.execute(
        "GRANT EXECUTE ON FUNCTION pgtrickle.drop_stream_table(text, boolean) \
         TO sec941_cascade_a, sec941_cascade_b",
    )
    .await;

    db.execute("CREATE TABLE sec941_cascade_src (id INT PRIMARY KEY, val TEXT)")
        .await;
    db.execute("INSERT INTO sec941_cascade_src VALUES (1, 'a'), (2, 'b')")
        .await;
    db.execute("GRANT ALL ON TABLE sec941_cascade_src TO sec941_cascade_a, sec941_cascade_b")
        .await;

    // Root ST, owned by sec941_cascade_a.
    db.create_st(
        "sec941_cascade_root",
        "SELECT id, val FROM sec941_cascade_src",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("ALTER TABLE sec941_cascade_root OWNER TO sec941_cascade_a")
        .await;
    db.execute("GRANT SELECT ON TABLE sec941_cascade_root TO sec941_cascade_b")
        .await;

    // Downstream ST depending on the root, owned by a *different* role.
    db.create_st(
        "sec941_cascade_dependent",
        "SELECT id, val FROM sec941_cascade_root",
        "1m",
        "DIFFERENTIAL",
    )
    .await;
    db.execute("ALTER TABLE sec941_cascade_dependent OWNER TO sec941_cascade_b")
        .await;

    let root_relid_before: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'sec941_cascade_root'",
        )
        .await;
    let dependent_relid_before: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'sec941_cascade_dependent'",
        )
        .await;

    // sec941_cascade_a owns the root but NOT the dependent — the cascade
    // must be rejected before anything is dropped.
    let result = db
        .try_execute_with_role(
            "SET ROLE sec941_cascade_a",
            "SELECT pgtrickle.drop_stream_table('sec941_cascade_root', cascade => true)",
            "RESET ROLE",
        )
        .await;
    assert!(result.is_err(), "mixed-owner cascade drop must be rejected");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("must be owner"),
        "error should mention ownership: {err}"
    );

    // Zero mutations: both catalog rows and both storage tables survive
    // untouched, with the same relid as before the rejected cascade.
    let root_relid_after: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'sec941_cascade_root'",
        )
        .await;
    let dependent_relid_after: i64 = db
        .query_scalar(
            "SELECT pgt_relid::bigint FROM pgtrickle.pgt_stream_tables \
             WHERE pgt_name = 'sec941_cascade_dependent'",
        )
        .await;
    assert_eq!(root_relid_before, root_relid_after);
    assert_eq!(dependent_relid_before, dependent_relid_after);

    assert!(
        db.table_exists("public", "sec941_cascade_root").await,
        "root storage table must survive a rejected cascade"
    );
    assert!(
        db.table_exists("public", "sec941_cascade_dependent").await,
        "dependent storage table must survive a rejected cascade"
    );

    let root_count = db.count("public.sec941_cascade_root").await;
    assert_eq!(root_count, 2, "root data must be untouched");
    let dependent_count = db.count("public.sec941_cascade_dependent").await;
    assert_eq!(dependent_count, 2, "dependent data must be untouched");
}
