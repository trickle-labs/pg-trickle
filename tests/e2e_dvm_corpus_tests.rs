//! PR-gated replay of the permanent v0.87.2 DVM regression corpus.

mod e2e;

#[path = "e2e/dvm_fuzz/mod.rs"]
mod dvm_fuzz;

use dvm_fuzz::{load_scenario, replay};
use e2e::{E2eDb, disable_scheduler};
use std::path::PathBuf;

const CORPUS: &[&str] = &[
    "cor938_physical_width.json",
    "cor939_two_leaf_snapshot.json",
];

fn corpus_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/corpus/dvm_regressions")
        .join(name)
}

#[tokio::test]
async fn test_dvm_corpus_replays_without_generator() {
    let db = E2eDb::new().await.with_extension().await;
    for name in CORPUS {
        let path = corpus_path(name);
        let scenario = load_scenario(&path).unwrap_or_else(|error| {
            panic!("invalid DVM corpus scenario {}: {error}", path.display())
        });
        replay(&db, &scenario)
            .await
            .unwrap_or_else(|error| panic!("DVM corpus replay failed for {name}: {error}"));
    }
}

#[tokio::test]
async fn test_dvm_numeric_scale_python_replay_and_corruption_control() {
    let db = E2eDb::new().await.with_extension().await;
    let directory = PathBuf::from(
        std::env::var("DVM_ARTIFACT_DIR").unwrap_or_else(|_| "artifacts/dvm-fuzz".to_string()),
    )
    .join("numeric-python-replay");
    std::fs::create_dir_all(&directory).expect("Python replay directory");
    let cases: Vec<_> = dvm_fuzz::semantic::bounded_cases()
        .into_iter()
        .filter(|scenario| scenario.query.defining_query.contains("scale(v)"))
        .collect();
    assert_eq!(cases.len(), 3, "all declared numeric-scale cases must run");
    let mut observed = Vec::new();
    for scenario in &cases {
        let path = directory.join(format!("{}.json", scenario.scenario_id));
        std::fs::write(&path, serde_json::to_vec_pretty(scenario).unwrap()).unwrap();
        let output = std::process::Command::new("python3")
            .args([
                "scripts/dvm_replay.py",
                "--database",
                db.connection_string(),
            ])
            .arg(&path)
            .output()
            .expect("start Python replay against Testcontainers");
        assert!(
            output.status.success(),
            "{}: {}\n{}",
            scenario.scenario_id,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        observed.push(scenario.scenario_id.clone());
    }
    let mut control = serde_json::to_value(&cases[0]).unwrap();
    control["scenario_id"] = "numeric_scale_corruption".into();
    control["execution"]["require_differential_history"] = false.into();
    control["cycles"] = serde_json::json!([{
        "name": "scale_corruption",
        "mutations": [{
            "sql": "WITH injection AS MATERIALIZED (SELECT set_config('pg_trickle.internal_refresh','true',true)) UPDATE sem_numeric_observations.result SET observed_scale=2 FROM injection WHERE id=1",
            "expected_affected_rows": 1
        }]
    }]);
    control["negative_control"] = serde_json::json!({
        "expected_failure_class": "MultisetMismatch",
        "expected_phase": "scale_corruption exact comparison",
        "expected_cycle": 0,
        "expected_mutation": null
    });
    let path = directory.join("numeric_scale_corruption.json");
    std::fs::write(&path, serde_json::to_vec_pretty(&control).unwrap()).unwrap();
    let output = std::process::Command::new("python3")
        .args([
            "scripts/dvm_replay.py",
            "--database",
            db.connection_string(),
            "--expect-negative-control",
        ])
        .arg(path)
        .output()
        .expect("start scale corruption control");
    assert!(
        output.status.success(),
        "scale control: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::write(
        directory.join("observations.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "selected": 3, "replayed": observed,
            "negative_control": control["negative_control"],
            "installed_candidate_commit": std::env::var("PGT_RELEASE_CANDIDATE_COMMIT").ok(),
        }))
        .unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn test_dvm_generated_semantic_boundaries_execute_differentially() {
    let db = E2eDb::new().await.with_extension().await;
    let max_size = std::env::var("DVM_SEMANTIC_MAX_BAG_SIZE")
        .map(|value| value.parse::<usize>().expect("integer bag bound"))
        .unwrap_or(2);
    let cases = dvm_fuzz::semantic::cases_for_bags(max_size);
    let requirements: serde_json::Value =
        serde_json::from_str(include_str!("corpus/dvm_coverage_requirements.json"))
            .expect("published semantic floor");
    assert_eq!(
        cases.len(),
        requirements["postgresql_boundary_floor"][if max_size == 2 {
            "pr_cases"
        } else {
            "scheduled_cases"
        }]
        .as_u64()
        .expect("nonempty semantic floor") as usize,
        "the selected floor cannot be empty"
    );
    let mut observed = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    for scenario in &cases {
        match replay(&db, scenario).await {
            Ok(()) => {
                observed.insert(scenario.scenario_id.clone());
            }
            Err(error) => failures.push(format!("{}: {error}", scenario.scenario_id)),
        }
    }
    let directory =
        std::env::var("DVM_ARTIFACT_DIR").unwrap_or_else(|_| "artifacts/dvm-fuzz".to_string());
    std::fs::create_dir_all(&directory).expect("semantic observation directory");
    let report = serde_json::json!({
        "generator": "semantic-boundaries-v1", "seed": 1217,
        "candidate_commit": std::env::var("PGT_RELEASE_CANDIDATE_COMMIT").unwrap_or_else(|_| "unbound".to_string()),
        "selected": cases.len(), "admitted_exact_differential": observed,
        "failures": failures,
    });
    std::fs::write(
        std::path::Path::new(&directory).join("semantic-observations.json"),
        serde_json::to_string_pretty(&report).expect("serialize observed floor"),
    )
    .expect("write observed floor");
    assert!(
        failures.is_empty(),
        "semantic failures:\n{}",
        failures.join("\n")
    );
    assert_eq!(
        observed.len(),
        cases.len(),
        "all selected cases must execute"
    );
}

const RELIABILITY_SEED: u64 = 0x5054_2026;

async fn consumer_source(db: &E2eDb, stream: &str, source: &str) -> (String, String) {
    let source_oid = db.table_oid(source).await as i64;
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT CASE WHEN d.source_type = 'STREAM_TABLE' THEN 'pgt_' || upstream.pgt_id::text \
                     ELSE d.source_relid::text END, \
                format('%I.%I', 'pgtrickle_changes', \
                    CASE WHEN d.source_type = 'STREAM_TABLE' THEN 'changes_pgt_' || upstream.pgt_id::text \
                         ELSE 'changes_' || COALESCE(d.source_stable_name, d.source_relid::text) END) \
         FROM pgtrickle.pgt_dependencies d \
         LEFT JOIN pgtrickle.pgt_stream_tables upstream ON upstream.pgt_relid = d.source_relid \
         WHERE d.pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = '{stream}'::regclass) \
           AND d.source_relid = {source_oid}"
    )))
    .fetch_one(&db.pool)
    .await
    .expect("resolve consumer frontier key and change buffer")
}

async fn pending_source_changes(db: &E2eDb, stream: &str, source: &str) -> i64 {
    let (frontier_key, buffer) = consumer_source(db, stream, source).await;
    db.query_scalar(&format!(
        "SELECT count(*)::bigint FROM {buffer} b \
         WHERE b.action IN ('I', 'D') AND b.lsn > COALESCE(( \
             SELECT (s.frontier->'sources'->'{frontier_key}'->>'lsn')::pg_lsn \
             FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_relid = '{stream}'::regclass \
         ), '0/0'::pg_lsn)"
    ))
    .await
}

async fn refresh_and_prove_differential(db: &E2eDb, stream: &str, sources: &[String]) {
    let pgt_id: i64 = db
        .query_scalar(&format!(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = '{stream}'::regclass"
        ))
        .await;
    let previous: i64 = db
        .query_scalar(&format!(
            "SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {pgt_id}"
        ))
        .await;
    let mut captured = Vec::new();
    for source in sources {
        let (frontier_key, buffer) = consumer_source(db, stream, source).await;
        let lsn: Option<String> = db
            .query_scalar_opt(&format!(
                "SELECT max(b.lsn)::text FROM {buffer} b \
                 WHERE b.action IN ('I', 'D') AND b.lsn > COALESCE(( \
                     SELECT (s.frontier->'sources'->'{frontier_key}'->>'lsn')::pg_lsn \
                     FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_id = {pgt_id} \
                 ), '0/0'::pg_lsn)"
            ))
            .await;
        assert!(
            lsn.is_some(),
            "{stream}: no committed CDC rows for {source}"
        );
        captured.push((source.clone(), frontier_key, lsn.unwrap(), buffer));
    }

    db.try_execute_with_config(
        &[
            "SET pg_trickle.refresh_strategy = 'differential'",
            "SET pg_trickle.differential_max_change_ratio = 0",
        ],
        &format!("SELECT pgtrickle.refresh_stream_table('{stream}')"),
    )
    .await
    .unwrap_or_else(|error| panic!("{stream}: differential refresh failed: {error}"));

    let route: Option<(String, Option<String>, bool, i64)> = sqlx::query_as(
        "SELECT h.action, h.merge_strategy_used, h.was_full_fallback, h.delta_row_count \
         FROM pgtrickle.pgt_refresh_history h WHERE h.pgt_id = $1 AND h.refresh_id > $2 \
         ORDER BY h.refresh_id DESC LIMIT 1",
    )
    .bind(pgt_id)
    .bind(previous)
    .fetch_optional(&db.pool)
    .await
    .expect("read refresh strategy witness");
    let (action, strategy, fallback, delta_rows) =
        route.unwrap_or_else(|| panic!("{stream}: no new refresh history"));
    assert_eq!(action, "DIFFERENTIAL", "{stream}: refresh action");
    let strategy =
        strategy.unwrap_or_else(|| panic!("{stream}: refresh strategy was not recorded"));
    assert_ne!(strategy, "FULL", "{stream}: full strategy");
    assert!(!fallback, "{stream}: full fallback was recorded");
    assert!(
        delta_rows > 0,
        "{stream}: changed refresh had no delta rows"
    );

    for (source, frontier_key, lsn, buffer) in captured {
        let covered: bool = db
            .query_scalar(&format!(
                "SELECT COALESCE((s.frontier->'sources'->'{frontier_key}'->>'lsn')::pg_lsn, '0/0'::pg_lsn) >= '{lsn}'::pg_lsn \
                 FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_id = {pgt_id}"
            ))
            .await;
        assert!(
            covered,
            "{stream}: frontier did not cover {source} through {lsn}"
        );
        let pending: i64 = db
            .query_scalar(&format!(
                "SELECT count(*)::bigint FROM {buffer} b WHERE b.action IN ('I', 'D') \
                 AND b.lsn > COALESCE((SELECT (s.frontier->'sources'->'{frontier_key}'->>'lsn')::pg_lsn \
                     FROM pgtrickle.pgt_stream_tables s WHERE s.pgt_id = {pgt_id}), '0/0'::pg_lsn)"
            ))
            .await;
        assert_eq!(
            pending, 0,
            "{stream}: captured source changes remain pending for {source}"
        );
    }
}

#[tokio::test]
async fn test_dvm_seeded_multi_consumer_savepoint_and_concurrent_writer() {
    let mut db = E2eDb::new().await.with_extension().await;
    disable_scheduler(&db).await;
    db.alter_db_set_and_reconnect("pg_trickle.cdc_mode", "'trigger'")
        .await;

    let schema = format!("reliability_{RELIABILITY_SEED:x}");
    let base_id = RELIABILITY_SEED as i64;
    let items = format!("{schema}.items");
    let tags = format!("{schema}.tags");
    let fast = format!("{schema}.fast");
    let slow = format!("{schema}.slow");
    let aggregate = format!("{schema}.aggregate");
    let reference = format!("{schema}.slow_reference");
    let input_query = format!(
        "SELECT i.id, i.group_id, t.label, i.amount FROM {items} i LEFT JOIN {tags} t ON t.tag_id = i.tag_id"
    );
    let aggregate_query = format!(
        "SELECT group_id, label, count(*) AS item_count, count(amount) AS valued_count, sum(amount) AS total \
         FROM {fast} GROUP BY group_id, label"
    );
    let native_aggregate = format!(
        "SELECT group_id, label, count(*) AS item_count, count(amount) AS valued_count, sum(amount) AS total \
         FROM ({input_query}) q GROUP BY group_id, label"
    );

    db.execute_seq(&[
        &format!("CREATE SCHEMA {schema}"),
        &format!(
            "CREATE TABLE {items} (id BIGINT PRIMARY KEY, group_id INT, tag_id INT, amount INT)"
        ),
        &format!(
            "CREATE TABLE {tags} (tag_row_id BIGINT PRIMARY KEY, tag_id INT, label TEXT)"
        ),
        &format!(
            "INSERT INTO {items} VALUES \
             ({}, 1, 10, 4), ({}, 1, 10, NULL), ({}, 2, 20, 7), ({}, NULL, 30, 2), ({}, 3, NULL, NULL)",
            base_id + 1,
            base_id + 2,
            base_id + 3,
            base_id + 4,
            base_id + 5,
        ),
        &format!(
            "INSERT INTO {tags} VALUES (1, 10, 'alpha'), (2, 10, 'alpha'), (3, 20, 'beta'), (4, 30, NULL)"
        ),
    ])
    .await;

    let seeded_shape: bool = db
        .query_scalar(&format!(
            "SELECT count(*) = 7 AND count(*) FILTER (WHERE label IS NULL) > 0 \
             AND count(*) FILTER (WHERE amount IS NULL) > 0 \
             AND count(*) > (SELECT count(*) FROM (SELECT DISTINCT id, group_id, label, amount FROM ({input_query}) d) u) \
             FROM ({input_query}) q"
        ))
        .await;
    assert!(seeded_shape, "seed must produce duplicates and NULLs");

    db.create_st(&fast, &input_query, "1s", "DIFFERENTIAL")
        .await;
    db.create_st(&slow, &input_query, "24h", "DIFFERENTIAL")
        .await;
    db.create_st(&aggregate, &aggregate_query, "1s", "DIFFERENTIAL")
        .await;
    db.execute(&format!("CREATE TABLE {reference} AS {input_query}"))
        .await;

    for (stream, expected) in [(&fast, &input_query), (&slow, &input_query)] {
        e2e::oracle::compare_st_to_query(&db, stream, expected)
            .await
            .unwrap_or_else(|diff| panic!("initial {stream} comparison failed:\n{diff}"));
    }
    e2e::oracle::compare_st_to_query(&db, &aggregate, &native_aggregate)
        .await
        .expect("initial downstream aggregate matches PostgreSQL");
    e2e::oracle::compare_sts(&db, &slow, &reference)
        .await
        .expect("initial lagging boundary matches its native snapshot");

    let schedule_contract: bool = db
        .query_scalar(&format!(
            "SELECT (SELECT schedule = '1s' AND refresh_mode = 'DIFFERENTIAL' FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = '{fast}'::regclass) \
             AND (SELECT schedule = '24h' AND refresh_mode = 'DIFFERENTIAL' FROM pgtrickle.pgt_stream_tables WHERE pgt_relid = '{slow}'::regclass)"
        ))
        .await;
    assert!(
        schedule_contract,
        "consumers must have different refresh rates"
    );

    let savepoint_ops = vec![
        format!(
            "UPDATE {items} SET group_id = 2, amount = 11 WHERE id = {}",
            base_id + 1
        ),
        "SAVEPOINT discarded_suffix".to_string(),
        format!(
            "UPDATE {items} SET group_id = 99, amount = 999 WHERE id = {}",
            base_id + 2
        ),
        format!("DELETE FROM {items} WHERE id = {}", base_id + 3),
        "ROLLBACK TO SAVEPOINT discarded_suffix".to_string(),
        format!(
            "UPDATE {items} SET group_id = NULL, amount = NULL WHERE id = {}",
            base_id + 3
        ),
    ];
    let cycle_two_ops = vec![
        format!("UPDATE {tags} SET label = 'gamma' WHERE tag_row_id = 1"),
        format!("DELETE FROM {items} WHERE id = {}", base_id + 5),
        format!("INSERT INTO {items} VALUES ({}, 3, NULL, 5)", base_id + 10),
    ];
    let operation_sequence = serde_json::json!([
        {"boundary":"savepoint_commit", "statements": savepoint_ops},
        {"boundary":"duplicate_dimension_delete_and_null_insert", "statements": cycle_two_ops},
        {"boundary":"concurrent_writer_commit", "statement": format!("UPDATE {items} SET group_id = 4, amount = 12 WHERE id = {}", base_id + 2)}
    ]);

    let mut tx = db.pool.begin().await.expect("begin savepoint cycle");
    for statement in &savepoint_ops {
        sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|error| panic!("savepoint operation failed: {error}: {statement}"));
    }
    tx.commit().await.expect("commit savepoint cycle");

    refresh_and_prove_differential(&db, &fast, std::slice::from_ref(&items)).await;
    refresh_and_prove_differential(&db, &aggregate, std::slice::from_ref(&fast)).await;
    e2e::oracle::compare_st_to_query(&db, &fast, &input_query)
        .await
        .expect("fast consumer after savepoint and group moves");
    e2e::oracle::compare_st_to_query(&db, &aggregate, &native_aggregate)
        .await
        .expect("downstream aggregate after savepoint and group moves");
    assert!(
        pending_source_changes(&db, &slow, &items).await > 0,
        "slow consumer must retain the committed item changes"
    );
    e2e::oracle::compare_sts(&db, &slow, &reference)
        .await
        .expect("slow consumer remains at its own saved boundary");

    for statement in &cycle_two_ops {
        db.execute(statement).await;
    }
    refresh_and_prove_differential(&db, &fast, &[items.clone(), tags.clone()]).await;
    refresh_and_prove_differential(&db, &aggregate, std::slice::from_ref(&fast)).await;
    e2e::oracle::compare_st_to_query(&db, &fast, &input_query)
        .await
        .expect("fast consumer after join-side update, delete, and NULL insert");
    e2e::oracle::compare_st_to_query(&db, &aggregate, &native_aggregate)
        .await
        .expect("downstream aggregate after join-side update and delete");
    for source in [&items, &tags] {
        assert!(
            pending_source_changes(&db, &slow, source).await > 0,
            "slow consumer must retain committed changes from {source}"
        );
    }
    e2e::oracle::compare_sts(&db, &slow, &reference)
        .await
        .expect("slow consumer remains at its own saved boundary before catch-up");

    refresh_and_prove_differential(&db, &slow, &[items.clone(), tags.clone()]).await;
    db.execute(&format!("TRUNCATE {reference}")).await;
    db.execute(&format!("INSERT INTO {reference} {input_query}"))
        .await;
    e2e::oracle::compare_st_to_query(&db, &slow, &input_query)
        .await
        .expect("slow consumer catches up to current native input");
    e2e::oracle::compare_sts(&db, &slow, &reference)
        .await
        .expect("slow consumer matches its new native boundary");

    let concurrent_update = format!(
        "UPDATE {items} SET group_id = 4, amount = 12 WHERE id = {}",
        base_id + 2
    );
    let writer_pool = db.pool.clone();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
    let writer = tokio::spawn(async move {
        let mut writer_tx = writer_pool.begin().await.expect("begin concurrent writer");
        sqlx::query(sqlx::AssertSqlSafe(concurrent_update.clone()))
            .execute(&mut *writer_tx)
            .await
            .expect("write uncommitted row update");
        ready_tx.send(()).expect("signal uncommitted writer ready");
        commit_rx
            .await
            .expect("wait for deterministic commit signal");
        writer_tx.commit().await.expect("commit concurrent writer");
    });
    ready_rx.await.expect("writer reached uncommitted barrier");

    let no_pending_before_commit = pending_source_changes(&db, &fast, &items).await;
    let uncommitted_refresh = db
        .try_execute_with_config(
            &[
                "SET pg_trickle.refresh_strategy = 'differential'",
                "SET pg_trickle.differential_max_change_ratio = 0",
            ],
            &format!("SELECT pgtrickle.refresh_stream_table('{fast}')"),
        )
        .await;
    let uncommitted_fast_check = e2e::oracle::compare_st_to_query(&db, &fast, &input_query).await;
    let uncommitted_aggregate_refresh = db
        .try_execute_with_config(
            &[
                "SET pg_trickle.refresh_strategy = 'differential'",
                "SET pg_trickle.differential_max_change_ratio = 0",
            ],
            &format!("SELECT pgtrickle.refresh_stream_table('{aggregate}')"),
        )
        .await;
    let uncommitted_aggregate_check =
        e2e::oracle::compare_st_to_query(&db, &aggregate, &native_aggregate).await;
    let uncommitted_slow_check = e2e::oracle::compare_sts(&db, &slow, &reference).await;
    commit_tx.send(()).expect("release concurrent writer");
    writer.await.expect("concurrent writer task");
    assert_eq!(no_pending_before_commit, 0, "uncommitted CDC leaked");
    uncommitted_refresh.expect("refresh while writer is uncommitted");
    uncommitted_fast_check.expect("fast consumer sees only committed source rows");
    uncommitted_aggregate_refresh.expect("downstream refresh while writer is uncommitted");
    uncommitted_aggregate_check.expect("aggregate sees only committed source rows");
    uncommitted_slow_check
        .expect("slow consumer remains at its saved boundary while writer is uncommitted");

    assert!(
        pending_source_changes(&db, &fast, &items).await > 0,
        "committed concurrent writer must be captured for fast consumer"
    );
    assert!(
        pending_source_changes(&db, &slow, &items).await > 0,
        "committed concurrent writer must remain pending for slow consumer"
    );
    refresh_and_prove_differential(&db, &fast, std::slice::from_ref(&items)).await;
    refresh_and_prove_differential(&db, &aggregate, std::slice::from_ref(&fast)).await;
    e2e::oracle::compare_st_to_query(&db, &fast, &input_query)
        .await
        .expect("fast consumer after concurrent commit");
    e2e::oracle::compare_st_to_query(&db, &aggregate, &native_aggregate)
        .await
        .expect("downstream aggregate after concurrent commit");
    e2e::oracle::compare_sts(&db, &slow, &reference)
        .await
        .expect("slow consumer remains at its last committed boundary");
    refresh_and_prove_differential(&db, &slow, std::slice::from_ref(&items)).await;
    db.execute(&format!("TRUNCATE {reference}")).await;
    db.execute(&format!("INSERT INTO {reference} {input_query}"))
        .await;
    e2e::oracle::compare_st_to_query(&db, &slow, &input_query)
        .await
        .expect("slow consumer catches up after concurrent commit");
    e2e::oracle::compare_sts(&db, &slow, &reference)
        .await
        .expect("slow consumer matches final native snapshot");

    db.execute(&format!(
        "WITH injection AS MATERIALIZED (SELECT set_config('pg_trickle.internal_refresh', 'true', true)) \
         DELETE FROM {fast} f USING injection WHERE f.id = {}",
        base_id + 1
    ))
    .await;
    let negative_control = e2e::oracle::compare_st_to_query(&db, &fast, &input_query).await;
    let diff = negative_control.expect_err("EXCEPT ALL must reject a deliberately missing row");
    assert!(
        diff.missing_count > 0,
        "negative control missed-row witness: {diff}"
    );

    let artifact_dir = PathBuf::from(
        std::env::var("DVM_ARTIFACT_DIR").unwrap_or_else(|_| "artifacts/dvm-fuzz".to_string()),
    )
    .join("production-reliability");
    std::fs::create_dir_all(&artifact_dir).expect("create reliability artifact directory");
    std::fs::write(
        artifact_dir.join(format!("seed-{RELIABILITY_SEED:x}.json")),
        serde_json::to_vec_pretty(&serde_json::json!({
            "seed": RELIABILITY_SEED,
            "candidate_commit": std::env::var("PGT_RELEASE_CANDIDATE_COMMIT").unwrap_or_else(|_| "unbound-local".to_string()),
            "scenario": "two consumers with downstream aggregate, savepoint rollback, and concurrent commit",
            "operation_sequence": operation_sequence,
            "comparison_boundaries": [
                "initial", "after-savepoint-cycle", "after-join-and-delete-cycle",
                "slow-catch-up", "writer-uncommitted", "after-writer-commit", "final-slow-catch-up"
            ],
            "negative_control": {"kind": "missing row", "detected_missing_rows": diff.missing_count},
            "image": std::env::var("PGS_E2E_IMAGE").unwrap_or_else(|_| "pg_trickle_e2e:latest".to_string()),
        }))
        .expect("serialize seeded replay evidence"),
    )
    .expect("write seeded replay evidence");
}
