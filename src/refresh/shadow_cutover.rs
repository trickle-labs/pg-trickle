//! Phase 4 (`CUTOVER`) and Phase 6 (`RETIRED_PENDING_DROP`) for
//! availability-preserving shadow FULL refresh (#1519 Phase 2, §3.3 P1, §4.4 I-5, §6.3).

use crate::api::alter::check_storage_authorization_is_replaceable;
use crate::api::helpers::quote_identifier;
use crate::api::publication::check_storage_replacement_allowed_readonly;
use crate::catalog::{RefreshRecord, StreamTableMeta};
use crate::error::PgTrickleError;
use crate::refresh::shadow_build::{
    ShadowBuildContext, abort_current_transaction_cleanly, extract_panic_error,
    is_retryable_lock_or_deadlock, is_shadow_build_statement_timeout, shadow_transaction,
};
use crate::refresh::shadow_eligibility::compute_storage_fingerprint;
use crate::refresh::shadow_lifecycle::{
    DropPrivateResult, ShadowBuildState, ShadowTriggerKind, release_shadow_build_owner_lock,
    transition_shadow_build_state, verify_and_drop_private_relation,
};
use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;
use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

/// Test-only entry point for exercising the production Phase 3.5 generator
/// without entering the Shadow FULL dispatch path guarded by #1721.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pg_extern(schema = "pgtrickle")]
fn e2e_stage_shadow_diff(build_id: i64, generation: i64) -> bool {
    use pgrx::bgworkers::BackgroundWorkerBuilder;

    let is_superuser = Spi::get_one::<bool>(
        "SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user",
    )
    .unwrap_or(Some(false))
    .unwrap_or(false);
    if !is_superuser {
        pgrx::error!("Phase 3.5 test hook requires a superuser");
    }
    let database = Spi::get_one::<String>("SELECT current_database()::text")
        .unwrap_or(None)
        .unwrap_or_else(|| pgrx::error!("current_database() returned NULL"));
    let extra = format!("{database}|{build_id}|{generation}");
    if extra.len() > 128 {
        pgrx::error!("Phase 3.5 test worker argument exceeds PostgreSQL's 128-byte limit");
    }
    // SAFETY: MyProcPid is valid in the calling backend and is used only for
    // the dynamic worker's startup/shutdown notification.
    let notify_pid = unsafe { pg_sys::MyProcPid };
    let worker = BackgroundWorkerBuilder::new("pg_trickle e2e Phase 3.5 stage")
        .set_function("pg_trickle_e2e_shadow_diff_stage_main")
        .set_library("pg_trickle")
        .enable_spi_access()
        .set_extra(&extra)
        .set_notify_pid(notify_pid)
        .set_restart_time(None)
        .load_dynamic()
        .unwrap_or_else(|_| pgrx::error!("could not start Phase 3.5 test worker"));
    worker
        .wait_for_startup()
        .unwrap_or_else(|status| pgrx::error!("Phase 3.5 test worker did not start: {status:?}"));
    worker
        .wait_for_shutdown()
        .unwrap_or_else(|status| pgrx::error!("Phase 3.5 test worker stopped with {status:?}"));

    Spi::get_one_with_args::<bool>(
        "SELECT state = 'CUTOVER' AND diff_relid IS NOT NULL AND diff_table_name IS NOT NULL
           FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1 AND generation = $2",
        &[build_id.into(), generation.into()],
    )
    .unwrap_or(None)
    .unwrap_or(false)
}

/// Run the actual Phase 3.5 staging function from a registered worker so its
/// transaction and writer-fencing requirements remain intact in this test.
#[cfg(feature = "e2e-unsafe-test-hooks")]
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_trickle_e2e_shadow_diff_stage_main(_arg: pg_sys::Datum) {
    use crate::refresh::shadow_build::ShadowBuildContext;
    use crate::refresh::shadow_lifecycle::ShadowTriggerKind;
    use pgrx::bgworkers::{BackgroundWorker, SignalWakeFlags};

    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);
    let mut fields = BackgroundWorker::get_extra().split('|');
    let (Some(database), Some(build_id), Some(generation), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        pgrx::warning!("malformed Phase 3.5 test worker argument");
        return;
    };
    let (Ok(build_id), Ok(generation)) = (build_id.parse::<i64>(), generation.parse::<i64>())
    else {
        pgrx::warning!("invalid Phase 3.5 test worker identifiers");
        return;
    };
    BackgroundWorker::connect_worker_to_spi(Some(database), None);

    let context = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        load_e2e_shadow_build_context(build_id, generation)
    }));
    let result = context.and_then(|mut ctx| execute_shadow_diff_staging(&mut ctx));
    if let Err(error) = result {
        pgrx::warning!("Phase 3.5 test stage failed: {error}");
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let _ = Spi::run_with_args(
                "UPDATE pgtrickle.pgt_shadow_builds
                    SET state = 'FAILED', error_code = 'E2E_PHASE35_FAILED',
                        error_detail = $1, updated_at = now()
                  WHERE build_id = $2 AND generation = $3 AND state = 'STAGING_DIFF'",
                &[
                    error.to_string().as_str().into(),
                    build_id.into(),
                    generation.into(),
                ],
            );
        }));
    }

    fn load_e2e_shadow_build_context(
        build_id: i64,
        generation: i64,
    ) -> Result<ShadowBuildContext, PgTrickleError> {
        fn decode_hex(value: &str) -> Result<Vec<u8>, PgTrickleError> {
            if value.len() % 2 != 0 {
                return Err(PgTrickleError::InternalError(
                    "invalid test fingerprint hex".into(),
                ));
            }
            (0..value.len())
                .step_by(2)
                .map(|index| {
                    u8::from_str_radix(&value[index..index + 2], 16)
                        .map_err(|error| PgTrickleError::InternalError(error.to_string()))
                })
                .collect()
        }
        let json = Spi::get_one_with_args::<String>(
            "SELECT jsonb_build_object(
                'pgt_id', pgt_id, 'generation', generation,
                'owner_lock_key', owner_lock_key, 'live_relid', live_relid::bigint,
                'shadow_relid', shadow_relid::bigint, 'shadow_table_name', shadow_table_name,
                'start_contract_gen', start_contract_gen,
                'storage_fingerprint', encode(storage_fingerprint, 'hex'),
                'shadow_fingerprint', CASE WHEN shadow_fingerprint IS NULL THEN NULL
                                           ELSE encode(shadow_fingerprint, 'hex') END,
                'frozen_sources', frozen_sources,
                'baseline_frontier', baseline_frontier,
                'shadow_frontier', shadow_frontier,
                'trigger_kind', trigger_kind
             )::text
             FROM pgtrickle.pgt_shadow_builds
             WHERE build_id = $1 AND generation = $2 AND state = 'STAGING_DIFF'",
            &[build_id.into(), generation.into()],
        )
        .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("test shadow build is missing".into()))?;
        let value: serde_json::Value = serde_json::from_str(&json)
            .map_err(|error| PgTrickleError::InternalError(error.to_string()))?;
        let integer = |name: &str| {
            value
                .get(name)
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| PgTrickleError::InternalError(format!("test build lacks {name}")))
        };
        let string = |name: &str| {
            value
                .get(name)
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| PgTrickleError::InternalError(format!("test build lacks {name}")))
        };
        let pgt_id = integer("pgt_id")?;
        let st = StreamTableMeta::get_by_id(pgt_id)?.ok_or_else(|| {
            PgTrickleError::InternalError("test stream table metadata is missing".into())
        })?;
        let json_value = |name: &str| {
            value
                .get(name)
                .filter(|value| !value.is_null())
                .cloned()
                .ok_or_else(|| PgTrickleError::InternalError(format!("test build lacks {name}")))
        };
        let frontier = |name: &str| -> Result<crate::version::Frontier, PgTrickleError> {
            serde_json::from_value(json_value(name)?)
                .map_err(|error| PgTrickleError::InternalError(error.to_string()))
        };
        let frozen_sources = serde_json::from_value(json_value("frozen_sources")?)
            .map_err(|error| PgTrickleError::InternalError(error.to_string()))?;
        let trigger_kind = ShadowTriggerKind::parse(&string("trigger_kind")?)
            .ok_or_else(|| PgTrickleError::InternalError("invalid test trigger kind".into()))?;
        let shadow_fingerprint = value
            .get("shadow_fingerprint")
            .and_then(serde_json::Value::as_str)
            .map(decode_hex)
            .transpose()?
            .unwrap_or_default();

        Ok(ShadowBuildContext {
            build_id,
            pgt_id,
            pgt_schema: st.pgt_schema.clone(),
            pgt_name: st.pgt_name.clone(),
            generation,
            owner_lock_key: integer("owner_lock_key")?,
            live_relid: pg_sys::Oid::from(integer("live_relid")? as u32),
            shadow_relid: pg_sys::Oid::from(integer("shadow_relid")? as u32),
            shadow_table_name: string("shadow_table_name")?,
            start_contract_gen: integer("start_contract_gen")?,
            storage_fingerprint: decode_hex(&string("storage_fingerprint")?)?,
            shadow_fingerprint,
            frozen_sources,
            cloned_user_indexes: Vec::new(),
            baseline_frontier: frontier("baseline_frontier")?,
            shadow_frontier: frontier("shadow_frontier")?,
            initial_live_frontier: st.frontier.clone(),
            trigger_kind,
            full_reason: crate::refresh::FullRefreshReason::new(
                crate::refresh::RefreshReasonCode::ForceFullRefresh,
                "test-only direct Phase 3.5 invocation",
            ),
            started_at: Instant::now(),
            snapshot_queue_ms: 0,
            snapshot_hold_ms: 0,
            bulk_build_ms: 0,
            index_build_ms: 0,
            catchup_total_ms: 0,
            rows_inserted_initial: 0,
            last_catchup_rows: 0,
        })
    }
}

/// Phase 3.5: freeze the current deferred consumers and stage the signed
/// row-image difference without assigning a publication LSN.
pub(crate) fn execute_shadow_diff_staging(
    ctx: &mut ShadowBuildContext,
) -> Result<(), PgTrickleError> {
    let state = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        Spi::get_one_with_args::<String>(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1 AND generation = $2",
            &[ctx.build_id.into(), ctx.generation.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    }))?;
    if state.as_deref() != Some("STAGING_DIFF") {
        return Ok(());
    }

    let start = Instant::now();
    let staged = shadow_transaction(AssertUnwindSafe(|| {
        set_shadow_build_statement_timeout(ctx, "Phase 3.5 staging")?;
        crate::catalog::StDependency::lock_stream_table_sources(&[(
            ctx.live_relid,
            "STREAM_TABLE".to_string(),
        )])?;
        let mut downstreams = crate::catalog::StDependency::get_downstream_pgt_ids(ctx.live_relid)?;
        downstreams.sort_unstable();
        downstreams.dedup();

        let has_immediate = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_dependencies d
                 JOIN pgtrickle.pgt_stream_tables downstream USING (pgt_id)
                  WHERE d.source_relid = $1
                    AND d.source_type = 'STREAM_TABLE'
                    AND downstream.refresh_mode = 'IMMEDIATE'
             )",
            &[ctx.live_relid.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or(true);
        if has_immediate {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_TOPOLOGY_DRIFT".to_string(),
                detail: "an IMMEDIATE downstream cannot consume a deferred shadow diff".into(),
            });
        }

        let live = StreamTableMeta::get_by_id(ctx.pgt_id)?.ok_or_else(|| {
            PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_ST_DROPPED".into(),
                detail: "stream table disappeared at Phase 3.5".into(),
            }
        })?;
        let from_frontier =
            live.frontier
                .as_ref()
                .ok_or_else(|| PgTrickleError::ShadowBuildAborted {
                    code: "SHADOW_FRONTIER_MISMATCH".into(),
                    detail: "live frontier is missing at Phase 3.5".into(),
                })?;
        let from_json = from_frontier.to_json().map_err(|e| {
            PgTrickleError::InternalError(format!("serialize live diff frontier: {e}"))
        })?;
        let to_json = ctx.shadow_frontier.to_json().map_err(|e| {
            PgTrickleError::InternalError(format!("serialize shadow diff frontier: {e}"))
        })?;

        if downstreams.is_empty() {
            let stage_ms = start.elapsed().as_millis() as i64;
            Spi::run_with_args(
                "UPDATE pgtrickle.pgt_shadow_builds
                    SET frozen_downstreams = '{}', diff_from_frontier = $1::jsonb,
                        diff_to_frontier = $2::jsonb, diff_stage_ms = $3,
                        updated_at = now()
                  WHERE build_id = $4 AND generation = $5 AND state = 'STAGING_DIFF'",
                &[
                    from_json.as_str().into(),
                    to_json.as_str().into(),
                    stage_ms.into(),
                    ctx.build_id.into(),
                    ctx.generation.into(),
                ],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            return Ok::<_, PgTrickleError>(downstreams);
        }

        let change_schema = crate::config::pg_trickle_change_buffer_schema();
        let diff_name = format!("__pgt_shadow_diff_{}_{}", ctx.pgt_id, ctx.generation);
        let q_schema = quote_identifier(&change_schema);
        let q_diff = quote_identifier(&diff_name);
        let q_live = format!(
            "{}.{}",
            quote_identifier(&ctx.pgt_schema),
            quote_identifier(&ctx.pgt_name)
        );
        let q_shadow = format!(
            "{}.{}",
            quote_identifier(&ctx.pgt_schema),
            quote_identifier(&ctx.shadow_table_name)
        );
        let columns = Spi::connect(|client| {
            let rows = client.select(
                "SELECT a.attname::text FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped \
                   AND NOT pg_catalog.starts_with(a.attname::text, '__pgt_') \
                 ORDER BY a.attnum",
                None,
                &[ctx.live_relid.into()],
            )?;
            let mut columns = Vec::with_capacity(rows.len());
            for row in rows {
                let column = row
                    .get::<String>(1)?
                    .ok_or(pgrx::spi::SpiError::NoTupleTable)?;
                columns.push(column);
            }
            Ok(columns)
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;
        let quoted_cols = columns
            .iter()
            .map(|c| quote_identifier(c))
            .collect::<Vec<_>>();
        let old_cols = quoted_cols
            .iter()
            .map(|c| format!("old.{c}"))
            .collect::<Vec<_>>();
        let new_cols = quoted_cols
            .iter()
            .map(|c| format!("new.{c}"))
            .collect::<Vec<_>>();
        let old_cols = old_cols.join(", ");
        let new_cols = new_cols.join(", ");
        let changed = columns
            .iter()
            .map(|c| {
                let q = quote_identifier(c);
                crate::refresh::codegen::observable_change_sql(
                    &format!("old.{q}"),
                    &format!("new.{q}"),
                )
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        let changed = if changed.is_empty() {
            "FALSE"
        } else {
            &changed
        };
        let live_row_id_match =
            crate::refresh::codegen::build_row_id_match("old.__pgt_row_id", "new.__pgt_row_id");
        let shadow_row_id_match =
            crate::refresh::codegen::build_row_id_match("new.__pgt_row_id", "old.__pgt_row_id");

        set_shadow_build_statement_timeout(ctx, "Phase 3.5 staging")?;
        let unique_row_ids =
            shadow_diff_has_unique_row_ids(ctx.live_relid, ctx.shadow_relid, &q_live, &q_shadow)?;
        let max_diff_rows = crate::config::pg_trickle_shadow_max_diff_rows();
        let diff_probe_limit = max_diff_rows.saturating_add(1);

        Spi::run(&format!(
            "CREATE TABLE {q_schema}.{q_diff} AS \
             SELECT 'I'::character(1) AS action, __pgt_row_id, {} \
               FROM {q_live} WITH NO DATA",
            quoted_cols.join(", ")
        ))
        .map_err(|e| PgTrickleError::SpiError(format!("create shadow diff table: {e}")))?;
        // nosemgrep: rust.spi.run.dynamic-format — both names are internal and quote_identifier-escaped.
        Spi::run(&format!(
            "REVOKE ALL ON TABLE {q_schema}.{q_diff} FROM PUBLIC"
        ))
        .map_err(|e| PgTrickleError::SpiError(format!("secure shadow diff table: {e}")))?;

        let insert_sql = build_shadow_diff_insert_sql(
            &q_schema,
            &q_diff,
            &q_live,
            &q_shadow,
            &quoted_cols,
            &old_cols,
            &new_cols,
            changed,
            live_row_id_match,
            shadow_row_id_match,
            unique_row_ids,
            diff_probe_limit,
        );
        set_shadow_build_statement_timeout(ctx, "Phase 3.5 staging")?;
        crate::refresh::shadow_test_barrier(ctx.pgt_id, &ctx.pgt_name, "shadow_diff_insert");
        Spi::run(&insert_sql)
            .map_err(|e| PgTrickleError::SpiError(format!("stage shadow downstream diff: {e}")))?;

        set_shadow_build_statement_timeout(ctx, "Phase 3.5 staging")?;
        // nosemgrep: rust.spi.query.dynamic-format — both names are internal and quote_identifier-escaped.
        let diff_rows = Spi::get_one::<i64>(&format!("SELECT count(*) FROM {q_schema}.{q_diff}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(0);
        if diff_rows > max_diff_rows {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_DIFF_TOO_LARGE".into(),
                detail: format!(
                    "Phase 3.5 diff has at least {diff_rows} row images, above pg_trickle.shadow_max_diff_rows ({max_diff_rows})"
                ),
            });
        }

        let diff_relid = Spi::get_one_with_args::<pg_sys::Oid>(
            "SELECT pg_catalog.to_regclass($1)::oid",
            &[format!("{change_schema}.{diff_name}").as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("shadow diff relation OID missing".into()))?;
        let stage_ms = start.elapsed().as_millis() as i64;
        // The worker may need to retire this committed stage after a later
        // command rolls back. A DROP and OID reuse loses this generation tag.
        // nosemgrep: rust.spi.run.dynamic-format — quoted identifiers, numeric IDs only.
        Spi::run(&format!(
            "COMMENT ON TABLE {q_schema}.{q_diff} IS 'pg_trickle:diff:{}:{}:{}'",
            ctx.build_id,
            ctx.generation,
            diff_relid.to_u32()
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let registered = Spi::get_one_with_args::<bool>(
            "WITH registered AS (UPDATE pgtrickle.pgt_shadow_builds
                SET diff_relid = $1, diff_table_name = $2,
                    frozen_downstreams = $3, diff_from_frontier = $4::jsonb,
                    diff_to_frontier = $5::jsonb, diff_stage_ms = $6,
                    updated_at = now()
              WHERE build_id = $7 AND generation = $8 AND state = 'STAGING_DIFF' RETURNING 1)
              SELECT EXISTS (SELECT FROM registered)",
            &[
                diff_relid.into(),
                diff_name.as_str().into(),
                downstreams.clone().into(),
                from_json.as_str().into(),
                to_json.as_str().into(),
                stage_ms.into(),
                ctx.build_id.into(),
                ctx.generation.into(),
            ],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if registered != Some(true) {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_CANCELLED".into(),
                detail: "shadow build cancelled while registering staged diff".into(),
            });
        }
        Ok::<_, PgTrickleError>(downstreams)
    }));

    let downstreams = staged?;
    if downstreams.is_empty() {
        return shadow_transaction(AssertUnwindSafe(|| {
            if !transition_shadow_build_state(
                ctx.build_id,
                ctx.generation,
                ShadowBuildState::StagingDiff,
                ShadowBuildState::Cutover,
                None,
                None,
            )? {
                return Err(PgTrickleError::ShadowBuildAborted {
                    code: "SHADOW_CANCELLED".into(),
                    detail: "shadow build cancelled after downstreams were removed".into(),
                });
            }
            Ok(())
        }));
    }

    shadow_transaction(AssertUnwindSafe(|| {
        crate::refresh::shadow_test_barrier(ctx.pgt_id, &ctx.pgt_name, "shadow_staging_diff");
        if !transition_shadow_build_state(
            ctx.build_id,
            ctx.generation,
            ShadowBuildState::StagingDiff,
            ShadowBuildState::Cutover,
            None,
            None,
        )? {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_CANCELLED".into(),
                detail: "shadow build cancelled after Phase 3.5 diff staging".into(),
            });
        }
        Ok(())
    }))
}

fn set_shadow_build_statement_timeout(
    ctx: &ShadowBuildContext,
    phase: &str,
) -> Result<(), PgTrickleError> {
    let max_duration_ms =
        i64::from(crate::config::pg_trickle_shadow_max_build_duration_s()).saturating_mul(1_000);
    if max_duration_ms <= 0 {
        return Ok(());
    }
    let elapsed_ms = i64::try_from(ctx.started_at.elapsed().as_millis()).unwrap_or(i64::MAX);
    let remaining_ms = max_duration_ms.saturating_sub(elapsed_ms);
    if remaining_ms <= 0 {
        return Err(shadow_build_timeout_error(
            phase,
            format!(
                "elapsed {elapsed_ms} ms reached shadow_max_build_duration_s ({} s)",
                max_duration_ms / 1_000
            ),
        ));
    }
    let timeout = format!("{remaining_ms}ms");
    Spi::run_with_args(
        "SELECT pg_catalog.set_config('statement_timeout', $1, true)",
        &[timeout.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

fn shadow_build_timeout_error(phase: &str, detail: String) -> PgTrickleError {
    PgTrickleError::ShadowBuildAborted {
        code: "SHADOW_BUILD_TIMEOUT".to_string(),
        detail: format!("{phase} exceeded shadow_max_build_duration_s: {detail}"),
    }
}

fn shadow_diff_has_unique_row_ids(
    live_relid: pg_sys::Oid,
    shadow_relid: pg_sys::Oid,
    q_live: &str,
    q_shadow: &str,
) -> Result<bool, PgTrickleError> {
    let safe_ctid_lookup = Spi::get_one_with_args::<bool>(
        "SELECT count(*) = 2
           FROM pg_catalog.pg_class c
          WHERE c.oid = ANY (ARRAY[$1::oid, $2::oid])
            AND c.relkind = 'r'
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_inherits i
                 WHERE i.inhparent = c.oid OR i.inhrelid = c.oid
            )
            AND EXISTS (
                SELECT 1 FROM pg_catalog.pg_attribute a
                 WHERE a.attrelid = c.oid AND a.attname = '__pgt_row_id'
                   AND a.atttypid = 'pg_catalog.bytea'::regtype AND a.attnotnull
            )",
        &[live_relid.into(), shadow_relid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !safe_ctid_lookup {
        return Ok(false);
    }

    let unique_index = Spi::get_one_with_args::<bool>(
        "SELECT count(DISTINCT i.indrelid) = 2
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_attribute a
             ON a.attrelid = i.indrelid AND a.attname = '__pgt_row_id'
           JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
           JOIN pg_catalog.pg_am am ON am.oid = ix.relam
           JOIN pg_catalog.pg_opclass opc ON opc.oid = i.indclass[0]
           JOIN pg_catalog.pg_namespace opn ON opn.oid = opc.opcnamespace
          WHERE i.indrelid = ANY (ARRAY[$1::oid, $2::oid])
            AND i.indisunique AND i.indisvalid AND i.indisready AND i.indimmediate
            AND i.indpred IS NULL AND i.indexprs IS NULL
            AND i.indnkeyatts = 1 AND i.indkey[0] = a.attnum AND a.attnotnull
            AND am.amname = 'btree' AND opn.nspname = 'pg_catalog'
            AND opc.opcname = 'bytea_ops' AND opc.opcintype = 'pg_catalog.bytea'::regtype
            AND opc.opcdefault",
        &[live_relid.into(), shadow_relid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if unique_index {
        return Ok(true);
    }

    let probe_index = Spi::get_one_with_args::<bool>(
        "SELECT count(DISTINCT i.indrelid) = 2
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
           JOIN pg_catalog.pg_am am ON am.oid = ix.relam
           JOIN pg_catalog.pg_opclass opc ON opc.oid = i.indclass[0]
           JOIN pg_catalog.pg_namespace opn ON opn.oid = opc.opcnamespace
          WHERE i.indrelid = ANY (ARRAY[$1::oid, $2::oid])
            AND i.indisvalid AND i.indisready AND i.indpred IS NULL
            AND i.indnkeyatts = 1 AND i.indkey[0] = 0
            AND am.amname = 'btree' AND opn.nspname = 'pg_catalog'
            AND opc.opcintype = 'pg_catalog.bytea'::regtype AND opc.opcdefault
            AND pg_catalog.pg_get_indexdef(i.indexrelid, 1, false)
                = 'pgtrickle.row_probe_v1(__pgt_row_id)'",
        &[live_relid.into(), shadow_relid.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !probe_index {
        return Ok(false);
    }

    // Equal row IDs must have equal probes, so a duplicate-free probe index proves unique IDs.
    // nosemgrep: rust.spi.query.dynamic-format — q_live and q_shadow use quote_identifier-escaped catalog names.
    let has_duplicate_probe = Spi::get_one::<bool>(&format!(
        "SELECT EXISTS (
             SELECT 1 FROM {q_live}
              GROUP BY pgtrickle.row_probe_v1(__pgt_row_id)
             HAVING count(*) > 1
             LIMIT 1
         ) OR EXISTS (
             SELECT 1 FROM {q_shadow}
              GROUP BY pgtrickle.row_probe_v1(__pgt_row_id)
             HAVING count(*) > 1
             LIMIT 1
         )"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true);
    Ok(!has_duplicate_probe)
}

#[allow(clippy::too_many_arguments)]
fn build_shadow_diff_insert_sql(
    q_schema: &str,
    q_diff: &str,
    q_live: &str,
    q_shadow: &str,
    quoted_cols: &[String],
    old_cols: &str,
    new_cols: &str,
    changed: &str,
    live_row_id_match: String,
    shadow_row_id_match: String,
    unique_row_ids: bool,
    diff_probe_limit: i64,
) -> String {
    let columns = quoted_cols.join(", ");
    let signed_columns = quoted_cols
        .iter()
        .map(|column| format!("signed.{column}"))
        .collect::<Vec<_>>()
        .join(", ");
    let output_columns = format!("action, __pgt_row_id, {columns}");
    let changes = if unique_row_ids {
        format!(
            "WITH pairs AS (
                 SELECT old.__pgt_row_id AS old_row_id, old.ctid AS old_tid,
                        new.__pgt_row_id AS new_row_id, new.ctid AS new_tid
                   FROM (SELECT __pgt_row_id, ctid FROM {q_live}) old
                   FULL JOIN (SELECT __pgt_row_id, ctid FROM {q_shadow}) new
                     ON {live_row_id_match}
             ), changes AS (
                 SELECT signed.action, signed.__pgt_row_id, {signed_columns}
                   FROM pairs
                   LEFT JOIN {q_live} old ON old.ctid = pairs.old_tid
                   LEFT JOIN {q_shadow} new ON new.ctid = pairs.new_tid
                   CROSS JOIN LATERAL (
                       SELECT 'D'::character(1) AS action, pairs.old_row_id AS __pgt_row_id, {old_cols}
                        WHERE pairs.old_tid IS NOT NULL
                          AND (pairs.new_tid IS NULL OR ({changed}))
                       UNION ALL
                       SELECT 'I'::character(1) AS action, pairs.new_row_id AS __pgt_row_id, {new_cols}
                        WHERE pairs.new_tid IS NOT NULL
                          AND (pairs.old_tid IS NULL OR ({changed}))
                   ) signed
             )"
        )
    } else {
        format!(
            "WITH old_rows AS (
                 SELECT old.*, row_number() OVER (PARTITION BY old.__pgt_row_id ORDER BY old.tableoid, old.ctid) AS __pgt_occurrence
                   FROM {q_live} old
             ), new_rows AS (
                 SELECT new.*, row_number() OVER (PARTITION BY new.__pgt_row_id ORDER BY new.tableoid, new.ctid) AS __pgt_occurrence
                   FROM {q_shadow} new
             ), changes AS (
                 SELECT 'D'::character(1) AS action, old.__pgt_row_id, {old_cols}
                   FROM old_rows old LEFT JOIN new_rows new
                     ON {live_row_id_match} AND old.__pgt_occurrence = new.__pgt_occurrence
                  WHERE new.__pgt_occurrence IS NULL OR ({changed})
                 UNION ALL
                 SELECT 'I'::character(1) AS action, new.__pgt_row_id, {new_cols}
                   FROM new_rows new LEFT JOIN old_rows old
                     ON {shadow_row_id_match} AND new.__pgt_occurrence = old.__pgt_occurrence
                  WHERE old.__pgt_occurrence IS NULL OR ({changed})
             )"
        )
    };
    format!(
        "{changes}
         INSERT INTO {q_schema}.{q_diff} ({output_columns})
         SELECT {output_columns} FROM changes LIMIT {diff_probe_limit}"
    )
}

/// Execute Phase 4 (`CUTOVER`) with bounded `NOWAIT`/short-wait `ACCESS EXCLUSIVE`
/// retries capped by `shadow_cutover_deadline_ms`, followed by Phase 6 deferred
/// post-commit retirement (`RETIRED_PENDING_DROP`).
pub(crate) fn execute_shadow_cutover_and_retire(
    ctx: &mut ShadowBuildContext,
    tick_watermark: Option<&str>,
) -> Result<(), PgTrickleError> {
    let lock_wait_ms = crate::config::pg_trickle_shadow_cutover_lock_wait_ms();
    let deadline_ms =
        u64::try_from(crate::config::pg_trickle_shadow_cutover_deadline_ms()).unwrap_or(10_000);
    let queue_start = Instant::now();
    let deadline = queue_start + Duration::from_millis(deadline_ms);
    let retired_table_name = format!("__pgt_retired_{}_{}", ctx.pgt_id, ctx.generation);

    loop {
        if Instant::now() >= deadline {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_CUTOVER_TIMEOUT".to_string(),
                detail: "shadow cutover exceeded shadow_cutover_deadline_ms".to_string(),
            });
        }

        let attempt = std::panic::catch_unwind(AssertUnwindSafe(|| {
            shadow_transaction(AssertUnwindSafe(|| {
                set_shadow_build_statement_timeout(ctx, "Phase 4 cutover")?;
                execute_single_cutover_attempt(
                    ctx,
                    &retired_table_name,
                    lock_wait_ms,
                    queue_start,
                    tick_watermark,
                )
            }))
        }));

        match attempt {
            Ok(Ok(timing)) => {
                let commit = timing.before_commit.elapsed();
                pgrx::log!(
                    "pg_trickle: shadow cutover build_id={} publication_us={} live_acquire_us={} hold_before_commit_us={} rename_swap_us={} catalog_publish_us={} commit_us={} phase_us={}",
                    ctx.build_id,
                    timing.publication.as_micros(),
                    timing.live_acquire.as_micros(),
                    timing.hold.as_micros(),
                    timing.rename_swap.as_micros(),
                    timing.catalog_publish.as_micros(),
                    commit.as_micros(),
                    queue_start.elapsed().as_micros()
                );
                let commit_total_ms = commit.as_millis() as i64;
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    let _ = Spi::run_with_args(
                        "UPDATE pgtrickle.pgt_shadow_builds
                            SET cutover_commit_ms = $1,
                                updated_at = now()
                          WHERE build_id = $2 AND generation = $3",
                        &[
                            commit_total_ms.into(),
                            ctx.build_id.into(),
                            ctx.generation.into(),
                        ],
                    );
                }));
                break;
            }
            Ok(Err(e)) => {
                let detail = e.to_string();
                if is_retryable_lock_or_deadlock(None, &detail) {
                    if Instant::now() < deadline {
                        let jitter = ((ctx.build_id as u64).wrapping_mul(11) % 15) + 10;
                        std::thread::sleep(Duration::from_millis(jitter));
                        continue;
                    }
                    return Err(PgTrickleError::ShadowBuildAborted {
                        code: "SHADOW_CUTOVER_TIMEOUT".to_string(),
                        detail,
                    });
                }
                return Err(e);
            }
            Err(payload) => {
                abort_current_transaction_cleanly();
                let (msg, sqlstate) = extract_panic_error(&payload);
                if is_shadow_build_statement_timeout(
                    sqlstate.as_deref(),
                    &msg,
                    ctx.started_at.elapsed(),
                    crate::config::pg_trickle_shadow_max_build_duration_s(),
                ) {
                    return Err(shadow_build_timeout_error("Phase 4 cutover", msg));
                }
                if is_retryable_lock_or_deadlock(sqlstate.as_deref(), &msg)
                    && Instant::now() < deadline
                {
                    let jitter = ((ctx.build_id as u64).wrapping_mul(11) % 15) + 10;
                    std::thread::sleep(Duration::from_millis(jitter));
                    continue;
                }
                let code = if is_retryable_lock_or_deadlock(sqlstate.as_deref(), &msg) {
                    "SHADOW_CUTOVER_TIMEOUT"
                } else {
                    "SHADOW_CUTOVER_FAILED"
                };
                return Err(PgTrickleError::ShadowBuildAborted {
                    code: code.to_string(),
                    detail: msg,
                });
            }
        }
    }

    // Cutover has committed! Phase 6: deferred post-commit retirement.
    if crate::config::pg_trickle_test_chaos_for_table() == ctx.pgt_name {
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            crate::refresh::shadow_test_barrier(
                ctx.pgt_id,
                &ctx.pgt_name,
                "shadow_retired_pending_drop",
            );
        }));
    }

    let drop_res = shadow_transaction(AssertUnwindSafe(|| -> Result<(), PgTrickleError> {
        let drop_outcome = verify_and_drop_private_relation(
            &ctx.pgt_schema,
            &retired_table_name,
            ctx.live_relid,
            true,
        )?;
        if matches!(
            drop_outcome,
            DropPrivateResult::Dropped | DropPrivateResult::AlreadyGone
        ) {
            if !transition_shadow_build_state(
                ctx.build_id,
                ctx.generation,
                ShadowBuildState::RetiredPendingDrop,
                ShadowBuildState::Completed,
                None,
                None,
            )? {
                return Err(PgTrickleError::InternalError(format!(
                    "retirement CAS failed for build_id={}",
                    ctx.build_id
                )));
            }
            if let Some(updated_st) = StreamTableMeta::get_by_id(ctx.pgt_id)? {
                crate::refresh::merge::post_full_refresh_cleanup(&updated_st);
            }
        }
        Ok(())
    }));

    if let Err(e) = drop_res {
        pgrx::warning!(
            "pg_trickle: Phase 6 retirement drop deferred to reaper for build_id={}: {}",
            ctx.build_id,
            e
        );
    }

    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let _ = release_shadow_build_owner_lock(ctx.owner_lock_key);
    }));

    Ok(())
}

struct CutoverTiming {
    publication: Duration,
    live_acquire: Duration,
    hold: Duration,
    rename_swap: Duration,
    catalog_publish: Duration,
    before_commit: Instant,
}

fn execute_single_cutover_attempt(
    ctx: &mut ShadowBuildContext,
    retired_table_name: &str,
    lock_wait_ms: i32,
    queue_start: Instant,
    tick_watermark: Option<&str>,
) -> Result<CutoverTiming, PgTrickleError> {
    let mut publication = Duration::ZERO;
    // Lock the topology in pgt_id order. Dependency writers take FOR SHARE on
    // the source row before changing an edge, so this freezes the edge set.
    let mut current_downstreams =
        crate::catalog::StDependency::get_downstream_pgt_ids(ctx.live_relid)?;
    current_downstreams.sort_unstable();
    current_downstreams.dedup();
    let mut topology_ids = current_downstreams.clone();
    topology_ids.push(ctx.pgt_id);
    topology_ids.sort_unstable();
    topology_ids.dedup();
    for pgt_id in &topology_ids {
        Spi::run_with_args(
            "SELECT pg_catalog.pg_advisory_xact_lock($1)",
            &[(*pgt_id).into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    let mut locked_self = false;
    for pgt_id in &topology_ids {
        let exists = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1 FOR UPDATE",
                None,
                &[(*pgt_id).into()],
            )?;
            Ok(rows.next().is_some())
        })
        .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;
        if *pgt_id == ctx.pgt_id {
            locked_self = exists;
        } else if !exists {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_TOPOLOGY_DRIFT".into(),
                detail: format!("downstream pgt_id={pgt_id} disappeared before cutover"),
            });
        }
    }
    let mut locked_downstreams =
        crate::catalog::StDependency::get_downstream_pgt_ids(ctx.live_relid)?;
    locked_downstreams.sort_unstable();
    locked_downstreams.dedup();
    if locked_downstreams != current_downstreams {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_TOPOLOGY_DRIFT".into(),
            detail: format!(
                "downstream topology changed while acquiring cutover locks (before={current_downstreams:?}, after={locked_downstreams:?})"
            ),
        });
    }
    current_downstreams = locked_downstreams;
    if !locked_self {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_ST_DROPPED".to_string(),
            detail: format!(
                "stream table pgt_id={} disappeared before cutover",
                ctx.pgt_id
            ),
        });
    }

    let build_state = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id = $1 AND generation = $2 FOR UPDATE",
            None,
            &[ctx.build_id.into(), ctx.generation.into()],
        )?;
        if let Some(r) = rows.next() {
            r.get::<String>(1)
        } else {
            Ok(None)
        }
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;
    if build_state.as_deref() != Some("CUTOVER") {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_CANCELLED".to_string(),
            detail: format!("shadow build state is {:?} at cutover", build_state),
        });
    }

    let st = StreamTableMeta::get_by_id(ctx.pgt_id)?.ok_or_else(|| {
        PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_ST_DROPPED".to_string(),
            detail: format!("stream table pgt_id={} disappeared", ctx.pgt_id),
        }
    })?;
    let in_shadow = Spi::get_one_with_args::<bool>(
        "SELECT in_shadow_build FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[ctx.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if !in_shadow || st.contract_generation != ctx.start_contract_gen || st.needs_reinit {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_CONTRACT_DRIFT".to_string(),
            detail: format!(
                "pre-cutover contract drifted (in_shadow={in_shadow}, gen={} vs {}, needs_reinit={})",
                st.contract_generation, ctx.start_contract_gen, st.needs_reinit
            ),
        });
    }

    // Non-stream consumers remain unsupported by the staged-diff protocol.
    let has_non_st_consumers = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_output_delta_consumers
                  WHERE pgt_id = $1 AND state <> 'DROPPED'
             ) OR EXISTS (
                 SELECT 1 FROM pgtrickle.pgt_distance_subscriptions
                  WHERE pgt_id = $1
             )",
        &[ctx.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true)
        || crate::api::outbox::get_outbox_table_name(ctx.pgt_id)?.is_some();
    let frozen_downstreams = Spi::get_one_with_args::<Vec<i64>>(
        "SELECT frozen_downstreams FROM pgtrickle.pgt_shadow_builds \
         WHERE build_id = $1 AND generation = $2",
        &[ctx.build_id.into(), ctx.generation.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or_default();
    if has_non_st_consumers || current_downstreams != frozen_downstreams {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_TOPOLOGY_DRIFT".to_string(),
            detail: format!(
                "downstream topology changed before cutover (frozen={frozen_downstreams:?}, current={current_downstreams:?})"
            ),
        });
    }

    let diff_from_json = Spi::get_one_with_args::<String>(
        "SELECT diff_from_frontier::text FROM pgtrickle.pgt_shadow_builds \
         WHERE build_id = $1 AND generation = $2",
        &[ctx.build_id.into(), ctx.generation.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let diff_to_json = Spi::get_one_with_args::<String>(
        "SELECT diff_to_frontier::text FROM pgtrickle.pgt_shadow_builds \
         WHERE build_id = $1 AND generation = $2",
        &[ctx.build_id.into(), ctx.generation.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    if !frozen_downstreams.is_empty() {
        let live_frontier =
            st.frontier
                .as_ref()
                .ok_or_else(|| PgTrickleError::ShadowBuildAborted {
                    code: "SHADOW_FRONTIER_MISMATCH".into(),
                    detail: "live frontier is missing at cutover".into(),
                })?;
        let live_json = live_frontier.to_json().map_err(|e| {
            PgTrickleError::InternalError(format!("serialize live cutover frontier: {e}"))
        })?;
        if !same_frontier_json(diff_from_json.as_deref(), &live_json) {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_FRONTIER_MISMATCH".into(),
                detail: "live frontier advanced after Phase 3.5 diff staging".into(),
            });
        }
        let shadow_json = ctx.shadow_frontier.to_json().map_err(|e| {
            PgTrickleError::InternalError(format!("serialize shadow cutover frontier: {e}"))
        })?;
        if !same_frontier_json(diff_to_json.as_deref(), &shadow_json) {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_FRONTIER_MISMATCH".into(),
                detail: "shadow frontier changed after Phase 3.5 diff staging".into(),
            });
        }
    }
    if let Err(e) = check_storage_replacement_allowed_readonly(&st) {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_STORAGE_DRIFT".to_string(),
            detail: e.to_string(),
        });
    }

    // Re-verify immutable pg_inherits contract for frozen sources.
    let source_oids_i64: Vec<i64> = ctx
        .frozen_sources
        .iter()
        .map(|s| i64::from(s.source_oid))
        .collect();
    let has_inherits = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_inherits
              WHERE inhparent::bigint = ANY($1)
                 OR inhrelid::bigint = ANY($1)
         )",
        &[source_oids_i64.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(true);
    if has_inherits {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_SOURCE_TOPOLOGY_CHANGED".to_string(),
            detail: "source inheritance edge detected at cutover".to_string(),
        });
    }

    // Publish the Phase 3.5 diff before taking ACCESS EXCLUSIVE on live. The
    // fresh WAL boundary makes it visible to downstreams that refreshed while
    // the diff was staged.
    let change_schema = crate::config::pg_trickle_change_buffer_schema();
    let diff_name = Spi::get_one_with_args::<String>(
        "SELECT diff_table_name FROM pgtrickle.pgt_shadow_builds \
         WHERE build_id = $1 AND generation = $2",
        &[ctx.build_id.into(), ctx.generation.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let diff_relid = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT diff_relid FROM pgtrickle.pgt_shadow_builds \
         WHERE build_id = $1 AND generation = $2",
        &[ctx.build_id.into(), ctx.generation.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    if !frozen_downstreams.is_empty() {
        let (Some(diff_name), Some(diff_relid)) = (diff_name.as_deref(), diff_relid) else {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_DIFF_MISSING".into(),
                detail: "staged downstream diff is missing at cutover".into(),
            });
        };
        let q_change_schema = quote_identifier(&change_schema);
        let q_diff = quote_identifier(diff_name);
        let actual_diff_relid = Spi::get_one_with_args::<pg_sys::Oid>(
            "SELECT pg_catalog.to_regclass($1)::oid",
            &[format!("{change_schema}.{diff_name}").as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if actual_diff_relid != Some(diff_relid) {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_DIFF_MISSING".into(),
                detail: "staged downstream diff relation OID changed before cutover".into(),
            });
        }

        crate::cdc::set_sync_commit_for_buffer(&format!("changes_pgt_{}", ctx.pgt_id))?;
        crate::cdc::validate_st_change_buffer(ctx.pgt_id, &change_schema)?;
        let q_buffer = format!(
            "{}.{}",
            q_change_schema,
            quote_identifier(&format!("changes_pgt_{}", ctx.pgt_id))
        );
        // nosemgrep: rust.spi.run.dynamic-format — q_buffer is built from catalog names escaped with quote_identifier.
        Spi::run(&format!("LOCK TABLE {q_buffer} IN ROW EXCLUSIVE MODE"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let columns = Spi::connect(|client| {
            let rows = client.select(
                "SELECT a.attname::text FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped \
                   AND NOT pg_catalog.starts_with(a.attname::text, '__pgt_') \
                 ORDER BY a.attnum",
                None,
                &[ctx.live_relid.into()],
            )?;
            let mut columns = Vec::with_capacity(rows.len());
            for row in rows {
                let column = row
                    .get::<String>(1)?
                    .ok_or(pgrx::spi::SpiError::NoTupleTable)?;
                columns.push(column);
            }
            Ok::<_, pgrx::spi::SpiError>(columns)
        })
        .map_err(|e: pgrx::spi::SpiError| PgTrickleError::SpiError(e.to_string()))?;
        let cols = columns
            .iter()
            .map(|column| quote_identifier(column))
            .collect::<Vec<_>>();
        let cols = if cols.is_empty() {
            String::new()
        } else {
            format!(", {}", cols.join(", "))
        };
        let staged_cols = if columns.is_empty() {
            String::new()
        } else {
            format!(
                ", {}",
                columns
                    .iter()
                    .map(|c| format!("d.{}", quote_identifier(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let copy_start = Instant::now();
        set_shadow_build_statement_timeout(ctx, "Phase 4 cutover")?;
        // nosemgrep: rust.spi.run.dynamic-format — every interpolated relation and column name is quote_identifier-escaped or catalog-generated.
        Spi::run(&format!(
            "WITH published AS MATERIALIZED ( \
                     SELECT pg_catalog.pg_current_wal_insert_lsn() AS l_pub \
                 ) \
                 INSERT INTO {q_buffer} \
                 (lsn, action, source_xid, source_commit_at, __pgt_row_id{cols}) \
                 SELECT published.l_pub, d.action, NULL::xid, \
                    pg_catalog.clock_timestamp(), d.__pgt_row_id{staged_cols} \
                   FROM {q_change_schema}.{q_diff} d CROSS JOIN published"
        ))
        .map_err(|e| {
            PgTrickleError::SpiError(format!("publish shadow diff to downstream buffer: {e}"))
        })?;
        publication = copy_start.elapsed();

        crate::refresh::shadow_lifecycle::verify_and_drop_private_relation(
            &change_schema,
            diff_name,
            diff_relid,
            false,
        )?;
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_shadow_builds SET diff_relid = NULL, diff_table_name = NULL \
              WHERE build_id = $1 AND generation = $2",
            &[ctx.build_id.into(), ctx.generation.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    let q_schema = quote_identifier(&ctx.pgt_schema);
    let q_live = quote_identifier(&ctx.pgt_name);
    let q_shadow = quote_identifier(&ctx.shadow_table_name);
    let qualified_live = format!("{q_schema}.{q_live}");
    let qualified_shadow = format!("{q_schema}.{q_shadow}");

    // Level 6: Bounded ACCESS EXCLUSIVE lock on live, then shadow.
    if lock_wait_ms > 0 {
        // nosemgrep: rust.spi.run.dynamic-format — lock_wait_ms is clamped integer milliseconds.
        Spi::run(&format!("SET LOCAL lock_timeout = '{lock_wait_ms}ms'"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    let nowait = if lock_wait_ms == 0 { " NOWAIT" } else { "" };
    let live_request = Instant::now();
    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "LOCK TABLE {qualified_live} IN ACCESS EXCLUSIVE MODE{nowait}"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let hold_start = Instant::now();
    let live_acquire = hold_start.duration_since(live_request);
    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "LOCK TABLE {qualified_shadow} IN ACCESS EXCLUSIVE MODE{nowait}"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    if lock_wait_ms > 0 {
        Spi::run("SET LOCAL lock_timeout = '0'")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    let cutover_queue_ms = hold_start.duration_since(queue_start).as_millis() as i64;

    crate::refresh::shadow_test_barrier(st.pgt_id, &st.pgt_name, "shadow_in_cutover_lock");

    // Verify OIDs match expected live & shadow relations.
    let actual_live_oid = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.format('%I.%I', $1::text, $2::text)::regclass::oid",
        &[ctx.pgt_schema.as_str().into(), ctx.pgt_name.as_str().into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let actual_shadow_oid = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.format('%I.%I', $1::text, $2::text)::regclass::oid",
        &[
            ctx.pgt_schema.as_str().into(),
            ctx.shadow_table_name.as_str().into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    if actual_live_oid != Some(ctx.live_relid) || actual_shadow_oid != Some(ctx.shadow_relid) {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_STORAGE_DRIFT".to_string(),
            detail: "live or shadow relation OID changed before cutover".to_string(),
        });
    }

    // Recompute BOTH storage_fingerprint (live) and shadow_fingerprint (shadow)
    // under ACCESS EXCLUSIVE; abort fail-closed on ANY drift.
    let live_fp = compute_storage_fingerprint(ctx.live_relid)?;
    if live_fp != ctx.storage_fingerprint {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_STORAGE_DRIFT".to_string(),
            detail: "live storage_fingerprint drifted between Phase 0 and Phase 4 cutover"
                .to_string(),
        });
    }
    let shadow_fp = compute_storage_fingerprint(ctx.shadow_relid)?;
    if shadow_fp != ctx.shadow_fingerprint {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_FINGERPRINT_MISMATCH".to_string(),
            detail: "shadow_fingerprint drifted between Phase 2b and Phase 4 cutover".to_string(),
        });
    }
    if let Err(e) = check_storage_authorization_is_replaceable(&st) {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_STORAGE_DRIFT".to_string(),
            detail: e.to_string(),
        });
    }

    // Verify retired_table_name does not already exist.
    let retired_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
         )",
        &[ctx.pgt_schema.as_str().into(), retired_table_name.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(false);
    if retired_exists {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_RETIRED_COLLISION".to_string(),
            detail: format!(
                "retired relation {}.{} already exists",
                ctx.pgt_schema, retired_table_name
            ),
        });
    }

    // Metadata-only ownership transfer & rename swap.
    let owner_name = crate::refresh::stream_owner_name(&st)?;
    let q_owner = quote_identifier(&owner_name);
    let current_user = Spi::get_one::<String>("SELECT current_user::text")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .unwrap_or_default();
    let rename_swap_start = Instant::now();
    if owner_name != current_user {
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "ALTER TABLE {qualified_shadow} OWNER TO {q_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        crate::api::transfer_guard_owner(ctx.shadow_relid, &q_schema, &q_owner)?;
    }

    // Rename live indexes -> retired names, live -> __pgt_retired_*, shadow -> live, shadow indexes -> live names.
    let live_rid_idx = format!("{}_row_id_idx", ctx.pgt_name);
    let ret_rid_idx = format!("__pgt_ret_idx_{}_{}_rid", ctx.pgt_id, ctx.generation);
    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "ALTER INDEX {q_schema}.{} RENAME TO {}",
        quote_identifier(&live_rid_idx),
        quote_identifier(&ret_rid_idx)
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    for (ord, idx) in ctx.cloned_user_indexes.iter().enumerate() {
        let ret_idx = format!("__pgt_ret_idx_{}_{}_{}", ctx.pgt_id, ctx.generation, ord);
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "ALTER INDEX {q_schema}.{} RENAME TO {}",
            quote_identifier(&idx.live_index_name),
            quote_identifier(&ret_idx)
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "ALTER TABLE {qualified_live} RENAME TO {}",
        quote_identifier(retired_table_name)
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "ALTER TABLE {qualified_shadow} RENAME TO {q_live}"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let shadow_rid_idx = format!("{}_row_id_idx", ctx.shadow_table_name);
    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "ALTER INDEX {q_schema}.{} RENAME TO {}",
        quote_identifier(&shadow_rid_idx),
        quote_identifier(&live_rid_idx)
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    for (ord, idx) in ctx.cloned_user_indexes.iter().enumerate() {
        let shadow_idx = format!("__pgt_si_{}_{}_{}", ctx.pgt_id, ctx.generation, ord);
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "ALTER INDEX {q_schema}.{} RENAME TO {}",
            quote_identifier(&shadow_idx),
            quote_identifier(&idx.live_index_name)
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }
    let rename_swap = rename_swap_start.elapsed();

    // Update pgt_stream_tables (keeping _bump_contract_generation() intact).
    let catalog_publish_start = Instant::now();
    let frontier_json = ctx
        .shadow_frontier
        .to_json()
        .map_err(|e| PgTrickleError::InternalError(format!("serialize cutover frontier: {e}")))?;
    let total_full_ms = ctx.started_at.elapsed().as_secs_f64() * 1000.0;

    let published = Spi::get_one_with_args::<bool>(
        "WITH published AS (UPDATE pgtrickle.pgt_stream_tables
            SET pgt_relid = $1,
                frontier = $2::jsonb,
                is_populated = TRUE,
                in_shadow_build = FALSE,
                shadow_table_name = NULL,
                data_timestamp = now(),
                last_refresh_at = now(),
                effective_refresh_mode = 'FULL',
                last_full_ms = $3,
                refresh_reason = $4,
                refresh_reason_detail = $5,
                updated_at = now()
          WHERE pgt_id = $6 RETURNING 1)
         SELECT EXISTS (SELECT FROM published)",
        &[
            ctx.shadow_relid.into(),
            frontier_json.as_str().into(),
            total_full_ms.into(),
            ctx.full_reason.code.as_str().into(),
            ctx.full_reason.detail.as_str().into(),
            ctx.pgt_id.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    if published != Some(true) {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_TOPOLOGY_DRIFT".into(),
            detail: "stream table storage update did not publish".into(),
        });
    }

    if !frozen_downstreams.is_empty() {
        let updated = Spi::connect_mut(|client| {
            let rows = client.update(
                "UPDATE pgtrickle.pgt_dependencies \
                    SET source_relid = $1 \
                  WHERE source_relid = $2 AND source_type = 'STREAM_TABLE' \
                    AND pgt_id = ANY($3)",
                None,
                &[
                    ctx.shadow_relid.into(),
                    ctx.live_relid.into(),
                    frozen_downstreams.clone().into(),
                ],
            )?;
            Ok::<usize, pgrx::spi::Error>(rows.len())
        })
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if updated != frozen_downstreams.len() {
            return Err(PgTrickleError::ShadowBuildAborted {
                code: "SHADOW_TOPOLOGY_DRIFT".into(),
                detail: format!(
                    "migrated {updated} dependency edges for {} frozen downstreams",
                    frozen_downstreams.len()
                ),
            });
        }
    }

    // Read new contract_generation bumped by pgt_stream_tables_contract_generation trigger
    // and carry forward comparable #1516 cost evidence from start_contract_gen.
    let new_contract_gen = Spi::get_one_with_args::<i64>(
        "SELECT contract_generation FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1",
        &[ctx.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or(ctx.start_contract_gen + 1);

    carry_forward_cost_evidence(
        ctx.pgt_id,
        st.defining_query_hash,
        ctx.start_contract_gen,
        new_contract_gen,
    )?;

    // Record completed FULL refresh history & update cost-model summary.
    let now_ts = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| PgTrickleError::InternalError("SELECT now() returned NULL".into()))?;
    let was_fallback = ctx.trigger_kind == ShadowTriggerKind::ElectiveAuto;
    let total_rows = ctx.rows_inserted_initial + ctx.last_catchup_rows;
    let refresh_id = RefreshRecord::insert(
        ctx.pgt_id,
        now_ts,
        "FULL",
        "RUNNING",
        0,
        0,
        None,
        Some("SCHEDULER"),
        None,
        total_rows,
        Some("SHADOW_FULL"),
        was_fallback,
        tick_watermark,
    )?;

    // Align start_time with build start so duration reflects shadow FULL cost.
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_refresh_history h
            SET start_time = b.started_at
           FROM pgtrickle.pgt_shadow_builds b
          WHERE h.refresh_id = $1
            AND b.build_id = $2",
        &[refresh_id.into(), ctx.build_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    RefreshRecord::complete_with_rows_updated_and_reason(
        refresh_id,
        "COMPLETED",
        total_rows,
        0,
        0,
        None,
        total_rows,
        Some("SHADOW_FULL"),
        was_fallback,
        Some("FULL"),
        Some(&ctx.full_reason),
    )?;

    if st.row_identity_version != Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION)
        || st.row_probe_version != Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16)
    {
        StreamTableMeta::mark_row_identity_reinitialized(ctx.pgt_id)?;
    }

    crate::refresh::orchestrator::update_cost_model_summary_for_st(ctx.pgt_id)?;

    let cutover_hold_ms = hold_start.elapsed().as_millis() as i64;
    let updated = Spi::connect_mut(|client| {
        let res = client.update(
            "UPDATE pgtrickle.pgt_shadow_builds
                SET state = 'RETIRED_PENDING_DROP',
                    retired_relid = $1,
                    retired_table_name = $2,
                    pin_frontier = NULL,
                    cutover_queue_ms = $3,
                    cutover_hold_ms = $4,
                    cutover_commit_ms = 0,
                    updated_at = now()
              WHERE build_id = $5
                AND generation = $6
                AND state = 'CUTOVER'",
            None,
            &[
                ctx.live_relid.into(),
                retired_table_name.into(),
                cutover_queue_ms.into(),
                cutover_hold_ms.into(),
                ctx.build_id.into(),
                ctx.generation.into(),
            ],
        )?;
        Ok::<usize, pgrx::spi::Error>(res.len())
    })
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    if updated != 1 {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_CANCELLED".to_string(),
            detail: "failed to CAS pgt_shadow_builds -> RETIRED_PENDING_DROP".to_string(),
        });
    }
    let catalog_publish = catalog_publish_start.elapsed();

    crate::shmem::record_refresh_mode(false);
    crate::shmem::bump_cache_generation();
    crate::shmem::signal_dag_invalidation(ctx.pgt_id);

    Ok(CutoverTiming {
        publication,
        live_acquire,
        hold: hold_start.elapsed(),
        rename_swap,
        catalog_publish,
        before_commit: Instant::now(),
    })
}

fn same_frontier_json(left: Option<&str>, right: &str) -> bool {
    let Some(left) = left else {
        return false;
    };
    match (
        serde_json::from_str::<serde_json::Value>(left),
        serde_json::from_str::<serde_json::Value>(right),
    ) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

/// Explicitly carry forward comparable `#1516` cost-model history samples
/// across a semantics-preserving shadow storage swap after `_bump_contract_generation()`
/// increments `contract_generation` on `pgt_relid` replacement (§9 Q2).
pub(crate) fn carry_forward_cost_evidence(
    pgt_id: i64,
    plan_identity: i64,
    from_contract_gen: i64,
    to_contract_gen: i64,
) -> Result<(), PgTrickleError> {
    if from_contract_gen == to_contract_gen {
        return Ok(());
    }
    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_refresh_history
            SET contract_generation = CASE
                    WHEN plan_identity = $4 AND contract_generation = $2 THEN $1
                    ELSE contract_generation
                END,
                refresh_reason_detail = CASE
                    WHEN action = 'DIFFERENTIAL'
                     AND pg_catalog.pg_input_is_valid(refresh_reason_detail, 'jsonb')
                     AND refresh_reason_detail::jsonb->>'plan_identity' = $4::text
                     AND refresh_reason_detail::jsonb->>'contract_generation' = $2::text
                    THEN pg_catalog.jsonb_set(
                        refresh_reason_detail::jsonb,
                        '{contract_generation}',
                        pg_catalog.to_jsonb($1)
                    )::text
                    ELSE refresh_reason_detail
                END
          WHERE pgt_id = $3
            AND status = 'COMPLETED'
            AND (
                (plan_identity = $4 AND contract_generation = $2)
                OR (
                    action = 'DIFFERENTIAL'
                    AND pg_catalog.pg_input_is_valid(refresh_reason_detail, 'jsonb')
                    AND refresh_reason_detail::jsonb->>'plan_identity' = $4::text
                    AND refresh_reason_detail::jsonb->>'contract_generation' = $2::text
                )
            )",
        &[
            to_contract_gen.into(),
            from_contract_gen.into(),
            pgt_id.into(),
            plan_identity.into(),
        ],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))
}

#[cfg(test)]
mod shadow_diff_sql_tests {
    use super::build_shadow_diff_insert_sql;

    fn query(unique_row_ids: bool) -> String {
        build_shadow_diff_insert_sql(
            "\"pgtrickle_changes\"",
            "\"diff\"",
            "\"public\".\"live\"",
            "\"public\".\"shadow\"",
            &["\"value\"".to_string()],
            "old.\"value\"",
            "new.\"value\"",
            "old.\"value\" IS DISTINCT FROM new.\"value\"",
            "old.__pgt_row_id = new.__pgt_row_id".to_string(),
            "new.__pgt_row_id = old.__pgt_row_id".to_string(),
            unique_row_ids,
            3,
        )
    }

    #[test]
    fn test_shadow_diff_unique_identity_skips_window_and_bounds_output() {
        let sql = query(true);
        assert!(sql.contains("FULL JOIN"));
        assert!(sql.contains("old.ctid AS old_tid"));
        assert!(sql.contains("signed.\"value\""));
        assert!(!sql.contains("row_number()"));
        assert!(sql.contains("LIMIT 3"));
    }

    #[test]
    fn test_shadow_diff_duplicate_fallback_preserves_occurrence_matching_and_bounds_output() {
        let sql = query(false);
        assert!(sql.contains("row_number() OVER (PARTITION BY old.__pgt_row_id"));
        assert!(sql.contains("row_number() OVER (PARTITION BY new.__pgt_row_id"));
        assert!(sql.contains("LIMIT 3"));
    }
}
