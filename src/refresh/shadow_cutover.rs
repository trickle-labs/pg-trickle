//! Phase 4 (`CUTOVER`) and Phase 6 (`RETIRED_PENDING_DROP`) for
//! availability-preserving shadow FULL refresh (#1519 Phase 2, §3.3 P1, §4.4 I-5, §6.3).

use crate::api::alter::check_storage_authorization_is_replaceable;
use crate::api::helpers::quote_identifier;
use crate::api::publication::check_storage_replacement_allowed_readonly;
use crate::catalog::{RefreshRecord, StreamTableMeta};
use crate::error::PgTrickleError;
use crate::refresh::shadow_build::{
    ShadowBuildContext, abort_current_transaction_cleanly, extract_panic_error,
    is_retryable_lock_or_deadlock,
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

        let attempt_start = Instant::now();
        let attempt = std::panic::catch_unwind(AssertUnwindSafe(|| {
            BackgroundWorker::transaction(AssertUnwindSafe(|| -> Result<(), PgTrickleError> {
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
            Ok(Ok(())) => {
                let commit_total_ms = attempt_start.elapsed().as_millis() as i64;
                BackgroundWorker::transaction(AssertUnwindSafe(|| {
                    let _ = Spi::run_with_args(
                        "UPDATE pgtrickle.pgt_shadow_builds
                            SET cutover_commit_ms = GREATEST(0, $1 - COALESCE(cutover_hold_ms, 0)),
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
            Ok(Err(e)) => return Err(e),
            Err(payload) => {
                abort_current_transaction_cleanly();
                let (msg, sqlstate) = extract_panic_error(&payload);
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

    let drop_res =
        BackgroundWorker::transaction(AssertUnwindSafe(|| -> Result<(), PgTrickleError> {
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
                let _ = transition_shadow_build_state(
                    ctx.build_id,
                    ctx.generation,
                    ShadowBuildState::RetiredPendingDrop,
                    ShadowBuildState::Completed,
                    None,
                    None,
                )?;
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

fn execute_single_cutover_attempt(
    ctx: &mut ShadowBuildContext,
    retired_table_name: &str,
    lock_wait_ms: i32,
    queue_start: Instant,
    tick_watermark: Option<&str>,
) -> Result<(), PgTrickleError> {
    // Level 1 + Level 2: advisory lock + FOR UPDATE on pgt_stream_tables(self).
    Spi::run_with_args(
        "SELECT pg_catalog.pg_advisory_xact_lock($1)",
        &[ctx.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let locked = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1 FOR UPDATE",
            None,
            &[ctx.pgt_id.into()],
        )?;
        Ok(rows.next().is_some())
    })
    .map_err(|e: pgrx::spi::Error| PgTrickleError::SpiError(e.to_string()))?;
    if !locked {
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

    // Phase 2 scope guard: verify still zero downstream consumers & publications.
    let has_downstreams = !crate::catalog::StDependency::get_downstream_pgt_ids(ctx.live_relid)?
        .is_empty()
        || Spi::get_one_with_args::<bool>(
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
    if has_downstreams {
        return Err(PgTrickleError::ShadowBuildAborted {
            code: "SHADOW_TOPOLOGY_DRIFT".to_string(),
            detail: "downstream consumer attached before Phase 4 cutover".to_string(),
        });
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
    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "LOCK TABLE {qualified_live} IN ACCESS EXCLUSIVE MODE{nowait}"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
    Spi::run(&format!(
        "LOCK TABLE {qualified_shadow} IN ACCESS EXCLUSIVE MODE{nowait}"
    ))
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    if lock_wait_ms > 0 {
        Spi::run("SET LOCAL lock_timeout = '0'")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    }

    let cutover_queue_ms = queue_start.elapsed().as_millis() as i64;
    let hold_start = Instant::now();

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
    if owner_name != current_user {
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!(
            "ALTER TABLE {qualified_shadow} OWNER TO {q_owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        let guard_digest =
            crate::integration_contract::sha256_hex(ctx.shadow_table_name.as_bytes());
        let guard_fn_name = format!("_pgt_guard_{}", &guard_digest[..32]);
        let q_guard_fn = format!("{q_schema}.{}", quote_identifier(&guard_fn_name));
        // nosemgrep: rust.spi.run.dynamic-format — identifiers are escaped via quote_identifier.
        Spi::run(&format!("ALTER FUNCTION {q_guard_fn}() OWNER TO {q_owner}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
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

    // Update pgt_stream_tables (keeping _bump_contract_generation() intact).
    let frontier_json = ctx
        .shadow_frontier
        .to_json()
        .map_err(|e| PgTrickleError::InternalError(format!("serialize cutover frontier: {e}")))?;
    let total_full_ms = ctx.started_at.elapsed().as_secs_f64() * 1000.0;

    Spi::run_with_args(
        "UPDATE pgtrickle.pgt_stream_tables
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
          WHERE pgt_id = $6",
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

    crate::shmem::record_refresh_mode(false);
    crate::shmem::bump_cache_generation();
    crate::shmem::signal_dag_invalidation(ctx.pgt_id);

    Ok(())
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
