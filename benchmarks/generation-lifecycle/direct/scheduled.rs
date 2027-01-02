use crate::catalog::{SchedulerJob, StDependency, StreamTableMeta};
use crate::error::PgTrickleError;
use crate::refresh::shadow_lifecycle::ShadowTriggerKind;
use crate::refresh::{
    FullRefreshReason, FullRefreshReasonCode, shadow_build, shadow_catchup, shadow_cutover,
};
use pgrx::prelude::*;
use std::cell::Cell;
use std::panic::AssertUnwindSafe;

const RESERVE: i64 = 16 * 1024 * 1024;
const CAP: i64 = 64 * 1024 * 1024;

thread_local! {
    static JOB: Cell<Option<(i64, i64, i64)>> = const { Cell::new(None) };
}

fn spi_error(e: pgrx::spi::Error) -> PgTrickleError {
    PgTrickleError::SpiError(e.to_string())
}

fn defer(detail: &str) -> PgTrickleError {
    PgTrickleError::RefreshSkipped(detail.into())
}

pub(crate) fn managed(st: &StreamTableMeta) -> bool {
    matches!(st.pgt_schema.as_str(), "ga" | "gb") && st.pgt_name == "engine"
}

pub(crate) fn reject_manual_managed(st: &StreamTableMeta) -> Result<(), PgTrickleError> {
    if managed(st) {
        return Err(PgTrickleError::InvalidArgument(
            "managed generation engine requires scheduled dispatch".into(),
        ));
    }
    Ok(())
}

fn pending(schema: &str) -> Result<Option<i64>, PgTrickleError> {
    Spi::get_one::<i64>(&format!(
        "SELECT (SELECT id FROM {schema}.requests WHERE build_id IS NULL ORDER BY id LIMIT 1)"
    ))
    .map_err(spi_error)
}

fn scoped_files_clean() -> Result<bool, PgTrickleError> {
    Spi::get_one::<bool>(
        r"SELECT NOT EXISTS(
             SELECT 1 FROM (SELECT 'base/'||oid AS dir FROM pg_database WHERE datname=current_database()) db,
             LATERAL pg_ls_dir(dir) name
             WHERE CASE WHEN name ~ '^[0-9]+(_(fsm|vm|init))?(\.[0-9]+)?$'
               THEN pg_filenode_relation(0,substring(name FROM '^[0-9]+')::oid) IS NULL
                    AND (pg_stat_file(dir||'/'||name,true)).size>0
               ELSE false END
         )"
    ).map(|clean| clean == Some(true)).map_err(spi_error)
}

/// Run through the real scheduler's admitted singleton worker, preserving its
/// job slot, dispatch watermark and normal result processing.
pub(crate) fn take_job(job: &SchedulerJob, worker_generation: i64) -> Result<bool, PgTrickleError> {
    use pgrx::bgworkers::BackgroundWorker;
    let schemas = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let mut found = Vec::new();
        for id in &job.member_pgt_ids {
            let Some(st) = StreamTableMeta::get_by_id(*id)? else {
                continue;
            };
            if managed(&st) {
                validate_binding(&st.pgt_schema)?;
                found.push(st.pgt_schema);
            } else {
                for dep in StDependency::get_for_st(*id)? {
                    if let Some(view) = crate::refresh::graph_read::read_view(dep.source_relid)? {
                        if job.unit_kind != "singleton" {
                            return Err(defer("generation graph consumers require singleton jobs"));
                        }
                        let (schema, _) = view
                            .split_once('.')
                            .ok_or_else(|| defer("invalid generation read binding"))?;
                        validate_binding(schema)?;
                    }
                }
            }
        }
        Ok::<_, PgTrickleError>(found)
    }))?;
    if schemas.is_empty() {
        return Ok(false);
    }
    if job.unit_kind != "singleton" || schemas.len() != 1 {
        return Err(defer("generation jobs require singleton dispatch"));
    }
    // Apply native pause, source gate, watermark, and fuse policy before any
    // managed storage mutation, including maintenance.
    BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let Some(st) = StreamTableMeta::get_by_id(job.root_pgt_id)? else {
            return Err(defer("generation scheduler target disappeared"));
        };
        if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids)
            || !crate::scheduler::allows_generation_job(&st, job)
        {
            return Err(defer("generation scheduler admission blocked"));
        }
        Ok::<_, PgTrickleError>(())
    }))?;
    match std::panic::catch_unwind(AssertUnwindSafe(|| {
        shadow_build::shadow_transaction(AssertUnwindSafe(|| {
            maintain(&schemas[0], job.root_pgt_id)
        }))
    })) {
        Ok(result) => result?,
        Err(_) => {
            shadow_build::abort_current_transaction_cleanly();
            return Err(defer(
                "generation retirement deferred by relation lock or SQL error",
            ));
        }
    }
    let action = BackgroundWorker::transaction(AssertUnwindSafe(|| {
        let st = StreamTableMeta::get_by_id(job.root_pgt_id)?;
        let Some(st) = st else { return Ok(None) };
        if !managed(&st) {
            return Ok(None);
        }
        if job.unit_kind != "singleton" || job.member_pgt_ids != [st.pgt_id] {
            return Err(defer("generation jobs require singleton dispatch"));
        }
        if !crate::api::scheduler_control::admit_scheduler_targets(&job.member_pgt_ids) {
            return Err(defer("generation scheduler target paused"));
        }
        if st.needs_reinit {
            return Err(defer("managed engine reinitialization is unsupported"));
        }
        let Some(request) = pending(&st.pgt_schema)? else {
            if Spi::get_one::<bool>(&format!("SELECT g=0 FROM {}.root", st.pgt_schema))
                .map_err(spi_error)?
                != Some(false)
            {
                return Err(defer("initial generation request required"));
            }
            return Ok(None);
        };
        Ok::<_, PgTrickleError>(Some((st, request)))
    }))?;
    let Some((st, request)) = action else {
        return Ok(false);
    };
    JOB.with(|current| current.set(Some((request, job.job_id, worker_generation))));
    let mut ctx = match shadow_build::prepare_shadow_build(
        st.pgt_id,
        ShadowTriggerKind::ScheduledFull,
        FullRefreshReason::new(
            FullRefreshReasonCode::ConfiguredFull,
            "scheduled generation request",
        ),
        false,
        None,
    )? {
        Ok(ctx) => ctx,
        Err(why) => return Err(defer(&format!("generation eligibility changed: {why:?}"))),
    };
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        shadow_build::execute_snapshot_fencing_and_bulk_build(&mut ctx, &st)?;
        shadow_build::execute_shadow_indexing(&mut ctx, &st)?;
        shadow_catchup::execute_shadow_catchup(&mut ctx, &st)?;
        shadow_cutover::execute_shadow_diff_staging(&mut ctx)?;
        shadow_cutover::execute_shadow_cutover_and_retire(
            &mut ctx,
            job.tick_watermark_lsn.as_deref(),
        )?;
        Ok::<_, PgTrickleError>(())
    }));
    match outcome {
        Ok(Ok(())) => {
            // Test checkpoint after durable publication and before job acknowledgement.
            BackgroundWorker::transaction(AssertUnwindSafe(|| {
                Spi::run("SELECT pg_advisory_xact_lock(7701,108)").map_err(spi_error)
            }))?;
            Ok(true)
        }
        failed => {
            shadow_build::abort_current_transaction_cleanly();
            let detail = match failed {
                Ok(Err(e)) => e.to_string(),
                _ => "PostgreSQL error in scheduled generation build".into(),
            };
            shadow_build::abort_shadow_build_cleanly(
                &ctx,
                "GENERATION_BUILD_FAILED",
                &detail,
                true,
            );
            Err(defer(&detail))
        }
    }
}

pub(crate) fn check_capacity(st: &StreamTableMeta) -> Result<(), PgTrickleError> {
    if !managed(st) {
        return Ok(());
    }
    let schema = &st.pgt_schema;
    let room = Spi::get_one::<bool>(&format!(
        "SELECT (SELECT count(*) FROM {schema}.slots WHERE g>0)<2
          AND pg_database_size(current_database()) + {RESERVE}
              + (SELECT coalesce(sum(charge),0) FROM
                    (SELECT charge FROM ga.slots UNION ALL SELECT charge FROM gb.slots) s)<{CAP}"
    ))
    .map_err(spi_error)?;
    if room != Some(true) || !scoped_files_clean()? {
        return Err(defer("generation capacity or file reconciliation blocked"));
    }
    Ok(())
}

pub(crate) fn register(
    st: &StreamTableMeta,
    generation: i64,
    build_id: i64,
    leaf: pg_sys::Oid,
    leaf_name: &str,
) -> Result<(), PgTrickleError> {
    if !managed(st) {
        return Ok(());
    }
    let Some((request, job, _)) = JOB.with(Cell::get) else {
        return Err(defer("generation job lease missing"));
    };
    let schema = &st.pgt_schema;
    let current = pending(schema)?;
    if current != Some(request) {
        return Err(defer("generation request no longer pending"));
    }
    let leaf_name = crate::sql_builder::qualified(schema, leaf_name);
    // Index files become catalog-owned before bulk writes, outside either
    // source fence. Ordinary incremental index maintenance covers the build.
    for index in [
        "pgtrickle.row_probe_v1(__pgt_row_id)",
        "id",
        "grp",
        "amount",
        "payload",
    ] {
        Spi::run(&format!("CREATE INDEX ON {leaf_name} ({index})")).map_err(spi_error)?;
    }
    Spi::run(&format!(
        "ALTER TABLE {leaf_name} ADD COLUMN g int DEFAULT {generation} NOT NULL, ADD CHECK (g={generation});
         CREATE TABLE {schema}.w{generation} (pin int) WITH (
           autovacuum_vacuum_threshold=0,autovacuum_vacuum_scale_factor=0
         );
         INSERT INTO {schema}.w{generation} VALUES (1);
         INSERT INTO {schema}.slots(g,charge,leaf,marker,build_id,request_id,job_id)
         VALUES ({generation},{RESERVE},{}::oid,'{schema}.w{generation}'::regclass,{build_id},{request},{job})",
         leaf.to_u32()
    )).map_err(spi_error)?;
    Ok(())
}

pub(crate) fn acknowledge(schema: &str, g: i64, build_id: i64) -> Result<(), PgTrickleError> {
    validate_binding(schema)?;
    let Some((request, job, worker_generation)) = JOB.with(Cell::get) else {
        return Err(defer("generation receipt has no job"));
    };
    let lease = Spi::get_one::<i64>(&format!(
        "SELECT j.job_id FROM pgtrickle.pgt_scheduler_jobs j
         JOIN pgtrickle.pgt_shadow_builds b ON b.pgt_id=j.root_pgt_id
         WHERE j.job_id={job} AND j.status='RUNNING' AND j.unit_kind='singleton'
           AND j.worker_pid=pg_backend_pid() AND j.worker_slot_generation={worker_generation}
           AND b.build_id={build_id} AND b.generation={g} FOR UPDATE OF j NOWAIT"
    ))
    .map_err(spi_error)?;
    if lease != Some(job) {
        return Err(defer("generation job lease no longer running"));
    }
    let ack = Spi::get_one::<i64>(&format!(
        "UPDATE {schema}.requests r SET build_id=s.build_id,job_id=s.job_id,published_generation=s.g
         FROM {schema}.slots s WHERE s.g={g} AND s.build_id={build_id}
           AND r.id={request} AND r.id=s.request_id AND s.job_id={job} AND r.build_id IS NULL
           AND pg_database_size(current_database()) < {CAP} RETURNING r.id"
    ))
    .map_err(spi_error)?;
    if ack != Some(request) {
        return Err(defer("generation receipt or byte budget changed"));
    }
    Ok(())
}

fn validate_binding(schema: &str) -> Result<(), PgTrickleError> {
    if !matches!(schema, "ga" | "gb") {
        return Err(defer("invalid generation schema"));
    }
    let matching = Spi::get_one::<bool>(&format!(
        "SELECT EXISTS(SELECT FROM {schema}.binding b
            JOIN pg_rewrite w ON w.ev_class=b.view_oid AND w.rulename='_RETURN'
            JOIN pg_class c ON c.oid=b.view_oid
            JOIN pg_proc p ON p.oid=b.selector_oid
          WHERE b.view_oid=to_regclass('{schema}.source')
            AND b.selector_oid=to_regprocedure('{schema}.selected()')
            AND b.rule=md5(w.ev_action::text) AND b.body=md5(pg_get_functiondef(p.oid))
            AND b.owner_oid=c.relowner AND b.owner_oid=p.proowner)"
    ))
    .map_err(spi_error)?;
    if matching != Some(true) {
        return Err(defer("generation view or selector binding changed"));
    }
    Ok(())
}

fn reconcile_schema_receipts(schema: &str) -> Result<(), PgTrickleError> {
    if Spi::get_one_with_args::<bool>(
        "SELECT to_regclass($1) IS NOT NULL",
        &[format!("{schema}.requests").as_str().into()],
    )
    .map_err(spi_error)?
        != Some(true)
    {
        return Ok(());
    }
    Spi::run(&format!(
        "UPDATE pgtrickle.pgt_scheduler_jobs j
            SET status='SUCCEEDED',retryable=NULL,outcome_detail='Recovered committed generation receipt',
                outcome_code=NULL,outcome_sqlstate=NULL,finished_at=coalesce(j.finished_at,now())
           FROM {schema}.requests r JOIN pgtrickle.pgt_shadow_builds b ON b.build_id=r.build_id
          WHERE r.job_id=j.job_id AND b.pgt_id=j.root_pgt_id AND b.generation=r.published_generation
            AND b.state='COMPLETED'
            AND (j.status IN ('CANCELLED','RETRYABLE_FAILED') OR
              (j.status='RUNNING' AND NOT EXISTS (SELECT FROM pg_stat_activity a
                WHERE a.pid=j.worker_pid AND a.backend_start<=j.started_at)))
            AND j.unit_kind='singleton'"
    )).map_err(spi_error)?;
    Ok(())
}

pub(crate) fn reconcile_receipts() -> Result<(), PgTrickleError> {
    for schema in ["ga", "gb"] {
        reconcile_schema_receipts(schema)?;
    }
    Ok(())
}

/// Run after the native abandoned-build reaper. Each attempt is an isolated
/// transaction from the coordinator; lock misses defer without queueing DDL.
fn maintain(schema: &str, pgt_id: i64) -> Result<(), PgTrickleError> {
    if !matches!(schema, "ga" | "gb") {
        return Ok(());
    }
    if Spi::get_one_with_args::<bool>(
        "SELECT to_regclass($1) IS NOT NULL",
        &[format!("{schema}.requests").as_str().into()],
    )
    .map_err(spi_error)?
        != Some(true)
    {
        return Ok(());
    }
    if Spi::get_one_with_args::<bool>("SELECT pg_try_advisory_xact_lock($1)", &[pgt_id.into()])
        .map_err(spi_error)?
        != Some(true)
    {
        return Err(defer("generation refresh is active"));
    }
    reconcile_schema_receipts(schema)?;
    let candidates = Spi::connect(|client| {
        let rows = client.select(&format!(
            "SELECT s.g,s.leaf,s.marker,c.relname::text,b.state FROM {schema}.slots s
             JOIN {schema}.root r ON r.singleton
             JOIN pgtrickle.pgt_shadow_builds b ON b.build_id=s.build_id AND b.pgt_id={pgt_id} AND b.generation=s.g
             LEFT JOIN pg_class c ON c.oid=s.leaf
             WHERE s.g>0 AND s.g<>r.g
             AND ((b.state IN ('FAILED','ABORTED') AND c.oid IS NULL)
                  OR (b.state='COMPLETED' AND s.charge=0))
             ORDER BY s.g"), None, &[])?;
        rows.map(|row| Ok((row.get::<i32>(1)?,row.get::<pg_sys::Oid>(2)?,row.get::<pg_sys::Oid>(3)?,
                            row.get::<String>(4)?,row.get::<String>(5)?))).collect::<Result<Vec<_>,pgrx::spi::Error>>()
    }).map_err(spi_error)?;
    for (g, leaf, marker, name, state) in candidates {
        let (Some(g), Some(leaf), Some(marker), Some(state)) = (g, leaf, marker, state) else {
            return Err(defer("generation retirement inventory incomplete"));
        };
        let witness = format!("{schema}.w{g}");
        let verified = Spi::get_one::<bool>(&format!(
            "SELECT to_regclass('{witness}')::oid={}::oid",
            marker.to_u32()
        ))
        .map_err(spi_error)?;
        if verified != Some(true) {
            return Err(defer("generation witness OID changed"));
        }
        if state == "COMPLETED"
            && Spi::get_one::<bool>(&format!("SELECT pg_relation_size('{witness}')>0"))
                .map_err(spi_error)?
                == Some(true)
        {
            // Crash recovery can clear the autovacuum counters before the
            // deleted witness was vacuumed. Record one dead tuple to re-arm it.
            if Spi::get_one::<i64>(&format!(
                "SELECT pg_stat_get_dead_tuples('{}'::regclass)",
                witness
            ))
            .map_err(spi_error)?
                == Some(0)
            {
                Spi::run(&format!(
                    "LOCK TABLE {witness} IN SHARE ROW EXCLUSIVE MODE NOWAIT"
                ))
                .map_err(spi_error)?;
                let nudged = Spi::get_one::<i32>(&format!(
                    "UPDATE {schema}.slots SET vacuum_nudged_at=clock_timestamp()
                     WHERE g={g} AND pg_relation_size(marker)>0
                       AND (vacuum_nudged_at IS NULL OR vacuum_nudged_at<clock_timestamp()-interval '10 sec')
                     RETURNING g"
                )).map_err(spi_error)?;
                if nudged == Some(g) {
                    Spi::run(&format!(
                        "INSERT INTO {witness} VALUES (2); DELETE FROM {witness} WHERE pin=2"
                    ))
                    .map_err(spi_error)?;
                    pgrx::log!("generation retirement re-armed vacuum on {witness}");
                }
            }
            continue;
        }
        Spi::run(&format!(
            "LOCK TABLE {witness} IN ACCESS EXCLUSIVE MODE NOWAIT"
        ))
        .map_err(spi_error)?;
        if state == "COMPLETED" {
            if Spi::get_one::<bool>(&format!("SELECT pg_relation_size('{witness}')=0"))
                .map_err(spi_error)?
                != Some(true)
            {
                return Err(defer("generation witness still protects readers"));
            }
            let Some(name) = name else {
                return Err(defer("retirement leaf missing"));
            };
            let qualified = crate::sql_builder::qualified(schema, &name);
            Spi::run(&format!(
                "LOCK TABLE ONLY {schema}.generations IN ACCESS EXCLUSIVE MODE NOWAIT"
            ))
            .map_err(spi_error)?;
            Spi::run(&format!(
                "LOCK TABLE ONLY {qualified} IN ACCESS EXCLUSIVE MODE NOWAIT"
            ))
            .map_err(spi_error)?;
            if Spi::get_one::<bool>(&format!(
                "SELECT EXISTS(SELECT FROM {schema}.slots s
                    JOIN {schema}.root r ON r.singleton AND r.g<>s.g
                    JOIN {schema}.requests q ON q.id=s.request_id AND q.job_id=s.job_id
                        AND q.build_id=s.build_id AND q.published_generation=s.g
                    JOIN pgtrickle.pgt_shadow_builds b ON b.build_id=s.build_id
                        AND b.pgt_id={pgt_id} AND b.generation=s.g AND b.state='COMPLETED'
                    JOIN pg_inherits i ON i.inhrelid=s.leaf AND i.inhparent='{schema}.generations'::regclass
                    JOIN pg_class c ON c.oid=s.leaf AND c.relname=b.shadow_table_name
                   WHERE s.g={g} AND s.leaf={}::oid AND s.leaf=to_regclass('{}')
                     AND s.leaf=b.shadow_relid
                     AND NOT EXISTS(SELECT FROM {schema}.slots other WHERE other.leaf=s.leaf AND other.g<>s.g))",
                leaf.to_u32(),qualified.replace('\'', "''")
            )).map_err(spi_error)? != Some(true) { return Err(defer("generation ownership changed")); }
            Spi::run(&format!("ALTER TABLE {schema}.generations DETACH PARTITION {qualified}; DROP TABLE {qualified} RESTRICT"))
               .map_err(spi_error)?;
        }
        Spi::run(&format!(
            "DROP TABLE {witness} RESTRICT; DELETE FROM {schema}.slots WHERE g={g}"
        ))
        .map_err(spi_error)?;
    }
    Ok(())
}
