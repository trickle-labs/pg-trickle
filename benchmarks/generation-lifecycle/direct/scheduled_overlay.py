"""Connect experimental generation storage to the native worker dispatcher."""

from pathlib import Path


def apply(root, replace):
    (root / "src/refresh/scheduled_generation.rs").write_text(
        Path(__file__).with_name("scheduled.rs").read_text()
    )
    replace(
        "refresh/mod.rs",
        "pub(crate) mod graph_read;",
        "pub(crate) mod graph_read;\npub(crate) mod scheduled_generation;",
    )
    replace(
        "scheduler/dispatch.rs",
        """        if job.unit_kind == "singleton"
            && !config::shadow_full_execution_contained()""",
        """        match crate::refresh::scheduled_generation::take_job(&job, generation as i64) {
            Ok(true) => return RefreshOutcome::Success,
            Ok(false) => (),
            Err(error) => {
                shadow_defer_detail = Some(("GENERATION_DEFERRED".into(), error.to_string()));
                return RefreshOutcome::RetryableFailure;
            }
        }
        if job.unit_kind == "singleton"
            && !config::shadow_full_execution_contained()""",
    )
    scheduler = root / "src/scheduler/mod.rs"
    code = scheduler.read_text()
    begin = code.index("fn execute_worker_singleton(job:")
    marker = "    let action = determine_scheduled_refresh_action(&st, has_changes);"
    pos = code.index(marker, begin)
    # Share the actual singleton admission checks with scheduled generation FULL.
    start = code.index("    if st.status != StStatus::Active", begin)
    end = code.index("    // #536:", start)
    policy = code[start:end]
    if policy.count("return RefreshOutcome::") != 6:
        raise RuntimeError("singleton admission changed")
    policy = policy.replace(
        "return RefreshOutcome::RetryableFailure;",
        "return Some(RefreshOutcome::RetryableFailure);",
    )
    policy = policy.replace(
        "return RefreshOutcome::Success;", "return Some(RefreshOutcome::Success);"
    )
    code = (
        code[:start]
        + """    if let Some(outcome) = singleton_admission(&st, job) {
        return outcome;
    }

"""
        + code[end:pos]
        + """    if crate::refresh::scheduled_generation::managed(&st)
        && let Err(e) = Spi::run("SET LOCAL pg_trickle.refresh_strategy='differential'")
    {
        warning!("could not select generation differential execution: {e}");
        return RefreshOutcome::RetryableFailure;
    }
"""
        + code[pos:]
    )
    position = code.index("/// Execute an atomic group unit", begin)
    code = (
        code[:position]
        + "fn singleton_admission(st: &StreamTableMeta, job: &SchedulerJob) -> Option<RefreshOutcome> {\n"
        + "    let pgt_id = st.pgt_id;\n"
        + policy.replace("(&st", "(st")
        + """    None
}

pub(crate) fn allows_generation_job(st: &StreamTableMeta, job: &SchedulerJob) -> bool {
    !is_scheduler_ineligible(st) && singleton_admission(st, job).is_none()
}

"""
        + code[position:]
    )
    scheduler.write_text(code)
    replace(
        "scheduler/mod.rs",
        "    // A migrated or schema-invalid ST is deliberately reinitialized through",
        """    if config::pg_trickle_parallel_refresh_mode().as_str() != "on"
        && (crate::refresh::scheduled_generation::managed(st)
            || dependencies.iter().any(|dep| {
                !matches!(crate::refresh::graph_read::read_view(dep.source_relid), Ok(None))
            }))
    {
        log!("scheduled generation storage requires parallel dispatch");
        return RefreshOutcome::RetryableFailure;
    }
    // A migrated or schema-invalid ST is deliberately reinitialized through""",
    )

    replace(
        "refresh/shadow_build.rs",
        "            let shadow_relid = crate::api::setup_shadow_storage_relation(&st, &shadow_table_name)?;",
        """            crate::refresh::scheduled_generation::check_capacity(&st)?;
            let shadow_relid = crate::api::setup_shadow_storage_relation(&st, &shadow_table_name)?;
            crate::refresh::scheduled_generation::register(&st, generation, build_id, shadow_relid, &shadow_table_name)?;""",
    )
    replace(
        "refresh/shadow_cutover.rs",
        '        Spi::run("SELECT pg_catalog.pg_advisory_xact_lock(7701,107)")',
        """        if matches!(ctx.pgt_schema.as_str(), "ga" | "gb") {
            crate::refresh::scheduled_generation::acknowledge(&ctx.pgt_schema, g, ctx.build_id)?;
        }
        Spi::run("SELECT pg_catalog.pg_advisory_xact_lock(7701,107)")""",
    )
    replace(
        "api/mod.rs",
        """        if !matches!(st.pgt_schema.as_str(), "public" | "ga" | "gb") || st.pgt_name != "engine" {""",
        """        crate::refresh::scheduled_generation::reject_manual_managed(&st)?;
        if !matches!(st.pgt_schema.as_str(), "public" | "ga" | "gb") || st.pgt_name != "engine" {""",
    )
    replace(
        "api/refresh_ops.rs",
        '    if st.orchestration_mode.eq_ignore_ascii_case("EXTERNAL") {',
        """    crate::refresh::scheduled_generation::reject_manual_managed(&st)?;
    if st.orchestration_mode.eq_ignore_ascii_case("EXTERNAL") {""",
    )
    replace(
        "api/alter.rs",
        "        let sealed = crate::dvm::retention::has_unreconstructible_history(before.pgt_id)?;",
        """        crate::refresh::scheduled_generation::reject_manual_managed(&before)?;
        let sealed = crate::dvm::retention::has_unreconstructible_history(before.pgt_id)?;""",
    )

    replace(
        "scheduler/dispatch.rs",
        "    // Step 2: Reclaim slots for workers that disappeared during a crash.",
        """    if let Err(error) = crate::refresh::scheduled_generation::reconcile_receipts() {
        warning!("generation receipt reconciliation failed: {error}");
    }
    // Step 2: Reclaim slots for workers that disappeared during a crash.""",
    )
    replace(
        "api/alter.rs",
        "    // SEC-1: Ownership check — only the owner (or superuser) can alter.\n    check_stream_table_ownership(st.pgt_relid, &schema, &table_name)?;",
        """    // SEC-1: Ownership check — only the owner (or superuser) can alter.
    check_stream_table_ownership(st.pgt_relid, &schema, &table_name)?;
    crate::refresh::scheduled_generation::reject_manual_managed(&st)?;""",
    )

    replace(
        "api/alter.rs",
        "    publication::prevalidate_publication_bindings(&metas)",
        """    for meta in &metas {
        crate::refresh::scheduled_generation::reject_manual_managed(meta)?;
    }
    publication::prevalidate_publication_bindings(&metas)""",
    )
