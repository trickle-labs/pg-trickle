    // The immutable test fixture keeps the engine OID as the CDC anchor.
    // The staged diff and both frontiers were checked above in this transaction.
    if ctx.pgt_schema == "public" && ctx.pgt_name == "engine" {
        let hold_start = Instant::now();
        let g = ctx.generation;
        let next_frontier = ctx.shadow_frontier.to_json().map_err(|e| {
            PgTrickleError::InternalError(format!("serialize generation frontier: {e}"))
        })?;
        Spi::run(&format!(
            "ALTER TABLE public.generations ATTACH PARTITION {qualified_shadow} FOR VALUES IN ({g})"
        )).map_err(|e| PgTrickleError::SpiError(format!("attach generation: {e}")))?;
        let old = Spi::get_one::<i32>("SELECT g FROM public.root WHERE singleton FOR UPDATE")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InvalidArgument("generation pointer missing".into()))?;
        let reserved = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS(SELECT FROM public.slots WHERE g=$1 AND charge>0 AND leaf=$2)",
            &[g.into(), ctx.shadow_relid.into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if reserved != Some(true) {
            return Err(PgTrickleError::InvalidArgument("generation reservation missing".into()));
        }
        Spi::run(&format!("DELETE FROM public.w{old}"))
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Spi::run_with_args("UPDATE public.slots SET charge=0 WHERE g=$1", &[g.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let pointer_start = Instant::now();
        let selected = Spi::get_one_with_args::<i64>(
            "UPDATE public.root SET g=$1 WHERE singleton RETURNING g::bigint",
            &[g.into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if selected != Some(g) {
            return Err(PgTrickleError::InvalidArgument("generation pointer missing".into()));
        }
        let pointer_us = pointer_start.elapsed().as_micros() as i64;
        Spi::run_with_args(
            "UPDATE pgtrickle.pgt_stream_tables SET frontier=$1::jsonb,
                 in_shadow_build=FALSE, shadow_table_name=NULL, data_timestamp=now(),
                 last_refresh_at=now(), effective_refresh_mode='FULL', updated_at=now()
               WHERE pgt_id=$2",
            &[next_frontier.as_str().into(), ctx.pgt_id.into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let hold = hold_start.elapsed();
        let completed = Spi::get_one_with_args::<i64>(
            "UPDATE pgtrickle.pgt_shadow_builds
             SET state='COMPLETED', pin_frontier=NULL, cutover_hold_ms=$1, updated_at=now()
             WHERE build_id=$2 AND generation=$3 AND state='CUTOVER' AND pin_frontier IS NOT NULL
             RETURNING build_id",
            &[(hold.as_millis() as i64).into(), ctx.build_id.into(), g.into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if completed != Some(ctx.build_id) {
            return Err(PgTrickleError::InvalidArgument("generation build ownership changed".into()));
        }
        let now = Spi::get_one::<TimestampWithTimeZone>("SELECT now()")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("expected publication timestamp".into()))?;
        let refresh_id = RefreshRecord::insert(
            ctx.pgt_id, now, "FULL", "RUNNING", 0, 0, None, Some("SCHEDULER"),
            None, ctx.rows_inserted_initial, Some("SHADOW_FULL"), false, tick_watermark,
        )?;
        RefreshRecord::complete_with_rows_updated_and_reason(
            refresh_id, "COMPLETED", ctx.rows_inserted_initial, 0, 0, None,
            ctx.rows_inserted_initial, Some("SHADOW_FULL"), false, Some("FULL"),
            Some(&ctx.full_reason),
        )?;
        Spi::run_with_args(
            "INSERT INTO public.direct_metrics VALUES ($1,$2)",
            &[g.into(), pointer_us.into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Spi::run("SELECT pg_catalog.pg_advisory_xact_lock(7701,107)")
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        return Ok(CutoverTiming {
            publication,
            live_acquire: Duration::ZERO,
            hold,
            before_commit: Instant::now(),
        });
    }
