pub(crate) fn reject_direct_locked_full(st: &StreamTableMeta) -> Result<(), PgTrickleError> {
    if st.pgt_schema == "public" && matches!(st.pgt_name.as_str(), "engine" | "gold_a" | "gold_b")
    {
        return Err(PgTrickleError::InvalidArgument(
            "locked FULL is disabled for the direct lifecycle fixture".into(),
        ));
    }
    Ok(())
}

fn direct_generation(st: &StreamTableMeta) -> Result<Option<(pg_sys::Oid, String)>, PgTrickleError> {
    if st.pgt_schema != "public" || st.pgt_name != "engine"
    {
        return Ok(None);
    }
    // The normal refresh already owns the pgt_id advisory and catalog locks.
    // Shadow cutover takes the same locks before selecting another generation.
    let selected = Spi::get_two::<pg_sys::Oid, String>(&format!(
        "SELECT c.oid,c.relname::text FROM public.root r JOIN public.slots s USING(g)
           JOIN pg_catalog.pg_class c ON c.oid=s.leaf
           JOIN pg_catalog.pg_inherits i ON i.inhrelid=c.oid
           JOIN pgtrickle.pgt_shadow_builds b ON b.shadow_relid=c.oid AND b.generation=r.g
         WHERE r.singleton AND r.g>0 AND s.charge=0 AND c.relkind='r'
           AND c.relnamespace='public'::regnamespace AND c.relpersistence='p'
           AND i.inhparent='public.generations'::regclass AND NOT i.inhdetachpending
           AND b.pgt_id={} AND b.live_relid={}::oid AND b.state='COMPLETED'",
        st.pgt_id, st.pgt_relid.to_u32(),
    )).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    let (Some(oid), Some(name)) = selected else {
        return Err(PgTrickleError::InvalidArgument("selected generation is missing or detached".into()));
    };
    Ok(Some((oid, name)))
}
