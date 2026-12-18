"""Route registered graph read views through the existing stream-table CDC paths."""

import re
from pathlib import Path


def apply(root, replace):
    refresh = "refresh/mod.rs"
    (root / "src/refresh/graph_read.rs").write_text(
        Path(__file__).with_name("graph_read.rs").read_text()
    )
    replace(
        refresh,
        "pub(crate) mod merge;",
        "pub(crate) mod merge;\npub(crate) mod graph_read;",
    )
    replace(
        refresh,
        "    Ok((source_table, columns))",
        """    let source_table = graph_read::read_view(source_oid)?.unwrap_or(source_table);
    Ok((source_table, columns))""",
    )
    replace(
        "dvm/parser/rewrites.rs",
        '    let sql = format!(\n        "SELECT c.relkind::text FROM pg_class c',
        """    if crate::refresh::graph_read::is_read_view(schema, relname) {
        return Ok(Some("r".into()));
    }
    let sql = format!(
        "SELECT c.relkind::text FROM pg_class c""",
    )
    replace(
        "dvm/parser/sublinks/mod.rs",
        "        let table_oid = resolve_table_oid(&schema_name, &table_name)?;\n        let columns = resolve_columns(table_oid)?;",
        """        let oid = resolve_table_oid(&schema_name, &table_name)?;
        let table_oid = crate::refresh::graph_read::anchor_for_scan(pg_sys::Oid::from(oid))?.to_u32();
        let columns = resolve_columns(table_oid)?;""",
    )
    replace(
        "api/helpers.rs",
        """    Ok(oids
        .into_iter()
        .map(|oid| (oid, classify_source_relation(oid)))
        .collect())""",
        """    oids.into_iter().map(|oid| {
        let anchor = crate::refresh::graph_read::anchor_for_scan(oid)?;
        Ok((anchor, classify_source_relation(anchor)))
    }).collect()""",
    )
    replace(
        "api/mod.rs",
        "    let source_relids = normalize_source_relations(extract_source_relations(q)?);",
        """    let source_relids = normalize_source_relations(extract_source_relations(q)?);
    for (oid, kind) in &source_relids {
        if kind == "STREAM_TABLE" && crate::refresh::graph_read::read_view(*oid)?.is_some()
            && (*refresh_mode != RefreshMode::Differential
                || parsed_tree.as_ref().is_none_or(|tree| !crate::refresh::graph_read::supported(&tree.tree)))
        {
            return Err(PgTrickleError::InvalidArgument(
                "unsupported generation graph query: requires a supported DIFFERENTIAL tree".into(),
            ));
        }
    }""",
    )
    replace(
        "api/helpers.rs",
        "    for (relid, _) in source_relids {\n        let allowed",
        """    for (relid, _) in source_relids {
        let acl_oid = crate::refresh::graph_read::read_acl_oid(*relid)?;
        let allowed""",
    )
    replace(
        "api/helpers.rs",
        "&[invoker.into(), (*relid).into()],",
        "&[invoker.into(), acl_oid.into()],",
    )
    replace(
        "refresh/delta_stage.rs",
        "        crate::refresh::with_stream_owner(st, || {\n            let can_select",
        """        let acl_oid = crate::refresh::graph_read::read_acl_oid(dependency.source_relid)?;
        crate::refresh::with_stream_owner(st, || {
            crate::refresh::graph_read::require_selector_access(dependency.source_relid)?;
            let can_select""",
    )
    replace(
        "refresh/delta_stage.rs",
        """                "SELECT pg_catalog.has_table_privilege($1::oid, 'SELECT')",
                &[dependency.source_relid.into()],""",
        """                "SELECT pg_catalog.has_table_privilege($1::oid, 'SELECT')",
                &[acl_oid.into()],""",
    )
    replace(
        "api/snapshot.rs",
        "    // Serialize the frontier read and row copy with refresh's transaction lock.",
        """    crate::refresh::graph_read::reject_physical_snapshot(&initial_meta)?;
    // Serialize the frontier read and row copy with refresh's transaction lock.""",
    )
    replace(
        "api/snapshot.rs",
        "    crate::dvm::retention::ensure_history_reconstructible(meta.pgt_id)?;",
        """    crate::refresh::graph_read::reject_physical_snapshot(&meta)?;
    crate::dvm::retention::ensure_history_reconstructible(meta.pgt_id)?;""",
    )
    replace(
        "refresh/merge/mod.rs",
        "    reject_direct_locked_full(st)?;\n    if crate::config::shadow_full_execution_contained()",
        """    reject_direct_locked_full(st)?;
    crate::refresh::graph_read::reject_child_fallback(st)?;
    if crate::config::shadow_full_execution_contained()""",
    )
    replace(
        "api/refresh_ops.rs",
        "    crate::refresh::merge::reject_direct_locked_full(st)?;",
        """    crate::refresh::merge::reject_direct_locked_full(st)?;
    crate::refresh::graph_read::validate_manual_rebuild(st)?;""",
    )
    # Reuse the generation lifecycle in two separate fixture schemas.
    for file in ("api/mod.rs", "refresh/merge/mod.rs", "refresh/shadow_cutover.rs"):
        path = root / "src" / file
        code = path.read_text()
        code = code.replace(
            'st.pgt_schema != "public"',
            '!matches!(st.pgt_schema.as_str(), "public" | "ga" | "gb")',
        )
        code = code.replace(
            'st.pgt_schema == "public" && matches!(st.pgt_name.as_str(), "engine" | "gold_a" | "gold_b")',
            'matches!(st.pgt_schema.as_str(), "public" | "ga" | "gb") && matches!(st.pgt_name.as_str(), "engine" | "gold_a" | "gold_b")',
        )
        code = code.replace(
            'ctx.pgt_schema == "public" && ctx.pgt_name == "engine"',
            'matches!(ctx.pgt_schema.as_str(), "public" | "ga" | "gb") && ctx.pgt_name == "engine"',
        )
        if file == "refresh/shadow_cutover.rs":
            code = code.replace(
                'let q_live = "public.direct_visible";',
                'let q_live = format!("{}.direct_visible", quote_identifier(&ctx.pgt_schema));',
            )
            # The cutover's private names are SQL identifier quoted.
            code = code.replace("public.generations", "{q_schema}.generations").replace(
                "public.w{old}", "{q_schema}.w{old}"
            )
            for relation in ("root", "slots", "direct_metrics"):
                code = re.sub(
                    rf'"([^"\n]*?)public\.{relation}([^"\n]*?)"',
                    rf'&format!("\1{{q_schema}}.{relation}\2")',
                    code,
                )
        if file == "refresh/merge/mod.rs":
            code = code.replace(
                '"SELECT c.oid,c.relname::text FROM public.root r JOIN public.slots s USING(g)',
                '"SELECT c.oid,c.relname::text FROM {schema}.root r JOIN {schema}.slots s USING(g)',
            )
            code = code.replace(
                "c.relnamespace='public'::regnamespace",
                "c.relnamespace='{schema}'::regnamespace",
            )
            code = code.replace(
                "i.inhparent='public.generations'::regclass",
                "i.inhparent='{schema}.generations'::regclass",
            )
            code = code.replace(
                "st.pgt_id, st.pgt_relid.to_u32(),",
                "st.pgt_id, st.pgt_relid.to_u32(), schema = st.pgt_schema,",
            )
        path.write_text(code)
    replace(
        "refresh/shadow_eligibility.rs",
        "WHERE ev_class=pg_catalog.to_regclass('public.direct_visible')",
        """WHERE ev_class IN (pg_catalog.to_regclass('public.direct_visible'),
                                      pg_catalog.to_regclass('ga.direct_visible'),
                                      pg_catalog.to_regclass('gb.direct_visible'))""",
    )
