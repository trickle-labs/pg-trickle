"""Apply only to a disposable Docker build context made by git archive."""

import sys
from pathlib import Path


def replace(file, before, after):
    path = root / "src" / file
    code = path.read_text()
    if code.count(before) != 1:
        raise RuntimeError(f"overlay context changed in {file}: {before[:80]}")
    path.write_text(code.replace(before, after))


root = Path(sys.argv[1]).resolve()
if (root / ".git").exists() or not (root / ".direct-generation-context").is_file():
    raise RuntimeError("requires a marked, disposable git archive")
# Keep the global gate and ordinary dispatch intact. Only the isolated manual
# worker and phases reached by that worker are enabled in the archive.
for filename, expected in (
    ("api/mod.rs", 1),
    ("scheduler/dispatch.rs", 2),
    ("refresh/shadow_build.rs", 3),
    ("refresh/shadow_cutover.rs", 1),
):
    path = root / "src" / filename
    code = path.read_text()
    guard = "if crate::config::shadow_full_execution_contained() {"
    if code.count(guard) != expected:
        raise RuntimeError(f"unexpected containment guards in {filename}")
    path.write_text(code.replace(guard, "if false {"))

replace(
    "api/mod.rs",
    """        // SAFETY: IsTransactionBlock reads the current PostgreSQL backend's transaction state.""",
    """        if st.pgt_schema != "public" || st.pgt_name != "engine" {
            return Err(PgTrickleError::InvalidArgument("isolated direct fixture only".into()));
        }
        // SAFETY: IsTransactionBlock reads the current PostgreSQL backend's transaction state.""",
)

file = "refresh/shadow_build.rs"
replace(
    file,
    "    rows_res\n}\n",
    """    let inserted = rows_res?;
    Spi::run("SELECT pg_catalog.pg_advisory_xact_lock(7701,103)")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
    Ok(inserted)
}
""",
)
path = root / "src" / file
code = path.read_text()
start = code.index("        // Build ColumnDefs + parsed_tree")
end = code.index("        let qualified_shadow", start)
code = (
    code[:start]
    + """        // The driver builds indexes CONCURRENTLY on the committed, registered heap.
        let indexes = Spi::get_one_with_args::<i64>(
            "SELECT count(*) FROM pg_catalog.pg_index WHERE indrelid=$1 AND indisvalid",
            &[ctx.shadow_relid.into()],
        ).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if indexes != Some(5) {
            return Err(PgTrickleError::InvalidArgument("expected five valid fixture indexes".into()));
        }

"""
    + code[end:]
)
path.write_text(code.replace("{ColumnDef, quote_identifier}", "quote_identifier"))

replace(
    file,
    "    let idx_start = Instant::now();",
    """    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        let ready = shadow_transaction(AssertUnwindSafe(|| -> Result<bool, PgTrickleError> {
            let ready = Spi::get_one::<bool>("SELECT pg_catalog.pg_try_advisory_xact_lock(7701,104)")
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Spi::run("SET application_name = 'pg_trickle_direct_index_wait'")
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok(ready == Some(true))
        }))?;
        if ready {
            break;
        }
        if Instant::now() >= deadline {
            return Err(PgTrickleError::InvalidArgument("direct index wait expired".into()));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let idx_start = Instant::now();""",
)

file = "refresh/shadow_cutover.rs"
replace(
    file,
    """        let q_live = format!(
            "{}.{}",
            quote_identifier(&ctx.pgt_schema),
            quote_identifier(&ctx.pgt_name)
        );""",
    '        let q_live = "public.direct_visible";',
)
replace(file, "old.tableoid, old.ctid", "old.origin_oid, old.origin_tid")
replace(
    file,
    "    // Level 6: Bounded ACCESS EXCLUSIVE lock on live, then shadow.",
    Path(__file__).with_name("finalize.rs").read_text()
    + "\n    // Level 6: Bounded ACCESS EXCLUSIVE lock on live, then shadow.",
)
replace(
    file,
    "    // Cutover has committed! Phase 6: deferred post-commit retirement.",
    """    if ctx.pgt_schema == "public" && ctx.pgt_name == "engine" {
        BackgroundWorker::transaction(AssertUnwindSafe(|| {
            let _ = release_shadow_build_owner_lock(ctx.owner_lock_key);
        }));
        return Ok(());
    }
    // Cutover has committed! Phase 6: deferred post-commit retirement.""",
)

replace(
    "refresh/shadow_eligibility.rs",
    '            AND d.objid NOT IN (SELECT objid FROM internal_objs)\n          LIMIT 1",',
    """            AND d.objid NOT IN (SELECT objid FROM internal_objs)
            AND NOT (d.classid = 'pg_catalog.pg_rewrite'::regclass
                     AND d.objid IN (SELECT oid FROM pg_catalog.pg_rewrite
                                      WHERE ev_class=pg_catalog.to_regclass('public.direct_visible')))
          LIMIT 1",
""".rstrip(),
)

if sys.argv[2:] in (["lifecycle"], ["graph"], ["scheduled"]):
    import differential_overlay

    differential_overlay.apply(root, replace)

if sys.argv[2:] in (["graph"], ["scheduled"]):
    import graph_overlay

    graph_overlay.apply(root, replace)

if sys.argv[2:] == ["scheduled"]:
    import scheduled_overlay

    scheduled_overlay.apply(root, replace)
