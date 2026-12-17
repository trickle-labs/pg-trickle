"""Keep the engine identity and bind differential storage SQL to its selected leaf."""

import re
from pathlib import Path


def apply(root, replace):
    file = "refresh/merge/mod.rs"
    resolver = Path(__file__).with_name("differential.rs").read_text()
    replace(
        file,
        "fn execute_differential_refresh_inner(",
        resolver + "\nfn execute_differential_refresh_inner(",
    )
    path = root / "src" / file
    code = path.read_text()
    begin = code.index("fn execute_differential_refresh_inner(")
    body = code[begin:]
    marker = (
        "    let user_triggers_mode = crate::config::pg_trickle_user_triggers_mode();"
    )
    pos = body.index(marker)
    body = (
        body[:pos]
        + """    let generation = direct_generation(st)?;
    let storage_name = generation.as_ref().map(|(_, name)| name.as_str()).unwrap_or(name);
"""
        + body[pos:]
    )
    # Qualify physical DML and both preimage reads. Keep the logical metadata
    # in DVM planning, dependency lookups, buffer ownership, and finalization.
    end = body.index("    // Capture only after cross-cycle phantom reconciliation.")
    front = body[:end]
    front, count = re.subn(
        r"(schema\.replace\(.*?\),\n\s*)name\.replace", r"\1storage_name.replace", front
    )
    if count < 4:
        raise RuntimeError(f"missing physical SQL targets: {count}")
    body = front + body[end:]
    key = "        if std::ptr::eq("
    pos = body.index(key)
    body = (
        body[:pos]
        + """        if let Some((oid, _)) = &generation {
            oid.to_u32().hash(&mut hasher);
        }
"""
        + body[pos:]
    )
    path.write_text(code[:begin] + body)
    replace(
        file,
        "capture_incremental_diff_to_st_buffer(st, &diff_capture_cols)",
        """if let Some((_, name)) = &generation {
                let mut physical = st.clone();
                physical.pgt_name.clone_from(name);
                capture_incremental_diff_to_st_buffer(&physical, &diff_capture_cols)
            } else {
                capture_incremental_diff_to_st_buffer(st, &diff_capture_cols)
            }""",
    )
    replace(
        file,
        """pub(crate) fn execute_full_refresh_target(
    st: &StreamTableMeta,
) -> Result<(i64, i64), PgTrickleError> {
    if crate::config::shadow_full_execution_contained()""",
        """pub(crate) fn execute_full_refresh_target(
    st: &StreamTableMeta,
) -> Result<(i64, i64), PgTrickleError> {
    reject_direct_locked_full(st)?;
    if crate::config::shadow_full_execution_contained()""",
    )
    replace(
        "api/refresh_ops.rs",
        "    // Only the legacy IMMEDIATE transition trigger executes inside its",
        """    crate::refresh::merge::reject_direct_locked_full(st)?;
    // Only the legacy IMMEDIATE transition trigger executes inside its""",
    )
