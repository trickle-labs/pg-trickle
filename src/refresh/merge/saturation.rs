//! AUTO's aggregate saturation probe. Its result is only meaningful for
//! deciding whether the current batch justifies a full refresh.

pub(super) const MIN_GROUPS: i64 = 10;

/// A group count above the change count rules out saturation. When statistics
/// are unavailable, one extra visible row distinguishes that case from equality.
/// Counts that can trigger FULL are therefore exact on the fallback path.
pub(super) fn probe_sql(
    changes: i64,
    definition: &str,
    schema: &str,
    name: &str,
    relid: u32,
) -> Option<String> {
    if changes < MIN_GROUPS || !definition.to_ascii_uppercase().contains("GROUP BY") {
        return None;
    }

    let target = crate::sql_builder::qualified(schema, name);
    let limit = changes
        .checked_add(1)
        .map_or_else(|| "ALL".to_owned(), |n| n.to_string());
    Some(format!(
        "SELECT CASE WHEN reltuples >= 1 THEN reltuples::bigint \
                ELSE (SELECT count(*) FROM (SELECT 1 FROM {target} LIMIT {limit}) AS groups_seen) \
                END FROM pg_catalog.pg_class WHERE oid = {relid}::oid"
    ))
}
