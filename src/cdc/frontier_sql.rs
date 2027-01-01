//! Frontier queries for a quoted, catalog-derived change buffer name.

/// Cap the visible high-water mark *after* finding it. Filtering out future
/// rows first would return an older position when the buffer straddles the cut.
pub(crate) fn differential(buffer: &str) -> String {
    format!(
        "SELECT COALESCE(LEAST(MAX(lsn), $1::pg_catalog.pg_lsn), $1::pg_catalog.pg_lsn)::text \
         FROM {buffer} WHERE lsn > '0/0'::pg_catalog.pg_lsn"
    )
}

/// The protected snapshot already covers the entire prefix through the cut.
/// Only our own topology recovery markers can extend that baseline (#1894).
pub(crate) fn protected(buffer: &str) -> String {
    format!(
        "SELECT COALESCE((SELECT lsn FROM {buffer} \
                           WHERE lsn > $1::pg_catalog.pg_lsn AND action = 'T' \
                             AND source_xid = pg_catalog.pg_current_xact_id()::xid \
                           ORDER BY lsn DESC LIMIT 1), $1::pg_catalog.pg_lsn)::text"
    )
}
