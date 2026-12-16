// Sub-module of src/refresh/merge — see mod.rs for overview.
#[allow(unused_imports)]
use super::*;

pub(crate) fn check_proc_hashes_changed(st: &StreamTableMeta) -> bool {
    let funcs = match &st.functions_used {
        Some(f) if !f.is_empty() => f,
        _ => return false,
    };

    let current_json = match crate::api::helpers::compute_function_hashes_json(funcs) {
        Ok(Some(j)) => j,
        Ok(None) => return false,
        Err(e) => {
            pgrx::debug1!("[pg_trickle] EC-16: failed to compute function hashes: {e}");
            return false;
        }
    };

    // Compare against stored hashes.
    match &st.function_hashes {
        None => {
            // First-time baseline: store and report no change.
            if let Err(e) = crate::catalog::StreamTableMeta::update_function_hashes(
                st.pgt_id,
                Some(&current_json),
            ) {
                pgrx::debug1!("[pg_trickle] EC-16: failed to store initial function hashes: {e}");
            }
            false
        }
        Some(stored) => {
            if *stored == current_json {
                false
            } else {
                // Hash changed — persist new hashes before returning.
                if let Err(e) = crate::catalog::StreamTableMeta::update_function_hashes(
                    st.pgt_id,
                    Some(&current_json),
                ) {
                    pgrx::debug1!("[pg_trickle] EC-16: failed to update function hashes: {e}");
                }
                true
            }
        }
    }
}

/// Side-effect-free function body hash verification against a frozen shadow
/// build contract (never mutates live `pgt_stream_tables.function_hashes`).
pub(crate) fn check_proc_hashes_changed_readonly(
    funcs: &[String],
    expected_json: Option<&str>,
) -> bool {
    if funcs.is_empty() {
        return false;
    }
    let Some(expected) = expected_json else {
        return false;
    };
    let current_json = match crate::api::helpers::compute_function_hashes_json(funcs) {
        Ok(Some(j)) => j,
        _ => return true,
    };
    current_json != expected
}
