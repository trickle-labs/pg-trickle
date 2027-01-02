// Sub-module of src/refresh/merge — see mod.rs for overview.
#[allow(unused_imports)]
use super::*;

fn topk_ordinal(image: &str) -> String {
    format!(
        "pg_catalog.row_number() OVER (PARTITION BY __pgt_row_id \
         ORDER BY ROW({image}) USING OPERATOR(pg_catalog.*<))"
    )
}

/// Match each incoming winner to at most one existing tuple. Complete row IDs
/// are not unique on keyless storage. Order equal IDs by their observable
/// images so a rescan in a different physical order need not rewrite them.
pub(crate) fn topk_merge_sql(
    quoted_table: &str,
    source_sql: &str,
    columns: &[String],
    keyless: bool,
) -> String {
    let col_list: Vec<String> = columns
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect();

    let update_set: Vec<String> = col_list
        .iter()
        .map(|c| format!("{c} = __pgt_topk_src.{c}"))
        .collect();

    let insert_cols: String = std::iter::once("__pgt_row_id".to_string())
        .chain(col_list.iter().cloned())
        .collect::<Vec<_>>()
        .join(", ");

    let insert_vals: String = std::iter::once("__pgt_topk_src.__pgt_row_id".to_string())
        .chain(col_list.iter().map(|c| format!("__pgt_topk_src.{c}")))
        .collect::<Vec<_>>()
        .join(", ");

    // Build an IS DISTINCT FROM check for change detection in WHEN MATCHED.
    let is_distinct_check = if col_list.is_empty() {
        "TRUE".to_string()
    } else {
        col_list
            .iter()
            .map(|c| {
                observable_change_sql(
                    &format!("{quoted_table}.{c}"),
                    &format!("__pgt_topk_src.{c}"),
                )
            })
            .collect::<Vec<_>>()
            .join(" OR ")
    };

    let (source, predicate) = if keyless {
        let vacant = |prefix: &str| {
            let mut name = prefix.to_string();
            while columns.contains(&name) {
                name.push('_');
            }
            name
        };
        let occurrence = vacant("__pgt_topk_occ");
        let rel = vacant("__pgt_topk_rel");
        let tid = vacant("__pgt_topk_tid");
        let image = col_list.join(", ");
        let ordinal = topk_ordinal(&image);
        // Physical locators are valid only within this statement. Include
        // tableoid because different partitions can have identical ctids.
        let source = format!(
            "SELECT incoming.*, stored.{rel}, stored.{tid} \
             FROM (SELECT q.*, {ordinal} AS {occurrence} FROM ({source_sql}) q) incoming \
             LEFT JOIN (SELECT __pgt_row_id, tableoid AS {rel}, ctid AS {tid}, \
                               {ordinal} AS {occurrence} FROM {quoted_table}) stored \
             USING (__pgt_row_id, {occurrence})"
        );
        let predicate = format!(
            "{quoted_table}.tableoid = __pgt_topk_src.{rel} \
             AND {quoted_table}.ctid = __pgt_topk_src.{tid} \
             AND {quoted_table}.__pgt_row_id = __pgt_topk_src.__pgt_row_id"
        );
        (source, predicate)
    } else {
        let predicate = format!(
            "pgtrickle.row_probe_v1({quoted_table}.__pgt_row_id) = pgtrickle.row_probe_v1(__pgt_topk_src.__pgt_row_id) \
             AND {quoted_table}.__pgt_row_id = __pgt_topk_src.__pgt_row_id"
        );
        (source_sql.to_string(), predicate)
    };
    format!(
        "MERGE INTO {quoted_table} \
         USING ({source}) AS __pgt_topk_src ON {predicate} \
         WHEN MATCHED AND ({is_distinct_check}) THEN \
           UPDATE SET {update_set} \
         WHEN NOT MATCHED THEN \
           INSERT ({insert_cols}) VALUES ({insert_vals}) \
         WHEN NOT MATCHED BY SOURCE THEN \
           DELETE",
        update_set = update_set.join(", "),
    )
}

pub fn execute_topk_refresh(st: &StreamTableMeta) -> Result<(i64, i64), PgTrickleError> {
    crate::api::prepare_distance_snapshot(st);
    // G12-ERM-1: Record the effective mode for this execution path.
    set_effective_mode("TOP_K");
    crate::refresh::set_last_rows_updated(0);

    // EC-25/EC-26: Ensure the internal_refresh flag is set so DML guard
    // triggers allow the refresh executor to modify the storage table.
    Spi::run("SET LOCAL pg_trickle.internal_refresh = 'true'")
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

    let schema = &st.pgt_schema;
    let name = &st.pgt_name;

    let topk_limit = st.topk_limit.ok_or_else(|| {
        PgTrickleError::InternalError("execute_topk_refresh called on non-TopK stream table".into())
    })?;
    let topk_order_by = st.topk_order_by.as_deref().ok_or_else(|| {
        PgTrickleError::InternalError("TopK stream table missing order_by metadata".into())
    })?;

    crate::refresh::with_stream_owner(st, || {
        crate::api::helpers::validate_stored_aggregate_admission(st)
    })?;
    let topk_query = st.materialization_query();
    // G12-2: TopK runtime validation — re-parse the submitted query
    // and verify the detected TopK pattern matches stored catalog metadata.
    // On mismatch, fall back to FULL refresh to prevent silent correctness issues.
    if let Err(reason) = crate::refresh::with_stream_owner(st, || {
        validate_topk_metadata(topk_query, topk_limit, topk_order_by, st.topk_offset)
            .map_err(PgTrickleError::InvalidArgument)
    }) {
        pgrx::warning!(
            "pg_trickle: TopK metadata inconsistency for {}.{}: {}. \
             Falling back to FULL refresh.",
            schema,
            name,
            reason,
        );
        set_effective_mode("FULL");
        return execute_full_refresh(st);
    }

    let quoted_table = format!(
        "\"{}\".\"{}\"",
        schema.replace('"', "\"\""),
        name.replace('"', "\"\""),
    );
    // The downstream occurrence diff must see the same populated snapshot.
    let pre_table_basename = format!("__pgt_pre_{}", st.pgt_id);
    let pre_select = format!("SELECT * FROM {quoted_table}");
    let pre_table = crate::refresh::prepare_owner_temp_table(st, &pre_table_basename, &pre_select)?;
    crate::refresh::with_stream_owner(st, || {
        Spi::run(&format!("INSERT INTO {pre_table} {pre_select}")) // nosemgrep: rust.spi.run.dynamic-format — table is quoted and source is a quoted storage relation.
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))
    })?;

    let downstream_cols = if has_downstream_st_consumers_checked(st.pgt_id)? {
        let cols = get_st_user_columns(st);
        if cols.is_empty() {
            return Err(PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "topk downstream capture".to_string(),
                reason: "downstream consumers require at least one user column".to_string(),
            });
        }
        Some(cols)
    } else {
        None
    };

    let source_sql = crate::refresh::with_stream_owner(st, || {
        Ok(crate::dvm::direct_full_refresh_insert_body(
            &st.defining_query,
            topk_query,
        ))
    })?;

    // Get column names from the storage table (excluding __pgt_row_id).
    let columns = crate::refresh::with_stream_owner(st, || {
        crate::dvm::get_defining_query_columns(&st.defining_query)
    })?;

    let merge_sql = topk_merge_sql(&quoted_table, &source_sql, &columns, st.has_keyless_source);

    with_stream_owner(st, || {
        Spi::connect_mut(|client| {
            client
                .update(&merge_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            Ok::<(), PgTrickleError>(())
        })
    })?;

    let col_list = columns
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>();
    let changed_columns = col_list
        .iter()
        .map(|col| observable_change_sql(&format!("t.{col}"), &format!("p.{col}")))
        .collect::<Vec<_>>()
        .join(" OR ");
    // Count net changes after triggers. Joining on identity alone makes
    // m old and n new duplicates look like m*n matches.
    let accounting_join = if st.has_keyless_source {
        let mut occurrence = "__pgt_topk_occ".to_string();
        while columns.contains(&occurrence) {
            occurrence.push('_');
        }
        let image = col_list.join(", ");
        let ordinal = topk_ordinal(&image);
        let numbered = |table: &str| {
            format!("(SELECT __pgt_row_id, {image}, {ordinal} AS {occurrence} FROM {table})")
        };
        format!(
            "{} t FULL JOIN {} p USING (__pgt_row_id, {occurrence})",
            numbered(&quoted_table),
            numbered(&pre_table),
        )
    } else {
        format!("{quoted_table} t FULL JOIN {pre_table} p USING (__pgt_row_id)")
    };
    let counts_sql = format!(
        "SELECT count(*) FILTER (WHERE p.__pgt_row_id IS NULL)::bigint, \
                count(*) FILTER (WHERE t.__pgt_row_id IS NULL)::bigint, \
                count(*) FILTER (WHERE t.__pgt_row_id IS NOT NULL \
                                  AND p.__pgt_row_id IS NOT NULL \
                                  AND ({changed_columns}))::bigint \
         FROM {accounting_join}"
    );
    let (rows_inserted, rows_deleted, rows_updated) = with_stream_owner(st, || {
        Spi::connect(|client| {
            let mut rows = client
                .select(&counts_sql, None, &[])
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let row = rows
                .next()
                .ok_or_else(|| PgTrickleError::RefreshFinalizationFailed {
                    pgt_id: st.pgt_id,
                    stage: "topk merge accounting".to_string(),
                    reason: "target change counts were not returned".to_string(),
                })?;
            Ok::<(i64, i64, i64), PgTrickleError>((
                row.get::<i64>(1)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(0),
                row.get::<i64>(2)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(0),
                row.get::<i64>(3)
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(0),
            ))
        })
    })?;
    crate::refresh::set_last_rows_updated(rows_updated);
    crate::refresh::set_last_ann_churn_operations(
        matches!(crate::cdc::has_user_triggers(st.pgt_relid), Ok(false))
            .then(|| {
                rows_inserted
                    .checked_add(rows_updated)
                    .and_then(|count| count.checked_add(rows_deleted))
            })
            .flatten(),
    );

    if let Some(cols) = downstream_cols {
        crate::refresh::capture_full_refresh_diff_to_st_buffer(st, &cols).map_err(|e| {
            PgTrickleError::RefreshFinalizationFailed {
                pgt_id: st.pgt_id,
                stage: "topk downstream capture".to_string(),
                reason: e.to_string(),
            }
        })?;
    }

    pgrx::debug1!(
        "[pg_trickle] TopK refresh of {}.{}: MERGE processed {} rows",
        schema,
        name,
        rows_inserted,
    );

    Ok((rows_inserted, rows_deleted))
}
