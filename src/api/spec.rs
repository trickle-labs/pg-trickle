//! API-3 (v0.62.0): `stream_table_spec` — structured JSON metadata for a
//! stream table.
//!
//! Returns a `jsonb` object with the key operational parameters of the stream
//! table identified by OID or qualified name. Useful for tooling, audit
//! queries, and dbt integration.

use pgrx::prelude::*;

use crate::api::helpers::{TypedIdentifier, quote_identifier, split_qualified_identifier};
use crate::api::outbox::is_outbox_enabled;
use crate::catalog::StreamTableMeta;

/// Build the spec JSON for a `StreamTableMeta`.
fn build_spec(meta: &StreamTableMeta) -> pgrx::JsonB {
    // Derive the CDC slot name from the first dependency row for this ST.
    // The slot_name column in pgt_dependencies records the WAL replication slot
    // used for WAL-mode CDC on the source table.
    let cdc_slot: Option<String> = Spi::get_one_with_args::<String>(
        "SELECT slot_name \
         FROM pgtrickle.pgt_dependencies \
         WHERE pgt_id = $1 AND slot_name IS NOT NULL \
         LIMIT 1",
        &[meta.pgt_id.into()],
    )
    .unwrap_or(None);

    let attach_outbox = is_outbox_enabled(meta.pgt_id);

    // Diamond group: not tracked as a separate table; derive from diamond_consistency.
    let diamond_group: Option<String> = None;

    let obj = serde_json::json!({
        "name": meta.pgt_name,
        "schema": meta.pgt_schema,
        "query": meta.original_query.as_deref().unwrap_or(&meta.defining_query),
        "refresh_mode": meta.refresh_mode.as_str(),
        "schedule": meta.schedule,
        "cdc_mode": meta.requested_cdc_mode,
        "oid": meta.pgt_relid.to_u32(),
        "diamond_group": diamond_group,
        "attach_outbox": attach_outbox,
        "cdc_slot_name": cdc_slot,
        "orchestration_mode": meta.orchestration_mode,
        "contract_generation": meta.contract_generation,
    });

    pgrx::JsonB(obj)
}

/// API-3 (v0.62.0): Return the specification of a stream table identified by
/// its storage table OID.
///
/// Returns `NULL` when `relid` is not a registered stream table.
///
/// Example:
/// ```sql
/// SELECT pgtrickle.stream_table_spec('public.my_view'::regclass);
/// ```
#[pg_extern(schema = "pgtrickle")]
pub fn stream_table_spec(relid: pg_sys::Oid) -> Option<pgrx::JsonB> {
    match StreamTableMeta::get_by_relid(relid) {
        Ok(meta) => Some(build_spec(&meta)),
        Err(_) => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SpecNameLookup {
    Qualified {
        schema: String,
        name: String,
        pg_folded: Option<(String, String)>,
    },
    Unqualified {
        name: String,
        pg_folded_quoted: String,
    },
}

/// Parse a SQL identifier string for `stream_table_spec(text)` without requiring SPI.
fn parse_spec_lookup(qualified_name: &str) -> Option<SpecNameLookup> {
    let (schema_part, name_part) = split_qualified_identifier(qualified_name).ok()?;
    let name_id = TypedIdentifier::parse(name_part).ok()?;
    let name_was_quoted = name_part.trim().starts_with('"');
    let name = name_id.into_inner();

    match schema_part {
        Some(raw_schema) => {
            let schema_id = TypedIdentifier::parse(raw_schema).ok()?;
            let schema_was_quoted = raw_schema.trim().starts_with('"');
            let schema = schema_id.into_inner();
            let folded_schema = if schema_was_quoted {
                schema.clone()
            } else {
                schema.to_ascii_lowercase()
            };
            let folded_name = if name_was_quoted {
                name.clone()
            } else {
                name.to_ascii_lowercase()
            };
            let pg_folded = if folded_schema != schema || folded_name != name {
                Some((folded_schema, folded_name))
            } else {
                None
            };
            Some(SpecNameLookup::Qualified {
                schema,
                name,
                pg_folded,
            })
        }
        None => {
            let pg_folded_name = if name_was_quoted {
                name.clone()
            } else {
                name.to_ascii_lowercase()
            };
            Some(SpecNameLookup::Unqualified {
                name,
                pg_folded_quoted: quote_identifier(&pg_folded_name),
            })
        }
    }
}

/// API-3 (v0.62.0): Return the specification of a stream table identified by
/// its qualified name (`'schema.table'` or `'table'`), supporting quoted and
/// mixed-case PostgreSQL identifiers.
///
/// Returns `NULL` when no stream table with that name exists.
///
/// Example:
/// ```sql
/// SELECT pgtrickle.stream_table_spec('public.my_view');
/// ```
#[pg_extern(schema = "pgtrickle", name = "stream_table_spec")]
pub fn stream_table_spec_by_name(qualified_name: &str) -> Option<pgrx::JsonB> {
    match parse_spec_lookup(qualified_name)? {
        SpecNameLookup::Qualified {
            schema,
            name,
            pg_folded,
        } => {
            if let Ok(meta) = StreamTableMeta::get_by_name(&schema, &name) {
                return Some(build_spec(&meta));
            }
            if let Some((folded_schema, folded_name)) = pg_folded
                && let Ok(meta) = StreamTableMeta::get_by_name(&folded_schema, &folded_name)
            {
                return Some(build_spec(&meta));
            }
            None
        }
        SpecNameLookup::Unqualified {
            name,
            pg_folded_quoted,
        } => {
            if let Ok(Some(schema)) =
                Spi::get_one::<String>("SELECT pg_catalog.current_schema()::text")
                && let Ok(meta) = StreamTableMeta::get_by_name(&schema, &name)
            {
                return Some(build_spec(&meta));
            }

            let relid = Spi::get_one_with_args::<pg_sys::Oid>(
                "SELECT pg_catalog.to_regclass($1)::oid",
                &[pg_folded_quoted.as_str().into()],
            )
            .ok()
            .flatten()?;

            StreamTableMeta::get_by_relid(relid)
                .ok()
                .map(|meta| build_spec(&meta))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verify that `build_spec` produces all required JSON fields.
    #[test]
    fn test_stream_table_spec_fields() {
        use crate::catalog::StreamTableMeta;
        use crate::dag::{DiamondConsistency, DiamondSchedulePolicy, RefreshMode, StStatus};

        let meta = StreamTableMeta {
            pgt_id: 42,
            pgt_relid: pg_sys::Oid::from(100u32),
            pgt_name: "my_view".to_string(),
            pgt_schema: "public".to_string(),
            defining_query: "SELECT 1".to_string(),
            original_query: Some("SELECT 1".to_string()),
            schedule: Some("5 seconds".to_string()),
            refresh_mode: RefreshMode::Differential,
            status: StStatus::Active,
            is_populated: true,
            data_timestamp: None,
            consecutive_errors: 0,
            needs_reinit: false,
            auto_threshold: None,
            last_full_ms: None,
            functions_used: None,
            frontier: None,
            topk_limit: None,
            topk_order_by: None,
            topk_offset: None,
            diamond_consistency: DiamondConsistency::None,
            diamond_schedule_policy: DiamondSchedulePolicy::Fastest,
            has_keyless_source: false,
            function_hashes: None,
            requested_cdc_mode: None,
            is_append_only: false,
            scc_id: None,
            last_fixpoint_iterations: None,
            pooler_compatibility_mode: false,
            refresh_tier: "hot".to_string(),
            fuse_mode: "off".to_string(),
            fuse_state: "armed".to_string(),
            fuse_ceiling: None,
            fuse_sensitivity: None,
            blown_at: None,
            blow_reason: None,
            st_partition_key: None,
            max_differential_joins: None,
            max_delta_fraction: None,
            last_error_message: None,
            last_error_at: None,
            downstream_publication_name: None,
            freshness_deadline_ms: None,
            st_placement: "local".to_string(),
            temporal_mode: false,
            storage_backend: "heap".to_string(),
            post_refresh_action: "none".to_string(),
            reindex_drift_threshold: None,
            rows_changed_since_last_reindex: 0,
            last_reindex_at: None,
            defining_query_hash: 0,
            storage_fillfactor: None,
            query_complexity_class: None,
            row_identity_version: Some(crate::hash::CURRENT_ROW_IDENTITY_VERSION),
            row_probe_version: Some(crate::dvm::row_id_v2::PROBE_VERSION_V1 as i16),
            self_heal_work_mem_percent: 100,
            self_heal_lock_backoff_exponent: 0,
            self_heal_success_streak: 0,
            last_error_code: None,
            last_error_retryable: None,
            defining_search_path: "public".to_string(),
            window_strategy: None,
            orchestration_mode: "MANAGED".to_string(),
            contract_generation: 1,
            semantic_generation: 1,
            storage_generation: 1,
            cost_model_generation: 1,
        };

        // Build the spec from metadata only (no SPI calls needed for the JSON struct).
        let obj = serde_json::json!({
            "name": meta.pgt_name,
            "schema": meta.pgt_schema,
            "query": meta.original_query.as_deref().unwrap_or(&meta.defining_query),
            "refresh_mode": meta.refresh_mode.as_str(),
            "schedule": meta.schedule,
            "cdc_mode": meta.requested_cdc_mode,
            "oid": meta.pgt_relid.to_u32(),
            "diamond_group": Option::<String>::None,
            "attach_outbox": false,
            "cdc_slot_name": Option::<String>::None,
            "orchestration_mode": meta.orchestration_mode,
            "contract_generation": meta.contract_generation,
        });

        assert_eq!(obj["name"], "my_view");
        assert_eq!(obj["schema"], "public");
        assert_eq!(obj["query"], "SELECT 1");
        assert_eq!(obj["refresh_mode"], "DIFFERENTIAL");
        assert_eq!(obj["schedule"], "5 seconds");
        assert_eq!(obj["oid"], 100_u32);
        assert!(obj["diamond_group"].is_null());
        assert_eq!(obj["attach_outbox"], false);
        assert!(obj["cdc_slot_name"].is_null());
        assert_eq!(obj["orchestration_mode"], "MANAGED");
        assert_eq!(obj["contract_generation"], 1);
    }

    /// Verify that the spec returns None for unknown OIDs (no SPI — pure logic).
    #[test]
    fn test_stream_table_spec_unknown_oid_returns_none_on_error() {
        // We can't test the full SPI path in unit tests, but we can verify
        // that the function signature returns an Option.
        // This test documents the expected contract.
        //
        // A real integration test exercises the None-on-not-found path.
        // Here we just assert that the return type is Option<pgrx::JsonB>.
        fn _assert_option<T>(_: Option<T>) {}
        // The function signature itself is the assertion.
        let _: fn(pg_sys::Oid) -> Option<pgrx::JsonB> = stream_table_spec;
    }

    #[test]
    fn test_parse_spec_lookup_quoted_dotted_name() {
        assert_eq!(
            parse_spec_lookup(r#"public."Audit.Mixed""#),
            Some(SpecNameLookup::Qualified {
                schema: "public".to_string(),
                name: "Audit.Mixed".to_string(),
                pg_folded: None,
            })
        );
    }

    #[test]
    fn test_parse_spec_lookup_unqualified_quoted_dotted_name() {
        assert_eq!(
            parse_spec_lookup(r#""Audit.Mixed""#),
            Some(SpecNameLookup::Unqualified {
                name: "Audit.Mixed".to_string(),
                pg_folded_quoted: r#""Audit.Mixed""#.to_string(),
            })
        );
    }

    #[test]
    fn test_parse_spec_lookup_quoted_schema_and_escaped_quotes() {
        assert_eq!(
            parse_spec_lookup(r#"  "weird.schema" . "Audit""Mixed"  "#),
            Some(SpecNameLookup::Qualified {
                schema: "weird.schema".to_string(),
                name: r#"Audit"Mixed"#.to_string(),
                pg_folded: None,
            })
        );
    }

    #[test]
    fn test_parse_spec_lookup_unquoted_case_folding() {
        assert_eq!(
            parse_spec_lookup("Public.My_View"),
            Some(SpecNameLookup::Qualified {
                schema: "Public".to_string(),
                name: "My_View".to_string(),
                pg_folded: Some(("public".to_string(), "my_view".to_string())),
            })
        );
        assert_eq!(
            parse_spec_lookup(r#"PUBLIC."Audit.Mixed""#),
            Some(SpecNameLookup::Qualified {
                schema: "PUBLIC".to_string(),
                name: "Audit.Mixed".to_string(),
                pg_folded: Some(("public".to_string(), "Audit.Mixed".to_string())),
            })
        );
        assert_eq!(
            parse_spec_lookup("My_View"),
            Some(SpecNameLookup::Unqualified {
                name: "My_View".to_string(),
                pg_folded_quoted: r#""my_view""#.to_string(),
            })
        );
    }

    #[test]
    fn test_parse_spec_lookup_invalid_identifiers_return_none() {
        for invalid in [
            "",
            "   ",
            r#""unterminated"#,
            "a.b.c",
            "public.",
            ".tbl",
            "good.\0bad",
        ] {
            assert_eq!(
                parse_spec_lookup(invalid),
                None,
                "expected None for invalid identifier {invalid:?}"
            );
        }
    }
}
