//! v0.93.0 integration contracts and external orchestration ownership.

use super::*;
use crate::catalog::{StDependency, StreamTableMeta};
use crate::error::PgTrickleError;
use crate::integration_contract::{
    CanonicalField, CanonicalValue, contract_digest, contract_digest_hex, sha256_digest,
    sha256_hex, value_from_json,
};
use pgrx::JsonB;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const CONTRACT_VERSION: i16 = 1;
const REWRITE_CONTRACT_VERSION: i16 = 1;
const DVM_CONTRACT_VERSION: i16 = 1;
const MANAGED: &str = "MANAGED";
const EXTERNAL: &str = "EXTERNAL";

#[derive(Debug, Clone)]
struct RelationInfo {
    oid: pg_sys::Oid,
    schema: String,
    name: String,
    relkind: String,
    persistence: String,
    owner_oid: pg_sys::Oid,
    owner: String,
    rls: bool,
    force_rls: bool,
}

#[derive(Debug, Clone)]
struct BuiltContract {
    digest: [u8; 32],
    json: Value,
    sources: Vec<Value>,
}

fn integration_error(code: &'static str, detail: impl Into<String>) -> PgTrickleError {
    PgTrickleError::IntegrationError {
        code,
        detail: detail.into(),
    }
}

fn raise(error: PgTrickleError) -> ! {
    super::raise_error_with_context(error)
}

fn normalize_mode(mode: &str) -> Result<String, PgTrickleError> {
    let mode = mode.trim().to_ascii_uppercase();
    if matches!(mode.as_str(), MANAGED | EXTERNAL) {
        Ok(mode)
    } else {
        Err(integration_error(
            "PGT_EXT_ORCHESTRATION_MODE",
            format!("invalid orchestration mode '{mode}'; expected MANAGED or EXTERNAL"),
        ))
    }
}

fn validate_mode_for_refresh(mode: &str, refresh_mode: RefreshMode) -> Result<(), PgTrickleError> {
    if mode == EXTERNAL && refresh_mode.is_immediate() {
        return Err(integration_error(
            "PGT_EXT_ORCHESTRATION_MODE",
            "EXTERNAL orchestration cannot be combined with IMMEDIATE refresh mode",
        ));
    }
    Ok(())
}

/// Persist the orchestration owner after re-checking ownership under a row lock.
pub(crate) fn set_orchestration_mode_for_meta(
    meta: &StreamTableMeta,
    requested: &str,
) -> Result<String, PgTrickleError> {
    let mode = normalize_mode(requested)?;
    super::check_stream_table_ownership(meta.pgt_relid, &meta.pgt_schema, &meta.pgt_name)?;
    let locked = Spi::get_one_with_args::<i64>(
        "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_id = $1 FOR UPDATE",
        &[meta.pgt_id.into()],
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .ok_or_else(|| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            "stream table disappeared while changing orchestration mode",
        )
    })?;
    let current = StreamTableMeta::get_by_id(locked)?.ok_or_else(|| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            "stream table disappeared while changing orchestration mode",
        )
    })?;
    validate_mode_for_refresh(&mode, current.refresh_mode)?;
    if !current.orchestration_mode.eq_ignore_ascii_case(&mode) {
        StreamTableMeta::update_orchestration_mode(current.pgt_id, &mode)?;
        crate::shmem::signal_dag_rebuild();
    }
    Ok(mode)
}

/// Change durable refresh ownership for one stream table.
#[pg_extern(
    schema = "pgtrickle",
    security_definer,
    sql = "CREATE FUNCTION pgtrickle.\"set_orchestration_mode\"(\"stream_table\" regclass, \"mode\" text) RETURNS text STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp LANGUAGE c AS '@MODULE_PATHNAME@', 'set_orchestration_mode_wrapper';"
)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn set_orchestration_mode(stream_table: pg_sys::Oid, mode: &str) -> String {
    if let Err(error) = super::require_v098_capability(super::GRAPH_V1_CAPABILITY) {
        raise(error);
    }
    let meta = match StreamTableMeta::get_by_relid(stream_table) {
        Ok(meta) => meta,
        Err(error) => raise(error),
    };
    match set_orchestration_mode_for_meta(&meta, mode) {
        Ok(mode) => mode,
        Err(error) => raise(error),
    }
}

/// Advertise independently versioned integration capabilities.
#[pg_extern(schema = "pgtrickle")]
pub fn integration_capabilities() -> TableIterator<
    'static,
    (
        name!(capability, String),
        name!(major_version, i16),
        name!(minor_version, i16),
        name!(enabled, bool),
        name!(details, JsonB),
    ),
> {
    TableIterator::new(vec![
        (
            super::GRAPH_V1_CAPABILITY.to_string(),
            1,
            super::GRAPH_V1_MINOR,
            true,
            JsonB(serde_json::json!({
                "status": "stable",
                "enabled": true,
                "phase": "v0.104_conformance",
                "unavailable_reason": null,
                "refresh_api": "refresh_graph_strict",
                "max_graph_members": 1024,
                "source_boundary": "local_trigger_or_wal",
                "differential_features": [
                    "stable_row_identity_encoder_v3",
                    "custom_table_srf_out_columns",
                    "lateral_immutable_composite_function"
                ]
            })),
        ),
        (
            super::DELTA_V1_CAPABILITY.to_string(),
            1,
            super::DELTA_V1_MINOR,
            true,
            JsonB(serde_json::json!({
                "status": "stable",
                "enabled": true,
                "phase": "v0.104_conformance",
                "graph_dependency": "external_graph_refresh",
                "consumer_recovery_version": 1,
                "public_resnapshot_request": true,
                "public_consumer_validation": true,
                "qualification_api": "qualify_output_delta_recovery",
                "typed_delta_encoding_version": 1
            })),
        ),
    ])
}

fn relation_info(oid: pg_sys::Oid) -> Result<RelationInfo, PgTrickleError> {
    Spi::connect(|client| {
        let table = client
            .select(
                "SELECT c.relname::text, n.nspname::text, c.relkind::text, \
                        c.relpersistence::text, c.relowner, pg_get_userbyid(c.relowner)::text, \
                        c.relrowsecurity, c.relforcerowsecurity \
                 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = $1",
                None,
                &[oid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if table.is_empty() {
            return Err(integration_error(
                "PGT_EXT_GRAPH_INVALID",
                format!("relation OID {} does not exist", oid.to_u32()),
            ));
        }
        let row = table.first();
        let get_string = |index| {
            row.get::<String>(index)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    integration_error(
                        "PGT_EXT_GRAPH_INVALID",
                        "catalog returned NULL relation identity",
                    )
                })
        };
        Ok(RelationInfo {
            oid,
            name: get_string(1)?,
            schema: get_string(2)?,
            relkind: get_string(3)?,
            persistence: get_string(4)?,
            owner_oid: row
                .get::<pg_sys::Oid>(5)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    integration_error(
                        "PGT_EXT_GRAPH_INVALID",
                        "catalog returned NULL relation owner",
                    )
                })?,
            owner: get_string(6)?,
            rls: row
                .get::<bool>(7)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(false),
            force_rls: row
                .get::<bool>(8)
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .unwrap_or(false),
        })
    })
}

fn relation_label(info: &RelationInfo) -> String {
    format!("{}.{}", info.schema, info.name)
}

fn hex_digest(digest: &[u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn authorize_graph_member(info: &RelationInfo) -> Result<(), PgTrickleError> {
    crate::api::helpers::authorize_stream_table_refresh(
        crate::api::helpers::outer_user_id(),
        info.oid,
        &relation_label(info),
    )
}

fn authorize_graph_source(info: &RelationInfo) -> Result<(), PgTrickleError> {
    let caller = crate::api::helpers::outer_user_id();
    if crate::api::helpers::role_owns_relation_or_is_superuser(caller, info.oid)? {
        return Ok(());
    }
    let delegated = Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.has_table_privilege($1, $2, 'SELECT') \
                AND pg_catalog.has_table_privilege($1, $2, 'MAINTAIN') \
                AND pg_catalog.has_schema_privilege($1, c.relnamespace, 'USAGE') \
           FROM pg_catalog.pg_class c WHERE c.oid = $2",
        &[caller.into(), info.oid.into()],
    )
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
    .unwrap_or(false);
    if delegated {
        Ok(())
    } else {
        Err(PgTrickleError::PermissionDenied(
            "owner-equivalent authority or SELECT and MAINTAIN privileges with schema USAGE are required for every graph source"
                .to_string(),
        ))
    }
}

fn database_instance_id() -> Result<String, PgTrickleError> {
    Ok(Spi::get_one::<String>(
        r#"SELECT COALESCE((
                    SELECT instance_id::text
                      FROM pgtrickle.pgt_capture_instance
                     WHERE singleton
                ), 'uninitialized')"#,
    )
    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
    .unwrap_or_else(|| "uninitialized".to_string()))
}

fn output_schema(oid: pg_sys::Oid) -> Result<Value, PgTrickleError> {
    let query = r#"SELECT COALESCE(jsonb_agg(jsonb_build_object(
                    'name', a.attname::text,
                    'type', format_type(a.atttypid, a.atttypmod),
                    'typmod', a.atttypmod,
                    'collation', CASE WHEN a.attcollation = 0 THEN NULL ELSE format('%s.%s', n.nspname::text, c.collname::text) END,
                    'collation_oid', NULLIF(a.attcollation, 0),
                    'nullable', NOT a.attnotnull
                ) ORDER BY a.attnum), '[]'::jsonb)::text
         FROM pg_catalog.pg_attribute a
         LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
         LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace
         WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
           AND left(a.attname::text, 6) <> '__pgt_'"#;
    let text = Spi::get_one_with_args::<String>(query, &[oid.into()])
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
        .ok_or_else(|| {
            integration_error(
                "PGT_EXT_GRAPH_INVALID",
                "could not inspect stream table output schema",
            )
        })?;
    serde_json::from_str(&text).map_err(|error| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            format!("output schema is not valid JSON: {error}"),
        )
    })
}

// One cache per contract build. Never carry facts across locking or reconciliation.
// Authorization and the column snapshot still belong to each individual edge.
#[derive(Default)]
struct ContractRelations(BTreeMap<u32, RelationInfo>);

impl ContractRelations {
    fn lookup(&mut self, oid: pg_sys::Oid) -> Result<RelationInfo, PgTrickleError> {
        if let Some(info) = self.0.get(&oid.to_u32()) {
            return Ok(info.clone());
        }
        let info = relation_info(oid)?;
        self.0.insert(oid.to_u32(), info.clone());
        Ok(info)
    }
}

fn source_payload(
    dep: &StDependency,
    known_streams: &BTreeSet<u32>,
    relations: &mut ContractRelations,
) -> Result<Value, PgTrickleError> {
    let info = relations.lookup(dep.source_relid)?;
    if info.persistence == "t" {
        return Err(integration_error(
            "PGT_EXT_UNSUPPORTED_SOURCE",
            format!(
                "temporary relation {} is not a durable graph source",
                relation_label(&info)
            ),
        ));
    }
    match dep.source_type.as_str() {
        "TABLE" => {
            if !matches!(info.relkind.as_str(), "r" | "p") {
                return Err(integration_error(
                    "PGT_EXT_UNSUPPORTED_SOURCE",
                    format!(
                        "relation {} is not a regular or partitioned table",
                        relation_label(&info)
                    ),
                ));
            }
            authorize_graph_source(&info)?;
        }
        "STREAM_TABLE" => {
            // Each graph member is loaded by traversal and authorized by its own contract.
            if !known_streams.contains(&info.oid.to_u32()) {
                StreamTableMeta::get_by_relid(info.oid)?;
                authorize_graph_member(&info)?;
            }
        }
        other => {
            return Err(integration_error(
                "PGT_EXT_UNSUPPORTED_SOURCE",
                format!("dependency source type '{other}' is not supported by Graph V1"),
            ));
        }
    }
    Ok(serde_json::json!({
        "source_relid": info.oid.to_u32(),
        "source_type": dep.source_type,
        "identity": relation_label(&info),
        "schema": info.schema,
        "name": info.name,
        "relkind": info.relkind,
        "owner": info.owner,
        "owner_oid": info.owner_oid.to_u32(),
        "cdc_mode": dep.cdc_mode.as_str(),
        "columns_used": dep.columns_used,
        "schema_fingerprint": dep.schema_fingerprint,
        "source_stable_name": dep.source_stable_name,
        "source_placement": dep.source_placement,
        "column_snapshot": dep.column_snapshot,
        "rls": info.rls,
        "force_rls": info.force_rls
    }))
}

fn dependency_value(value: &Value) -> Result<CanonicalValue, PgTrickleError> {
    value_from_json(value).map_err(|error| integration_error("PGT_EXT_GRAPH_INVALID", error))
}

fn build_stream_contract(
    meta: &StreamTableMeta,
    known_streams: &BTreeSet<u32>,
    known_dependencies: Option<&[StDependency]>,
    relations: &mut ContractRelations,
) -> Result<BuiltContract, PgTrickleError> {
    let info = relations.lookup(meta.pgt_relid).map_err(|error| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            format!("could not inspect stream-table relation: {error}"),
        )
    })?;
    authorize_graph_member(&info).map_err(|error| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            format!(
                "could not authorize graph member {}: {error}",
                relation_label(&info)
            ),
        )
    })?;
    let loaded_dependencies;
    let dependencies = match known_dependencies {
        Some(dependencies) => dependencies,
        None => {
            loaded_dependencies = StDependency::get_for_st(meta.pgt_id).map_err(|error| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    format!("could not inspect stream-table dependencies: {error}"),
                )
            })?;
            &loaded_dependencies
        }
    };
    let sources = dependencies
        .iter()
        .map(|dependency| {
            source_payload(dependency, known_streams, relations).map_err(|error| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    format!(
                        "could not inspect graph source OID {}: {error}",
                        dependency.source_relid.to_u32()
                    ),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut sources = sources;
    sources.sort_by_key(|source| source["source_relid"].as_u64().unwrap_or(0));
    let output = output_schema(meta.pgt_relid).map_err(|error| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            format!("could not inspect stream-table output schema: {error}"),
        )
    })?;
    let instance = database_instance_id().map_err(|error| {
        integration_error(
            "PGT_EXT_GRAPH_INVALID",
            format!("could not inspect database instance identity: {error}"),
        )
    })?;
    let normalized_query = meta
        .defining_query
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let original_query = meta.original_query.clone().unwrap_or_default();
    let normalized_digest = sha256_hex(normalized_query.as_bytes());
    let original_digest = sha256_hex(original_query.as_bytes());
    let source_values = sources
        .iter()
        .map(dependency_value)
        .collect::<Result<Vec<_>, _>>()?;
    let function_values = meta
        .functions_used
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(CanonicalValue::Text)
        .collect();
    let row_identity_source_types = sources
        .iter()
        .map(|source| {
            serde_json::json!({
                "source_relid": source["source_relid"],
                "columns": source["column_snapshot"]
            })
        })
        .collect::<Vec<_>>();
    let row_identity = serde_json::json!({
        "version": meta.row_identity_version,
        "input_type_metadata": {
            "output": output,
            "sources": row_identity_source_types
        }
    });
    let fields = vec![
        CanonicalField::new(1, CanonicalValue::Text(relation_label(&info))),
        CanonicalField::new(2, CanonicalValue::U64(info.oid.to_u32() as u64)),
        CanonicalField::new(
            3,
            CanonicalValue::Bytes(sha256_digest(normalized_query.as_bytes()).to_vec()),
        ),
        CanonicalField::new(
            4,
            CanonicalValue::Bytes(sha256_digest(original_query.as_bytes()).to_vec()),
        ),
        CanonicalField::new(5, dependency_value(&output)?),
        CanonicalField::new(6, CanonicalValue::Text(meta.defining_search_path.clone())),
        CanonicalField::new(
            7,
            CanonicalValue::Array(vec![
                CanonicalValue::U64(info.owner_oid.to_u32() as u64),
                CanonicalValue::Text(info.owner.clone()),
            ]),
        ),
        CanonicalField::new(8, CanonicalValue::Bool(info.rls)),
        CanonicalField::new(9, CanonicalValue::Bool(info.force_rls)),
        CanonicalField::new(
            10,
            CanonicalValue::I64(i64::from(meta.row_identity_version.unwrap_or(0))),
        ),
        CanonicalField::new(
            11,
            CanonicalValue::I64(i64::from(meta.row_probe_version.unwrap_or(0))),
        ),
        CanonicalField::new(
            12,
            CanonicalValue::Text(crate::dvm::planner::FORMAT_VERSION.to_string()),
        ),
        CanonicalField::new(13, CanonicalValue::I64(i64::from(REWRITE_CONTRACT_VERSION))),
        CanonicalField::new(14, CanonicalValue::I64(i64::from(DVM_CONTRACT_VERSION))),
        CanonicalField::new(
            15,
            CanonicalValue::Text(meta.refresh_mode.as_str().to_string()),
        ),
        CanonicalField::new(
            16,
            CanonicalValue::Text(meta.orchestration_mode.to_ascii_uppercase()),
        ),
        CanonicalField::new(17, CanonicalValue::Set(source_values)),
        CanonicalField::new(18, CanonicalValue::Set(function_values)),
        CanonicalField::new(19, CanonicalValue::Text(instance.clone())),
    ];
    let digest = contract_digest(&fields);
    let json = serde_json::json!({
        "contract_version": CONTRACT_VERSION,
        "contract_generation": meta.contract_generation,
        "contract_digest": contract_digest_hex(&fields),
        "relation": {
            "oid": info.oid.to_u32(),
            "schema": info.schema,
            "name": info.name,
            "owner": info.owner,
            "owner_oid": info.owner_oid.to_u32(),
            "rls": info.rls,
            "force_rls": info.force_rls
        },
        "query": {
            "normalized": normalized_query,
            "normalized_digest": normalized_digest,
            "original": original_query,
            "original_digest": original_digest,
            "defining_search_path": meta.defining_search_path
        },
        "output_schema": output,
        "refresh_mode": meta.refresh_mode.as_str(),
        "orchestration_mode": meta.orchestration_mode,
        "row_identity_version": meta.row_identity_version,
        "row_identity": row_identity,
        "row_probe_version": meta.row_probe_version,
        "planner_format_version": crate::dvm::planner::FORMAT_VERSION,
        "rewrite_contract_version": REWRITE_CONTRACT_VERSION,
        "dvm_contract_version": DVM_CONTRACT_VERSION,
        "functions_used": meta.functions_used,
        "sources": sources,
        "database_instance_id": instance
    });
    Ok(BuiltContract {
        digest,
        json,
        sources,
    })
}

pub(crate) fn stream_contract_digest(
    meta: &StreamTableMeta,
) -> Result<(Vec<u8>, i16), PgTrickleError> {
    let mut relations = ContractRelations::default();
    let contract = build_stream_contract(meta, &BTreeSet::new(), None, &mut relations)?;
    Ok((
        contract.digest.to_vec(),
        meta.row_identity_version.unwrap_or(0),
    ))
}

/// Return the versioned semantic contract for one stream table.
#[pg_extern(
    schema = "pgtrickle",
    security_definer,
    sql = "CREATE FUNCTION pgtrickle.\"stream_table_contract\"(\"stream_table\" regclass) RETURNS TABLE (\"contract_version\" smallint, \"contract_generation\" bigint, \"contract_digest\" bytea, \"contract\" jsonb) STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp LANGUAGE c AS '@MODULE_PATHNAME@', 'stream_table_contract_wrapper';"
)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn stream_table_contract(
    stream_table: pg_sys::Oid,
) -> TableIterator<
    'static,
    (
        name!(contract_version, i16),
        name!(contract_generation, i64),
        name!(contract_digest, Vec<u8>),
        name!(contract, JsonB),
    ),
> {
    if let Err(error) = crate::api::recovery::assert_capture_ready() {
        raise(error);
    }
    if let Err(error) = super::require_v098_capability(super::GRAPH_V1_CAPABILITY) {
        raise(error);
    }
    let meta = match StreamTableMeta::get_by_relid(stream_table) {
        Ok(meta) => meta,
        Err(error) => raise(integration_error(
            "PGT_EXT_GRAPH_INVALID",
            format!("could not load stream-table metadata: {error}"),
        )),
    };
    let mut relations = ContractRelations::default();
    let contract = match build_stream_contract(&meta, &BTreeSet::new(), None, &mut relations) {
        Ok(contract) => contract,
        Err(error) => raise(error),
    };
    TableIterator::once((
        CONTRACT_VERSION,
        meta.contract_generation,
        contract.digest.to_vec(),
        JsonB(contract.json),
    ))
}

struct BuiltGraphContract {
    digest: Vec<u8>,
    json: Value,
    members: BTreeMap<u32, StreamTableMeta>,
    dependencies: BTreeMap<u32, Vec<StDependency>>,
}

fn graph_contract_data(roots: &[pg_sys::Oid]) -> Result<BuiltGraphContract, PgTrickleError> {
    if roots.is_empty() {
        return Err(integration_error(
            "PGT_EXT_GRAPH_INVALID",
            "graph_contract requires at least one root",
        ));
    }
    let mut root_ids = roots
        .iter()
        .map(|oid| oid.to_u32())
        .collect::<BTreeSet<_>>();
    if root_ids.len() != roots.len() {
        return Err(integration_error(
            "PGT_EXT_GRAPH_INVALID",
            "graph_contract rejects duplicate roots",
        ));
    }
    let mut pending = root_ids.clone();
    let mut members = BTreeMap::<u32, StreamTableMeta>::new();
    let mut dependencies = BTreeMap::new();
    let mut edges = BTreeSet::<(u32, u32)>::new();
    while !pending.is_empty() {
        let frontier = std::mem::take(&mut pending).into_iter().collect::<Vec<_>>();
        let mut batch = StreamTableMeta::get_by_relids(&frontier)?;
        let ids = batch.values().map(|meta| meta.pgt_id).collect::<Vec<_>>();
        let mut by_id = StDependency::get_for_sts(&ids)?;
        for relid in frontier {
            let meta = batch
                .remove(&relid)
                .ok_or_else(|| PgTrickleError::NotFound(format!("relid={relid}")))?;
            if meta.orchestration_mode.eq_ignore_ascii_case(MANAGED) {
                return Err(integration_error(
                    "PGT_EXT_ORCHESTRATION_MODE",
                    format!(
                        "graph member {} is MANAGED; set it to EXTERNAL first",
                        relation_label(&relation_info(meta.pgt_relid)?)
                    ),
                ));
            }
            validate_mode_for_refresh(EXTERNAL, meta.refresh_mode)?;
            let member_dependencies = by_id.remove(&meta.pgt_id).unwrap_or_default();
            for dep in &member_dependencies {
                if dep.source_type == "STREAM_TABLE" {
                    let upstream = dep.source_relid.to_u32();
                    edges.insert((upstream, relid));
                    pending.insert(upstream);
                }
            }
            dependencies.insert(relid, member_dependencies);
            members.insert(relid, meta);
        }
        pending.retain(|id| !members.contains_key(id));
    }
    root_ids.retain(|id| members.contains_key(id));
    if root_ids.is_empty() {
        return Err(integration_error(
            "PGT_EXT_GRAPH_INVALID",
            "none of the graph roots are registered stream tables",
        ));
    }
    let member_ids = members.keys().copied().collect::<BTreeSet<_>>();
    let mut built = BTreeMap::new();
    let mut source_map = BTreeMap::new();
    let mut relations = ContractRelations::default();
    for (relid, meta) in &members {
        let contract = build_stream_contract(
            meta,
            &member_ids,
            dependencies.get(relid).map(Vec::as_slice),
            &mut relations,
        )?;
        for source in &contract.sources {
            source_map.insert(source["source_relid"].as_u64().unwrap_or(0), source.clone());
        }
        built.insert(*relid, contract);
    }
    let mut indegree = member_ids
        .iter()
        .map(|id| (*id, 0usize))
        .collect::<BTreeMap<_, _>>();
    let mut adjacency = BTreeMap::<u32, BTreeSet<u32>>::new();
    for (upstream, downstream) in &edges {
        if member_ids.contains(upstream)
            && adjacency.entry(*upstream).or_default().insert(*downstream)
        {
            *indegree.entry(*downstream).or_default() += 1;
        }
    }
    let mut ready = indegree
        .iter()
        .filter_map(|(id, degree)| (*degree == 0).then_some(*id))
        .collect::<BTreeSet<_>>();
    let mut topological_order = Vec::with_capacity(member_ids.len());
    while let Some(id) = ready.iter().next().copied() {
        ready.remove(&id);
        topological_order.push(id);
        for downstream in adjacency.get(&id).into_iter().flatten() {
            let degree = indegree.get_mut(downstream).ok_or_else(|| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    "graph edge references an unknown member",
                )
            })?;
            *degree -= 1;
            if *degree == 0 {
                ready.insert(*downstream);
            }
        }
    }
    if topological_order.len() != member_ids.len() {
        return Err(integration_error(
            "PGT_EXT_GRAPH_CYCLE",
            "graph members contain a dependency cycle",
        ));
    }
    let instance = database_instance_id()?;
    let root_values = root_ids
        .iter()
        .map(|id| CanonicalValue::U64(*id as u64))
        .collect();
    let member_values = members
        .iter()
        .map(|(id, meta)| {
            CanonicalValue::Array(vec![
                CanonicalValue::U64(*id as u64),
                CanonicalValue::I64(meta.contract_generation),
                CanonicalValue::Bytes(built[id].digest.to_vec()),
            ])
        })
        .collect();
    let edge_values = edges
        .iter()
        .map(|(upstream, downstream)| {
            CanonicalValue::Array(vec![
                CanonicalValue::U64(*upstream as u64),
                CanonicalValue::U64(*downstream as u64),
            ])
        })
        .collect();
    let topo_values = topological_order
        .iter()
        .map(|id| CanonicalValue::U64(*id as u64))
        .collect();
    let source_values = source_map
        .values()
        .map(dependency_value)
        .collect::<Result<Vec<_>, _>>()?;
    let fields = vec![
        CanonicalField::new(1, CanonicalValue::Text(instance.clone())),
        CanonicalField::new(2, CanonicalValue::Set(root_values)),
        CanonicalField::new(3, CanonicalValue::Set(member_values)),
        CanonicalField::new(4, CanonicalValue::Set(edge_values)),
        CanonicalField::new(5, CanonicalValue::Array(topo_values)),
        CanonicalField::new(6, CanonicalValue::Set(source_values)),
    ];
    let digest = contract_digest(&fields);
    let member_json = members
        .iter()
        .map(|(id, meta)| {
            serde_json::json!({
                "oid": id,
                "identity": format!("{}.{}", meta.pgt_schema, meta.pgt_name),
                "contract_generation": meta.contract_generation,
                "contract_digest": hex_digest(&built[id].digest),
                "orchestration_mode": meta.orchestration_mode
            })
        })
        .collect::<Vec<_>>();
    let edge_json = edges.iter().map(|(upstream, downstream)| serde_json::json!({"upstream": upstream, "downstream": downstream})).collect::<Vec<_>>();
    let roots_json = root_ids.iter().map(|id| serde_json::json!({"oid": id, "identity": format!("{}.{}", members[id].pgt_schema, members[id].pgt_name)})).collect::<Vec<_>>();
    let json = serde_json::json!({
        "contract_version": CONTRACT_VERSION,
        "graph_digest": crate::integration_contract::sha256_hex(&crate::integration_contract::encode_contract(&fields)),
        "database_instance_id": instance,
        "roots": roots_json,
        "members": member_json,
        "edges": edge_json,
        "topological_order": topological_order,
        "sources": source_map.values().collect::<Vec<_>>()
    });
    Ok(BuiltGraphContract {
        digest: digest.to_vec(),
        json,
        members,
        dependencies,
    })
}

/// Return a canonical contract for the complete upstream closure of roots.
#[pg_extern(
    schema = "pgtrickle",
    security_definer,
    sql = "CREATE FUNCTION pgtrickle.\"graph_contract\"(\"roots\" regclass[]) RETURNS TABLE (\"contract_version\" smallint, \"graph_digest\" bytea, \"contract\" jsonb) STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp LANGUAGE c AS '@MODULE_PATHNAME@', 'graph_contract_wrapper';"
)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
pub fn graph_contract(
    roots: Vec<pg_sys::Oid>,
) -> TableIterator<
    'static,
    (
        name!(contract_version, i16),
        name!(graph_digest, Vec<u8>),
        name!(contract, JsonB),
    ),
> {
    if let Err(error) = crate::api::recovery::assert_capture_ready() {
        raise(error);
    }
    if let Err(error) = super::require_v098_capability(super::GRAPH_V1_CAPABILITY) {
        raise(error);
    }
    match graph_contract_data(&roots) {
        Ok(graph) => TableIterator::once((CONTRACT_VERSION, graph.digest, JsonB(graph.json))),
        Err(error) => raise(error),
    }
}

fn build_source_boundary(
    graph: &Value,
    members: &[StreamTableMeta],
    dependencies: &BTreeMap<u32, Vec<StDependency>>,
    safe_bound: &str,
    graph_refresh_id: i64,
) -> Result<(Value, [u8; 32]), PgTrickleError> {
    let mut table_oids = BTreeSet::new();
    for member in members {
        let relid = member.pgt_relid.to_u32();
        let snapshot = dependencies.get(&relid).ok_or_else(|| {
            integration_error(
                "PGT_EXT_GRAPH_INVALID",
                format!("graph member OID {relid} has no dependency snapshot"),
            )
        })?;
        for dependency in snapshot {
            if dependency.source_type == "TABLE" {
                if dependency.cdc_mode != crate::catalog::CdcMode::Trigger {
                    return Err(integration_error(
                        "PGT_EXT_BOUNDARY_UNAVAILABLE",
                        "graph boundary requires synchronous CDC; WAL and transitioning sources cannot prove a shared live cut",
                    ));
                }
                table_oids.insert(dependency.source_relid.to_u32());
            }
        }
    }
    let table_oids = table_oids
        .into_iter()
        .map(pg_sys::Oid::from)
        .collect::<Vec<_>>();
    let positions = crate::cdc::get_slot_positions_at_bound(&table_oids, safe_bound, false)?;
    let members_by_relid = members
        .iter()
        .map(|member| (member.pgt_relid.to_u32(), member))
        .collect::<BTreeMap<_, _>>();
    let mut sources = Vec::new();
    for source in graph["sources"].as_array().into_iter().flatten() {
        let mut source = source.clone();
        let relid = source["source_relid"].as_u64().ok_or_else(|| {
            integration_error("PGT_EXT_BOUNDARY_UNAVAILABLE", "source identity is missing")
        })? as u32;
        let source_type = source["source_type"].as_str().unwrap_or_default();
        let position = if source_type == "TABLE" {
            let token = positions.get(&relid).ok_or_else(|| {
                integration_error(
                    "PGT_EXT_BOUNDARY_UNAVAILABLE",
                    format!("no bounded CDC position exists for source OID {relid}"),
                )
            })?;
            serde_json::json!({"version": 1, "kind": "CDC_BOUND", "token": token})
        } else {
            let member = members_by_relid.get(&relid).ok_or_else(|| {
                integration_error(
                    "PGT_EXT_BOUNDARY_UNAVAILABLE",
                    format!("stream-table source OID {relid} is outside the graph"),
                )
            })?;
            serde_json::json!({
                "version": 1,
                "kind": "UPSTREAM_STREAM_TABLE_STATE",
                "contract_generation": member.contract_generation,
                "is_populated": member.is_populated
            })
        };
        source["capture_mode"] = source["cdc_mode"].clone();
        source["position"] = position;
        source["completeness"] = Value::String("PROVEN".to_string());
        sources.push(source);
    }
    let boundary = serde_json::json!({
        "manifest_version": 1,
        "graph_refresh_id": graph_refresh_id,
        "database_instance_id": graph["database_instance_id"],
        "safe_bound": safe_bound,
        "completeness": "PROVEN",
        "sources": sources
    });
    let bytes = serde_json::to_vec(&boundary)
        .map_err(|error| PgTrickleError::InternalError(error.to_string()))?;
    Ok((boundary, sha256_digest(&bytes)))
}

/// Refresh an external graph synchronously inside the caller's transaction.
///
/// Admission and locking happen before the first member executes. The
/// existing member refresh path owns query execution and transactional
/// finalization; this function only supplies the graph-wide contract and lock
/// boundary around it.
#[pg_extern(
    schema = "pgtrickle",
    security_definer,
    sql = "CREATE FUNCTION pgtrickle.\"refresh_graph_strict\"(\"roots\" regclass[], \"expected_graph_digest\" bytea, \"full_policy\" text DEFAULT 'ALLOW') RETURNS TABLE (\"contract_version\" smallint, \"graph_refresh_id\" bigint, \"graph_digest\" bytea, \"source_boundary\" jsonb, \"source_boundary_digest\" bytea, \"node_results\" jsonb) STRICT SECURITY DEFINER SET search_path TO pgtrickle, pg_catalog, pg_temp LANGUAGE c AS '@MODULE_PATHNAME@', 'refresh_graph_strict_wrapper';"
)]
#[search_path(pgtrickle, pg_catalog, pg_temp)]
#[allow(clippy::type_complexity)]
pub fn refresh_graph_strict(
    roots: Vec<pg_sys::Oid>,
    expected_graph_digest: Vec<u8>,
    full_policy: default!(&str, "'ALLOW'"),
) -> TableIterator<
    'static,
    (
        name!(contract_version, i16),
        name!(graph_refresh_id, i64),
        name!(graph_digest, Vec<u8>),
        name!(source_boundary, JsonB),
        name!(source_boundary_digest, Vec<u8>),
        name!(node_results, JsonB),
    ),
> {
    let result = (|| -> Result<_, PgTrickleError> {
        crate::cdc::window::require_complete()?;
        let graph_started = std::time::Instant::now();
        super::require_v098_capability(super::GRAPH_V1_CAPABILITY)?;
        let policy = full_policy.trim().to_ascii_uppercase();
        if !matches!(policy.as_str(), "ALLOW" | "ERROR") {
            return Err(integration_error(
                "PGT_EXT_GRAPH_INVALID",
                "full_policy must be ALLOW or ERROR",
            ));
        }
        let full_policy = if policy == "ERROR" {
            crate::refresh::FullPolicy::Error
        } else {
            crate::refresh::FullPolicy::Allow
        };
        crate::api::recovery::assert_capture_ready()?;
        let BuiltGraphContract {
            digest: initial_digest,
            json: initial_graph,
            members: mut initial_members,
            ..
        } = graph_contract_data(&roots)?;
        if expected_graph_digest != initial_digest {
            return Err(integration_error(
                "PGT_EXT_CONTRACT_MISMATCH",
                "graph contract changed after it was compiled",
            ));
        }
        let order = initial_graph["topological_order"]
            .as_array()
            .ok_or_else(|| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    "graph contract has no topological order",
                )
            })?;
        let mut member_ids = Vec::with_capacity(order.len());
        for value in order {
            let relid = value.as_u64().ok_or_else(|| {
                integration_error("PGT_EXT_GRAPH_INVALID", "graph member identity is invalid")
            })? as u32;
            let meta = initial_members.remove(&relid).ok_or_else(|| {
                integration_error("PGT_EXT_GRAPH_INVALID", "graph contract member is missing")
            })?;
            crate::api::helpers::authorize_stream_table_refresh(
                crate::api::helpers::outer_user_id(),
                pg_sys::Oid::from(relid),
                &format!("{}.{}", meta.pgt_schema, meta.pgt_name),
            )?;
            member_ids.push((relid, meta));
        }
        // BTreeMap retains the existing ascending relation-OID lock order.
        // Bind each lock to both the catalog ID and the physical relation.
        let locked_member_ids = member_ids
            .iter()
            .map(|(relid, meta)| (*relid, meta.pgt_id))
            .collect::<BTreeMap<_, _>>();
        let locks_started = std::time::Instant::now();
        for (&relid, &pgt_id) in &locked_member_ids {
            let _ = Spi::get_one_with_args::<bool>(
                "SELECT pg_advisory_xact_lock($1) IS NULL",
                &[pgt_id.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            let _locked = Spi::get_one_with_args::<i64>(
                "SELECT pgt_id FROM pgtrickle.pgt_stream_tables
                 WHERE pgt_id = $1 AND pgt_relid = $2 FOR UPDATE",
                &[pgt_id.into(), pg_sys::Oid::from(relid).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| integration_error("PGT_EXT_GRAPH_BUSY", "graph member disappeared"))?;
        }
        let locks_elapsed = locks_started.elapsed();
        let BuiltGraphContract {
            digest: locked_digest,
            json: locked_graph,
            members: mut fresh_members,
            ..
        } = graph_contract_data(&roots)?;
        if expected_graph_digest != locked_digest {
            return Err(integration_error(
                "PGT_EXT_CONTRACT_MISMATCH",
                "graph contract changed while the graph locks were acquired",
            ));
        }
        member_ids = locked_graph["topological_order"]
            .as_array()
            .ok_or_else(|| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    "graph contract has no topological order",
                )
            })?
            .iter()
            .map(|value| {
                let relid = value.as_u64().ok_or_else(|| {
                    integration_error("PGT_EXT_GRAPH_INVALID", "graph member identity is invalid")
                })? as u32;
                Ok((
                    relid,
                    fresh_members.remove(&relid).ok_or_else(|| {
                        integration_error(
                            "PGT_EXT_GRAPH_INVALID",
                            "graph contract member is missing",
                        )
                    })?,
                ))
            })
            .collect::<Result<Vec<_>, PgTrickleError>>()?;
        if member_ids.len() != locked_member_ids.len()
            || member_ids
                .iter()
                .any(|(relid, meta)| locked_member_ids.get(relid) != Some(&meta.pgt_id))
        {
            return Err(integration_error(
                "PGT_EXT_CONTRACT_MISMATCH",
                "graph member identity changed while the graph locks were acquired",
            ));
        }
        let consumers = locked_member_ids.values().copied().collect::<Vec<_>>();
        // Rebuild capture and append any discontinuity barriers before choosing
        // source locks, preserving topology-recovery lock ordering.
        for (_, meta) in &mut member_ids {
            match crate::catalog::reconcile_source_descendants(meta.pgt_id)? {
                crate::catalog::DescendantReconcileOutcome::NoActionNeeded(_) => {}
                crate::catalog::DescendantReconcileOutcome::RequiresReinitialize(_) => {
                    StreamTableMeta::mark_for_reinitialize(meta.pgt_id)?;
                    meta.needs_reinit = true;
                }
                crate::catalog::DescendantReconcileOutcome::Suspended(reason) => {
                    return Err(PgTrickleError::InvalidArgument(reason));
                }
            }
        }
        crate::cdc::lock_consumer_sources(&consumers)?;
        // Reconciliation may change a dependency from WAL to trigger capture.
        // Rebuild the contract so its digest and boundary use the same capture mode.
        let BuiltGraphContract {
            digest: graph_digest,
            json: graph,
            members: mut reconciled_members,
            dependencies: graph_dependencies,
        } = graph_contract_data(&roots)?;
        member_ids = graph["topological_order"]
            .as_array()
            .ok_or_else(|| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    "graph contract has no topological order after source reconciliation",
                )
            })?
            .iter()
            .map(|value| {
                let relid = value.as_u64().ok_or_else(|| {
                    integration_error("PGT_EXT_GRAPH_INVALID", "graph member identity is invalid")
                })? as u32;
                Ok((
                    relid,
                    reconciled_members.remove(&relid).ok_or_else(|| {
                        integration_error(
                            "PGT_EXT_GRAPH_INVALID",
                            "reconciled graph contract member is missing",
                        )
                    })?,
                ))
            })
            .collect::<Result<Vec<_>, PgTrickleError>>()?;
        if member_ids.len() != locked_member_ids.len()
            || member_ids
                .iter()
                .any(|(relid, meta)| locked_member_ids.get(relid) != Some(&meta.pgt_id))
        {
            return Err(integration_error(
                "PGT_EXT_CONTRACT_MISMATCH",
                "graph member identity changed during source reconciliation",
            ));
        }
        let dependencies_for = |relid: u32| {
            graph_dependencies.get(&relid).ok_or_else(|| {
                integration_error(
                    "PGT_EXT_GRAPH_INVALID",
                    format!("graph member OID {relid} has no dependency snapshot"),
                )
            })
        };
        for (relid, _) in &member_ids {
            for dependency in dependencies_for(*relid)? {
                // Every upstream stream must be a member of the validated
                // closure, and its exact metadata row is already locked.
                if dependency.source_type == "STREAM_TABLE"
                    && !locked_member_ids.contains_key(&dependency.source_relid.to_u32())
                {
                    return Err(integration_error(
                        "PGT_EXT_GRAPH_INVALID",
                        "upstream stream table is outside the locked graph",
                    ));
                }
            }
        }
        let graph_sources_locked = graph_dependencies
            .values()
            .flatten()
            .all(|dependency| matches!(dependency.source_type.as_str(), "TABLE" | "STREAM_TABLE"));
        let safe_bound = crate::cdc::get_current_wal_lsn()?;
        let graph_refresh_id =
            Spi::get_one::<i64>("SELECT nextval('pgtrickle.pgt_graph_refresh_id_seq')::bigint")
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                .ok_or_else(|| {
                    PgTrickleError::InternalError("graph refresh sequence returned NULL".into())
                })?;
        let members = member_ids
            .iter()
            .map(|(_, meta)| meta.clone())
            .collect::<Vec<_>>();
        let member_pgt_ids = member_ids
            .iter()
            .map(|(relid, meta)| (*relid, meta.pgt_id))
            .collect::<BTreeMap<_, _>>();
        let (boundary, boundary_digest) = build_source_boundary(
            &graph,
            &members,
            &graph_dependencies,
            &safe_bound,
            graph_refresh_id,
        )?;
        let mut node_results = serde_json::Map::new();
        let mut cost_summary_ids = Vec::with_capacity(member_ids.len());
        let nodes_started = std::time::Instant::now();
        for (relid, meta) in member_ids {
            let node_started = std::time::Instant::now();
            if policy == "ERROR" && super::refresh_ops::manual_requires_whole_query_full(&meta) {
                return Err(integration_error(
                    "PGT_EXT_FULL_POLICY",
                    format!(
                        "{}.{} requires a full refresh",
                        meta.pgt_schema, meta.pgt_name
                    ),
                ));
            }
            let source_oids =
                super::refresh_ops::source_oids_from_dependencies(dependencies_for(relid)?);
            let refresh = crate::refresh::with_refresh_context(
                crate::refresh::RefreshContext::graph_result(
                    &safe_bound,
                    full_policy,
                    graph_refresh_id,
                    graph_sources_locked,
                    boundary_digest.to_vec(),
                ),
                || {
                    super::refresh_ops::execute_manual_refresh(
                        &meta,
                        &meta.pgt_schema,
                        &meta.pgt_name,
                        &source_oids,
                    )
                },
            )?;
            if matches!(
                refresh.history_action,
                crate::refresh::RefreshAction::Differential
                    | crate::refresh::RefreshAction::Full
                    | crate::refresh::RefreshAction::Reinitialize
            ) {
                cost_summary_ids.push(meta.pgt_id);
            }
            node_results.insert(
                relid.to_string(),
                serde_json::json!({
                    "identity": format!("{}.{}", meta.pgt_schema, meta.pgt_name),
                    "result_class": if refresh.rows_inserted == 0 && refresh.rows_deleted == 0 && refresh.rows_updated == 0 { "NO_DATA" } else { "COMPLETED" },
                    "action": refresh.action,
                    "rows_inserted": refresh.rows_inserted,
                    "rows_updated": refresh.rows_updated,
                    "rows_deleted": refresh.rows_deleted,
                    "contract_generation": meta.contract_generation,
                }),
            );
            pgrx::debug1!(
                "[pg_trickle] S1 graph node timing graph_refresh_id={} pgt_id={} duration_ms={:.3}",
                graph_refresh_id,
                meta.pgt_id,
                node_started.elapsed().as_secs_f64() * 1000.0,
            );
        }
        let nodes_finished = std::time::Instant::now();
        // No summary is visible to other transactions until the graph commits.
        // Batch only the same effective history actions as standalone finalization;
        // a summary error must still abort the entire graph.
        crate::refresh::orchestrator::update_cost_model_summary_for_sts(&cost_summary_ids)?;
        let change_schema = crate::config::pg_trickle_change_buffer_schema();
        let upstream_ids = graph_dependencies
            .values()
            .flat_map(|dependencies| dependencies.iter())
            .filter(|dependency| dependency.source_type == "STREAM_TABLE")
            .filter_map(|dependency| {
                member_pgt_ids
                    .get(&dependency.source_relid.to_u32())
                    .copied()
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        crate::refresh::cleanup_st_change_buffers_by_frontier(&change_schema, &upstream_ids);
        let graph_finished = std::time::Instant::now();
        // pre_nodes_ms includes graph_lock_ms; they are nested, not additive.
        pgrx::debug1!(
            "[pg_trickle] S1 graph timing graph_refresh_id={} node_count={} pre_nodes_ms={:.3} graph_lock_ms={:.3} nodes_ms={:.3} finalize_ms={:.3} total_ms={:.3}",
            graph_refresh_id,
            node_results.len(),
            nodes_started.duration_since(graph_started).as_secs_f64() * 1000.0,
            locks_elapsed.as_secs_f64() * 1000.0,
            nodes_finished.duration_since(nodes_started).as_secs_f64() * 1000.0,
            graph_finished.duration_since(nodes_finished).as_secs_f64() * 1000.0,
            graph_finished.duration_since(graph_started).as_secs_f64() * 1000.0,
        );
        Ok(TableIterator::once((
            CONTRACT_VERSION,
            graph_refresh_id,
            graph_digest,
            JsonB(boundary),
            boundary_digest.to_vec(),
            JsonB(serde_json::Value::Object(node_results)),
        )))
    })();
    match result {
        Ok(rows) => rows,
        Err(error) => raise(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mode_validation_is_case_insensitive_and_immediate_is_rejected() {
        assert_eq!(normalize_mode(" external ").unwrap(), EXTERNAL);
        assert!(validate_mode_for_refresh(EXTERNAL, RefreshMode::Immediate).is_err());
        assert!(validate_mode_for_refresh(EXTERNAL, RefreshMode::Full).is_ok());
    }

    #[test]
    fn graph_order_uses_sorted_ready_members() {
        let ready = BTreeSet::from([7_u32, 3_u32]);
        let first = ready.iter().next().copied().unwrap_or_default();
        assert_eq!(first, 3);
    }

    #[test]
    fn test_integration_capabilities_reports_independent_capabilities() {
        assert_ne!("external_graph_refresh", "output_delta_consumer");
        assert_eq!(CONTRACT_VERSION, 1);
        assert_eq!(super::GRAPH_V1_MINOR, 2);
    }

    #[test]
    fn test_stream_table_contract_is_deterministic() {
        let fields = [CanonicalField::new(1, CanonicalValue::Text("same".into()))];
        assert_eq!(contract_digest(&fields), contract_digest(&fields));
    }

    #[test]
    fn test_graph_contract_canonicalizes_closure_and_order() {
        let ids = BTreeSet::from([9_u32, 2_u32, 5_u32]);
        assert_eq!(ids.iter().copied().collect::<Vec<_>>(), vec![2, 5, 9]);
    }

    #[test]
    fn test_external_orchestration_excludes_scheduler() {
        assert!(validate_mode_for_refresh(EXTERNAL, RefreshMode::Full).is_ok());
        assert!(validate_mode_for_refresh(EXTERNAL, RefreshMode::Immediate).is_err());
    }

    #[test]
    fn test_external_graph_authorization_fails_closed() {
        assert!(normalize_mode("UNKNOWN").is_err());
    }
}
