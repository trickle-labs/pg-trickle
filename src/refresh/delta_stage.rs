//! Privileged staging of bounded CDC windows for owner-executed delta SQL.

use crate::catalog::{StDependency, StreamTableMeta};
use crate::error::PgTrickleError;
use crate::version::Frontier;
use pgrx::prelude::*;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
struct PendingBoundedSource {
    source_relid: pg_sys::Oid,
    source_type: String,
    buffer: String,
    new_lsn: String,
    owner: String,
    source_table: String,
    hash_columns: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct DeltaStage {
    names: HashMap<u32, String>,
    /// Per-source metadata captured during CDC staging so bounded historical
    /// views can be created lazily on demand only for sources actually read.
    pending_bounded: HashMap<u32, PendingBoundedSource>,
    /// Source OIDs whose bounded historical view is currently active.
    staged_bounded: HashSet<u32>,
    /// Total distinct source OIDs whose bounded historical view was staged
    /// during this refresh (retained across cleanup for observability).
    staged_bounded_history: HashSet<u32>,
    /// CREATE TEMP VIEW has no ON COMMIT DROP in PostgreSQL, so explicitly
    /// remove these source-dependent views after the refresh has used them.
    bounded_views: Vec<String>,
    /// Lock-free inverse temp views require a post-read check for any
    /// post-bound TRUNCATE that committed before or during DVM execution.
    bounded_view_guards: Vec<(u32, String, String)>,
    centroid_nonce: Option<u64>,
}

impl DeltaStage {
    pub fn source_tables(&self) -> &HashMap<u32, String> {
        &self.names
    }

    pub fn staged_bounded_source_count(&self) -> usize {
        self.staged_bounded_history.len()
    }

    pub fn table_name(pgt_id: i64, source_oid: u32) -> String {
        format!("__pgt_cdc_{pgt_id}_{source_oid}")
    }

    /// A source relation as of its NEW frontier, for every live read in DVM.
    /// The name is stable so cached delta templates can refer to it.
    pub fn bounded_table_name(pgt_id: i64, source_oid: u32) -> String {
        format!("__pgt_bound_{pgt_id}_{source_oid}")
    }

    fn bounded_name(&self, pgt_id: i64, source_oid: u32) -> String {
        match self.centroid_nonce {
            Some(nonce) => format!("__pgt_bound_{pgt_id}_{source_oid}_{nonce}"),
            None => Self::bounded_table_name(pgt_id, source_oid),
        }
    }

    /// Copy every source's immutable refresh window before changing identity.
    pub fn prepare(
        st: &StreamTableMeta,
        dependencies: &[StDependency],
        prev_frontier: &Frontier,
        new_frontier: &Frontier,
    ) -> Result<Self, PgTrickleError> {
        Self::prepare_inner(st, dependencies, prev_frontier, new_frontier, None)
    }

    pub(crate) fn prepare_centroid(
        st: &StreamTableMeta,
        dependencies: &[StDependency],
        prev_frontier: &Frontier,
        new_frontier: &Frontier,
        nonce: u64,
    ) -> Result<Self, PgTrickleError> {
        Self::prepare_inner(st, dependencies, prev_frontier, new_frontier, Some(nonce))
    }

    fn prepare_inner(
        st: &StreamTableMeta,
        dependencies: &[StDependency],
        prev_frontier: &Frontier,
        new_frontier: &Frontier,
        centroid_nonce: Option<u64>,
    ) -> Result<Self, PgTrickleError> {
        let owner = crate::refresh::stream_owner_name(st)?;
        let owner = quote_ident(&owner);
        let change_schema = crate::config::pg_trickle_change_buffer_schema();
        let mut stage = Self {
            names: HashMap::new(),
            pending_bounded: HashMap::new(),
            staged_bounded: HashSet::new(),
            staged_bounded_history: HashSet::new(),
            bounded_views: Vec::new(),
            bounded_view_guards: Vec::new(),
            centroid_nonce,
        };

        // Never acquire SHARE locks on source tables during differential
        // refresh: holding SHARE through MERGE blocks concurrent OLTP writes
        // on the source relation. Stage only the bounded CDC window here;
        // historical source views are created lazily on demand only for
        // sources that the generated DVM query or early checks actually read.
        for dependency in dependencies {
            let source_oid = dependency.source_relid.to_u32();
            let (buffer, prev_lsn, new_lsn) = if dependency.source_type == "STREAM_TABLE" {
                let upstream_pgt_id = StreamTableMeta::pgt_id_for_relid(dependency.source_relid)
                    .ok_or_else(|| PgTrickleError::CdcStateInvalid {
                        pgt_id: st.pgt_id,
                        source_name: format!("OID {source_oid}"),
                        buffer: "stream-table dependency".to_string(),
                        reason: "upstream stream table metadata is missing".to_string(),
                    })?;
                let key = format!("pgt_{upstream_pgt_id}");
                // The persistent buffer is the authoritative history for
                // both (prev, new] and post-bound inverse reconstruction.
                // A current-refresh-only delta cannot substitute for it.
                (
                    format!("{change_schema}.changes_pgt_{upstream_pgt_id}"),
                    frontier_lsn(prev_frontier, &key),
                    frontier_lsn(new_frontier, &key),
                )
            } else if matches!(
                dependency.source_type.as_str(),
                "TABLE" | "FOREIGN_TABLE" | "MATVIEW"
            ) {
                (
                    format!(
                        "{change_schema}.{}",
                        crate::cdc::buffer_base_name_for_oid(dependency.source_relid)
                    ),
                    prev_frontier.get_lsn(source_oid),
                    new_frontier.get_lsn(source_oid),
                )
            } else {
                continue;
            };

            stage.stage_source(st, dependency, &buffer, &prev_lsn, &new_lsn, &owner)?;
        }

        Ok(stage)
    }

    fn stage_source(
        &mut self,
        st: &StreamTableMeta,
        dependency: &StDependency,
        source_buffer: &str,
        prev_lsn: &str,
        new_lsn: &str,
        owner: &str,
    ) -> Result<(), PgTrickleError> {
        let pgt_id = st.pgt_id;
        let source_oid = dependency.source_relid.to_u32();
        let name = match self.centroid_nonce {
            Some(nonce) => format!("__pgt_cd_{pgt_id}_{source_oid}_{nonce}"),
            None => Self::table_name(pgt_id, source_oid),
        };
        let qualified_name = format!("pg_temp.{}", quote_ident(&name));
        let source = quote_qualified(source_buffer)?;
        if matches!(dependency.source_type.as_str(), "FOREIGN_TABLE" | "MATVIEW") {
            // Match the poller's transaction lock: a snapshot and its CDC
            // publication must never straddle two different polling passes.
            Spi::run_with_args(
                "SELECT pg_catalog.pg_advisory_xact_lock( \
                     (SELECT oid::int4 FROM pg_catalog.pg_database \
                      WHERE datname = current_database()), $1::int4)",
                &[i64::from(source_oid).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        if self.centroid_nonce.is_some() {
            let existing = Spi::get_one_with_args::<pg_sys::Oid>(
                "SELECT pg_catalog.to_regclass($1)::oid",
                &[qualified_name.as_str().into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if existing.is_some() {
                return Err(PgTrickleError::InternalError(format!(
                    "centroid CDC staging relation {qualified_name} already exists"
                )));
            }
        } else {
            Spi::run(&format!("DROP TABLE IF EXISTS {qualified_name}")) // nosemgrep: rust.spi.run.dynamic-format — qualified_name is built from quote_ident.
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        // nosemgrep: rust.spi.run_with_args.dynamic-format — qualified_name and source are quoted identifiers; LSNs are parameters.
        Spi::run_with_args(
            &format!(
                "CREATE TEMP TABLE {qualified_name} ON COMMIT DROP AS \
                 SELECT * FROM {source} WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn"
            ),
            &[prev_lsn.into(), new_lsn.into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        let (source_table, hash_columns) =
            crate::refresh::source_visibility_key(dependency.source_relid)?;
        // Admission and ordinary refresh already reject RLS-constrained
        // differential maintenance. Recheck under the actual execution role
        // before exposing any privileged CDC images, without touching the live
        // relation. A bypassing owner sees the complete history: filtering
        // against today's source would lose a valid insert deleted after the
        // immutable input cut, and first/last compaction could also discard
        // duplicate occurrences.
        crate::refresh::with_stream_owner(st, || {
            let can_select = Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.has_table_privilege($1::oid, 'SELECT')",
                &[dependency.source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::InternalError("table privilege status unexpectedly NULL".into())
            })?;
            if !can_select {
                return Err(PgTrickleError::UnsupportedOperator(format!(
                    "cannot stage historical CDC for source OID {source_oid}: stream owner lacks SELECT privilege"
                )));
            }
            let active = Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.row_security_active($1::regclass)",
                &[dependency.source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| {
                PgTrickleError::InternalError("row security status unexpectedly NULL".into())
            })?;
            if active {
                return Err(PgTrickleError::UnsupportedOperator(format!(
                    "cannot stage historical CDC for source OID {source_oid} with active row-level security"
                )));
            }
            Ok(())
        })?;
        // nosemgrep: rust.spi.run.dynamic-format -- qualified_name and owner are quoted identifiers.
        Spi::run(&format!(
            "GRANT SELECT ON TABLE {qualified_name} TO {owner}"
        ))
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        // The graph executor already holds every source lock across its shared
        // cut, so the live source is the exact NEW-frontier state. Otherwise
        // defer bounded-source view creation until a caller explicitly demands
        // this source OID (compile-time lazy staging).
        if !crate::refresh::current_graph_sources_locked() {
            self.pending_bounded.insert(
                source_oid,
                PendingBoundedSource {
                    source_relid: dependency.source_relid,
                    source_type: dependency.source_type.clone(),
                    buffer: source,
                    new_lsn: new_lsn.to_string(),
                    owner: owner.to_string(),
                    source_table,
                    hash_columns,
                },
            );
        }
        self.names.insert(source_oid, qualified_name);
        Ok(())
    }

    /// Lazily stage inverse bounded-source views ONLY for `required_oids`.
    /// Idempotent: sources already staged in this refresh are skipped.
    /// Delta-only queries pass an empty set and pay zero bounded-source cost.
    pub(crate) fn ensure_bounded_sources(
        &mut self,
        st: &StreamTableMeta,
        required_oids: &HashSet<u32>,
    ) -> Result<(), PgTrickleError> {
        if required_oids.is_empty() || crate::refresh::current_graph_sources_locked() {
            return Ok(());
        }
        let mut oids: Vec<u32> = required_oids
            .iter()
            .copied()
            .filter(|oid| !self.staged_bounded.contains(oid))
            .collect();
        oids.sort_unstable();
        for oid in oids {
            let pending = self.pending_bounded.get(&oid).cloned().ok_or_else(|| {
                PgTrickleError::CdcStateInvalid {
                    pgt_id: st.pgt_id,
                    source_name: format!("OID {oid}"),
                    buffer: "bounded source staging".to_string(),
                    reason: format!(
                        "generated SQL requires source OID {oid}, but CDC preparation did not record its bounded-source metadata"
                    ),
                }
            })?;
            self.stage_bounded_source(st, &pending)?;
            self.staged_bounded.insert(oid);
            self.staged_bounded_history.insert(oid);
        }
        Ok(())
    }

    /// Drop source-dependent session-local views after the last DVM read.
    /// Unlike CREATE TEMP TABLE ... ON COMMIT DROP, PostgreSQL temporary
    /// views survive commit and can prevent DROP TABLE on the base source.
    /// Explicit cleanup preserves the zero-copy fast path without leaking
    /// dependencies into later transactions or tests.
    pub(crate) fn cleanup_bounded_views(&mut self) -> Result<(), PgTrickleError> {
        let views = std::mem::take(&mut self.bounded_views);
        self.bounded_view_guards.clear();
        self.staged_bounded.clear();
        for view in &views {
            // nosemgrep: rust.spi.run.dynamic-format -- internally-generated, quoted temp view.
            Spi::run(&format!("DROP VIEW IF EXISTS {view}")) // nosemgrep: rust.spi.run.dynamic-format
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        }
        Ok(())
    }

    /// Verify that no post-bound TRUNCATE invalidated any lock-free inverse
    /// temp view during DVM execution, then drop the session-local views.
    pub(crate) fn verify_and_cleanup_bounded_views(&mut self) -> Result<(), PgTrickleError> {
        let guards = std::mem::take(&mut self.bounded_view_guards);
        for (source_oid, buffer, new_lsn) in guards {
            let probe_sql = format!(
                "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE lsn > $1::pg_lsn AND action = 'T')"
            );
            // nosemgrep: rust.spi.get_one_with_args.dynamic-format -- buffer is catalog-derived and quoted; the frontier LSN is a parameter.
            let future_truncate =
                Spi::get_one_with_args::<bool>(&probe_sql, &[new_lsn.as_str().into()])
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            if future_truncate != Some(false) {
                let _ = self.cleanup_bounded_views();
                return Err(PgTrickleError::UnsupportedOperator(format!(
                    "post-bound TRUNCATE for source OID {source_oid} requires FULL refresh"
                )));
            }
        }
        self.cleanup_bounded_views()
    }

    /// Build a source snapshot at the NEW logical frontier without holding a
    /// SHARE lock on the source relation.
    ///
    /// Expose a lazy inverse VIEW over the live source and post-bound CDC.
    /// Each DVM statement reads the as-of state under its own MVCC snapshot,
    /// without eagerly reconstructing a potentially large source relation.
    fn stage_bounded_source(
        &mut self,
        st: &StreamTableMeta,
        pending: &PendingBoundedSource,
    ) -> Result<(), PgTrickleError> {
        let source_relid = pending.source_relid;
        let source_type = pending.source_type.as_str();
        let buffer = pending.buffer.as_str();
        let new_lsn = pending.new_lsn.as_str();
        let owner = pending.owner.as_str();
        let source_table = pending.source_table.as_str();
        let hash_columns = pending.hash_columns.as_slice();

        let source_oid = source_relid.to_u32();
        let name = self.bounded_name(st.pgt_id, source_oid);
        let target = format!("pg_temp.{}", quote_ident(&name));
        // The bound originates from frontier metadata. Validate it before
        // interpolating into a nested CREATE VIEW statement.
        crate::lsn::Lsn::parse(new_lsn).map_err(|error| {
            PgTrickleError::InvalidArgument(format!("invalid bounded source frontier LSN: {error}"))
        })?;

        // Polling CDC describes the persisted poll image, not subsequent
        // changes to a remote relation or a materialized view. Undo future
        // captured events against that image while holding the poll lock.
        let polling_snapshot = if matches!(source_type, "FOREIGN_TABLE" | "MATVIEW") {
            let stable_name = crate::citus::stable_name_for_oid(source_relid)
                .unwrap_or_else(|_| source_oid.to_string());
            Some(crate::sql_builder::qualified(
                &crate::config::pg_trickle_change_buffer_schema(),
                &format!("snapshot_{stable_name}"),
            ))
        } else {
            None
        };
        let source_table = polling_snapshot.as_deref().unwrap_or(source_table);

        // A previous refresh in a pooled backend may have left a session-local
        // VIEW or relation with the same name.
        let old_kind = Spi::get_one_with_args::<String>(
            "SELECT (SELECT c.relkind::text FROM pg_catalog.pg_class c \
                     WHERE c.oid = pg_catalog.to_regclass($1))",
            &[target.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        match old_kind.as_deref() {
            Some("v") => {
                // nosemgrep: rust.spi.run.dynamic-format -- target is a
                // quoted numeric-ID-scoped pg_temp relation controlled here.
                Spi::run(&format!("DROP VIEW {target}")) // nosemgrep: rust.spi.run.dynamic-format
            }
            Some(_) => {
                // nosemgrep: rust.spi.run.dynamic-format -- target is a
                // quoted numeric-ID-scoped pg_temp relation controlled here.
                Spi::run(&format!("DROP TABLE {target}")) // nosemgrep: rust.spi.run.dynamic-format
            }
            None => Ok(()),
        }
        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

        // Reject an already-visible post-bound TRUNCATE. The final guard
        // below also catches one that commits while DVM execution is active.
        let probe_sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {buffer} WHERE lsn > $1::pg_lsn AND action = 'T')"
        );
        let future_truncate = Spi::get_one_with_args::<bool>(&probe_sql, &[new_lsn.into()])
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        if future_truncate != Some(false) {
            return Err(PgTrickleError::UnsupportedOperator(format!(
                "post-bound TRUNCATE or unknown CDC status for source OID {source_oid} requires FULL refresh"
            )));
        }
        let _ = crate::refresh::test_atomicity_barrier(st, "bounded_source_probed", 0);

        let pk_columns = crate::cdc::resolve_pk_columns(source_relid)?;
        let is_st = source_type == "STREAM_TABLE";
        let keyless = !is_st && pk_columns.is_empty();
        // Stream-table storage may contain repeated identities; its row-id
        // index is not necessarily unique. A deferred base primary key also
        // permits an INSERT of a replacement before DELETE of the old image.
        // Only an immediately enforced, unique identity justifies inferring
        // the old state from the first future event.
        let unique_st_identity = if is_st {
            Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_attribute a
                      ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                    WHERE i.indrelid = $1 AND a.attname = '__pgt_row_id'
                      AND i.indisunique AND i.indisvalid AND i.indimmediate
                      AND i.indnkeyatts = 1 AND i.indpred IS NULL
                      AND i.indexprs IS NULL
                 )",
                &[source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(false)
        } else {
            false
        };
        let deferred_key = if !is_st && !keyless {
            Spi::get_one_with_args::<bool>(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_constraint
                    WHERE conrelid = $1 AND contype = 'p' AND condeferrable
                 )",
                &[source_relid.into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .unwrap_or(true)
        } else {
            false
        };
        let signed_bag = (is_st && !unique_st_identity) || deferred_key;

        // Use the real column order, but only columns captured in CDC.
        // The change buffer can track a superset of this ST's columns;
        // absent source columns are never referenced by the DVM plan.
        let columns = Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT attname::text FROM pg_catalog.pg_attribute \
                     WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped \
                     ORDER BY attnum",
                    None,
                    &[source_relid.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            rows.into_iter()
                .map(|row| {
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError(
                                "source column name unexpectedly NULL".into(),
                            )
                        })
                })
                .collect::<Result<Vec<_>, _>>()
        })?;
        let captured: HashSet<String> = Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT a.attname::text FROM pg_catalog.pg_attribute a \
                     WHERE a.attrelid = pg_catalog.to_regclass($1) \
                       AND a.attnum > 0 AND NOT a.attisdropped",
                    None,
                    &[buffer.into()],
                )
                .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            rows.into_iter()
                .map(|row| {
                    row.get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .ok_or_else(|| {
                            PgTrickleError::InternalError(
                                "buffer column name unexpectedly NULL".into(),
                            )
                        })
                })
                .collect::<Result<HashSet<_>, _>>()
        })?;
        let mut cols = columns
            .into_iter()
            .filter(|col| captured.contains(&crate::cdc::cb_col_name(col)))
            .collect::<Vec<_>>();
        if is_st && !cols.iter().any(|col| col == "__pgt_row_id") {
            cols.push("__pgt_row_id".to_string());
        }
        if cols.is_empty() {
            return Err(PgTrickleError::UnsupportedOperator(format!(
                "cannot reconstruct source OID {source_oid} without captured columns"
            )));
        }
        let live_cols = cols
            .iter()
            .map(|c| format!("s.{}", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(", ");
        let first_cols = cols
            .iter()
            .map(|c| format!("f.{}", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(", ");
        let future_cols = cols
            .iter()
            .filter(|c| *c != "__pgt_row_id")
            .map(|c| {
                format!(
                    "c.{} AS {}",
                    quote_ident(&crate::cdc::cb_col_name(c)),
                    quote_ident(c)
                )
            })
            .collect::<Vec<_>>();
        let future_cols = if future_cols.is_empty() {
            String::new()
        } else {
            format!(", {}", future_cols.join(", "))
        };
        let projected = cols
            .iter()
            .filter(|c| *c != "__pgt_row_id")
            .map(|c| format!("f.{}", quote_ident(c)))
            .collect::<Vec<_>>();
        let selected = if projected.is_empty() {
            String::new()
        } else {
            format!(", {}", projected.join(", "))
        };
        let first = format!(
            "SELECT DISTINCT ON (f.__pgt_event_identity) f.__pgt_event_identity AS __pgt_row_id, f.__pgt_event_action AS __pgt_future_action{selected} FROM __pgt_future f \
             ORDER BY f.__pgt_event_identity, f.__pgt_event_sequence"
        );
        // Each statement reading this query evaluates both the live source and
        // post-bound CDC under one PostgreSQL MVCC snapshot, without holding a
        // SHARE lock on the source relation.
        let common = format!(
            "WITH __pgt_future AS MATERIALIZED (\
               SELECT c.__pgt_row_id AS __pgt_event_identity, c.action AS __pgt_event_action, c.change_id AS __pgt_event_sequence{future_cols} \
               FROM {buffer} c \
               WHERE c.lsn > '{new_lsn}'::pg_lsn AND c.action IN ('I', 'D')\
             ), __pgt_first AS ({first})"
        );
        let select = if signed_bag {
            // Match complete binary row images, not a logical key alone.
            // Numeric scale and floating-point bit patterns can be observable
            // even when PostgreSQL equality or canonical row identity agrees.
            // record_send invokes type send functions, so never use an
            // arbitrary user-defined sender from privileged staging SQL.
            let vector_senders = crate::dvm::pgvector_binary_senders()?;
            let type_info = Spi::connect(|client| {
                let rows = client.select(
                    "SELECT a.attname::text, a.atttypid::bigint,
                            (t.typtype = 'e' AND p.pronamespace = 'pg_catalog'::regnamespace)
                            OR (t.typnamespace = 'pg_catalog'::regnamespace
                                AND p.pronamespace = 'pg_catalog'::regnamespace
                                AND t.typtype = 'b') AS trusted
                     FROM pg_catalog.pg_attribute a
                     JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
                     LEFT JOIN pg_catalog.pg_proc p ON p.oid = t.typsend
                     WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped",
                    None,
                    &[source_relid.into()],
                )?;
                let mut result = HashMap::new();
                for row in rows {
                    if let (Some(name), Some(oid)) = (row.get::<String>(1)?, row.get::<i64>(2)?) {
                        result.insert(name, (oid as u32, row.get::<bool>(3)?.unwrap_or(false)));
                    }
                }
                Ok::<_, pgrx::spi::Error>(result)
            })
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
            for col in &cols {
                if !type_info
                    .get(col)
                    .is_some_and(|(oid, trusted)| *trusted || vector_senders.contains_key(oid))
                {
                    return Err(PgTrickleError::UnsupportedOperator(format!(
                        "cannot safely compare binary CDC payload for source OID {source_oid}, column {col}"
                    )));
                }
            }
            build_signed_bag_inverse_sql(source_table, buffer, new_lsn, &cols, is_st, &pk_columns)
        } else if keyless {
            let identity = crate::refresh::codegen::build_content_hash_expr_for_domain(
                "s.",
                hash_columns,
                "KEYLESS_ROW",
            );
            build_keyless_inverse_sql(&common, source_table, &cols, &identity)
        } else {
            let identity = if is_st {
                "s.__pgt_row_id".to_string()
            } else {
                crate::refresh::codegen::build_content_hash_expr_for_domain(
                    "s.",
                    hash_columns,
                    "SCAN_KEY",
                )
            };
            format!(
                "{common} \
                 SELECT {live_cols} FROM {source_table} s \
                 WHERE NOT EXISTS (SELECT 1 FROM __pgt_first f \
                   WHERE f.__pgt_row_id = {identity}) \
                 UNION ALL SELECT {first_cols} FROM __pgt_first f \
                 WHERE f.__pgt_future_action = 'D'"
            )
        };

        // The inverse is lazy: unused historical-source reads do not scan or
        // materialize the live relation. Reads that do occur share one MVCC
        // snapshot for the source and post-bound CDC. TRUNCATE is rechecked
        // before commit because it cannot be inverted from row images.
        let create_bound_view_sql = format!("CREATE TEMP VIEW {target} AS {select}");
        // nosemgrep: rust.spi.run.dynamic-format -- target, source, and columns are catalog-derived quoted identifiers and new_lsn is validated.
        Spi::run(&create_bound_view_sql).map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        self.bounded_views.push(target.clone());
        self.bounded_view_guards
            .push((source_oid, buffer.to_string(), new_lsn.to_string()));
        // nosemgrep: rust.spi.run.dynamic-format -- temp relation is
        // numeric-ID-scoped and the owner is identifier-quoted.
        Spi::run(&format!("GRANT SELECT ON TABLE {target} TO {owner}")) // nosemgrep: rust.spi.run.dynamic-format
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;
        Ok(())
    }
}

fn build_signed_bag_inverse_sql(
    source_table: &str,
    buffer: &str,
    new_lsn: &str,
    cols: &[String],
    is_st: bool,
    pk_columns: &[String],
) -> String {
    let live_cols = cols
        .iter()
        .map(|c| format!("s.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let result_cols = cols
        .iter()
        .map(|c| format!("l.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let first_cols = cols
        .iter()
        .map(|c| format!("f.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let cdc_cols = cols
        .iter()
        .map(|c| {
            let buffer_col = if is_st && c == "__pgt_row_id" {
                c.clone()
            } else {
                crate::cdc::cb_col_name(c)
            };
            format!("c.{}", quote_ident(&buffer_col))
        })
        .collect::<Vec<_>>();
    let future_projection = cdc_cols
        .iter()
        .zip(cols)
        .map(|(expr, col)| format!("{expr} AS {}", quote_ident(col)))
        .collect::<Vec<_>>()
        .join(", ");
    let future_payload = cdc_cols.join(", ");

    // Restrict binary payload serialization and ROW_NUMBER() ranking strictly
    // to candidate keys that have at least one net-inserted future row image.
    // Unaffected live rows bypass record_send() and window ranking completely
    // and retain outer predicate pushdown onto the live relation.
    let key_strategy = if is_st && cols.iter().any(|c| c == "__pgt_row_id") {
        let key_select = quote_ident("__pgt_row_id");
        let key_match = "pgtrickle.row_probe_v1(s.\"__pgt_row_id\") = pgtrickle.row_probe_v1(k.\"__pgt_row_id\") AND s.\"__pgt_row_id\" = k.\"__pgt_row_id\"".to_string();
        Some((key_select, key_match))
    } else if !is_st && !pk_columns.is_empty() && pk_columns.iter().all(|pk| cols.contains(pk)) {
        let key_select = pk_columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let key_match = pk_columns
            .iter()
            .map(|c| {
                let q = quote_ident(c);
                format!("s.{q} = k.{q}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        Some((key_select, key_match))
    } else {
        None
    };

    if let Some((key_select, key_match)) = key_strategy {
        format!(
            "WITH __pgt_future AS MATERIALIZED (\
               SELECT c.action AS __pgt_event_action, c.change_id AS __pgt_event_sequence, \
                 pg_catalog.record_send(ROW({future_payload})) AS __pgt_event_payload, \
                 {future_projection} FROM {buffer} c \
               WHERE c.lsn > '{new_lsn}'::pg_lsn AND c.action IN ('I', 'D')\
             ), __pgt_net AS MATERIALIZED (\
               SELECT __pgt_event_payload, {key_select}, \
                 SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END)::bigint AS __pgt_net_count \
               FROM __pgt_future GROUP BY __pgt_event_payload, {key_select} \
               HAVING SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END) <> 0\
             ), __pgt_pos AS MATERIALIZED (\
               SELECT __pgt_event_payload, {key_select}, __pgt_net_count \
               FROM __pgt_net WHERE __pgt_net_count > 0\
             ), __pgt_pos_keys AS MATERIALIZED (\
               SELECT DISTINCT {key_select} FROM __pgt_pos\
             ), __pgt_first AS (\
               SELECT DISTINCT ON (__pgt_event_payload) * FROM __pgt_future \
               ORDER BY __pgt_event_payload, __pgt_event_sequence\
             ), __pgt_live_affected AS (\
               SELECT {live_cols}, pg_catalog.record_send(ROW({live_cols})) AS __pgt_bound_payload \
               FROM __pgt_pos_keys k \
               JOIN {source_table} s ON {key_match}\
             ), __pgt_live AS (\
               SELECT {result_cols}, l.__pgt_bound_payload, \
                 ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_payload) AS __pgt_bound_rn \
               FROM __pgt_live_affected l\
             ) \
             SELECT {live_cols} FROM {source_table} s \
             WHERE NOT EXISTS (SELECT 1 FROM __pgt_pos_keys k WHERE {key_match}) \
             UNION ALL SELECT {result_cols} FROM __pgt_live l \
             LEFT JOIN __pgt_pos n ON n.__pgt_event_payload = l.__pgt_bound_payload \
             WHERE l.__pgt_bound_rn > COALESCE(n.__pgt_net_count, 0) \
             UNION ALL SELECT {first_cols} FROM __pgt_first f \
             JOIN __pgt_net n ON n.__pgt_event_payload = f.__pgt_event_payload AND n.__pgt_net_count < 0 \
             CROSS JOIN LATERAL pg_catalog.generate_series(1::bigint, -n.__pgt_net_count) g"
        )
    } else {
        format!(
            "WITH __pgt_future AS MATERIALIZED (\
               SELECT c.action AS __pgt_event_action, c.change_id AS __pgt_event_sequence, \
                 pg_catalog.record_send(ROW({future_payload})) AS __pgt_event_payload, \
                 {future_projection} FROM {buffer} c \
               WHERE c.lsn > '{new_lsn}'::pg_lsn AND c.action IN ('I', 'D')\
             ), __pgt_net AS MATERIALIZED (\
               SELECT __pgt_event_payload, \
                 SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END)::bigint AS __pgt_net_count \
               FROM __pgt_future GROUP BY __pgt_event_payload \
               HAVING SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END) <> 0\
             ), __pgt_pos AS MATERIALIZED (\
               SELECT __pgt_event_payload, __pgt_net_count \
               FROM __pgt_net WHERE __pgt_net_count > 0\
             ), __pgt_first AS (\
               SELECT DISTINCT ON (__pgt_event_payload) * FROM __pgt_future \
               ORDER BY __pgt_event_payload, __pgt_event_sequence\
             ), __pgt_live_affected AS (\
               SELECT {live_cols}, pg_catalog.record_send(ROW({live_cols})) AS __pgt_bound_payload \
               FROM {source_table} s WHERE EXISTS (SELECT 1 FROM __pgt_pos)\
             ), __pgt_live AS (\
               SELECT {result_cols}, l.__pgt_bound_payload, \
                 ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_payload) AS __pgt_bound_rn \
               FROM __pgt_live_affected l\
             ) \
             SELECT {live_cols} FROM {source_table} s WHERE NOT EXISTS (SELECT 1 FROM __pgt_pos) \
             UNION ALL SELECT {result_cols} FROM __pgt_live l \
             LEFT JOIN __pgt_pos n ON n.__pgt_event_payload = l.__pgt_bound_payload \
             WHERE l.__pgt_bound_rn > COALESCE(n.__pgt_net_count, 0) \
             UNION ALL SELECT {first_cols} FROM __pgt_first f \
             JOIN __pgt_net n ON n.__pgt_event_payload = f.__pgt_event_payload AND n.__pgt_net_count < 0 \
             CROSS JOIN LATERAL pg_catalog.generate_series(1::bigint, -n.__pgt_net_count) g"
        )
    }
}

fn build_keyless_inverse_sql(
    common: &str,
    source_table: &str,
    cols: &[String],
    identity: &str,
) -> String {
    let live_cols = cols
        .iter()
        .map(|c| format!("s.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let result_cols = cols
        .iter()
        .map(|c| format!("l.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let first_cols = cols
        .iter()
        .map(|c| format!("f.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "{common}, __pgt_net AS MATERIALIZED (\
           SELECT __pgt_event_identity AS __pgt_row_id, \
             SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END)::bigint AS __pgt_net_count \
           FROM __pgt_future GROUP BY __pgt_event_identity \
           HAVING SUM(CASE WHEN __pgt_event_action = 'I' THEN 1 ELSE -1 END) <> 0\
         ), __pgt_pos AS MATERIALIZED (\
           SELECT __pgt_row_id, __pgt_net_count FROM __pgt_net WHERE __pgt_net_count > 0\
         ), __pgt_live_affected AS (\
           SELECT {live_cols}, {identity} AS __pgt_bound_identity \
           FROM {source_table} s \
           WHERE EXISTS (SELECT 1 FROM __pgt_pos) \
             AND EXISTS (SELECT 1 FROM __pgt_pos p WHERE p.__pgt_row_id = {identity})\
         ), __pgt_live AS (\
           SELECT {result_cols}, l.__pgt_bound_identity, \
             ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_identity) AS __pgt_bound_rn \
           FROM __pgt_live_affected l\
         ) \
         SELECT {live_cols} FROM {source_table} s \
         WHERE NOT EXISTS (SELECT 1 FROM __pgt_pos p WHERE p.__pgt_row_id = {identity}) \
         UNION ALL SELECT {result_cols} FROM __pgt_live l \
         JOIN __pgt_pos n ON n.__pgt_row_id = l.__pgt_bound_identity \
         WHERE l.__pgt_bound_rn > n.__pgt_net_count \
         UNION ALL SELECT {first_cols} FROM __pgt_first f \
         JOIN __pgt_net n ON n.__pgt_row_id = f.__pgt_row_id AND n.__pgt_net_count < 0 \
         CROSS JOIN LATERAL pg_catalog.generate_series(1::bigint, -n.__pgt_net_count) g"
    )
}

fn frontier_lsn(frontier: &Frontier, key: &str) -> String {
    frontier
        .sources
        .get(key)
        .map(|source| source.lsn.clone())
        .unwrap_or_else(|| "0/0".to_string())
}

fn quote_ident(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn quote_qualified(value: &str) -> Result<String, PgTrickleError> {
    let mut parts = value.split('.');
    let schema = parts
        .next()
        .ok_or_else(|| PgTrickleError::InvalidArgument("empty CDC buffer name".into()))?;
    let table = parts.next().ok_or_else(|| {
        PgTrickleError::InvalidArgument("CDC buffer must be schema-qualified".into())
    })?;
    if parts.next().is_some() || schema.is_empty() || table.is_empty() {
        return Err(PgTrickleError::InvalidArgument(
            "invalid CDC buffer name".into(),
        ));
    }
    Ok(format!("{}.{}", quote_ident(schema), quote_ident(table)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_stream_and_oid_scoped() {
        assert_eq!(DeltaStage::table_name(7, 42), "__pgt_cdc_7_42");
        assert_eq!(DeltaStage::bounded_table_name(7, 42), "__pgt_bound_7_42");
    }

    #[test]
    fn signed_bag_st_inverse_scopes_record_send_and_ranking_to_affected_row_ids() {
        let cols = vec!["g".to_string(), "v".to_string(), "__pgt_row_id".to_string()];
        let sql = build_signed_bag_inverse_sql(
            "\"silver\".\"umsatzstatistik\"",
            "\"pgtrickle_changes\".\"changes_pgt_12\"",
            "0/1000",
            &cols,
            true,
            &[],
        );
        // Unaffected live rows must be filtered by __pgt_pos_keys without
        // computing record_send or ROW_NUMBER() across the whole table.
        assert!(sql.contains(
            "__pgt_pos_keys AS MATERIALIZED (SELECT DISTINCT \"__pgt_row_id\" FROM __pgt_pos)"
        ));
        assert!(sql.contains(
            "FROM __pgt_pos_keys k JOIN \"silver\".\"umsatzstatistik\" s ON pgtrickle.row_probe_v1(s.\"__pgt_row_id\") = pgtrickle.row_probe_v1(k.\"__pgt_row_id\") AND s.\"__pgt_row_id\" = k.\"__pgt_row_id\""
        ));
        assert!(sql.contains(
            "SELECT s.\"g\", s.\"v\", s.\"__pgt_row_id\" FROM \"silver\".\"umsatzstatistik\" s WHERE NOT EXISTS (SELECT 1 FROM __pgt_pos_keys k WHERE pgtrickle.row_probe_v1(s.\"__pgt_row_id\") = pgtrickle.row_probe_v1(k.\"__pgt_row_id\") AND s.\"__pgt_row_id\" = k.\"__pgt_row_id\")"
        ));
        assert!(sql.contains("ROW_NUMBER() OVER (PARTITION BY l.__pgt_bound_payload)"));
        assert!(sql.contains("__pgt_net_count < 0"));
    }

    #[test]
    fn signed_bag_deferred_pk_inverse_scopes_ranking_by_pk_and_avoids_net_column_collision() {
        // Include a user column named "net" to verify __pgt_net_count does not collide.
        let cols = vec!["id".to_string(), "net".to_string(), "v".to_string()];
        let pk = vec!["id".to_string(), "net".to_string()];
        let sql = build_signed_bag_inverse_sql(
            "\"public\".\"deferred_src\"",
            "\"pgtrickle_changes\".\"changes_1\"",
            "0/2000",
            &cols,
            false,
            &pk,
        );
        assert!(sql.contains("SELECT DISTINCT \"id\", \"net\" FROM __pgt_pos"));
        assert!(sql.contains("s.\"id\" = k.\"id\" AND s.\"net\" = k.\"net\""));
        assert!(sql.contains("AS __pgt_net_count"));
    }

    #[test]
    fn keyless_inverse_only_ranks_net_inserted_identities() {
        let cols = vec!["a".to_string(), "b".to_string()];
        let sql = build_keyless_inverse_sql(
            "WITH __pgt_future AS MATERIALIZED (SELECT 1), __pgt_first AS (SELECT 1)",
            "\"public\".\"keyless_src\"",
            &cols,
            "pgtrickle.pg_trickle_hash('x')",
        );
        assert!(sql.contains("__pgt_pos AS MATERIALIZED"));
        assert!(sql.contains("WHERE NOT EXISTS (SELECT 1 FROM __pgt_pos p WHERE p.__pgt_row_id = pgtrickle.pg_trickle_hash('x'))"));
        assert!(sql.contains("FROM __pgt_live_affected l"));
    }
}
