//! Query differentiation framework.
//!
//! Traverses the operator tree bottom-up and generates SQL CTEs (Common
//! Table Expressions) for each node's delta computation.
//!
//! The differentiate() method recursively walks the OpTree, calling operator-
//! specific diff functions that add CTEs to the context. The final result
//! is a `WITH cte1 AS (...), cte2 AS (...), ... SELECT * FROM final_cte`
//! query that computes the delta.

use crate::config::pg_trickle_change_buffer_schema;
use crate::dvm::operators;
use crate::dvm::operators::join_common::{
    LeafSnapshotPolicy, tolerates_extra_leaf_rows, total_scan_count,
};
use crate::dvm::parser::{CteRegistry, Expr, OpTree};
use crate::dvm::schema::RelationSchema;
use crate::dvm::snapshot::{SnapshotPlan, operator_name};
use crate::dvm_trace::{DecisionTrace, trace_schema};
use crate::error::PgTrickleError;
use crate::refresh::delta_stage::DeltaStage;
use crate::version::Frontier;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

/// Source of delta data for scan operators.
///
/// Determines how the `Scan` operator reads change data:
/// - `ChangeBuffer`: reads from `pgtrickle_changes.changes_<oid>` tables
///   with LSN-range filtering (for DIFFERENTIAL mode).
/// - `TransitionTable`: reads from statement-level trigger transition tables
///   (`__pgt_newtable` / `__pgt_oldtable`), registered as Ephemeral Named
///   Relations (for IMMEDIATE mode).
#[derive(Debug, Clone, Default)]
pub enum DeltaSource {
    /// Deferred mode: read from change buffer tables with LSN range filtering.
    #[default]
    ChangeBuffer,
    /// Immediate mode: read from trigger transition tables.
    /// Contains the transition table name suffixes per source table OID.
    TransitionTable {
        /// Map from source table OID to the transition table names
        /// (old_table_name, new_table_name). A name is None if the
        /// operation doesn't produce that transition table (e.g., INSERT
        /// has no OLD table).
        tables: HashMap<u32, TransitionTableNames>,
    },
}

/// Names of the transition tables for a specific source table in IMMEDIATE mode.
#[derive(Debug, Clone)]
pub struct TransitionTableNames {
    /// Name of the OLD transition table (for DELETE/UPDATE). None for INSERT.
    pub old_name: Option<String>,
    /// Name of the NEW transition table (for INSERT/UPDATE). None for DELETE.
    pub new_name: Option<String>,
}

/// The result of differentiating a single operator node.
/// Contains the CTE name that holds this node's delta output.
#[derive(Debug, Clone)]
pub struct DiffResult {
    /// Name of the CTE containing this node's delta rows.
    pub cte_name: String,
    /// Column names in the delta (excludes __pgt_row_id and __pgt_action).
    pub columns: Vec<String>,
    /// Typed, ordered metadata for `columns`.
    pub schema: RelationSchema,
    /// When true, the delta output has at most one row per `__pgt_row_id`.
    /// The MERGE statement can skip the outer DISTINCT ON + ORDER BY.
    pub is_deduplicated: bool,
    /// A-2: When true, the delta CTE includes a `__pgt_key_changed` boolean
    /// column indicating whether any key column (GROUP BY, JOIN ON, WHERE)
    /// was modified. Downstream operators can use this signal to optimize
    /// value-only UPDATEs — e.g., skip the DELETE+INSERT cycle for
    /// invertible aggregates when only aggregate argument columns changed.
    pub has_key_changed: bool,
}

/// Change-data-capture state used while generating a delta query.
pub struct CdcContext {
    prev_frontier: Frontier,
    new_frontier: Frontier,
    change_buffer_schema: String,
    use_placeholders: bool,
    delta_source: DeltaSource,
    source_cdc_columns: HashMap<u32, Vec<String>>,
    source_deferred_keys: HashSet<u32>,
    builtin_equality_types: HashSet<u32>,
    fenced_endpoint_sources: HashSet<u32>,
    source_key_columns: HashMap<u32, Vec<String>>,
    st_source_pgt_ids: HashMap<u32, i64>,
    source_buffer_names: HashMap<u32, String>,
    source_stage_tables: HashMap<u32, String>,
    /// Logical source states aligned to the NEW frontier for live reads.
    source_bound_tables: HashMap<u32, String>,
}

/// Reusable differentiation state and snapshot caches.
pub struct CacheContext {
    cte_registry: CteRegistry,
    cte_delta_cache: HashMap<(usize, bool), DiffResult>,
    scan_pushed_predicate: Option<Expr>,
    scan_delta_ctes: HashMap<(u32, String), String>,
    scan_delta_ctes_by_oid: HashMap<u32, String>,
    /// Qualified base relations used by Scan nodes in generated live reads.
    source_scan_relations: HashMap<u32, String>,
    /// Source OIDs whose bounded historical relation was actually referenced
    /// directly (e.g. aggregate rescans) or via FROM/JOIN rewriting.
    used_bounded_sources: RefCell<HashSet<u32>>,
    snapshot_cte_cache: HashMap<String, (String, String)>,
    snapshot_fingerprint_cache: HashMap<usize, (String, String)>,
    leaf_policy: LeafSnapshotPolicy,
}

/// CTE emission and differentiation limit state.
pub struct OptimizationContext {
    cte_counter: usize,
    ctes: Vec<(String, String, bool, bool)>,
    not_materialized_ctes: HashSet<String>,
    key_changed_before_columns: HashSet<String>,
    diff_depth: usize,
    max_diff_depth: usize,
    max_diff_ctes: usize,
}

/// Context for delta query generation.
pub struct DiffContext {
    cdc: CdcContext,
    cache: CacheContext,
    optimization: OptimizationContext,
    /// The target stream table's schema.qualified name (for aggregate merge).
    pub st_qualified_name: Option<String>,
    /// Private set-operation state relation for this target stream table.
    pub setop_state_relation: Option<String>,
    /// Validated READY row-state mirror for the admitted v0.89 ROW_NUMBER
    /// path. `None` keeps the existing partition-recompute implementation.
    pub window_state_row_relation: Option<String>,
    /// The original defining query text, used by recursive CTE
    /// recomputation to re-execute the query directly instead of
    /// reconstructing SQL from the OpTree.
    pub defining_query: Option<String>,
    /// Exact FULL-refresh row-identity expression for the target, computed by
    /// the outer code generator from its already-parsed root OpTree. Aggregate
    /// operators compare this against their GROUP_KEY encoding before using
    /// an indexed ID join. None is used by standalone SQL-generation tests.
    pub st_full_row_identity_expr: Option<String>,
    /// Proven non-null group key matching the target storage partition key.
    pub(crate) retention_partition_key: Option<String>,
    /// Columns that the ST storage table has (outer projection columns),
    /// used by recursive CTE recomputation to match the storage schema.
    pub st_user_columns: Option<Vec<String>>,
    /// When true, the top-level scan delta should produce at most one row
    /// per PK (merge D+I pairs for updates into a single I). This allows
    /// the MERGE to skip the outer DISTINCT ON + ORDER BY sort.
    ///
    /// Only set to true when the top-level operator is a scan-chain
    /// (Scan/Filter/Project — no aggregate/join/union above it).
    pub merge_safe_dedup: bool,
    /// Use a keyless source's payload as its identity when the target plan
    /// applies only row-wise operators to one scan.
    pub st_scan_payload_identity: bool,
    /// When true, the current diff node is inside a SemiJoin or AntiJoin
    /// ancestor.  Inner joins inside a SemiJoin context must use L₁
    /// (post-change snapshot) instead of L₀ via EXCEPT ALL to avoid the
    /// Q21-type numwait regression where EXCEPT ALL at sub-join levels
    /// interacts with the SemiJoin's R_old snapshot computation.
    pub inside_semijoin: bool,
    /// When true, the current diff node is inside an intermediate subtree
    /// (e.g. child of aggregate, join, union, set operation, CTE body, window)
    /// and cannot merge directly into the target stream table.
    pub inside_intermediate: bool,
    /// Computed projections require endpoint rows rather than mixed join pairs.
    pub endpoint_join_required: bool,
    /// Whether the stream table has a `__pgt_count` auxiliary column.
    /// True when the top-level OpTree contains Aggregate or Distinct.
    /// Used by the aggregate operator to detect intermediate aggregates
    /// (e.g., aggregates inside CTE bodies) whose output columns match
    /// the ST but whose `__pgt_count` is not stored.
    pub st_has_pgt_count: bool,
    /// Maps child column names to their corresponding ST column names.
    ///
    /// Populated by `diff_project` when a Project renames columns
    /// (e.g., `r.name AS region`). Downstream operators (like aggregate)
    /// use this to reference the correct ST column names in JOIN
    /// conditions and SELECT lists.
    pub st_column_alias_map: Option<HashMap<String, String>>,
    /// Set to `true` immediately before differentiating the child of a HAVING
    /// `Filter` node.  Consumed by `diff_aggregate` to force a full-rescan CTE
    /// that supplies correct aggregate values for groups that were below the
    /// HAVING threshold (absent from the ST) and are now crossing it upward.
    /// Reset to `false` after the child diff returns.
    pub having_filter: bool,
    /// P2-2: Maps aggregate alias → COALESCE default value (e.g., "0") for
    /// SUM aggregates wrapped in `COALESCE(SUM(...), default)` at the Project
    /// level.
    ///
    /// Set by `diff_project` when it detects a COALESCE wrapper around an
    /// aggregate output column. Read by `diff_aggregate` / `agg_merge_expr_mapped`
    /// to determine the ELSE branch when the nonnull-count drops to zero:
    /// - `Some(default)` → use the algebraic formula (result is `default` for empty groups)
    /// - `None` → return NULL (bare SUM result for empty groups)
    ///
    /// P-3: Lazy allocation — only created when a COALESCE-wrapped aggregate
    /// is encountered. Most queries (scans, joins, bare aggregates) never
    /// populate this map.
    pub agg_sum_coalesce_defaults: Option<HashMap<String, String>>,
    /// Opt-in structured decisions for DVM correctness tests and diagnostics.
    decision_trace: Option<DecisionTrace>,
}

/// A41-1: Build a collision-resistant structural fingerprint of an OpTree
/// for use as the snapshot CTE cache key.
///
/// Unlike the old alias-based key, this fingerprint encodes the full
/// structure of the subtree: operator type, join conditions, filter
/// predicates, projections, group-by expressions, and child fingerprints
/// recursively.  Two structurally different subtrees always produce
/// different keys even when they share identical leaf aliases.
///
/// Returns `(hash_hex, canonical_string)` where `hash_hex` is a compact
/// 16-char hex key (suitable as a HashMap key) and `canonical_string` is
/// the full structural representation used for secondary equality checking
/// (COR-8: hash collision detection).
fn snapshot_cache_key(op: &crate::dvm::parser::OpTree) -> (String, String) {
    use crate::dvm::parser::{Expr, OpTree};
    use std::hash::{Hash, Hasher};

    /// Append a canonical token to the output buffer.
    fn push(out: &mut String, s: &str) {
        out.push('|');
        out.push_str(s);
    }

    fn push_expr(out: &mut String, e: &Expr) {
        push(out, &e.to_sql());
    }

    fn build_fingerprint(op: &OpTree, out: &mut String) {
        match op {
            OpTree::Scan {
                table_oid, alias, ..
            } => {
                push(out, "S");
                push(out, &table_oid.to_string());
                push(out, alias);
            }
            OpTree::CteScan {
                cte_id,
                cte_name,
                alias,
                ..
            } => {
                push(out, "CS");
                push(out, &cte_id.to_string());
                push(out, cte_name);
                push(out, alias);
            }
            OpTree::InnerJoin {
                condition,
                left,
                right,
            } => {
                push(out, "IJ");
                push_expr(out, condition);
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::LeftJoin {
                condition,
                left,
                right,
            } => {
                push(out, "LJ");
                push_expr(out, condition);
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::FullJoin {
                condition,
                left,
                right,
            } => {
                push(out, "FJ");
                push_expr(out, condition);
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::Filter { predicate, child } => {
                push(out, "F");
                push_expr(out, predicate);
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::Project {
                expressions,
                aliases,
                child,
            } => {
                push(out, "P");
                for (e, a) in expressions.iter().zip(aliases.iter()) {
                    push_expr(out, e);
                    push(out, ":");
                    push(out, a);
                }
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::Aggregate {
                group_by,
                aggregates,
                child,
            } => {
                push(out, "A");
                for g in group_by {
                    push_expr(out, g);
                }
                for agg in aggregates {
                    push(out, &format!("{:?}", agg));
                }
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::Distinct { child } => {
                push(out, "D(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::Window {
                window_exprs,
                partition_by,
                child,
                ..
            } => {
                push(out, "W");
                for p in partition_by {
                    push_expr(out, p);
                }
                push(out, &format!("#we={}", window_exprs.len()));
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::Subquery {
                alias,
                column_aliases,
                child,
            } => {
                push(out, "SQ");
                push(out, alias);
                for ca in column_aliases {
                    push(out, ca);
                }
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::UnionAll { children } => {
                push(out, "UA");
                for c in children {
                    push(out, "(");
                    build_fingerprint(c, out);
                    push(out, ")");
                }
            }
            OpTree::Intersect { left, right, all } => {
                push(out, if *all { "IA" } else { "I" });
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::Except { left, right, all } => {
                push(out, if *all { "EA" } else { "E" });
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::LateralFunction {
                func_sql,
                alias,
                is_left_join,
                join_condition,
                child,
                ..
            } => {
                push(out, "LF");
                push(out, func_sql);
                push(out, alias);
                push(out, if *is_left_join { "LEFT" } else { "INNER" });
                if let Some(condition) = join_condition {
                    push(out, &condition.to_sql());
                }
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::LateralSubquery {
                subquery_sql,
                alias,
                is_left_join,
                join_condition,
                child,
                ..
            } => {
                push(out, "LSQ");
                push(out, subquery_sql);
                push(out, alias);
                push(out, if *is_left_join { "LEFT" } else { "INNER" });
                if let Some(condition) = join_condition {
                    push(out, &condition.to_sql());
                }
                push(out, "(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::RecursiveCte {
                alias,
                base,
                recursive,
                union_all,
                ..
            } => {
                push(out, "RC");
                push(out, alias);
                push(out, if *union_all { "UA" } else { "U" });
                push(out, "(");
                build_fingerprint(base, out);
                push(out, ")(");
                build_fingerprint(recursive, out);
                push(out, ")");
            }
            OpTree::RecursiveSelfRef {
                cte_name, alias, ..
            } => {
                push(out, "RSR");
                push(out, cte_name);
                push(out, alias);
            }
            OpTree::SemiJoin {
                condition,
                left,
                right,
            } => {
                push(out, "SMJ");
                push_expr(out, condition);
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::AntiJoin {
                condition,
                null_aware_keys,
                left,
                right,
            } => {
                push(out, "ANJ");
                push_expr(out, condition);
                if let Some((left_key, right_key)) = null_aware_keys {
                    push(out, "NOT_IN");
                    push_expr(out, left_key);
                    push_expr(out, right_key);
                }
                push(out, "(");
                build_fingerprint(left, out);
                push(out, ")(");
                build_fingerprint(right, out);
                push(out, ")");
            }
            OpTree::ScalarSubquery {
                alias,
                subquery,
                child,
                ..
            } => {
                push(out, "SSQ");
                push(out, alias);
                push(out, "(");
                build_fingerprint(subquery, out);
                push(out, ")(");
                build_fingerprint(child, out);
                push(out, ")");
            }
            OpTree::ConstantSelect { sql, .. } => {
                push(out, "CSL");
                push(out, sql);
            }
        }
    }

    let mut buf = String::with_capacity(128);
    build_fingerprint(op, &mut buf);

    // Hash the canonical string to a compact 16-char hex key.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    buf.hash(&mut hasher);
    (format!("{:016x}", hasher.finish()), buf)
}

impl CdcContext {
    fn change_table_for_source(&self, source_oid: u32) -> String {
        if let Some(stage) = self.source_stage_tables.get(&source_oid) {
            return stage.clone();
        }
        if let Some(pgt_id) = self.st_source_pgt_ids.get(&source_oid) {
            return format!(
                "{}.changes_pgt_{pgt_id}",
                quote_ident(&self.change_buffer_schema)
            );
        }
        let buffer = self
            .source_buffer_names
            .get(&source_oid)
            .cloned()
            .unwrap_or_else(|| format!("changes_{source_oid}"));
        format!("{}.{}", quote_ident(&self.change_buffer_schema), buffer)
    }

    fn prev_lsn(&self, source_oid: u32) -> String {
        if self.use_placeholders {
            if let Some(&pgt_id) = self.st_source_pgt_ids.get(&source_oid) {
                format!("__PGS_PREV_LSN_pgt_{pgt_id}__")
            } else {
                format!("__PGS_PREV_LSN_{source_oid}__")
            }
        } else if let Some(&pgt_id) = self.st_source_pgt_ids.get(&source_oid) {
            self.prev_frontier
                .sources
                .get(&format!("pgt_{pgt_id}"))
                .map(|sv| sv.lsn.clone())
                .unwrap_or_else(|| "0/0".to_string())
        } else {
            self.prev_frontier.get_lsn(source_oid)
        }
    }

    fn new_lsn(&self, source_oid: u32) -> String {
        if self.use_placeholders {
            if let Some(&pgt_id) = self.st_source_pgt_ids.get(&source_oid) {
                format!("__PGS_NEW_LSN_pgt_{pgt_id}__")
            } else {
                format!("__PGS_NEW_LSN_{source_oid}__")
            }
        } else if let Some(&pgt_id) = self.st_source_pgt_ids.get(&source_oid) {
            self.new_frontier
                .sources
                .get(&format!("pgt_{pgt_id}"))
                .map(|sv| sv.lsn.clone())
                .unwrap_or_else(|| "0/0".to_string())
        } else {
            self.new_frontier.get_lsn(source_oid)
        }
    }
}

impl CacheContext {
    fn get_cte_delta(&self, cte_id: usize, endpoint_join_required: bool) -> Option<&DiffResult> {
        self.cte_delta_cache.get(&(cte_id, endpoint_join_required))
    }

    fn set_cte_delta(&mut self, cte_id: usize, endpoint_join_required: bool, result: DiffResult) {
        self.cte_delta_cache
            .insert((cte_id, endpoint_join_required), result);
    }
}

impl OptimizationContext {
    fn enter_diff(&mut self) -> Result<(), PgTrickleError> {
        self.diff_depth += 1;
        if self.diff_depth > self.max_diff_depth {
            self.diff_depth -= 1;
            return Err(PgTrickleError::DiffDepthExceeded(self.max_diff_depth));
        }
        if self.ctes.len() >= self.max_diff_ctes {
            self.diff_depth -= 1;
            return Err(PgTrickleError::DiffCteCountExceeded(self.max_diff_ctes));
        }
        Ok(())
    }

    fn exit_diff(&mut self) {
        self.diff_depth -= 1;
    }

    fn next_cte_name(&mut self, prefix: &str) -> String {
        self.cte_counter += 1;
        let digits = self.cte_counter.checked_ilog10().unwrap_or(0) as usize + 1;
        let max_prefix = 63usize.saturating_sub("__pgt_cte_".len() + digits + 1);
        if prefix.len() <= max_prefix
            && prefix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return format!("__pgt_cte_{prefix}_{}", self.cte_counter);
        }
        let suffix = format!("_{}", self.cte_counter);
        let mut name =
            String::with_capacity("__pgt_cte_".len() + prefix.len().min(max_prefix) + suffix.len());
        name.push_str("__pgt_cte_");
        name.extend(prefix.chars().take(max_prefix).map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        }));
        name.push_str(&suffix);
        name
    }

    fn add_cte(&mut self, name: String, sql: String, is_recursive: bool, is_materialized: bool) {
        self.ctes.push((name, sql, is_recursive, is_materialized));
    }

    fn mark_cte_not_materialized(&mut self, name: &str) {
        self.not_materialized_ctes.insert(name.to_string());
    }

    fn build_with_query(&self, final_cte: &str) -> String {
        if self.ctes.is_empty() {
            return format!("SELECT * FROM {final_cte}");
        }

        let is_recursive = self.ctes.iter().any(|(_, _, is_rec, _)| *is_rec);
        let with_keyword = if is_recursive {
            "WITH RECURSIVE "
        } else {
            "WITH "
        };
        let capacity = with_keyword.len()
            + self
                .ctes
                .iter()
                .map(|(name, sql, _, _)| name.len() + sql.len() + 28)
                .sum::<usize>()
            + "\nSELECT * FROM ".len()
            + final_cte.len();
        let mut out = String::with_capacity(capacity);
        out.push_str(with_keyword);
        for (i, (name, sql, _, is_mat)) in self.ctes.iter().enumerate() {
            if i > 0 {
                out.push_str(",\n");
            }
            out.push_str(name);
            if *is_mat {
                out.push_str(" AS MATERIALIZED (\n");
            } else if !self.not_materialized_ctes.is_empty()
                && self.not_materialized_ctes.contains(name.as_str())
            {
                out.push_str(" AS NOT MATERIALIZED (\n");
            } else {
                out.push_str(" AS (\n");
            }
            out.push_str(sql);
            out.push_str("\n)");
        }
        out.push_str("\nSELECT * FROM ");
        out.push_str(final_cte);
        out
    }
}

impl DiffContext {
    fn with_limits(
        prev_frontier: Frontier,
        new_frontier: Frontier,
        change_buffer_schema: String,
        max_diff_depth: usize,
        max_diff_ctes: usize,
    ) -> Self {
        Self {
            cdc: CdcContext {
                prev_frontier,
                new_frontier,
                change_buffer_schema,
                use_placeholders: false,
                delta_source: DeltaSource::ChangeBuffer,
                source_cdc_columns: HashMap::new(),
                source_deferred_keys: HashSet::new(),
                builtin_equality_types: HashSet::new(),
                fenced_endpoint_sources: HashSet::new(),
                source_key_columns: HashMap::new(),
                st_source_pgt_ids: HashMap::new(),
                source_buffer_names: HashMap::new(),
                source_stage_tables: HashMap::new(),
                source_bound_tables: HashMap::new(),
            },
            cache: CacheContext {
                cte_registry: CteRegistry::default(),
                cte_delta_cache: HashMap::new(),
                scan_pushed_predicate: None,
                scan_delta_ctes: HashMap::new(),
                scan_delta_ctes_by_oid: HashMap::new(),
                source_scan_relations: HashMap::new(),
                used_bounded_sources: RefCell::new(HashSet::new()),
                snapshot_cte_cache: HashMap::new(),
                snapshot_fingerprint_cache: HashMap::new(),
                leaf_policy: LeafSnapshotPolicy::default(),
            },
            optimization: OptimizationContext {
                cte_counter: 0,
                ctes: Vec::new(),
                not_materialized_ctes: HashSet::new(),
                key_changed_before_columns: HashSet::new(),
                diff_depth: 0,
                max_diff_depth,
                max_diff_ctes,
            },
            st_qualified_name: None,
            setop_state_relation: None,
            window_state_row_relation: None,
            defining_query: None,
            st_full_row_identity_expr: None,
            retention_partition_key: None,
            st_user_columns: None,
            merge_safe_dedup: false,
            st_scan_payload_identity: false,
            inside_semijoin: false,
            inside_intermediate: false,
            endpoint_join_required: false,
            st_has_pgt_count: false,
            st_column_alias_map: None,
            having_filter: false,
            agg_sum_coalesce_defaults: None,
            decision_trace: None,
        }
    }

    /// Create a new differentiation context.
    pub fn new(prev_frontier: Frontier, new_frontier: Frontier) -> Self {
        Self::with_limits(
            prev_frontier,
            new_frontier,
            pg_trickle_change_buffer_schema(),
            crate::config::pg_trickle_max_parse_depth(),
            crate::config::pg_trickle_max_diff_ctes(),
        )
    }

    /// Create a DiffContext without accessing PostgreSQL GUCs.
    ///
    /// Used by unit tests and benchmarks that run outside of PostgreSQL.
    /// The `change_buffer_schema` defaults to `"pgtrickle_changes"`.
    pub fn new_standalone(prev_frontier: Frontier, new_frontier: Frontier) -> Self {
        Self::with_limits(
            prev_frontier,
            new_frontier,
            "pgtrickle_changes".to_string(),
            64,
            1000,
        )
    }

    /// Enable placeholder mode for generating cacheable SQL templates.
    pub fn with_placeholders(mut self) -> Self {
        self.cdc.use_placeholders = true;
        self
    }

    pub(crate) fn prev_frontier(&self) -> &Frontier {
        &self.cdc.prev_frontier
    }

    pub(crate) fn delta_source(&self) -> &DeltaSource {
        &self.cdc.delta_source
    }

    pub(crate) fn source_cdc_columns(&self) -> &HashMap<u32, Vec<String>> {
        &self.cdc.source_cdc_columns
    }

    #[cfg(test)]
    pub(crate) fn source_cdc_columns_mut(&mut self) -> &mut HashMap<u32, Vec<String>> {
        &mut self.cdc.source_cdc_columns
    }

    pub(crate) fn set_source_cdc_columns(&mut self, columns: HashMap<u32, Vec<String>>) {
        self.cdc.source_cdc_columns = columns;
    }

    pub(crate) fn source_has_deferred_key(&self, oid: u32) -> bool {
        self.cdc.source_deferred_keys.contains(&oid)
    }

    pub(crate) fn set_source_deferred_keys(&mut self, sources: HashSet<u32>) {
        self.cdc.source_deferred_keys = sources;
    }

    pub(crate) fn has_builtin_equality(&self, oid: u32) -> bool {
        self.cdc.builtin_equality_types.contains(&oid)
    }

    pub(crate) fn builtin_equality_types_sorted(&self) -> Vec<u32> {
        let mut types: Vec<u32> = self.cdc.builtin_equality_types.iter().copied().collect();
        types.sort_unstable();
        types
    }

    pub(crate) fn set_builtin_equality_types(&mut self, types: HashSet<u32>) {
        self.cdc.builtin_equality_types = types;
    }

    pub(crate) fn source_endpoint_is_fenced(&self, oid: u32) -> bool {
        self.cdc.fenced_endpoint_sources.contains(&oid)
    }

    pub(crate) fn source_endpoint_is_bounded(&self, oid: u32) -> bool {
        self.cdc.source_bound_tables.contains_key(&oid)
    }

    pub(crate) fn set_fenced_endpoint_sources(&mut self, sources: HashSet<u32>) {
        self.cdc.fenced_endpoint_sources = sources;
    }

    pub(crate) fn record_endpoint_join(&mut self, cte: &str) {
        if let Some(trace) = self.decision_trace.as_mut() {
            trace.record(
                "root.innerjoin.endpoints",
                "JoinEndpoint",
                Vec::new(),
                Some("affected_key_endpoints".to_string()),
                ["coherent_endpoints".to_string()],
                Some(cte.to_string()),
            );
        }
    }

    pub(crate) fn source_key_columns(&self) -> &HashMap<u32, Vec<String>> {
        &self.cdc.source_key_columns
    }

    #[cfg(test)]
    pub(crate) fn source_key_columns_mut(&mut self) -> &mut HashMap<u32, Vec<String>> {
        &mut self.cdc.source_key_columns
    }

    pub(crate) fn set_source_key_columns(&mut self, columns: HashMap<u32, Vec<String>>) {
        self.cdc.source_key_columns = columns;
    }

    pub(crate) fn st_source_pgt_ids(&self) -> &HashMap<u32, i64> {
        &self.cdc.st_source_pgt_ids
    }

    pub(crate) fn set_st_source_pgt_ids(&mut self, ids: HashMap<u32, i64>) {
        self.cdc.st_source_pgt_ids = ids;
    }

    pub(crate) fn set_source_buffer_names(&mut self, names: HashMap<u32, String>) {
        self.cdc.source_buffer_names = names;
    }

    pub(crate) fn set_source_stage_tables(&mut self, tables: HashMap<u32, String>) {
        self.cdc.source_stage_tables = tables;
    }

    /// Install stable temp source names whose contents represent NEW frontier.
    /// The staging phase must create them before any DIFFERENTIAL MERGE.
    pub(crate) fn set_source_bound_tables(&mut self, tables: HashMap<u32, String>) {
        self.cdc.source_bound_tables = tables;
    }

    /// Register every parsed source, including leaves optimized away by P5
    /// direct aggregate delta generation. Those scans still appear in join
    /// snapshots and group rescans, even though diff_scan is never called.
    pub(crate) fn register_all_source_scans(
        &mut self,
        source_oids: &[u32],
    ) -> Result<(), PgTrickleError> {
        if self.cdc.source_bound_tables.is_empty() {
            return Ok(());
        }
        for &oid in source_oids {
            // Generated DVM SQL always quotes BOTH components, even for
            // ordinary lowercase names. PostgreSQL format('%I') omits
            // optional quotes, so its result would silently fail to match
            // the generated FROM/JOIN reference. Force the same canonical
            // spelling here, escaping embedded identifier quotes.
            let source = pgrx::Spi::get_one_with_args::<String>(
                "SELECT pg_catalog.format('\"%s\".\"%s\"', \
                    pg_catalog.replace(n.nspname::text, '\"', '\"\"'), \
                    pg_catalog.replace(c.relname::text, '\"', '\"\"')) \
                 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = $1",
                &[pgrx::pg_sys::Oid::from(oid).into()],
            )
            .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
            .ok_or_else(|| PgTrickleError::NotFound(format!("source relation with OID {oid}")))?;
            self.cache.source_scan_relations.insert(oid, source);
        }
        Ok(())
    }

    /// The source relation in an aggregate's rescan must be constructed
    /// against its NEW frontier, not replaced after SQL generation. Direct
    /// construction also covers cases where the scanner is bypassed.
    pub(crate) fn bounded_source_table(&self, oid: u32) -> Option<&str> {
        let bound = self.cdc.source_bound_tables.get(&oid).map(String::as_str);
        if bound.is_some() {
            self.cache.used_bounded_sources.borrow_mut().insert(oid);
        }
        bound
    }

    /// Return every source OID whose bounded historical relation is required
    /// to execute `sql`. Combines explicit code-generation tracking with a
    /// conservative scan of `sql` against registered bounded relation names.
    pub(crate) fn required_bounded_sources(&self, sql: &str) -> HashSet<u32> {
        let mut required = self.cache.used_bounded_sources.borrow().clone();
        for (&oid, bound) in &self.cdc.source_bound_tables {
            let live = self.cache.leaf_policy.probe_sources.get(&oid);
            if contains_bounded_source_ref(sql, bound)
                || live.is_some_and(|live| contains_bounded_source_ref(sql, live))
            {
                required.insert(oid);
            }
        }
        required
    }

    pub(crate) fn cte_registry(&self) -> &CteRegistry {
        &self.cache.cte_registry
    }

    pub(crate) fn scan_pushed_predicate(&self) -> Option<&Expr> {
        self.cache.scan_pushed_predicate.as_ref()
    }

    pub(crate) fn replace_scan_pushed_predicate(
        &mut self,
        predicate: Option<Expr>,
    ) -> Option<Expr> {
        std::mem::replace(&mut self.cache.scan_pushed_predicate, predicate)
    }

    pub(crate) fn scan_delta_ctes(&self) -> &HashMap<(u32, String), String> {
        &self.cache.scan_delta_ctes
    }

    pub(crate) fn scan_delta_ctes_mut(&mut self) -> &mut HashMap<(u32, String), String> {
        &mut self.cache.scan_delta_ctes
    }

    pub(crate) fn set_scan_delta_cte_for_source(&mut self, source_oid: u32, cte: String) {
        if self.cdc.st_source_pgt_ids.contains_key(&source_oid) {
            self.cache.scan_delta_ctes_by_oid.insert(source_oid, cte);
        }
    }

    pub(crate) fn scan_delta_cte_for_source(
        &self,
        source_oid: u32,
        alias: &str,
    ) -> Option<&String> {
        self.cache
            .scan_delta_ctes
            .get(&(source_oid, alias.to_string()))
            .or_else(|| self.cache.scan_delta_ctes_by_oid.get(&source_oid))
    }

    pub(crate) fn leaf_policy(&self) -> &LeafSnapshotPolicy {
        &self.cache.leaf_policy
    }

    pub(crate) fn is_top_level_diff_node(&self) -> bool {
        self.optimization.diff_depth <= 1
    }

    pub(crate) fn set_fallback_leaf_oids(&mut self, oids: HashSet<u32>) {
        self.cache.leaf_policy.fallback_oids = oids;
    }

    /// Let shallow join trees probe source indexes for current and pre-change
    /// leaves. Call this before any SQL reads a bounded source.
    /// Deep joins keep one opaque relation per leaf: flattening would add an
    /// anti-join per leaf to an already large join-order search.
    pub(crate) fn enable_leaf_index_probes(&mut self, tree: &OpTree) {
        if total_scan_count(tree) < crate::refresh::DEEP_JOIN_SCAN_THRESHOLD
            && tolerates_extra_leaf_rows(tree)
        {
            self.cache.leaf_policy.probe_sources = self
                .cdc
                .source_bound_tables
                .iter()
                .map(|(&oid, bound)| (oid, DeltaStage::bounded_live_name(bound)))
                .collect();
            for bound in self.cdc.source_bound_tables.values_mut() {
                *bound = DeltaStage::bounded_probe_name(bound);
            }
        }
    }

    /// Enable structured DVM decision collection for a test or diagnostic run.
    pub fn with_decision_trace(mut self) -> Self {
        self.decision_trace = Some(DecisionTrace::new());
        self
    }

    pub fn decision_trace(&self) -> Option<&DecisionTrace> {
        self.decision_trace.as_ref()
    }

    pub fn take_decision_trace(&mut self) -> Option<DecisionTrace> {
        self.decision_trace.take()
    }

    /// Record the source-leaf bucket reached by this concrete refresh.
    pub fn record_changed_leaf_bucket(&mut self, source_oids: &[u32]) {
        let changed = source_oids
            .iter()
            .filter(|oid| {
                self.cdc.prev_frontier.get_lsn(**oid) != self.cdc.new_frontier.get_lsn(**oid)
            })
            .count();
        let bucket = if changed == 1 {
            Some("1")
        } else if changed == 2 {
            Some("2")
        } else if changed == source_oids.len() && changed > 0 {
            Some("all")
        } else {
            None
        };
        if let (Some(trace), Some(bucket)) = (self.decision_trace.as_mut(), bucket) {
            trace.record(
                "refresh",
                "Refresh",
                Vec::new(),
                None,
                [format!("changed_leaf_bucket={bucket}")],
                None,
            );
        }
    }

    /// Set the delta source (change buffer vs transition tables).
    pub fn with_delta_source(mut self, ds: DeltaSource) -> Self {
        self.cdc.delta_source = ds;
        self
    }

    /// Resolve the relation a delta scan may read for one source.
    pub fn change_table_for_source(&self, source_oid: u32) -> String {
        self.cdc.change_table_for_source(source_oid)
    }

    /// Get the previous LSN for a source table. In placeholder mode,
    /// returns a substitution token; otherwise returns the literal value.
    ///
    /// ST-ST-4: For ST sources, uses `pgt_{pgt_id}` in the token name
    /// instead of the raw OID, matching the `changes_pgt_{id}` buffer name.
    pub fn get_prev_lsn(&self, source_oid: u32) -> String {
        self.cdc.prev_lsn(source_oid)
    }

    /// Get the new (upper) LSN for a source table. In placeholder mode,
    /// returns a substitution token; otherwise returns the literal value.
    pub fn get_new_lsn(&self, source_oid: u32) -> String {
        self.cdc.new_lsn(source_oid)
    }

    /// Set the stream table name for aggregate merge queries.
    pub fn with_pgt_name(mut self, schema: &str, name: &str) -> Self {
        self.st_qualified_name = Some(format!(
            "\"{}\".\"{}\"",
            schema.replace('"', "\"\""),
            name.replace('"', "\"\""),
        ));
        self
    }

    /// Bind the private state relation used by a top-level set operation.
    pub fn with_setop_state_relation(mut self, relation: String) -> Self {
        self.setop_state_relation = Some(relation);
        self
    }

    /// Set the CTE registry (populated by the parser).
    pub fn with_cte_registry(mut self, registry: CteRegistry) -> Self {
        self.cache.cte_registry = registry;
        self
    }

    /// Set the original defining query text for recursive CTE recomputation.
    pub fn with_defining_query(mut self, query: &str) -> Self {
        self.defining_query = Some(query.to_string());
        self
    }

    /// Look up a cached CTE delta result by `cte_id` and `endpoint_join_required`.
    pub fn get_cte_delta(&self, cte_id: usize) -> Option<&DiffResult> {
        self.cache
            .get_cte_delta(cte_id, self.endpoint_join_required)
    }

    /// Cache a CTE delta result keyed by `(cte_id, endpoint_join_required)`.
    pub fn set_cte_delta(&mut self, cte_id: usize, result: DiffResult) {
        self.cache
            .set_cte_delta(cte_id, self.endpoint_join_required, result);
    }

    /// Generate the complete delta query for an operator tree.
    ///
    /// Returns the final SQL `WITH ... SELECT ...` query string.
    /// The output has columns: `__pgt_row_id`, `__pgt_action`, plus user columns.
    pub fn differentiate(&mut self, op: &OpTree) -> Result<String, PgTrickleError> {
        self.optimization.cte_counter = 0; // COR-9: reset per differentiation call
        let result = self.diff_node(op)?;
        Ok(self.build_with_query(&result.cte_name))
    }

    /// Differentiate and also return the final diff columns (includes
    /// auxiliary columns like `__pgt_count` for aggregate/distinct)
    /// and the `is_deduplicated` flag from the operator tree.
    pub fn differentiate_with_columns(
        &mut self,
        op: &OpTree,
    ) -> Result<(String, Vec<String>, bool, bool), PgTrickleError> {
        let result = self.diff_node(op)?;
        let sql = self.build_with_query(&result.cte_name);
        Ok((
            sql,
            result.columns,
            result.is_deduplicated,
            result.has_key_changed,
        ))
    }

    /// Recursively differentiate an operator tree node.
    ///
    /// C-7 (v0.54.0): Tracks recursion depth and returns
    /// `PgTrickleError::DiffDepthExceeded` when the depth exceeds
    /// `pg_trickle.max_parse_depth`, preventing stack overflows on
    /// pathologically deep operator trees (20+ nesting levels).
    ///
    /// R-7 (v0.54.0): Also guards against CTE count explosion by checking
    /// the accumulated CTE count against `pg_trickle.max_diff_ctes` before
    /// each dispatch.  An individual operator may add several CTEs; the
    /// check is intentionally approximate (not per `add_cte` call) to
    /// avoid changing the infallible `add_cte` API.
    pub fn diff_node(&mut self, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
        self.optimization.enter_diff()?;
        let result = self.diff_node_inner(op);
        self.optimization.exit_diff();
        let result = result?;
        if !result
            .schema
            .0
            .iter()
            .map(|column| &column.name)
            .eq(result.columns.iter())
        {
            return Err(PgTrickleError::TypeMismatch(format!(
                "{} at root declared columns {:?}, schema {:?}",
                operator_name(op),
                result.columns,
                result.schema.names()
            )));
        }
        if let Some(trace) = self.decision_trace.as_mut() {
            let plan = SnapshotPlan::for_tree_in_context(op, self.inside_semijoin);
            trace.record(
                format!("root.{}", operator_name(op).to_ascii_lowercase()),
                operator_name(op),
                trace_schema(&result.schema),
                Some(plan.kind().to_string()),
                [format!("snapshot_reason={}", plan.kind())],
                Some(result.cte_name.clone()),
            );
        }
        Ok(result)
    }

    /// Recursively differentiate an intermediate subtree.
    ///
    /// Sets `inside_intermediate = true` and clears `st_user_columns` and
    /// `st_column_alias_map` so that intermediate operators (such as aggregates
    /// in CTEs, subqueries, UNION branches, or JOIN operands) do not mistakenly
    /// attempt to merge directly into the stream table.
    pub fn diff_node_in_intermediate(&mut self, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
        let saved_intermediate = self.inside_intermediate;
        let saved_st_cols = self.st_user_columns.take();
        let saved_alias_map = self.st_column_alias_map.take();
        self.inside_intermediate = true;

        let result = self.diff_node(op);

        self.inside_intermediate = saved_intermediate;
        self.st_user_columns = saved_st_cols;
        self.st_column_alias_map = saved_alias_map;

        result
    }

    /// Inner dispatch for `diff_node()` — called after depth and CTE checks.
    fn diff_node_inner(&mut self, op: &OpTree) -> Result<DiffResult, PgTrickleError> {
        match op {
            OpTree::Scan { .. } => operators::scan::diff_scan(self, op),
            OpTree::Filter { .. } => operators::filter::diff_filter(self, op),
            OpTree::Project { .. } => operators::project::diff_project(self, op),
            OpTree::InnerJoin { .. } => operators::join::diff_inner_join(self, op),
            OpTree::LeftJoin { .. } => operators::outer_join::diff_left_join(self, op),
            OpTree::FullJoin { .. } => operators::full_join::diff_full_join(self, op),
            OpTree::Aggregate { .. } => operators::aggregate::diff_aggregate(self, op),
            OpTree::Distinct { .. } => operators::distinct::diff_distinct(self, op),
            OpTree::UnionAll { .. } => operators::union_all::diff_union_all(self, op),
            OpTree::Intersect { .. } => operators::intersect::diff_intersect(self, op),
            OpTree::Except { .. } => operators::except::diff_except(self, op),
            OpTree::Subquery { .. } => operators::subquery::diff_subquery(self, op),
            OpTree::CteScan { .. } => operators::cte_scan::diff_cte_scan(self, op),
            OpTree::RecursiveCte { .. } => operators::recursive_cte::diff_recursive_cte(self, op),
            OpTree::RecursiveSelfRef { .. } => Err(PgTrickleError::InternalError(
                "RecursiveSelfRef encountered outside RecursiveCte diff context; \
                 this node should only appear inside a RecursiveCte's recursive term"
                    .into(),
            )),
            OpTree::Window { .. } => operators::window::diff_window(self, op),
            OpTree::LateralFunction { .. } => {
                operators::lateral_function::diff_lateral_function(self, op)
            }
            OpTree::LateralSubquery { .. } => {
                operators::lateral_subquery::diff_lateral_subquery(self, op)
            }
            OpTree::SemiJoin { .. } => operators::semi_join::diff_semi_join(self, op),
            OpTree::AntiJoin { .. } => operators::anti_join::diff_anti_join(self, op),
            OpTree::ScalarSubquery { .. } => {
                operators::scalar_subquery::diff_scalar_subquery(self, op)
            }
            OpTree::ConstantSelect { columns, .. } => {
                // A constant anchor has no source tables and never contributes
                // delta rows. Return an empty DiffResult so the recursive CTE
                // diff engine can split the base / recursive arms correctly.
                let empty_cte = self.next_cte_name("const_empty");
                let col_list = columns
                    .iter()
                    .map(|c| format!("NULL::text AS {}", quote_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ");
                // A WHERE FALSE CTE always produces zero rows — correct for a delta.
                self.add_cte(
                    empty_cte.clone(),
                    format!("SELECT 'I'::text AS __pgt_action, {col_list} WHERE FALSE"),
                );
                Ok(DiffResult {
                    cte_name: empty_cte,
                    columns: columns.clone(),
                    schema: RelationSchema::from_names(columns),
                    is_deduplicated: false,
                    has_key_changed: false,
                })
            }
        }
    }

    /// Generate a unique CTE name with a descriptive prefix.
    pub fn next_cte_name(&mut self, prefix: &str) -> String {
        self.optimization.next_cte_name(prefix)
    }

    /// Add a CTE definition.
    pub fn add_cte(&mut self, name: String, sql: String) {
        self.optimization.add_cte(name, sql, false, false);
    }

    /// Add a recursive CTE definition (requires `WITH RECURSIVE`).
    pub fn add_recursive_cte(&mut self, name: String, sql: String) {
        self.optimization.add_cte(name, sql, true, false);
    }

    /// Add a `MATERIALIZED` CTE definition.
    ///
    /// Forces PostgreSQL (12+) to evaluate the CTE once and cache the
    /// result, preventing re-execution for each reference.  Used when
    /// the CTE body is expensive (e.g. EXCEPT ALL / UNION ALL set
    /// operation for R_old snapshots in semi-join / anti-join deltas).
    pub fn add_materialized_cte(&mut self, name: String, sql: String) {
        self.optimization.add_cte(name, sql, false, true);
    }

    /// Retroactively mark an already-added CTE as `NOT MATERIALIZED`.
    ///
    /// PostgreSQL (12+) auto-materializes CTEs referenced >= 2 times.
    /// When Part 3 correction adds a second reference to a child join
    /// delta CTE, the auto-materialization can spill huge temp files.
    /// Marking the CTE as NOT MATERIALIZED forces PG to inline it as
    /// a subquery for each reference, avoiding the temp file issue.
    pub fn mark_cte_not_materialized(&mut self, name: &str) {
        self.optimization.mark_cte_not_materialized(name);
    }

    /// Record that `name` places `__pgt_key_changed` directly after
    /// `__pgt_action` (before user columns), as `diff_subquery` and
    /// `diff_cte_scan` do.
    pub(crate) fn mark_cte_key_changed_before_columns(&mut self, name: &str) {
        self.optimization
            .key_changed_before_columns
            .insert(name.to_string());
    }

    /// Returns true if `name` places `__pgt_key_changed` before user columns.
    pub(crate) fn cte_has_key_changed_before_columns(&self, name: &str) -> bool {
        self.optimization.key_changed_before_columns.contains(name)
    }

    /// Build a `FROM` source and unambiguous column names for reading a child
    /// CTE when `columns` may contain repeated column names.
    pub(crate) fn positional_cte_input(
        &self,
        cte_name: &str,
        columns: &[String],
        alias: &str,
    ) -> PositionalCteInput {
        if !has_duplicate_column_names(columns) {
            return PositionalCteInput {
                from_sql: cte_name.to_string(),
                from_aliased_sql: format!("{cte_name} {alias}"),
                qualifier: cte_name.to_string(),
                column_names: columns.to_vec(),
                col_refs: columns.iter().map(|c| quote_ident(c)).collect(),
                has_duplicates: false,
            };
        }

        let unique_names = unique_positional_column_names(columns);

        let mut cte_aliases = Vec::with_capacity(unique_names.len() + 3);
        cte_aliases.push("__pgt_row_id".to_string());
        cte_aliases.push("__pgt_action".to_string());
        if self.cte_has_key_changed_before_columns(cte_name) {
            cte_aliases.push("__pgt_key_changed".to_string());
        }
        cte_aliases.extend(unique_names.iter().cloned());

        let alias_list = cte_aliases
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let from_sql = format!("{cte_name} AS {alias}({alias_list})");
        let col_refs = unique_names.iter().map(|c| quote_ident(c)).collect();

        PositionalCteInput {
            from_aliased_sql: from_sql.clone(),
            from_sql,
            qualifier: alias.to_string(),
            column_names: unique_names,
            col_refs,
            has_duplicates: true,
        }
    }

    /// DI-1: Get or register a named CTE for a pre-change snapshot.
    ///
    /// On first call for a given subtree (identified by `op.alias()`),
    /// builds the inline snapshot SQL via `build_pre_change_snapshot_sql`,
    /// registers it as a named CTE, caches the name, and returns it.
    /// Subsequent calls for the same subtree return the cached CTE name.
    ///
    /// For a 6-table join, this eliminates 3–10× redundant EXCEPT ALL
    /// evaluations per leaf. The CTE is emitted as `NOT MATERIALIZED`
    /// by default, letting PostgreSQL's planner decide whether to inline
    /// or materialize based on cost. When the reference count reaches ≥3
    /// (checked retroactively), the CTE is promoted to MATERIALIZED.
    ///
    /// P-4 (v0.54.0): Uses a two-level lookup to avoid O(tree-size) fingerprint
    /// recomputation on repeated calls for the same subtree.  The raw pointer
    /// address of `op` is used as a fast identity key in `snapshot_fingerprint_cache`;
    /// the structural fingerprint (from `snapshot_cache_key`) is only computed
    /// once per unique pointer and stored for subsequent structural-equality lookups.
    /// This is safe because `op` is borrowed immutably and never reallocated
    /// during a single differentiation call.
    pub fn get_or_register_snapshot_cte(&mut self, op: &crate::dvm::parser::OpTree) -> String {
        // P-4: Fast path — check fingerprint cache by pointer identity first.
        let ptr_key = op as *const _ as usize;
        let (cache_key, canonical) =
            if let Some(pair) = self.cache.snapshot_fingerprint_cache.get(&ptr_key) {
                pair.clone()
            } else {
                // Slow path — compute the structural fingerprint (O(tree-size)) once.
                let pair = snapshot_cache_key(op);
                self.cache
                    .snapshot_fingerprint_cache
                    .insert(ptr_key, pair.clone());
                pair
            };

        if let Some((stored_canonical, cte_name)) = self.cache.snapshot_cte_cache.get(&cache_key) {
            // COR-8: Secondary equality check to detect DefaultHasher collisions.
            if stored_canonical == &canonical {
                return cte_name.clone();
            }
            // Hash collision detected — evict the stale entry and fall through.
            crate::shmem::increment_snapshot_cache_collisions();
            self.cache.snapshot_cte_cache.remove(&cache_key);
        }

        let snapshot_sql = crate::dvm::operators::join_common::build_pre_change_snapshot_sql(
            op,
            &self.cache.scan_delta_ctes,
            &self.cache.leaf_policy,
            &self.cdc.st_source_pgt_ids,
        );

        let cte_name = self.next_cte_name("l0_snap");
        // Use NOT MATERIALIZED by default so the planner can inline for
        // small CTEs. The caller can promote to MATERIALIZED if needed.
        self.add_cte(cte_name.clone(), format!("SELECT * FROM {snapshot_sql}"));
        self.mark_cte_not_materialized(&cte_name);

        self.cache
            .snapshot_cte_cache
            .insert(cache_key, (canonical, cte_name.clone()));
        if let Some(trace) = self.decision_trace.as_mut() {
            let plan = SnapshotPlan::for_tree_in_context(op, self.inside_semijoin);
            trace.record(
                format!("root.{}.snapshot", operator_name(op).to_ascii_lowercase()),
                "Snapshot",
                Vec::new(),
                Some(plan.kind().to_string()),
                ["snapshot_cte_registered".to_string()],
                Some(cte_name.clone()),
            );
        }
        cte_name
    }

    /// Look up the SQL body of a CTE by name (test helper).
    #[cfg(test)]
    pub fn cte_sql(&self, name: &str) -> Option<&str> {
        self.optimization
            .ctes
            .iter()
            .find(|(n, _, _, _)| n == name)
            .map(|(_, sql, _, _)| sql.as_str())
    }

    /// Build the final WITH query from accumulated CTEs.
    pub(crate) fn build_with_query(&self, final_cte: &str) -> String {
        let mut sql = self.optimization.build_with_query(final_cte);
        // A live read at the MERGE snapshot may include rows committed after
        // this refresh's NEW LSN. All FROM/JOIN uses of a source must instead
        // see the logically bounded state staged before the MERGE.
        for (oid, source) in &self.cache.source_scan_relations {
            if let Some(bound) = self.cdc.source_bound_tables.get(oid) {
                let (rewritten, replaced) = rewrite_bounded_source_reads(&sql, source, bound);
                if replaced {
                    self.cache.used_bounded_sources.borrow_mut().insert(*oid);
                }
                sql = rewritten;
            }
        }
        sql
    }
}

/// Check whether `sql` contains an identifier-bounded reference to `needle`
/// (such as `__pgt_bound_4_7` or `pg_temp."__pgt_bound_4_7"`), preventing
/// prefix collisions like OID `7` matching OID `70`.
pub(crate) fn contains_bounded_source_ref(sql: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    let bytes = sql.as_bytes();
    let needle_bytes = needle.as_bytes();
    let starts_ident = needle_bytes[0].is_ascii_alphanumeric() || needle_bytes[0] == b'_';
    let ends_ident = needle_bytes[needle_bytes.len() - 1].is_ascii_alphanumeric()
        || needle_bytes[needle_bytes.len() - 1] == b'_';
    let mut search_from = 0;
    while let Some(offset) = sql[search_from..].find(needle) {
        let start = search_from + offset;
        let end = start + needle.len();
        let before_ok = !starts_ident
            || start == 0
            || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let after_ok = !ends_ident
            || end == bytes.len()
            || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_');
        if before_ok && after_ok {
            return true;
        }
        search_from = start + 1;
    }
    false
}

/// Substitute generated FROM / JOIN leaf references with their bounded
/// source stages, while preserving SQL quoted strings, identifier interiors,
/// comments, and dollar-quoted expressions. We intentionally avoid a global
/// .replace() because a user expression may contain source SQL as text.
/// Returns `(rewritten_sql, did_replace)`.
fn rewrite_bounded_source_reads(sql: &str, source: &str, bounded: &str) -> (String, bool) {
    let bytes = sql.as_bytes();
    let mut result = String::with_capacity(sql.len());
    let mut replaced = false;
    let mut i = 0;
    let mut previous = 0;
    while i < bytes.len() {
        // Literal strings, including doubled single-quote escapes.
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        // Quoted identifiers can themselves contain SQL keyword text.
        if bytes[i] == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'"' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if bytes[i..].starts_with(b"--") {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i..].starts_with(b"/*") {
            i += 2;
            let mut depth = 1_usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // PostgreSQL dollar-quoted bodies (including tagged delimiters).
        if bytes[i] == b'$'
            && let Some(relative) = bytes[i + 1..].iter().position(|&b| b == b'$')
        {
            let end = i + relative + 2;
            if bytes[i + 1..end - 1]
                .iter()
                .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
            {
                let delimiter = &sql[i..end];
                if let Some(close) = sql[end..].find(delimiter) {
                    i = end + close + delimiter.len();
                    continue;
                }
            }
        }

        let after_keyword = [b"FROM".as_slice(), b"JOIN".as_slice()]
            .into_iter()
            .find_map(|keyword| {
                let end = i + keyword.len();
                (end < bytes.len()
                    && bytes[i..].starts_with(keyword)
                    && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
                    && bytes[end].is_ascii_whitespace())
                .then_some(end)
            });
        if let Some(mut at) = after_keyword {
            while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                at += 1;
            }
            if sql[at..].starts_with(source) {
                let end = at + source.len();
                if end == bytes.len()
                    || !(bytes[end].is_ascii_alphanumeric()
                        || bytes[end] == b'_'
                        || bytes[end] == b'.'
                        || bytes[end] == b'"')
                {
                    result.push_str(&sql[previous..at]);
                    result.push_str(bounded);
                    replaced = true;
                    previous = end;
                    i = end;
                    continue;
                }
            }
        }
        i += 1;
    }
    result.push_str(&sql[previous..]);
    (result, replaced)
}

/// Positional source metadata for reading a child CTE that may expose
/// repeated column names (e.g., `SELECT a, b, b FROM t`).
pub(crate) struct PositionalCteInput {
    /// Unaliased when column names are unique, or `{cte} AS {alias}(...)`
    /// when column names repeat.
    pub from_sql: String,
    /// Always aliased as `{cte} {alias}` or `{cte} AS {alias}(...)`.
    pub from_aliased_sql: String,
    /// Qualifier for referencing `__pgt_row_id` or columns unambiguously.
    pub qualifier: String,
    /// Unambiguous positional column names in output order.
    pub column_names: Vec<String>,
    /// Quoted positional column references matching `column_names`.
    pub col_refs: Vec<String>,
    /// True when the child CTE had duplicate column names.
    pub has_duplicates: bool,
}

/// Returns true when `columns` contains any repeated column name.
pub(crate) fn has_duplicate_column_names(columns: &[String]) -> bool {
    columns
        .iter()
        .enumerate()
        .any(|(index, col)| columns[..index].contains(col))
}

/// Disambiguate repeated column names in `columns` while preserving unique
/// user column names at their original positions.
pub(crate) fn unique_positional_column_names(columns: &[String]) -> Vec<String> {
    if !has_duplicate_column_names(columns) {
        return columns.to_vec();
    }

    let mut counts: HashMap<&str, usize> = HashMap::with_capacity(columns.len());
    let mut used: HashSet<String> = HashSet::with_capacity(columns.len() + 3);
    used.insert("__pgt_row_id".to_string());
    used.insert("__pgt_action".to_string());
    used.insert("__pgt_key_changed".to_string());
    for col in columns {
        *counts.entry(col.as_str()).or_insert(0) += 1;
        used.insert(col.clone());
    }

    let mut unique_names = Vec::with_capacity(columns.len());
    for (index, col) in columns.iter().enumerate() {
        let is_unique_user_col = counts.get(col.as_str()).copied().unwrap_or(0) == 1
            && !matches!(
                col.as_str(),
                "__pgt_row_id" | "__pgt_action" | "__pgt_key_changed"
            );
        if is_unique_user_col {
            unique_names.push(col.clone());
        } else {
            let mut candidate = format!("__pgt_pos_{index}");
            let mut suffix = 0usize;
            while used.contains(&candidate) {
                suffix += 1;
                candidate = format!("__pgt_pos_{index}_{suffix}");
            }
            used.insert(candidate.clone());
            unique_names.push(candidate);
        }
    }
    unique_names
}

/// Build a comma-separated projection list mapping positional input columns
/// (`input_names`, `input_refs`) to `target_columns`.
pub(crate) fn positional_projection_list(
    input_names: &[String],
    input_refs: &[String],
    target_columns: &[String],
) -> String {
    input_names
        .iter()
        .zip(input_refs)
        .zip(target_columns)
        .map(|((src_name, src_ref), dst_name)| {
            if src_name == dst_name {
                src_ref.clone()
            } else {
                format!("{src_ref} AS {}", quote_ident(dst_name))
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Helper: quote a SQL identifier.
pub fn quote_ident(name: &str) -> String {
    if !name.contains('"') {
        let mut out = String::with_capacity(name.len() + 2);
        out.push('"');
        out.push_str(name);
        out.push('"');
        return out;
    }
    let mut out =
        String::with_capacity(name.len() + 2 + name.bytes().filter(|&byte| byte == b'"').count());
    push_quoted_ident(&mut out, name);
    out
}

pub(crate) fn push_quoted_ident(out: &mut String, name: &str) {
    out.push('"');
    if name.contains('"') {
        for (index, part) in name.split('"').enumerate() {
            if index > 0 {
                out.push_str("\"\"");
            }
            out.push_str(part);
        }
    } else {
        out.push_str(name);
    }
    out.push('"');
}

/// Helper: build a comma-separated list of quoted column references.
pub fn col_list(cols: &[String]) -> String {
    let mut out = String::with_capacity(cols.len() * 16);
    for (i, c) in cols.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        push_quoted_ident(&mut out, c);
    }
    out
}

/// Helper: build a comma-separated list of prefixed column references.
pub fn prefixed_col_list(prefix: &str, cols: &[String]) -> String {
    let mut out = String::with_capacity(cols.len() * (prefix.len() + 18));
    for (i, c) in cols.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(prefix);
        out.push('.');
        push_quoted_ident(&mut out, c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;

    // ── quote_ident tests ───────────────────────────────────────────

    #[test]
    fn test_quote_ident_simple() {
        assert_eq!(quote_ident("name"), "\"name\"");
    }

    #[test]
    fn test_quote_ident_with_embedded_quotes() {
        assert_eq!(quote_ident("col\"name"), "\"col\"\"name\"");
    }

    #[test]
    fn test_quote_ident_empty() {
        assert_eq!(quote_ident(""), "\"\"");
    }

    #[test]
    fn test_quote_ident_with_spaces() {
        assert_eq!(quote_ident("my column"), "\"my column\"");
    }

    #[test]
    fn test_quote_ident_already_quoted_content() {
        // If name contains double-double quotes, they get doubled again
        assert_eq!(quote_ident("a\"\"b"), "\"a\"\"\"\"b\"");
    }

    // ── col_list tests ──────────────────────────────────────────────

    #[test]
    fn test_col_list_single() {
        let cols = vec!["id".to_string()];
        assert_eq!(col_list(&cols), "\"id\"");
    }

    #[test]
    fn test_col_list_multiple() {
        let cols = vec!["id".to_string(), "name".to_string(), "amount".to_string()];
        assert_eq!(col_list(&cols), "\"id\", \"name\", \"amount\"");
    }

    #[test]
    fn test_col_list_empty() {
        let cols: Vec<String> = vec![];
        assert_eq!(col_list(&cols), "");
    }

    #[test]
    fn test_col_list_with_special_chars() {
        let cols = vec!["col\"1".to_string(), "col 2".to_string()];
        assert_eq!(col_list(&cols), "\"col\"\"1\", \"col 2\"");
    }

    // ── prefixed_col_list tests ─────────────────────────────────────

    #[test]
    fn test_prefixed_col_list_single() {
        let cols = vec!["id".to_string()];
        assert_eq!(prefixed_col_list("t", &cols), "t.\"id\"");
    }

    #[test]
    fn test_prefixed_col_list_multiple() {
        let cols = vec!["x".to_string(), "y".to_string()];
        assert_eq!(prefixed_col_list("src", &cols), "src.\"x\", src.\"y\"");
    }

    #[test]
    fn test_prefixed_col_list_empty() {
        let cols: Vec<String> = vec![];
        assert_eq!(prefixed_col_list("t", &cols), "");
    }

    // ── DiffContext::new_standalone() defaults ──────────────────────

    #[test]
    fn test_diff_context_defaults() {
        let ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new());
        assert_eq!(ctx.cdc.change_buffer_schema, "pgtrickle_changes");
        assert!(ctx.st_qualified_name.is_none());
        assert!(!ctx.cdc.use_placeholders);
        assert!(!ctx.merge_safe_dedup);
        assert!(ctx.defining_query.is_none());
        assert!(ctx.st_user_columns.is_none());
    }

    #[test]
    fn test_change_table_prefers_owner_stage() {
        let mut ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new());
        ctx.cdc
            .source_buffer_names
            .insert(42, "changes_private".to_string());
        ctx.cdc
            .source_stage_tables
            .insert(42, "pg_temp.\"__pgt_cdc_7_42\"".to_string());

        assert_eq!(
            ctx.change_table_for_source(42),
            "pg_temp.\"__pgt_cdc_7_42\""
        );
    }

    #[test]
    fn test_diff_context_preserves_frontiers() {
        let mut prev = Frontier::new();
        prev.set_source(100, "0/AABB".to_string(), "2024-01-01".to_string());
        let mut new_f = Frontier::new();
        new_f.set_source(100, "0/CCDD".to_string(), "2024-01-02".to_string());

        let ctx = DiffContext::new_standalone(prev, new_f);
        assert_eq!(ctx.cdc.prev_frontier.get_lsn(100), "0/AABB");
        assert_eq!(ctx.cdc.new_frontier.get_lsn(100), "0/CCDD");
    }

    // ── with_placeholders() ─────────────────────────────────────────

    #[test]
    fn test_with_placeholders_enables_flag() {
        let ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new()).with_placeholders();
        assert!(ctx.cdc.use_placeholders);
    }

    #[test]
    fn test_get_lsn_placeholder_vs_literal() {
        let mut prev = Frontier::new();
        prev.set_source(42, "0/1234".to_string(), "ts".to_string());
        let mut new_f = Frontier::new();
        new_f.set_source(42, "0/5678".to_string(), "ts".to_string());

        // With placeholders
        let ctx = DiffContext::new_standalone(prev.clone(), new_f.clone()).with_placeholders();
        assert_eq!(ctx.get_prev_lsn(42), "__PGS_PREV_LSN_42__");
        assert_eq!(ctx.get_new_lsn(42), "__PGS_NEW_LSN_42__");

        // Without placeholders — literal LSN values
        let ctx2 = DiffContext::new_standalone(prev, new_f);
        assert_eq!(ctx2.get_prev_lsn(42), "0/1234");
        assert_eq!(ctx2.get_new_lsn(42), "0/5678");
    }

    // ── next_cte_name() uniqueness ──────────────────────────────────

    #[test]
    fn test_next_cte_name_sequential() {
        let mut ctx = test_ctx();
        let n1 = ctx.next_cte_name("scan");
        let n2 = ctx.next_cte_name("scan");
        let n3 = ctx.next_cte_name("filter");
        assert_eq!(n1, "__pgt_cte_scan_1");
        assert_eq!(n2, "__pgt_cte_scan_2");
        assert_eq!(n3, "__pgt_cte_filter_3");
    }

    #[test]
    fn test_next_cte_name_all_unique() {
        let mut ctx = test_ctx();
        let mut names = std::collections::HashSet::new();
        for _ in 0..100 {
            let name = ctx.next_cte_name("x");
            assert!(names.insert(name), "Duplicate CTE name generated");
        }
    }

    #[test]
    fn test_next_cte_name_handles_unusual_and_long_aliases() {
        let mut ctx = test_ctx();
        let alias = format!("Doc.Source \"λ\"{}", "x".repeat(100));
        let first = ctx.next_cte_name(&alias);
        let second = ctx.next_cte_name(&alias);
        assert_ne!(first, second);
        for name in [first, second] {
            assert!(name.len() <= 63);
            assert!(name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
        }
    }

    #[test]
    fn test_next_cte_name_preserves_encoding_and_counter_width() {
        let mut ctx = test_ctx();
        assert_eq!(ctx.next_cte_name("safe_foo"), "__pgt_cte_safe_foo_1");
        assert_eq!(ctx.next_cte_name("é.x"), "__pgt_cte___x_2");
        for _ in 3..10 {
            ctx.next_cte_name("x");
        }
        assert_eq!(ctx.next_cte_name("safe"), "__pgt_cte_safe_10");
        assert_eq!(
            ctx.next_cte_name(&"x".repeat(100)),
            format!("__pgt_cte_{}_11", "x".repeat(50))
        );
    }

    // ── add_cte() + build_with_query() ──────────────────────────────

    #[test]
    fn test_build_with_query_no_ctes() {
        let ctx = test_ctx();
        let sql = ctx.build_with_query("final");
        assert_eq!(sql, "SELECT * FROM final");
    }

    #[test]
    fn test_build_with_query_single_cte() {
        let mut ctx = test_ctx();
        ctx.add_cte(
            "__pgt_cte_scan_1".to_string(),
            "SELECT id FROM t".to_string(),
        );
        let sql = ctx.build_with_query("__pgt_cte_scan_1");
        assert!(sql.starts_with("WITH "));
        assert!(sql.contains("__pgt_cte_scan_1 AS (\nSELECT id FROM t\n)"));
        assert!(sql.ends_with("SELECT * FROM __pgt_cte_scan_1"));
    }

    #[test]
    fn test_build_with_query_multiple_ctes() {
        let mut ctx = test_ctx();
        ctx.add_cte("cte_a".to_string(), "SELECT 1".to_string());
        ctx.add_cte("cte_b".to_string(), "SELECT * FROM cte_a".to_string());
        let sql = ctx.build_with_query("cte_b");
        assert!(sql.contains("cte_a AS ("));
        assert!(sql.contains("cte_b AS ("));
        assert!(sql.contains("),\n"));
        assert!(sql.ends_with("SELECT * FROM cte_b"));
    }

    // ── add_recursive_cte() ─────────────────────────────────────────

    #[test]
    fn test_recursive_cte_uses_with_recursive() {
        let mut ctx = test_ctx();
        ctx.add_recursive_cte(
            "rec_cte".to_string(),
            "SELECT 1 UNION ALL SELECT n+1 FROM rec_cte WHERE n < 10".to_string(),
        );
        let sql = ctx.build_with_query("rec_cte");
        assert!(
            sql.starts_with("WITH RECURSIVE"),
            "Expected WITH RECURSIVE, got: {sql}",
        );
    }

    #[test]
    fn test_mix_recursive_and_non_recursive_ctes() {
        let mut ctx = test_ctx();
        ctx.add_cte("plain".to_string(), "SELECT 1".to_string());
        ctx.add_recursive_cte(
            "rec".to_string(),
            "SELECT 1 UNION ALL SELECT n+1 FROM rec".to_string(),
        );
        let sql = ctx.build_with_query("rec");
        assert!(sql.starts_with("WITH RECURSIVE"));
        assert!(sql.contains("plain AS ("));
        assert!(sql.contains("rec AS ("));
    }

    // ── with_pgt_name() ──────────────────────────────────────────────

    #[test]
    fn test_with_pgt_name_sets_qualified_name() {
        let ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new())
            .with_pgt_name("myschema", "my_st");
        assert_eq!(
            ctx.st_qualified_name.as_deref(),
            Some("\"myschema\".\"my_st\""),
        );
    }

    #[test]
    fn test_with_pgt_name_escapes_quotes() {
        let ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new())
            .with_pgt_name("sch\"ema", "ta\"ble");
        assert_eq!(
            ctx.st_qualified_name.as_deref(),
            Some("\"sch\"\"ema\".\"ta\"\"ble\""),
        );
    }

    // ── CTE delta cache ─────────────────────────────────────────────

    #[test]
    fn test_cte_delta_cache_set_and_get() {
        let mut ctx = test_ctx();
        assert!(ctx.get_cte_delta(0).is_none());

        let result = DiffResult {
            cte_name: "cte_1".to_string(),
            columns: vec!["id".to_string()],
            schema: RelationSchema::from_names(&["id".to_string()]),
            is_deduplicated: true,
            has_key_changed: false,
        };
        ctx.set_cte_delta(0, result);
        let cached = ctx.get_cte_delta(0).unwrap();
        assert_eq!(cached.cte_name, "cte_1");
        assert!(cached.is_deduplicated);

        ctx.endpoint_join_required = true;
        assert!(ctx.get_cte_delta(0).is_none());
        let endpoint_result = DiffResult {
            cte_name: "cte_2".to_string(),
            columns: vec!["id".to_string()],
            schema: RelationSchema::from_names(&["id".to_string()]),
            is_deduplicated: false,
            has_key_changed: false,
        };
        ctx.set_cte_delta(0, endpoint_result);
        assert_eq!(ctx.get_cte_delta(0).unwrap().cte_name, "cte_2");
        ctx.endpoint_join_required = false;
        assert_eq!(ctx.get_cte_delta(0).unwrap().cte_name, "cte_1");
    }

    // ── diff_node() dispatch ────────────────────────────────────────

    #[test]
    fn test_diff_node_scan_produces_result() {
        let mut ctx = test_ctx();
        let s = scan_with_pk(1, "orders", "public", "orders", &["id", "amount"], &["id"]);
        let result = ctx.diff_node(&s).unwrap();
        assert!(result.cte_name.contains("scan"));
        assert!(result.columns.contains(&"id".to_string()));
        assert!(result.columns.contains(&"amount".to_string()));
    }

    #[test]
    fn test_decision_trace_records_declared_schema_and_snapshot_plan() {
        let mut ctx = test_ctx().with_decision_trace();
        let scan = scan_with_pk(1, "items", "public", "items", &["id"], &["id"]);
        let result = ctx.diff_node(&scan).unwrap();
        assert_eq!(result.schema.names(), result.columns);
        let trace = ctx.decision_trace().expect("decision trace");
        assert_eq!(trace.events.len(), 1);
        assert_eq!(trace.events[0].operator, "Scan");
        assert_eq!(
            trace.events[0].snapshot_plan.as_deref(),
            Some("exact_combined")
        );
        assert_eq!(trace.events[0].output_schema[0].name, "id");
    }

    #[test]
    fn test_diff_node_filter_dispatches() {
        let mut ctx = test_ctx();
        let s = scan_with_pk(1, "t", "public", "t", &["id", "val"], &["id"]);
        let pred = binop(">", colref("val"), lit("10"));
        let f = filter(pred, s);
        let result = ctx.diff_node(&f).unwrap();
        // P2-7: predicate is pushed into the scan CTE, so the result
        // comes from the scan operator rather than a separate filter CTE.
        assert!(
            result.cte_name.contains("scan") || result.cte_name.contains("filter"),
            "expected scan (pushdown) or filter CTE, got: {}",
            result.cte_name,
        );
    }

    #[test]
    fn test_diff_node_recursive_self_ref_errors() {
        let mut ctx = test_ctx();
        let self_ref = OpTree::RecursiveSelfRef {
            cte_name: "rec".to_string(),
            alias: "rec".to_string(),
            columns: vec!["x".to_string()],
        };
        let err = ctx.diff_node(&self_ref).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("RecursiveSelfRef"),
            "Error should mention RecursiveSelfRef: {msg}",
        );
    }

    #[test]
    fn test_diff_depth_restored_after_limit_error() {
        let mut ctx = test_ctx();
        ctx.optimization.max_diff_depth = 0;
        let scan = scan(1, "t", "public", "t", &["id"]);

        assert!(matches!(
            ctx.diff_node(&scan),
            Err(PgTrickleError::DiffDepthExceeded(0))
        ));
        assert_eq!(ctx.optimization.diff_depth, 0);
    }

    // ── differentiate() end-to-end ──────────────────────────────────

    #[test]
    fn test_differentiate_simple_scan() {
        let mut ctx = test_ctx();
        let s = scan_with_pk(1, "items", "public", "items", &["id", "name"], &["id"]);
        let sql = ctx.differentiate(&s).unwrap();
        assert!(sql.contains("WITH"), "Expected WITH clause: {sql}");
        assert!(
            sql.contains("SELECT * FROM"),
            "Expected SELECT * FROM: {sql}"
        );
    }

    #[test]
    fn test_differentiate_filter_over_scan() {
        let mut ctx = test_ctx();
        let s = scan_with_pk(1, "t", "public", "t", &["id", "status"], &["id"]);
        let pred = binop("=", colref("status"), lit("'active'"));
        let f = filter(pred, s);
        let sql = ctx.differentiate(&f).unwrap();
        assert!(sql.contains("WITH"));
        assert!(
            sql.contains("status") && sql.contains("active"),
            "Filter predicate should appear: {sql}",
        );
    }

    #[test]
    fn test_differentiate_project_over_scan() {
        let mut ctx = test_ctx();
        let s = scan_with_pk(1, "t", "public", "t", &["id", "x", "y"], &["id"]);
        let p = project(
            vec![colref("id"), binop("+", colref("x"), colref("y"))],
            vec!["id", "total"],
            s,
        );
        let sql = ctx.differentiate(&p).unwrap();
        assert!(sql.contains("WITH"));
        assert!(sql.contains("SELECT * FROM"));
    }

    // ── with_defining_query() ───────────────────────────────────────

    #[test]
    fn test_with_defining_query_stores_text() {
        let ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new())
            .with_defining_query("SELECT 1 FROM t");
        assert_eq!(ctx.defining_query.as_deref(), Some("SELECT 1 FROM t"));
    }

    // ── with_cte_registry() ─────────────────────────────────────────

    #[test]
    fn test_with_cte_registry() {
        let reg = CteRegistry::default();
        let ctx =
            DiffContext::new_standalone(Frontier::new(), Frontier::new()).with_cte_registry(reg);
        assert!(ctx.cte_registry().get(0).is_none());
    }

    // ── get_or_register_snapshot_cte() ──────────────────────────────

    #[test]
    fn test_snapshot_cte_cache_returns_same_name_on_second_call() {
        let mut ctx = test_ctx();
        let op = scan(100, "t1", "public", "t1", &["a", "b"]);

        let name1 = ctx.get_or_register_snapshot_cte(&op);
        let name2 = ctx.get_or_register_snapshot_cte(&op);
        assert_eq!(name1, name2, "same op should reuse the cached CTE name");
    }

    #[test]
    fn test_snapshot_cte_cache_different_ops_get_different_names() {
        let mut ctx = test_ctx();
        let op1 = scan(100, "t1", "public", "t1", &["a"]);
        let op2 = scan(200, "t2", "public", "t2", &["b"]);

        let name1 = ctx.get_or_register_snapshot_cte(&op1);
        let name2 = ctx.get_or_register_snapshot_cte(&op2);
        assert_ne!(name1, name2, "different ops should get distinct CTE names");
    }

    #[test]
    fn test_snapshot_cte_is_registered_not_materialized() {
        let mut ctx = test_ctx();
        let op = scan(100, "t1", "public", "t1", &["a"]);

        let name = ctx.get_or_register_snapshot_cte(&op);
        // The CTE should appear in the context's CTE list
        assert!(
            ctx.optimization.ctes.iter().any(|(n, _, _, _)| n == &name),
            "CTE should be registered in context"
        );
        // And should be marked NOT MATERIALIZED
        assert!(
            ctx.optimization.not_materialized_ctes.contains(&name),
            "snapshot CTE should be NOT MATERIALIZED"
        );
    }

    // ── A41-1: snapshot_cache_key structural fingerprint ─────────────

    /// T-A41-1a: Two subtrees with IDENTICAL leaf aliases but DIFFERENT join
    /// conditions must produce DISTINCT cache keys.
    #[test]
    fn test_snapshot_cache_key_different_join_condition_distinct_keys() {
        use crate::dvm::parser::Expr;

        // t1 ⋈ t2 on t1.id = t2.id
        let join1 = inner_join(
            Expr::Raw("t1.id = t2.id".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );
        // t1 ⋈ t2 on t1.name = t2.name  (different predicate!)
        let join2 = inner_join(
            Expr::Raw("t1.name = t2.name".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );

        let key1 = snapshot_cache_key(&join1);
        let key2 = snapshot_cache_key(&join2);
        assert_ne!(
            key1.0, key2.0,
            "joins with different predicates must produce distinct cache keys"
        );
    }

    /// T-A41-1b: Two subtrees with IDENTICAL leaf aliases but DIFFERENT join
    /// type (INNER vs LEFT) must produce DISTINCT cache keys.
    #[test]
    fn test_snapshot_cache_key_different_join_type_distinct_keys() {
        use crate::dvm::parser::Expr;
        use crate::dvm::parser::OpTree;

        let cond = Expr::Raw("t1.id = t2.id".to_string());
        let inner = inner_join(
            cond.clone(),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );
        let left = OpTree::LeftJoin {
            condition: cond,
            left: Box::new(scan(100, "t1", "public", "t1", &["id"])),
            right: Box::new(scan(200, "t2", "public", "t2", &["id"])),
        };

        let key_inner = snapshot_cache_key(&inner);
        let key_left = snapshot_cache_key(&left);
        assert_ne!(
            key_inner.0, key_left.0,
            "INNER and LEFT joins must produce distinct cache keys"
        );
    }

    /// T-A41-1c: Two structurally IDENTICAL subtrees must produce EQUAL cache keys.
    #[test]
    fn test_snapshot_cache_key_identical_subtrees_equal_keys() {
        use crate::dvm::parser::Expr;

        let join1 = inner_join(
            Expr::Raw("t1.id = t2.id".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );
        let join2 = inner_join(
            Expr::Raw("t1.id = t2.id".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );

        let key1 = snapshot_cache_key(&join1);
        let key2 = snapshot_cache_key(&join2);
        assert_eq!(
            key1.0, key2.0,
            "identical subtrees must produce equal cache keys"
        );
    }

    /// T-A41-1d: (t1 ⋈ t2) and (t1 ⋈ t2) ⋈ t3 share the same leaf aliases
    /// but must produce DISTINCT cache keys because their shapes differ.
    #[test]
    fn test_snapshot_cache_key_different_depth_distinct_keys() {
        use crate::dvm::parser::Expr;

        let t1_t2 = inner_join(
            Expr::Raw("t1.id = t2.id".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );
        let t1_t2_t3 = inner_join(
            Expr::Raw("t2.id = t3.id".to_string()),
            t1_t2.clone(),
            scan(300, "t3", "public", "t3", &["id"]),
        );

        let key_2 = snapshot_cache_key(&t1_t2);
        let key_3 = snapshot_cache_key(&t1_t2_t3);
        assert_ne!(
            key_2.0, key_3.0,
            "2-table and 3-table joins must produce distinct cache keys"
        );
    }

    /// T-A41-1e: Two scans with different OIDs but same alias must produce
    /// DISTINCT cache keys (would have collided with the old alias-based key).
    #[test]
    fn test_snapshot_cache_key_same_alias_different_oid_distinct_keys() {
        // Both have alias "t" but OID 100 vs OID 200 — structurally different.
        let s1 = scan(100, "t", "public", "t", &["id"]);
        let s2 = scan(200, "t", "public", "t", &["id"]);

        let key1 = snapshot_cache_key(&s1);
        let key2 = snapshot_cache_key(&s2);
        assert_ne!(
            key1.0, key2.0,
            "scans with different OIDs but same alias must produce distinct cache keys"
        );
    }

    /// T-A41-1f: get_or_register_snapshot_cte() must return DISTINCT CTE names
    /// for structurally different subtrees that share the same leaf aliases.
    #[test]
    fn test_get_or_register_snapshot_cte_structurally_distinct_ops() {
        use crate::dvm::parser::Expr;

        let mut ctx = test_ctx();

        let join1 = inner_join(
            Expr::Raw("t1.id = t2.id".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );
        let join2 = inner_join(
            Expr::Raw("t1.name = t2.name".to_string()),
            scan(100, "t1", "public", "t1", &["id"]),
            scan(200, "t2", "public", "t2", &["id"]),
        );

        let name1 = ctx.get_or_register_snapshot_cte(&join1);
        let name2 = ctx.get_or_register_snapshot_cte(&join2);
        assert_ne!(
            name1, name2,
            "structurally different subtrees must get distinct snapshot CTE names"
        );
    }
}

// ── TEST-5: Differential idempotence proptest ────────────────────────────────

/// Property tests for differential pure-logic helpers.
///
/// These tests verify algebraic invariants of the quoting and column-list
/// helpers used throughout the DVM SQL generation pipeline.
#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(1000))]

        /// quote_ident idempotence: applying quote_ident twice to an already-
        /// quoted identifier does NOT produce the original — the outer layer adds
        /// a second pair of quotes.  What IS idempotent is that a round-trip
        /// through unquoting and re-quoting returns the original identifier.
        ///
        /// Invariant: `quote_ident(s)` always starts and ends with `"`.
        #[test]
        fn prop_quote_ident_always_double_quoted(
            name in "[a-zA-Z_][a-zA-Z0-9_]{0,30}",
        ) {
            let q = quote_ident(&name);
            prop_assert!(q.starts_with('"'), "must start with double-quote: {q}");
            prop_assert!(q.ends_with('"'), "must end with double-quote: {q}");
        }

        /// quote_ident must escape any embedded double-quotes by doubling them.
        ///
        /// Invariant: `quote_ident(name_with_quote)` contains `""` for every `"` in input.
        #[test]
        fn prop_quote_ident_doubles_embedded_quotes(
            prefix in "[a-z]{1,10}",
            suffix in "[a-z]{1,10}",
        ) {
            let name = format!("{prefix}\"{suffix}");
            let q = quote_ident(&name);
            // The escaped form must appear inside the outer quotes
            prop_assert!(
                q.contains("\"\""),
                "embedded quote must be doubled: input={name:?}, output={q:?}"
            );
        }

        /// col_list round-trip: the number of comma separators equals cols.len() - 1.
        #[test]
        fn prop_col_list_comma_count(
            cols in proptest::collection::vec("[a-z]{1,15}", 1..=10usize),
        ) {
            let list = col_list(&cols);
            let comma_count = list.matches(", ").count();
            let expected = cols.len().saturating_sub(1);
            prop_assert_eq!(comma_count, expected);
        }

        /// prefixed_col_list: each quoted column name appears in the output.
        #[test]
        fn prop_prefixed_col_list_contains_all_columns(
            prefix in "[a-z]{1,8}",
            cols in proptest::collection::vec("[a-z]{1,15}", 1..=8usize),
        ) {
            let list = prefixed_col_list(&prefix, &cols);
            for col in &cols {
                let quoted = quote_ident(col);
                prop_assert!(
                    list.contains(&quoted),
                    "col {quoted:?} not found in prefixed list: {list:?}"
                );
            }
        }
    }
}

/// Public test helpers for property tests and integration tests.
///
/// These expose internal aggregate merge/delta functions so external
/// tests can verify invariants without needing a PostgreSQL backend.
pub mod test_helpers {
    use crate::dvm::operators::aggregate::{agg_delta_exprs, agg_merge_expr};
    use crate::dvm::parser::AggExpr;

    /// Wrapper around `agg_merge_expr` for external property tests.
    pub fn agg_merge_expr_for_test(agg: &AggExpr, has_rescan: bool) -> String {
        agg_merge_expr(agg, has_rescan)
    }

    /// Wrapper around `agg_delta_exprs` for external property tests.
    pub fn agg_delta_exprs_for_test(agg: &AggExpr, child_cols: &[String]) -> (String, String) {
        agg_delta_exprs(agg, child_cols)
    }
}

#[cfg(test)]
mod bounded_source_tests {
    use super::{DiffContext, contains_bounded_source_ref, rewrite_bounded_source_reads};
    use crate::dvm::operators::test_helpers::*;
    use crate::version::Frontier;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn rewrites_generated_live_reads_without_touching_literals_or_comments() {
        let sql = "WITH t AS (SELECT * FROM \"public\".\"a\" a \
                   JOIN \"public\".\"b\" b ON a.id = b.id) \
                   SELECT 'FROM \"public\".\"a\"' AS literal FROM t \
                   -- JOIN \"public\".\"a\"\n";
        let (replaced, did_replace) =
            rewrite_bounded_source_reads(sql, "\"public\".\"a\"", "pg_temp.\"__pgt_bound_4_7\"");
        assert!(did_replace);
        assert!(replaced.contains("FROM pg_temp.\"__pgt_bound_4_7\" a"));
        assert!(replaced.contains("JOIN \"public\".\"b\" b"));
        assert!(replaced.contains("'FROM \"public\".\"a\"'"));
        assert!(replaced.contains("-- JOIN \"public\".\"a\""));
    }

    #[test]
    fn does_not_replace_partial_names_or_quoted_expressions() {
        let sql = "SELECT * FROM \"public\".\"a_more\" x \
                   JOIN \"public\".\"a\" a ON true \
                   WHERE a.txt = $$FROM \"public\".\"a\"$$";
        let (replaced, did_replace) =
            rewrite_bounded_source_reads(sql, "\"public\".\"a\"", "pg_temp.\"bounded\"");
        assert!(did_replace);
        assert!(replaced.contains("FROM \"public\".\"a_more\" x"));
        assert!(replaced.contains("JOIN pg_temp.\"bounded\" a"));
        assert!(replaced.contains("$$FROM \"public\".\"a\"$$"));
    }

    #[test]
    fn rewrite_reports_false_when_source_not_referenced() {
        let sql = "SELECT * FROM pg_temp.\"__pgt_cdc_4_7\"";
        let (rewritten, did_replace) =
            rewrite_bounded_source_reads(sql, "\"public\".\"a\"", "pg_temp.\"__pgt_bound_4_7\"");
        assert!(!did_replace);
        assert_eq!(rewritten, sql);
    }

    #[test]
    fn contains_bounded_source_ref_avoids_oid_prefix_collisions() {
        let sql = "SELECT * FROM pg_temp.\"__pgt_bound_4_70\" AS src";
        assert!(!contains_bounded_source_ref(sql, "__pgt_bound_4_7"));
        assert!(!contains_bounded_source_ref(
            sql,
            "pg_temp.\"__pgt_bound_4_7\""
        ));
        assert!(contains_bounded_source_ref(sql, "__pgt_bound_4_70"));
        assert!(contains_bounded_source_ref(
            sql,
            "pg_temp.\"__pgt_bound_4_70\""
        ));
    }

    #[test]
    fn required_bounded_sources_empty_for_delta_only_scan_and_integer_sum() {
        let mut ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new())
            .with_pgt_name("public", "st");
        ctx.set_source_bound_tables(HashMap::from([(
            10,
            "pg_temp.\"__pgt_bound_1_10\"".to_string(),
        )]));
        let mut child = scan(10, "t", "public", "t", &["g", "v"]);
        if let crate::dvm::parser::OpTree::Scan { columns, .. } = &mut child {
            columns[0].type_oid = 23;
            columns[1].type_oid = 23;
        }
        let tree = aggregate(
            vec![colref("g")],
            vec![sum_col("v", "total"), count_star("cnt")],
            child,
        );
        let sql = ctx.differentiate(&tree).unwrap();
        assert!(
            ctx.required_bounded_sources(&sql).is_empty(),
            "integer SUM/COUNT should not require bounded source: {sql}"
        );
    }

    #[test]
    fn required_bounded_sources_tracks_min_max_rescan_source() {
        let mut ctx = DiffContext::new_standalone(Frontier::new(), Frontier::new())
            .with_pgt_name("public", "st");
        ctx.set_source_bound_tables(HashMap::from([(
            10,
            "pg_temp.\"__pgt_bound_1_10\"".to_string(),
        )]));
        let child = scan(10, "t", "public", "t", &["g", "v"]);
        let tree = aggregate(vec![colref("g")], vec![max_col("v", "mx")], child);
        let sql = ctx.differentiate(&tree).unwrap();
        assert_eq!(ctx.required_bounded_sources(&sql), HashSet::from([10]));
    }

    #[test]
    fn positional_cte_input_unique_vs_duplicate_columns() {
        let mut ctx = test_ctx();
        let unique = ctx.positional_cte_input(
            "__pgt_cte_a",
            &["a".into(), "b".into(), "c".into()],
            "__pgt_in",
        );
        assert!(!unique.has_duplicates);
        assert_eq!(unique.from_sql, "__pgt_cte_a");
        assert_eq!(unique.col_refs, vec!["\"a\"", "\"b\"", "\"c\""]);

        let dup = ctx.positional_cte_input(
            "__pgt_cte_b",
            &["a".into(), "b".into(), "b".into(), "__pgt_pos_1".into()],
            "__pgt_in",
        );
        assert!(dup.has_duplicates);
        assert_eq!(
            dup.column_names,
            vec!["a", "__pgt_pos_1_1", "__pgt_pos_2", "__pgt_pos_1"]
        );
        assert_eq!(
            dup.from_sql,
            "__pgt_cte_b AS __pgt_in(\"__pgt_row_id\", \"__pgt_action\", \"a\", \"__pgt_pos_1_1\", \"__pgt_pos_2\", \"__pgt_pos_1\")"
        );

        ctx.mark_cte_key_changed_before_columns("__pgt_cte_subq");
        let with_key_changed = ctx.positional_cte_input(
            "__pgt_cte_subq",
            &["a".into(), "b".into(), "b".into()],
            "__pgt_in",
        );
        assert_eq!(
            with_key_changed.from_sql,
            "__pgt_cte_subq AS __pgt_in(\"__pgt_row_id\", \"__pgt_action\", \"__pgt_key_changed\", \"a\", \"__pgt_pos_1\", \"__pgt_pos_2\")"
        );
    }
}
