//! Differential View Maintenance (DVM) engine.
//!
//! This module implements query differentiation — transforming a defining
//! query Q into a delta query ΔQ that computes only the changes over a
//! given interval.
//!
//! # Theoretical Basis
//!
//! The differential computation framework in this module is derived from:
//!
//! - **DBSP**: Budiu, M. et al. (2023). "DBSP: Automatic Incremental View
//!   Maintenance for Rich Query Languages." PVLDB, 16(7), 1601–1614.
//!   <https://arxiv.org/abs/2203.16684>
//!   The `Z-set` abstraction (rows with +1/−1 multiplicity) directly maps to
//!   the `__pgt_action` column produced by the delta operators.
//!
//! - **Gupta & Mumick (1995)**: "Maintenance of Materialized Views: Problems,
//!   Techniques, and Applications." IEEE Data Engineering Bulletin, 18(2).
//!   The per-operator differentiation rules in `operators/` follow the
//!   derivation given in section 3 of this survey.
//!
//! - **Koch, C. et al. (2014)**: "DBToaster: Higher-order Delta Processing
//!   for Dynamic, Frequently Fresh Views." VLDB Journal, 23(2), 253–278.
//!   Recursive delta compilation strategy inspiration.
//!
//! - **PostgreSQL `REFRESH MATERIALIZED VIEW CONCURRENTLY`** (since PostgreSQL
//!   9.4, December 2014, commit `96ef3b8`): the snapshot-diff strategy used
//!   for recomputation-diff refreshes mirrors the algorithm in
//!   `src/backend/commands/matview.c`.
//!
//! # Submodules
//! - `parser` — Parse defining query into an operator tree
//! - `diff` — Query differentiation framework
//! - `row_id` — Row ID generation strategies
//! - `operators` — Per-operator differentiation rules
//!
//! # Usage
//! ```ignore
//! use crate::dvm::generate_delta_query;
//!
//! let result = generate_delta_query(
//!     &defining_query,
//!     &prev_frontier,
//!     &new_frontier,
//!     "myschema",
//!     "my_st",
//! )?;
//! let delta_sql = result.delta_sql;
//! let columns = result.output_columns;
//! let oids = result.source_oids;
//! ```

pub(crate) mod centroid_numerics;
pub mod diff;
pub mod operators;
pub mod parser;
pub mod planner;
pub mod retention;
pub mod row_id;
pub mod row_id_v2;
pub mod schema;
pub mod snapshot;

pub use diff::DiffContext;
pub use parser::{
    CteRegistry, IncrementalAdmission, ParseResult, TopKInfo, ValidationIssue, check_ivm_support,
    check_ivm_support_with_registry, check_monotonicity, check_monotonicity_with_registry,
    classify_agg_strategy, detect_topk_pattern, has_order_by_without_limit, incremental_admission,
    parse_defining_query, parse_defining_query_full, query_has_cte, query_has_recursive_cte,
    reject_limit_offset, reject_materialized_views, reject_unsupported_constructs,
    resolve_incremental_mode, rewrite_correlated_scalar_in_select, rewrite_demorgan_sublinks,
    rewrite_distinct_on, rewrite_grouping_sets, rewrite_nested_window_exprs, rewrite_rows_from,
    rewrite_scalar_subquery_in_where, rewrite_sublinks_in_or, rewrite_views_inline,
    tree_worst_volatility_with_registry, validate_immediate_mode_support,
    warn_limit_without_order_in_subqueries,
};

use crate::error::PgTrickleError;
use crate::version::Frontier;

/// Resolve pgvector's own strict binary-send functions for intermediate payloads.
#[cfg(any(not(test), feature = "pg_test"))]
pub(crate) fn pgvector_binary_senders()
-> Result<std::collections::HashMap<u32, String>, PgTrickleError> {
    use pgrx::prelude::*;
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT t.oid::bigint, n.nspname::text, p.proname::text \
             FROM pg_catalog.pg_type t \
             JOIN pg_catalog.pg_depend td ON td.classid = 'pg_catalog.pg_type'::regclass AND td.objid = t.oid AND td.deptype = 'e' \
             JOIN pg_catalog.pg_extension e ON e.oid = td.refobjid AND e.extname = 'vector' \
             JOIN pg_catalog.pg_proc p ON p.oid = t.typsend AND p.proisstrict AND p.prorettype = 'pg_catalog.bytea'::regtype \
             JOIN pg_catalog.pg_depend pd ON pd.classid = 'pg_catalog.pg_proc'::regclass AND pd.objid = p.oid AND pd.refobjid = e.oid AND pd.deptype = 'e' \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE t.typname IN ('vector', 'halfvec', 'sparsevec')",
            None, &[],
        )?;
        let mut senders = std::collections::HashMap::new();
        for row in rows {
            if let (Some(oid), Some(schema), Some(name)) = (row.get::<i64>(1)?, row.get::<String>(2)?, row.get::<String>(3)?)
                && let Ok(oid) = u32::try_from(oid) {
                senders.insert(oid, crate::sql_builder::qualified(&schema, &name));
            }
        }
        Ok::<_, pgrx::spi::Error>(senders)
    }).map_err(|error| PgTrickleError::SpiError(error.to_string()))
}

#[cfg(all(test, not(feature = "pg_test")))]
pub(crate) fn pgvector_binary_senders()
-> Result<std::collections::HashMap<u32, String>, PgTrickleError> {
    Ok(std::collections::HashMap::new())
}

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

// ── Delta template cache ─────────────────────────────────────────────

/// Cached delta query template: stores the SQL with LSN placeholder tokens
/// and the metadata (output columns, source OIDs) that remain stable across
/// refreshes for the same defining query.
#[derive(Clone)]
struct CachedDeltaTemplate {
    /// Hash of the defining query string — used to detect changes.
    defining_query_hash: u64,
    /// Source-statistics epoch that selected this physical template.
    statistics_epoch: String,
    /// Private SQL template format version used to build this template.
    planning_version: u16,
    /// Delta SQL with `__PGS_PREV_LSN_{oid}__` / `__PGS_NEW_LSN_{oid}__`
    /// placeholder tokens instead of literal LSN values.
    delta_sql_template: String,
    /// User-facing output column names (excludes __pgt_row_id / __pgt_action).
    output_columns: Vec<String>,
    /// Deduplicated source table OIDs.
    source_oids: Vec<u32>,
    /// Source OIDs whose bounded historical relation is referenced by the template.
    required_bounded_sources: HashSet<u32>,
    /// Whether the delta output is already deduplicated per __pgt_row_id.
    is_deduplicated: bool,
    /// A-2: Whether the delta includes `__pgt_key_changed` boolean column.
    has_key_changed: bool,
    /// B-1: Whether all aggregates are algebraically invertible.
    is_all_algebraic: bool,
    /// QW-5 (v0.81.0): Insertion-order counter for LRU eviction.
    last_used: u64,
}

#[derive(Clone)]
struct CachedPlaceholderResolver {
    ac: aho_corasick::AhoCorasick,
    st_source_pgt_ids: Vec<i64>,
    /// P-4 (v0.78.0): The exact key string used to build this entry
    /// (`template|oid1|oid2|...`).  Stored to detect hash collisions: if the
    /// current key string hashes to the same `u64` but is textually different,
    /// we rebuild the entry rather than returning a stale automaton.
    canonical_key_src: String,
    /// QW-5 (v0.81.0): Insertion-order counter for LRU eviction.
    last_used: u64,
}

thread_local! {
    /// Per-session cache of delta SQL templates, keyed by `pgt_id`.
    ///
    /// The template is invalidated when the defining query hash changes
    /// (e.g. after `ALTER STREAM TABLE`). Stale entries for dropped STs
    /// are harmless — they'll be evicted on the next cache miss.
    ///
    /// Cross-session invalidation (G8.1): flushed when the shared
    /// `CACHE_GENERATION` counter advances.
    static DELTA_TEMPLATE_CACHE: RefCell<HashMap<i64, CachedDeltaTemplate>> =
        RefCell::new(HashMap::new());

    /// Local snapshot of the shared `CACHE_GENERATION` counter.
    /// When the shared value advances past this, the entire cache is flushed.
    static LOCAL_DELTA_CACHE_GEN: Cell<u64> = const { Cell::new(0) };

    /// PERF-005 (v0.73.0): Cache compiled placeholder resolver automata for
    /// `resolve_delta_template()`.
    static PLACEHOLDER_RESOLVER_CACHE: RefCell<HashMap<u64, CachedPlaceholderResolver>> =
        RefCell::new(HashMap::new());

    /// QW-5 (v0.81.0): Monotone insertion counter for LRU eviction of
    /// DELTA_TEMPLATE_CACHE and PLACEHOLDER_RESOLVER_CACHE.
    static L1_CACHE_CLOCK: Cell<u64> = const { Cell::new(0) };
}

/// Hash a string using the default hasher (for cache invalidation).
fn hash_string(s: &str) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    s.hash(&mut hasher);
    hasher.finish()
}

// ── QW-5: L0/L1 cache LRU helpers ────────────────────────────────────────

/// Advance the L1 cache clock and return the new tick value.
fn l1_next_clock() -> u64 {
    L1_CACHE_CLOCK.with(|c| {
        let v = c.get().wrapping_add(1);
        c.set(v);
        v
    })
}

/// Insert a delta template into DELTA_TEMPLATE_CACHE, evicting the
/// least-recently-used entry when the cache is at capacity (QW-5).
fn l1_insert_delta_template(pgt_id: i64, mut entry: CachedDeltaTemplate) {
    let clock = l1_next_clock();
    entry.last_used = clock;
    DELTA_TEMPLATE_CACHE.with(|cache| {
        #[cfg(not(test))]
        let max = crate::config::pg_trickle_l1_cache_max_entries();
        #[cfg(test)]
        let max = 256_i32;
        let mut map = cache.borrow_mut();
        if max > 0
            && map.len() >= max as usize
            && let Some(oldest_key) = map.iter().min_by_key(|(_, v)| v.last_used).map(|(k, _)| *k)
        {
            map.remove(&oldest_key);
        }
        map.insert(pgt_id, entry);
    });
}

/// Insert a placeholder resolver into PLACEHOLDER_RESOLVER_CACHE, evicting
/// the least-recently-used entry when the cache is at capacity (QW-5).
fn l1_insert_placeholder_resolver(key: u64, mut entry: CachedPlaceholderResolver) {
    let clock = l1_next_clock();
    entry.last_used = clock;
    PLACEHOLDER_RESOLVER_CACHE.with(|cache| {
        #[cfg(not(test))]
        let max = crate::config::pg_trickle_l1_cache_max_entries();
        #[cfg(test)]
        let max = 256_i32;
        let mut map = cache.borrow_mut();
        if max > 0
            && map.len() >= max as usize
            && let Some(oldest_key) = map.iter().min_by_key(|(_, v)| v.last_used).map(|(k, _)| *k)
        {
            map.remove(&oldest_key);
        }
        map.insert(key, entry);
    });
}

/// A41-2: Check that no `__PGS_[A-Z0-9_]+__` or `__PGT_[A-Z0-9_]+__`
/// placeholder tokens remain in a resolved SQL string.
///
/// Returns `Ok(())` when the SQL is clean.  Returns
/// `Err(PgTrickleError::UnresolvedPlaceholder { token, context })` with
/// the first unresolved token found and the caller-supplied `context`
/// string (usually the stream table name or function name).
///
/// Both `__PGS_` (LSN placeholder) and `__PGT_` (pgt-internal) families
/// are checked in a single pass.
pub(crate) fn check_no_remaining_placeholders(
    sql: &str,
    context: &str,
) -> Result<(), PgTrickleError> {
    check_no_remaining_placeholders_for(sql, context, &["__PGS_", "__PGT_"])
}

/// Like [`check_no_remaining_placeholders`] but only checks the specified
/// placeholder prefix families.  Use this when a resolution step is only
/// responsible for a subset of placeholder families (e.g. `resolve_lsn_placeholders`
/// only resolves `__PGS_*__` tokens; `__PGT_*__` tokens are resolved later).
pub(crate) fn check_no_remaining_placeholders_for(
    sql: &str,
    context: &str,
    prefixes: &[&str],
) -> Result<(), PgTrickleError> {
    // Fast path: none of the prefixes are present.
    if prefixes.iter().all(|p| !sql.contains(p)) {
        return Ok(());
    }

    // Extract the first unresolved token.
    for prefix in prefixes {
        let mut pos = 0;
        while let Some(start) = sql[pos..].find(prefix) {
            let token_start = pos + start;
            // Tokens end with `__`.  Skip the opening `__` from the prefix.
            let after_prefix = token_start + prefix.len();
            if let Some(end_offset) = sql[after_prefix..].find("__") {
                let token = &sql[token_start..after_prefix + end_offset + 2];
                // Validate that the token contains only uppercase letters, digits,
                // and underscores (i.e. it is an actual placeholder, not an SQL
                // identifier that happens to start with `__PGS`/`__PGT`).
                let inner = &sql[after_prefix..after_prefix + end_offset];
                if inner
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
                {
                    return Err(PgTrickleError::UnresolvedPlaceholder {
                        token: token.to_string(),
                        context: context.to_string(),
                    });
                }
                pos = after_prefix + end_offset + 2;
            } else {
                break;
            }
        }
    }
    Ok(())
}

/// Resolve a delta SQL template by substituting LSN placeholder tokens
/// with actual frontier values.
///
/// Returns `Err(PgTrickleError::UnresolvedPlaceholder)` if any
/// `__PGS_[A-Z0-9_]+__` or `__PGT_[A-Z0-9_]+__` token remains after
/// all substitution passes (A41-2).
///
/// P-1: Uses a single-pass `aho_corasick::AhoCorasick` multi-pattern
/// replacer to resolve all `__PGS_PREV_LSN_{oid}__` /
/// `__PGS_NEW_LSN_{oid}__` tokens in O(template_length) regardless of
/// how many source OIDs are present.  The previous implementation called
/// `.replace()` twice per OID — O(k × template_length) for k source tables.
fn resolve_delta_template(
    template: &str,
    source_oids: &[u32],
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
) -> Result<String, PgTrickleError> {
    // Fast path: no OIDs to resolve (e.g. constant-select or IMMEDIATE mode
    // queries that have already had their tokens stripped).
    if source_oids.is_empty() && !template.contains("__PGS_PREV_LSN_pgt_") {
        let sql = template.to_string();
        check_no_remaining_placeholders(&sql, "resolve_delta_template")?;
        return Ok(sql);
    }

    let mut resolver_key_src = template.to_string();
    for oid in source_oids {
        resolver_key_src.push('|');
        resolver_key_src.push_str(&oid.to_string());
    }
    let resolver_key = hash_string(&resolver_key_src);

    let resolver = PLACEHOLDER_RESOLVER_CACHE.with(|cache| {
        // P-4 (v0.78.0): Verify canonical key to guard against hash collisions.
        if let Some(existing) = cache.borrow().get(&resolver_key) {
            if existing.canonical_key_src == resolver_key_src {
                return Ok::<CachedPlaceholderResolver, PgTrickleError>(existing.clone());
            }
            // Hash collision detected — evict stale entry and rebuild.
            pgrx::warning!(
                "[pg_trickle] P-4: placeholder resolver cache hash collision for key {resolver_key}; \
                 rebuilding entry"
            );
            cache.borrow_mut().remove(&resolver_key);
        }

        let mut patterns: Vec<String> = Vec::with_capacity(source_oids.len() * 2);
        for &oid in source_oids {
            patterns.push(format!("__PGS_PREV_LSN_{oid}__"));
            patterns.push(format!("__PGS_NEW_LSN_{oid}__"));
        }

        // ST-ST-4: Resolve pgt_-prefixed placeholders for ST source frontiers.
        let pgt_prefix = "__PGS_PREV_LSN_pgt_";
        let mut pgt_ids: Vec<i64> = Vec::new();
        if template.contains(pgt_prefix) {
            let mut search_from = 0usize;
            while let Some(pos) = template[search_from..].find(pgt_prefix) {
                let start = search_from + pos + pgt_prefix.len();
                let end = template[start..]
                    .find("__")
                    .map(|p| start + p)
                    .unwrap_or(template.len());
                if let Ok(id) = template[start..end].parse::<i64>()
                    && !pgt_ids.contains(&id)
                {
                    pgt_ids.push(id);
                }
                search_from = end;
            }
        }

        for pgt_id in &pgt_ids {
            patterns.push(format!("__PGS_PREV_LSN_pgt_{pgt_id}__"));
            patterns.push(format!("__PGS_NEW_LSN_pgt_{pgt_id}__"));
        }

        let ac = aho_corasick::AhoCorasick::new(&patterns)
            .map_err(|e| PgTrickleError::InternalError(format!("placeholder resolver: {e}")))?;

        let built = CachedPlaceholderResolver {
            ac,
            st_source_pgt_ids: pgt_ids,
            canonical_key_src: resolver_key_src.clone(),
            last_used: 0, // set by l1_insert_placeholder_resolver
        };
        l1_insert_placeholder_resolver(resolver_key, built.clone());
        Ok(built)
    })?;

    let mut replacements: Vec<String> =
        Vec::with_capacity(source_oids.len() * 2 + resolver.st_source_pgt_ids.len() * 2);
    for &oid in source_oids {
        replacements.push(prev_frontier.get_lsn(oid));
        replacements.push(new_frontier.get_lsn(oid));
    }

    for pgt_id in &resolver.st_source_pgt_ids {
        let key = format!("pgt_{pgt_id}");
        let prev_lsn = prev_frontier
            .sources
            .get(&key)
            .map(|sv| sv.lsn.clone())
            .unwrap_or_else(|| "0/0".to_string());
        let new_lsn = new_frontier
            .sources
            .get(&key)
            .map(|sv| sv.lsn.clone())
            .unwrap_or_else(|| "0/0".to_string());
        replacements.push(prev_lsn);
        replacements.push(new_lsn);
    }

    // Single-pass replacement via cached Aho-Corasick automaton.
    let sql = if replacements.is_empty() {
        template.to_string()
    } else {
        resolver.ac.replace_all(template, replacements.as_slice())
    };

    // A41-2: Assert no placeholders remain.
    check_no_remaining_placeholders(&sql, "resolve_delta_template")?;

    Ok(sql)
}

/// Invalidate cached delta templates for a given ST (e.g. after DDL).
pub fn invalidate_delta_cache(pgt_id: i64) {
    DELTA_TEMPLATE_CACHE.with(|cache| {
        cache.borrow_mut().remove(&pgt_id);
    });
    PLACEHOLDER_RESOLVER_CACHE.with(|cache| {
        cache.borrow_mut().clear();
    });
}

/// CACHE-3: Flush all entries from the thread-local delta template cache.
///
/// Called by `refresh::flush_local_template_cache()` as part of the
/// full `pgtrickle.clear_caches()` operation.
pub fn flush_all_delta_caches() {
    DELTA_TEMPLATE_CACHE.with(|cache| cache.borrow_mut().clear());
    PLACEHOLDER_RESOLVER_CACHE.with(|cache| cache.borrow_mut().clear());
}

/// UX-1 / CACHE-OBS: Return the current number of entries in the L1
/// (thread-local) delta template cache for this backend connection.
pub fn delta_cache_size() -> usize {
    DELTA_TEMPLATE_CACHE.with(|cache| cache.borrow().len())
}

/// Retrieve the raw delta SQL template (with placeholder tokens) for a ST.
///
/// Returns `None` if the template has not been generated yet.
/// The returned template contains `__PGS_PREV_LSN_{oid}__` and
/// `__PGS_NEW_LSN_{oid}__` tokens that must be resolved before execution.
pub fn get_delta_sql_template(pgt_id: i64) -> Option<String> {
    DELTA_TEMPLATE_CACHE.with(|cache| {
        cache
            .borrow()
            .get(&pgt_id)
            .map(|entry| entry.delta_sql_template.clone())
    })
}

/// Check whether the cached delta for a ST is deduplicated (at most one
/// row per `__pgt_row_id`), allowing the MERGE to skip DISTINCT ON.
pub fn is_delta_deduplicated(pgt_id: i64) -> bool {
    DELTA_TEMPLATE_CACHE.with(|cache| {
        cache
            .borrow()
            .get(&pgt_id)
            .map(|entry| entry.is_deduplicated)
            .unwrap_or(false)
    })
}

/// A-2: Check whether the cached delta for a ST includes a `__pgt_key_changed`
/// boolean column, enabling the MERGE to filter out D-side value-only UPDATEs.
pub fn delta_has_key_changed(pgt_id: i64) -> bool {
    DELTA_TEMPLATE_CACHE.with(|cache| {
        cache
            .borrow()
            .get(&pgt_id)
            .map(|entry| entry.has_key_changed)
            .unwrap_or(false)
    })
}

/// PROF-DLT: Parse a defining query and return the deduplicated list of source
/// table OIDs (TABLE, MATVIEW, FOREIGN_TABLE, and upstream ST storage OIDs).
///
/// Used by `explain_delta()` to build a max-frontier before generating the
/// delta SQL for EXPLAIN without performing a real refresh.
pub fn get_source_oids_for_query(query: &str) -> Result<Vec<u32>, crate::error::PgTrickleError> {
    let result = parse_defining_query_full(query)?;
    let mut oids: Vec<u32> = result.tree.source_oids();
    oids.extend(result.cte_registry.source_oids());
    oids.sort_unstable();
    oids.dedup();
    Ok(oids)
}

/// DI-7: Parse a defining query and return the number of Scan nodes in the
/// join tree. Used to decide whether to fall back to FULL refresh when the
/// join tree complexity exceeds `max_differential_joins`.
pub fn query_join_scan_count(query: &str) -> Result<usize, PgTrickleError> {
    let result = parse_defining_query_full(query)?;
    Ok(operators::join_common::join_scan_count(&result.tree))
}

/// Count the total number of Scan nodes in the defining query, traversing
/// through ALL node types (Aggregate, Window, Distinct, etc.).
/// Used by DI-11 planner hints to detect deep-join queries that need
/// aggressive plan guidance.
pub fn query_total_scan_count(query: &str) -> Result<usize, PgTrickleError> {
    let result = parse_defining_query_full(query)?;
    Ok(operators::join_common::total_scan_count(&result.tree))
}

/// EC-01 / EC-01b: Returns `true` when the parsed defining query contains
/// any join-shaped node (InnerJoin / LeftJoin / FullJoin / SemiJoin /
/// AntiJoin) at any depth, including comma-joins (which the parser
/// normalises to `InnerJoin`).
///
/// Used as the gating predicate for `cleanup_cross_cycle_phantoms` in both
/// the DIFFERENTIAL and IMMEDIATE refresh paths.
pub fn query_has_join(query: &str) -> Result<bool, PgTrickleError> {
    let result = parse_defining_query_full(query)?;
    Ok(operators::join_common::tree_contains_join(&result.tree))
}

/// Check whether an OpTree is a "scan-chain" — only Scan, Filter, Project,
/// and Subquery nodes (no Aggregate, Join, UnionAll, Distinct, Window,
/// RecursiveCte, or CteScan).
///
/// When the top-level tree is a scan-chain, the scan delta can produce
/// deduplicated output (at most one row per PK) which eliminates the
/// need for DISTINCT ON in the MERGE statement.
///
/// **Filter is NOT part of a scan chain.** In merge-safe dedup mode the
/// scan emits only a single INSERT event for UPDATEs (no paired DELETE).
/// If a filter sits above the scan, an UPDATE that moves a row from
/// *passing* the predicate to *failing* it would only produce an INSERT
/// with new values, which the filter discards — leaving the stale old
fn unwrap_subqueries(op: &parser::OpTree) -> &parser::OpTree {
    match op {
        parser::OpTree::Subquery { child, .. } => unwrap_subqueries(child),
        other => other,
    }
}

/// row in the ST.  Standard D+I mode (merge_safe_dedup=false) emits
/// both DELETE(old) and INSERT(new), so the filter correctly passes the
/// DELETE for old values that matched and discards the INSERT with new
/// values that don't match.
fn is_scan_chain_tree(tree: &parser::OpTree) -> bool {
    match tree {
        parser::OpTree::Scan { .. } => true,
        parser::OpTree::Project {
            expressions, child, ..
        } => {
            // A computed MDM source key can change on a value-only source
            // update. Keep the source DELETE so the old derived row identity
            // is removed before the new one is inserted.
            if expressions.iter().any(parser::is_mdm_source_key_expr) {
                return false;
            }
            let preserves_scan_pk = match unwrap_subqueries(child) {
                parser::OpTree::Scan {
                    pk_columns,
                    alias,
                    table_name,
                    ..
                } => {
                    !pk_columns.is_empty()
                        && pk_columns.iter().all(|pk| {
                            expressions.iter().any(|expr| {
                                matches!(
                                    expr,
                                    parser::Expr::ColumnRef {
                                        column_name,
                                        table_alias,
                                    } if column_name == pk
                                        && table_alias
                                            .as_deref()
                                            .is_none_or(|a| a == alias || a == table_name)
                                )
                            })
                        })
                }
                _ => false,
            };
            // Dropping the PK makes projected values the row identity. An
            // UPDATE must delete the old values before inserting the new ones.
            preserves_scan_pk && is_scan_chain_tree(child)
        }
        parser::OpTree::Subquery { child, .. } => is_scan_chain_tree(child),
        _ => false,
    }
}

/// Whether one scan feeds only row-wise operators, with no grouping or joins.
pub(crate) fn is_rowwise_scan_tree(tree: &parser::OpTree) -> bool {
    match tree {
        parser::OpTree::Scan { .. } => true,
        parser::OpTree::Filter { child, .. }
        | parser::OpTree::Project { child, .. }
        | parser::OpTree::Subquery { child, .. } => is_rowwise_scan_tree(child),
        _ => false,
    }
}

fn is_key_preserving_append_tree(tree: &parser::OpTree) -> bool {
    match tree {
        parser::OpTree::Scan { pk_columns, .. } => !pk_columns.is_empty(),
        parser::OpTree::Project {
            expressions, child, ..
        } => {
            let child_columns = child.output_columns();
            let Some(key_positions) = child.row_id_key_positions() else {
                return false;
            };
            (expressions.iter().all(|expr| matches!(expr, parser::Expr::ColumnRef { .. }))
                || direct_append_project_scan(child).is_some_and(|scan| {
                    expressions
                        .iter()
                        .all(|expr| direct_append_projection_expr_supported(expr, scan))
                }))
                && key_positions.iter().all(|position| {
                    let Some(key) = child_columns.get(*position) else {
                        return false;
                    };
                    child_columns.iter().filter(|column| *column == key).count() == 1
                        && expressions.iter().any(|expr| {
                            matches!(expr, parser::Expr::ColumnRef { column_name, .. } if column_name == key)
                        })
                })
                && is_key_preserving_append_tree(child)
        }
        parser::OpTree::Subquery { child, .. } => is_key_preserving_append_tree(child),
        parser::OpTree::UnionAll { children } => {
            children.len() > 1 && children.iter().all(is_key_preserving_append_tree)
        }
        _ => false,
    }
}

fn direct_append_project_scan(tree: &parser::OpTree) -> Option<&parser::OpTree> {
    match tree {
        parser::OpTree::Scan { .. } => Some(tree),
        _ => None,
    }
}

fn direct_append_source_column<'a>(
    expression: &parser::Expr,
    scan: &'a parser::OpTree,
) -> Option<&'a parser::Column> {
    let parser::OpTree::Scan {
        alias,
        table_name,
        columns,
        ..
    } = scan
    else {
        return None;
    };
    let parser::Expr::ColumnRef {
        table_alias,
        column_name,
    } = expression
    else {
        return None;
    };
    table_alias
        .as_deref()
        .is_none_or(|name| name == alias || name == table_name)
        .then_some(())?;
    columns.iter().find(|column| column.name == *column_name)
}

/// Keep the computed projection surface closed to the #1612 row-local
/// casts and text normalization. Other expressions continue through DVM.
fn direct_append_projection_expr_supported(
    expression: &parser::Expr,
    scan: &parser::OpTree,
) -> bool {
    use parser::Expr;

    match expression {
        Expr::ColumnRef { .. } => direct_append_source_column(expression, scan).is_some(),
        Expr::Raw(raw) => {
            let parser::OpTree::Scan {
                alias,
                table_name,
                columns,
                ..
            } = scan
            else {
                return false;
            };
            columns.iter().any(|column| {
                if column.type_oid != 23 {
                    return false;
                }
                [alias.as_str(), table_name.as_str()]
                    .iter()
                    .any(|qualifier| {
                        let source = Expr::ColumnRef {
                            table_alias: Some((*qualifier).to_string()),
                            column_name: column.name.clone(),
                        }
                        .to_sql();
                        ["pg_catalog.int8", "int8", "bigint"]
                            .iter()
                            .any(|type_name| raw == &format!("CAST({source} AS {type_name})"))
                    })
            })
        }
        Expr::FuncCall { func_name, args } if func_name == "rtrim" && args.len() == 1 => {
            matches!(
                &args[0],
                Expr::FuncCall { func_name, args }
                    if func_name == "translate"
                        && args.len() == 3
                        && direct_append_source_column(&args[0], scan)
                            .is_some_and(|column| column.type_oid == 25)
                        && matches!(&args[1], Expr::Literal(value) if value == "'\t\n\r'")
                        && matches!(&args[2], Expr::Literal(value) if value == "'   '")
            )
        }
        _ => false,
    }
}

fn direct_append_projection_expr_sql(
    expression: &parser::Expr,
    scan: &parser::OpTree,
) -> Option<String> {
    use parser::Expr;

    match expression {
        Expr::ColumnRef { .. } => {
            let column = direct_append_source_column(expression, scan)?;
            Some(format!(
                "c.{}",
                diff::quote_ident(&crate::cdc::cb_col_name(&column.name))
            ))
        }
        Expr::Raw(raw) if direct_append_projection_expr_supported(expression, scan) => {
            let parser::OpTree::Scan {
                alias,
                table_name,
                columns,
                ..
            } = scan
            else {
                return None;
            };
            let column = columns.iter().find(|column| {
                column.type_oid == 23
                    && [alias.as_str(), table_name.as_str()]
                        .iter()
                        .any(|qualifier| {
                            let source = Expr::ColumnRef {
                                table_alias: Some((*qualifier).to_string()),
                                column_name: column.name.clone(),
                            }
                            .to_sql();
                            ["pg_catalog.int8", "int8", "bigint"]
                                .iter()
                                .any(|type_name| raw == &format!("CAST({source} AS {type_name})"))
                        })
            })?;
            Some(format!(
                "CAST(c.{} AS pg_catalog.int8)",
                diff::quote_ident(&crate::cdc::cb_col_name(&column.name))
            ))
        }
        Expr::FuncCall { func_name, args }
            if func_name == "rtrim"
                && args.len() == 1
                && direct_append_projection_expr_supported(expression, scan) =>
        {
            let Expr::FuncCall { args, .. } = &args[0] else {
                return None;
            };
            let column = direct_append_source_column(&args[0], scan)?;
            Some(format!(
                "pg_catalog.rtrim(pg_catalog.translate(c.{}, E'\\t\\n\\r', '   '))",
                diff::quote_ident(&crate::cdc::cb_col_name(&column.name)),
            ))
        }
        _ => None,
    }
}

fn direct_append_has_computed_projection(tree: &parser::OpTree) -> bool {
    match tree {
        parser::OpTree::Project {
            expressions, child, ..
        } => {
            expressions
                .iter()
                .any(|expression| !matches!(expression, parser::Expr::ColumnRef { .. }))
                || direct_append_has_computed_projection(child)
        }
        parser::OpTree::UnionAll { children } => {
            children.iter().any(direct_append_has_computed_projection)
        }
        parser::OpTree::Subquery { child, .. } => direct_append_has_computed_projection(child),
        _ => false,
    }
}

fn direct_append_builtin_projection_functions_are_safe() -> Result<bool, PgTrickleError> {
    let safe = pgrx::Spi::get_one::<bool>(
        "SELECT pg_catalog.to_regtype('bigint') = 'pg_catalog.int8'::pg_catalog.regtype \
                AND pg_catalog.to_regtype('int8') = 'pg_catalog.int8'::pg_catalog.regtype \
                AND pg_catalog.to_regprocedure('rtrim(text)') = \
                    pg_catalog.to_regprocedure('pg_catalog.rtrim(text)') \
                AND pg_catalog.to_regprocedure('translate(text,text,text)') = \
                    pg_catalog.to_regprocedure('pg_catalog.translate(text,text,text)') \
                AND count(*) = 2 AND bool_and(p.provolatile = 'i' AND p.proisstrict) \
           FROM (VALUES (pg_catalog.to_regprocedure('pg_catalog.rtrim(text)')), \
                        (pg_catalog.to_regprocedure('pg_catalog.translate(text,text,text)'))) AS f(oid) \
           JOIN pg_catalog.pg_proc p ON p.oid = f.oid",
    )
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    Ok(safe.unwrap_or(false))
}

struct DirectAppendTreeSql {
    sql: String,
    columns: Vec<String>,
}

fn direct_append_tree_sql(
    tree: &parser::OpTree,
    staged_sources: &HashMap<u32, String>,
) -> Option<DirectAppendTreeSql> {
    use parser::OpTree;

    match tree {
        OpTree::Scan {
            table_oid,
            columns,
            pk_columns,
            ..
        } if !pk_columns.is_empty() && !columns.is_empty() => {
            let relation = staged_sources.get(table_oid)?;
            let output = columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    format!(
                        "c.{} AS {}",
                        diff::quote_ident(&crate::cdc::cb_col_name(&column.name)),
                        diff::quote_ident(&format!("__pgt_col_{index}")),
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            Some(DirectAppendTreeSql {
                sql: format!(
                    "SELECT c.__pgt_row_id, 'I'::text AS __pgt_action, {output} \
                       FROM {relation} AS c WHERE c.action = 'I'"
                ),
                columns: columns.iter().map(|column| column.name.clone()).collect(),
            })
        }
        OpTree::Project {
            expressions,
            aliases,
            child,
        } => {
            if expressions.len() != aliases.len()
                || aliases.iter().collect::<HashSet<_>>().len() != aliases.len()
            {
                return None;
            }
            if let Some(scan) = direct_append_project_scan(child)
                && expressions
                    .iter()
                    .any(|expression| !matches!(expression, parser::Expr::ColumnRef { .. }))
            {
                if !expressions
                    .iter()
                    .all(|expression| direct_append_projection_expr_supported(expression, scan))
                {
                    return None;
                }
                let parser::OpTree::Scan { table_oid, .. } = scan else {
                    return None;
                };
                let relation = staged_sources.get(table_oid)?;
                let projected = expressions
                    .iter()
                    .enumerate()
                    .map(|(index, expression)| {
                        Some(format!(
                            "{} AS {}",
                            direct_append_projection_expr_sql(expression, scan)?,
                            diff::quote_ident(&format!("__pgt_col_{index}")),
                        ))
                    })
                    .collect::<Option<Vec<_>>>()?;
                return Some(DirectAppendTreeSql {
                    sql: format!(
                        "SELECT c.__pgt_row_id, 'I'::text AS __pgt_action, {} \
                           FROM {relation} AS c WHERE c.action = 'I'",
                        projected.join(", ")
                    ),
                    columns: aliases.clone(),
                });
            }
            let child = direct_append_tree_sql(child, staged_sources)?;
            let mut projected = Vec::with_capacity(expressions.len());
            for (index, expression) in expressions.iter().enumerate() {
                let parser::Expr::ColumnRef { column_name, .. } = expression else {
                    return None;
                };
                let positions = child
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(position, column)| (column == column_name).then_some(position))
                    .collect::<Vec<_>>();
                let [position] = positions.as_slice() else {
                    return None;
                };
                projected.push(format!(
                    "__pgt_append_src.{} AS {}",
                    diff::quote_ident(&format!("__pgt_col_{position}")),
                    diff::quote_ident(&format!("__pgt_col_{index}")),
                ));
            }
            Some(DirectAppendTreeSql {
                sql: format!(
                    "SELECT __pgt_append_src.__pgt_row_id, __pgt_append_src.__pgt_action, {} \
                       FROM ({}) AS __pgt_append_src",
                    projected.join(", "),
                    child.sql
                ),
                columns: aliases.clone(),
            })
        }
        OpTree::Subquery {
            column_aliases,
            child,
            ..
        } => {
            let mut child = direct_append_tree_sql(child, staged_sources)?;
            if !column_aliases.is_empty() {
                if column_aliases.len() != child.columns.len()
                    || column_aliases.iter().collect::<HashSet<_>>().len() != column_aliases.len()
                {
                    return None;
                }
                child.columns.clone_from(column_aliases);
            }
            Some(child)
        }
        OpTree::UnionAll { children } if children.len() > 1 => {
            let children = children
                .iter()
                .map(|child| direct_append_tree_sql(child, staged_sources))
                .collect::<Option<Vec<_>>>()?;
            let columns = children.first()?.columns.clone();
            if children
                .iter()
                .any(|child| child.columns.len() != columns.len())
            {
                return None;
            }
            let branches = children
                .into_iter()
                .enumerate()
                .map(|(index, child)| {
                    let branch_id = index + 1;
                    let row_id = crate::hash::build_row_identity_expr(
                        "SET_KEY",
                        &[
                            format!("{branch_id}::int4"),
                            "__pgt_append_src.__pgt_row_id".to_string(),
                        ],
                    );
                    let output = (0..columns.len())
                        .map(|position| {
                            format!(
                                "__pgt_append_src.{} AS {}",
                                diff::quote_ident(&format!("__pgt_col_{position}")),
                                diff::quote_ident(&format!("__pgt_col_{position}")),
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(
                        "SELECT {row_id} AS __pgt_row_id, __pgt_append_src.__pgt_action, {output} \
                           FROM ({}) AS __pgt_append_src",
                        child.sql
                    )
                })
                .collect::<Vec<_>>();
            Some(DirectAppendTreeSql {
                sql: branches.join(" UNION ALL "),
                columns,
            })
        }
        _ => None,
    }
}

/// Emit insert images directly from a complete staged window for keyed,
/// row-preserving scans and UNION ALL trees; all other shapes use DVM.
pub(crate) fn generate_direct_append_delta_query(
    defining_query: &str,
    staged_sources: &HashMap<u32, String>,
) -> Result<Option<(String, Vec<String>)>, PgTrickleError> {
    let parsed = parse_defining_query_full(defining_query)?;
    if !parsed.cte_registry.entries.is_empty() || !is_key_preserving_append_tree(&parsed.tree) {
        return Ok(None);
    }
    if direct_append_has_computed_projection(&parsed.tree)
        && !direct_append_builtin_projection_functions_are_safe()?
    {
        return Ok(None);
    }
    let Some(delta) = direct_append_tree_sql(&parsed.tree, staged_sources) else {
        return Ok(None);
    };
    let output_columns = parsed.tree.output_columns();
    if output_columns != delta.columns
        || output_columns.iter().collect::<HashSet<_>>().len() != output_columns.len()
    {
        return Ok(None);
    }
    let projected = output_columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            format!(
                "__pgt_append_result.{} AS {}",
                diff::quote_ident(&format!("__pgt_col_{index}")),
                diff::quote_ident(column),
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(Some((
        format!(
            "SELECT __pgt_append_result.__pgt_row_id, \
                    __pgt_append_result.__pgt_action, {projected} \
               FROM ({}) AS __pgt_append_result",
            delta.sql
        ),
        output_columns,
    )))
}

fn supports_keyed_union_identity_split(tree: &parser::OpTree) -> bool {
    fn safe_rowwise_expr(expr: &parser::Expr) -> bool {
        match expr {
            parser::Expr::ColumnRef { .. } | parser::Expr::Literal(_) => true,
            parser::Expr::BinaryOp { left, right, .. } => {
                safe_rowwise_expr(left) && safe_rowwise_expr(right)
            }
            parser::Expr::FuncCall { .. } | parser::Expr::Star { .. } | parser::Expr::Raw(_) => {
                false
            }
        }
    }

    fn rowwise_keyed(tree: &parser::OpTree) -> bool {
        match tree {
            parser::OpTree::Scan { pk_columns, .. } => !pk_columns.is_empty(),
            parser::OpTree::Filter { predicate, child } => {
                safe_rowwise_expr(predicate) && rowwise_keyed(child)
            }
            parser::OpTree::Subquery { child, .. } => rowwise_keyed(child),
            parser::OpTree::Project {
                expressions, child, ..
            } => {
                let Some(key_positions) = child.row_id_key_positions() else {
                    return false;
                };
                let child_columns = child.output_columns();
                !expressions.is_empty()
                    && expressions
                        .iter()
                        .all(|expression| matches!(expression, parser::Expr::ColumnRef { .. }))
                    && !key_positions.is_empty()
                    && key_positions.iter().all(|position| {
                        child_columns.get(*position).is_some_and(|key| {
                            expressions.iter().any(|expression| {
                                matches!(
                                    expression,
                                    parser::Expr::ColumnRef { column_name, .. }
                                        if column_name == key
                                )
                            })
                        })
                    })
                    && rowwise_keyed(child)
            }
            parser::OpTree::UnionAll { children } => {
                children.len() > 1 && children.iter().all(rowwise_keyed)
            }
            _ => false,
        }
    }

    fn contains_union_all(tree: &parser::OpTree) -> bool {
        match tree {
            parser::OpTree::UnionAll { .. } => true,
            parser::OpTree::Project { child, .. }
            | parser::OpTree::Filter { child, .. }
            | parser::OpTree::Subquery { child, .. } => contains_union_all(child),
            _ => false,
        }
    }

    rowwise_keyed(tree) && contains_union_all(tree)
}

/// Result returned by [`generate_delta_query`], bundling the delta SQL
/// together with metadata extracted from the single parse so callers
/// do not need to re-parse the defining query.
pub struct DeltaQueryResult {
    /// Candidate metadata from the same owner-authorized parse as the delta.
    pub(crate) centroid_meta: Option<centroid_numerics::CentroidPlanMeta>,
    /// The complete delta SQL (WITH … SELECT …).
    pub delta_sql: String,
    /// User-facing output column names (excludes __pgt_row_id / __pgt_action).
    pub output_columns: Vec<String>,
    /// Deduplicated source table OIDs (from both main tree and CTE registry).
    pub source_oids: Vec<u32>,
    /// Source OIDs whose bounded historical relation (`__pgt_bound_*`) is
    /// actually referenced by `delta_sql`. Empty for pure delta-only queries.
    pub required_bounded_sources: HashSet<u32>,
    /// Cache path used while generating the delta template.
    pub cache_path: DeltaTemplateCachePath,
    /// When true, the delta has at most one row per `__pgt_row_id`,
    /// so the MERGE can skip the outer DISTINCT ON + ORDER BY.
    pub is_deduplicated: bool,
    /// A-2: When true, the top-level delta CTE includes a `__pgt_key_changed`
    /// boolean column. The MERGE template can use this to filter out D-side
    /// rows for value-only UPDATEs, halving MERGE source rows and converting
    /// DELETE+INSERT to a single UPDATE.
    pub has_key_changed: bool,
    /// B-1: When true, all aggregates in the query are algebraically invertible
    /// (COUNT, SUM, AVG, STDDEV, etc.), enabling the explicit DML fast-path
    /// at refresh time instead of MERGE.
    pub is_all_algebraic: bool,
    /// Safe to isolate unique signed row identities before wide image weighting.
    pub supports_keyed_union_identity_split: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeltaTemplateCachePath {
    Uncached,
    Miss,
    L1Hit,
    L2Hit,
}

impl DeltaTemplateCachePath {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uncached => "uncached",
            Self::Miss => "miss",
            Self::L1Hit => "l1_hit",
            Self::L2Hit => "l2_hit",
        }
    }
}

/// Generate the full delta SQL query for a defining query.
///
/// This is the main entry point for the DVM engine. It:
/// 1. Parses the defining query into an OpTree + CTE registry
/// 2. Checks DVM support (including CTE bodies)
/// 3. Generates the delta query via differentiation
///
/// For recursive CTEs, a recomputation diff strategy is used: the
/// defining query is re-executed in full and diffed against the current
/// ST storage to produce precise INSERT/DELETE deltas.
///
/// Returns a [`DeltaQueryResult`] containing the delta SQL, output
/// column names, and source OIDs — all derived from a single parse.
pub fn generate_delta_query(
    defining_query: &str,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    pgt_schema: &str,
    pgt_name: &str,
) -> Result<DeltaQueryResult, PgTrickleError> {
    generate_delta_query_impl(
        None,
        None,
        None,
        None,
        false,
        defining_query,
        prev_frontier,
        new_frontier,
        pgt_schema,
        pgt_name,
    )
}

pub(crate) fn generate_delta_query_staged(
    pgt_id: i64,
    defining_query: &str,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    pgt_schema: &str,
    pgt_name: &str,
    stream_owner: Option<&crate::catalog::StreamTableMeta>,
) -> Result<DeltaQueryResult, PgTrickleError> {
    generate_delta_query_impl(
        Some(pgt_id),
        None,
        stream_owner,
        None,
        false,
        defining_query,
        prev_frontier,
        new_frontier,
        pgt_schema,
        pgt_name,
    )
}

/// Generate the benchmark candidate against a validated ROW_NUMBER row mirror.
/// Production v0.89 plans keep this rejected path disabled.
#[allow(clippy::too_many_arguments)]
pub(crate) fn generate_delta_query_staged_with_window_state(
    pgt_id: i64,
    row_relation: &str,
    defining_query: &str,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    pgt_schema: &str,
    pgt_name: &str,
    stream_owner: Option<&crate::catalog::StreamTableMeta>,
) -> Result<DeltaQueryResult, PgTrickleError> {
    generate_delta_query_impl(
        Some(pgt_id),
        Some(row_relation),
        stream_owner,
        None,
        false,
        defining_query,
        prev_frontier,
        new_frontier,
        pgt_schema,
        pgt_name,
    )
}

pub(crate) fn generate_centroid_delta_query(
    st: &crate::catalog::StreamTableMeta,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
) -> Result<DeltaQueryResult, PgTrickleError> {
    generate_delta_query_impl(
        None,
        None,
        Some(st),
        None,
        true,
        &st.defining_query,
        prev_frontier,
        new_frontier,
        &st.pgt_schema,
        &st.pgt_name,
    )
}

pub(crate) fn generate_centroid_delta_query_staged(
    st: &crate::catalog::StreamTableMeta,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    source_tables: &HashMap<u32, String>,
) -> Result<DeltaQueryResult, PgTrickleError> {
    generate_delta_query_impl(
        None,
        None,
        Some(st),
        Some(source_tables),
        true,
        &st.defining_query,
        prev_frontier,
        new_frontier,
        &st.pgt_schema,
        &st.pgt_name,
    )
}

#[allow(clippy::too_many_arguments)]
fn generate_delta_query_impl(
    stage_pgt_id: Option<i64>,
    window_state_row_relation: Option<&str>,
    stream_owner: Option<&crate::catalog::StreamTableMeta>,
    source_stage_tables: Option<&HashMap<u32, String>>,
    centroid_delta: bool,
    defining_query: &str,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    pgt_schema: &str,
    pgt_name: &str,
) -> Result<DeltaQueryResult, PgTrickleError> {
    // Step 1: Parse the defining query into an operator tree + CTE registry.
    // This now handles recursive CTEs via OpTree::RecursiveCte, so no
    // early bypass is needed.
    let parse_query = || {
        let mut result = parse_defining_query_full(defining_query)?;
        parser::enrich_vector_aggregates(defining_query, &mut result, false)?;
        let defining_col_types = parser::analyzed_output_column_types(defining_query);
        Ok((result, defining_col_types))
    };
    let (result, defining_col_types) = match stream_owner {
        Some(st) => crate::refresh::with_stream_owner(st, parse_query)?,
        None => parse_query()?,
    };
    let supports_keyed_union_identity_split = supports_keyed_union_identity_split(&result.tree);
    let centroid_meta = if centroid_delta {
        let admitted = match stream_owner {
            Some(st) => crate::refresh::with_stream_owner(st, || {
                Ok(
                    centroid_numerics::centroid_staging_sql_parsed(defining_query, &result)?
                        .is_some(),
                )
            })?,
            None => {
                centroid_numerics::centroid_staging_sql_parsed(defining_query, &result)?.is_some()
            }
        };
        if !admitted {
            return Err(PgTrickleError::UnsupportedOperator(
                "centroid differential query is not admitted".into(),
            ));
        }
        Some(centroid_numerics::extract_centroid_plan_meta(&result)?)
    } else {
        None
    };

    // Extract source OIDs before moving cte_registry.
    let mut source_oids: Vec<u32> = result.tree.source_oids();
    source_oids.extend(result.cte_registry.source_oids());
    source_oids.sort_unstable();
    source_oids.dedup();

    // Step 2: Check DVM support (validates CTE bodies + main tree)
    check_ivm_support_with_registry(&result)?;
    row_id::verify_plan_row_id_schema(&result.tree).map_err(|e| {
        PgTrickleError::InvalidArgument(format!("RowIdSchema verification failed: {e}"))
    })?;

    // Step 3: Generate the delta query.
    // Use differentiate_with_columns() to get the diff result's column list,
    // which includes auxiliary columns (e.g. __pgt_count) for aggregate/distinct.
    let st_user_cols = result.tree.output_columns();
    let is_scan_chain = is_scan_chain_tree(&result.tree);
    let st_scan_payload_identity = is_rowwise_scan_tree(&result.tree);
    let has_pgt_count = result.tree.needs_pgt_count();
    let full_identity_expr = row_id_expr_for_tree(defining_query, Some(&result.tree));
    let mut ctx = DiffContext::new(prev_frontier.clone(), new_frontier.clone())
        .with_pgt_name(pgt_schema, pgt_name)
        .with_cte_registry(result.cte_registry)
        .with_defining_query(defining_query);
    if let Some(pgt_id) = stage_pgt_id {
        ctx = ctx.with_setop_state_relation(crate::setop_state::qualified_state_relation(pgt_id));
    }
    if crate::config::pg_trickle_dvm_decision_trace() {
        ctx = ctx.with_decision_trace();
    }
    ctx.st_user_columns = Some(st_user_cols);
    ctx.st_full_row_identity_expr = Some(full_identity_expr);
    ctx.retention_partition_key = stage_pgt_id.and_then(crate::refresh::retention_partition_key);
    ctx.window_state_row_relation = window_state_row_relation.map(str::to_owned);
    ctx.merge_safe_dedup = is_scan_chain;
    ctx.st_scan_payload_identity = st_scan_payload_identity;
    ctx.st_has_pgt_count = has_pgt_count;

    // P2-5: Resolve CDC column ordinals for each source table so the
    // scan operator can build a changed_cols bitmask filter.
    ctx.set_source_cdc_columns(resolve_cdc_columns_for_sources(&source_oids));
    ctx.set_source_deferred_keys(resolve_deferred_keys_for_sources(&source_oids)?);
    let needs_endpoints = operators::join::computed_projection_needs_endpoints(&result.tree);
    if needs_endpoints || (crate::refresh::current_graph_sources_locked() && source_oids.len() > 1)
    {
        ctx.set_builtin_equality_types(match stream_owner {
            Some(st) => crate::refresh::with_stream_owner(st, resolve_builtin_equality_types)?,
            None => resolve_builtin_equality_types()?,
        });
    }
    if needs_endpoints {
        ctx.set_fenced_endpoint_sources(resolve_fenced_endpoint_sources(
            &source_oids,
            prev_frontier,
            new_frontier,
        )?);
    }

    // A-2: Resolve key columns (GROUP BY, JOIN ON, WHERE) per source table
    // so the scan operator can compute a key-only bitmask for value-only
    // UPDATE detection.
    ctx.set_source_key_columns(result.tree.source_key_columns_used());

    // ST-ST-4: Resolve which sources are STs for proper buffer table routing.
    ctx.set_st_source_pgt_ids(resolve_st_source_pgt_ids(&source_oids));

    // C-4 (v0.54.0): Validate that all ST sources have entries in both frontiers.
    //
    // If a source ST was dropped after the consuming ST was created, its pgt_id
    // will no longer be in the catalog (resolve_st_source_pgt_ids skips it), but
    // the delta query references its change buffer which may be gone.
    // For each CURRENT ST source (known to exist via resolve_st_source_pgt_ids),
    // validate its frontier entry is present. Newly-created ST sources that have
    // never been refreshed legitimately have no frontier entry yet — we skip them
    // only if the new_frontier also lacks the key (both missing → not yet seeded).
    if !ctx.st_source_pgt_ids().is_empty() {
        for &src_pgt_id in ctx.st_source_pgt_ids().values() {
            let key = format!("pgt_{src_pgt_id}");
            if !prev_frontier.sources.contains_key(&key) && !new_frontier.sources.contains_key(&key)
            {
                return Err(PgTrickleError::StSourceFrontierMissing(src_pgt_id));
            }
        }
    }

    // CITUS-4: Pre-resolve stable buffer names so the scan generator
    // does not need to call SPI during SQL generation.
    ctx.set_source_buffer_names(resolve_buffer_names_for_sources(&source_oids));
    if let Some(tables) = source_stage_tables {
        ctx.set_source_stage_tables(tables.clone());
    } else if let Some(pgt_id) = stage_pgt_id {
        ctx.set_source_stage_tables(
            source_oids
                .iter()
                .map(|oid| {
                    let table = format!(
                        "pg_temp.\"{}\"",
                        crate::refresh::delta_stage::DeltaStage::table_name(pgt_id, *oid)
                    );
                    // Empty staged windows are immutable for this refresh. Expose
                    // that fact to the planner so unused join snapshots are pruned.
                    // nosemgrep: rust.spi.query.dynamic-format -- fixed pg_temp schema and numeric-ID-derived relation.
                    let has_rows = pgrx::Spi::get_one::<bool>(&format!(
                        "SELECT EXISTS (SELECT 1 FROM {table})"
                    ))
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                    .unwrap_or(false);
                    let scan = if has_rows {
                        table
                    } else {
                        format!("(SELECT * FROM {table} WHERE false)")
                    };
                    Ok((*oid, scan))
                })
                .collect::<Result<_, PgTrickleError>>()?,
        );
    }

    // A locked graph refresh already holds every source at the shared cut;
    // other paths need the staged NEW-frontier snapshots.
    if !crate::refresh::current_graph_sources_locked() {
        if let Some(pgt_id) = stage_pgt_id {
            ctx.set_source_bound_tables(
                source_oids
                    .iter()
                    .map(|oid| {
                        (
                            *oid,
                            format!(
                                "pg_temp.{}",
                                diff::quote_ident(
                                    &crate::refresh::delta_stage::DeltaStage::bounded_table_name(
                                        pgt_id, *oid
                                    )
                                )
                            ),
                        )
                    })
                    .collect(),
            );
        } else if let Some(tables) = source_stage_tables {
            // The centroid path uses per-execution suffixed stage names.
            // Its bounded snapshot is created using the same nonce.
            ctx.set_source_bound_tables(
                tables
                    .iter()
                    .map(|(oid, name)| {
                        (
                            *oid,
                            name.replace("__pgt_cd_", "__pgt_bound_")
                                .replace("__pgt_cdc_", "__pgt_bound_"),
                        )
                    })
                    .collect(),
            );
        }
    }

    // P5/direct-aggregate paths do not invoke diff_scan for every leaf.
    // Register their catalog-qualified sources too, so any generated
    // endpoint, rescan or join snapshot reads the bounded relation.
    ctx.register_all_source_scans(&source_oids)?;

    // DI-2: Per-leaf conditional fallback — leaves whose delta fraction
    // exceeds max_delta_fraction use EXCEPT ALL instead of NOT EXISTS.
    ctx.set_fallback_leaf_oids(crate::refresh::get_fallback_leaf_oids());

    let actual_st_cols = resolve_actual_st_output_columns(pgt_schema, pgt_name, stream_owner);
    let (delta_sql, output_columns, diff_dedup, diff_has_key_changed) = if centroid_delta {
        let parser::OpTree::Aggregate { child, .. } = &result.tree else {
            return Err(PgTrickleError::UnsupportedOperator(
                "centroid aggregate is missing".into(),
            ));
        };
        let child_delta = ctx.diff_node_in_intermediate(child)?;
        let child_sql = ctx.build_with_query(&child_delta.cte_name);
        let (sql, mut columns) = operators::aggregate::centroid_signed_delta_sql(
            &result.tree,
            &child_sql,
            &child_delta.columns,
        )
        .ok_or_else(|| {
            PgTrickleError::UnsupportedOperator("centroid delta shape is unsupported".into())
        })?;
        columns.extend(["__pgt_group_delta".into(), "__pgt_centroid_delta".into()]);
        let aligned_sql = match actual_st_cols.as_deref() {
            Some(st_cols) => align_delta_output_columns_to_storage(
                sql,
                &mut columns,
                false,
                st_cols,
                &defining_col_types,
            ),
            None => sql,
        };
        (aligned_sql, columns, true, false)
    } else {
        let mut diff_result = ctx.diff_node(&result.tree)?;
        if let Some(st_cols) = actual_st_cols.as_deref() {
            diff_result =
                align_diff_result_with_columns(&mut ctx, diff_result, st_cols, &defining_col_types);
        }
        let sql = ctx.build_with_query(&diff_result.cte_name);
        (
            sql,
            diff_result.columns,
            diff_result.is_deduplicated,
            diff_result.has_key_changed,
        )
    };
    ctx.record_changed_leaf_bucket(&source_oids);

    if let Some(trace) = ctx.take_decision_trace()
        && let Ok(json) = serde_json::to_string(&trace)
    {
        pgrx::log!("[pg_trickle] dvm_decision_trace={json}");
    }
    if crate::config::pg_trickle_dvm_decision_trace()
        && let Ok(json) = serde_json::to_string(&delta_sql)
    {
        pgrx::log!("[pg_trickle] dvm_generated_delta_sql={json}");
    }

    let required_bounded_sources = ctx.required_bounded_sources(&delta_sql);

    Ok(DeltaQueryResult {
        delta_sql,
        output_columns,
        source_oids,
        required_bounded_sources,
        centroid_meta,
        cache_path: DeltaTemplateCachePath::Uncached,
        is_deduplicated: diff_dedup,
        has_key_changed: diff_has_key_changed,
        is_all_algebraic: result.tree.is_all_algebraic_agg(),
        supports_keyed_union_identity_split,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StOutputColumn {
    pub(crate) name: String,
    pub(crate) type_oid: u32,
    pub(crate) typmod: i32,
    pub(crate) formatted_type: String,
}

/// Resolve the storage table's actual PostgreSQL user column names and types
/// when running inside a backend, so delta output columns match `pg_attribute`
/// (including typmods like `numeric(10,2)` and synthetic names like `?column?`).
pub(crate) fn resolve_actual_st_output_columns(
    pgt_schema: &str,
    pgt_name: &str,
    stream_owner: Option<&crate::catalog::StreamTableMeta>,
) -> Option<Vec<StOutputColumn>> {
    #[cfg(any(not(test), feature = "pg_test"))]
    {
        use pgrx::prelude::*;

        let owned_meta;
        let st = match stream_owner {
            Some(st) => st,
            None => {
                owned_meta =
                    crate::catalog::StreamTableMeta::get_by_name(pgt_schema, pgt_name).ok()?;
                &owned_meta
            }
        };
        let fetch = || {
            Spi::connect(|client| {
                let rows = client
                    .select(
                        "SELECT a.attname::text, a.atttypid::bigint, a.atttypmod::int4, \
                                pg_catalog.format_type(a.atttypid, a.atttypmod) AS type_name \
                         FROM pg_catalog.pg_attribute a \
                         WHERE a.attrelid = $1 \
                           AND a.attnum > 0 \
                           AND NOT a.attisdropped \
                           AND NOT pg_catalog.starts_with(a.attname::text, '__pgt_') \
                         ORDER BY a.attnum",
                        None,
                        &[st.pgt_relid.into()],
                    )
                    .map_err(|e| PgTrickleError::SpiError(e.to_string()))?;

                let mut cols = Vec::new();
                for row in rows {
                    let name = row
                        .get::<String>(1)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .unwrap_or_default();
                    let type_oid = row
                        .get::<i64>(2)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .and_then(|v| u32::try_from(v).ok())
                        .unwrap_or(0);
                    let typmod = row
                        .get::<i32>(3)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .unwrap_or(-1);
                    let formatted_type = row
                        .get::<String>(4)
                        .map_err(|e| PgTrickleError::SpiError(e.to_string()))?
                        .unwrap_or_else(|| "text".to_string());
                    cols.push(StOutputColumn {
                        name,
                        type_oid,
                        typmod,
                        formatted_type,
                    });
                }
                Ok::<_, PgTrickleError>(cols)
            })
        };
        let cols = crate::refresh::with_stream_owner(st, fetch)
            .or_else(|_| fetch())
            .ok()?;
        if !cols.is_empty() {
            return Some(cols);
        }
    }
    #[cfg(all(test, not(feature = "pg_test")))]
    let _ = (pgt_schema, pgt_name, stream_owner);
    None
}

fn st_column_needs_cast(st_col: &StOutputColumn, def_type: Option<(u32, i32)>) -> bool {
    st_col.typmod != -1
        || def_type.is_some_and(|(def_oid, def_typmod)| {
            def_oid != st_col.type_oid || def_typmod != st_col.typmod
        })
}

/// Align the outermost `DiffResult` CTE inside `ctx` to match the storage
/// table's PostgreSQL column names and types (including typmods such as
/// `numeric(10,2)`), keeping the top-level `WITH` structure intact.
pub(crate) fn align_diff_result_to_storage(
    ctx: &mut DiffContext,
    result: diff::DiffResult,
    pgt_schema: &str,
    pgt_name: &str,
    stream_owner: Option<&crate::catalog::StreamTableMeta>,
    defining_query: &str,
) -> diff::DiffResult {
    let Some(actual_st_cols) = resolve_actual_st_output_columns(pgt_schema, pgt_name, stream_owner)
    else {
        return result;
    };
    let defining_col_types = parser::analyzed_output_column_types(defining_query);
    align_diff_result_with_columns(ctx, result, &actual_st_cols, &defining_col_types)
}

pub(crate) fn align_diff_result_with_columns(
    ctx: &mut DiffContext,
    mut result: diff::DiffResult,
    actual_st_cols: &[StOutputColumn],
    defining_col_types: &[(u32, i32)],
) -> diff::DiffResult {
    let user_indices: Vec<usize> = result
        .columns
        .iter()
        .enumerate()
        .filter(|(_, col)| !col.starts_with("__pgt_"))
        .map(|(i, _)| i)
        .collect();
    if user_indices.len() != actual_st_cols.len() {
        return result;
    }

    let needs_alignment = user_indices
        .iter()
        .zip(actual_st_cols.iter())
        .enumerate()
        .any(|(u_pos, (&idx, st_col))| {
            result.columns[idx] != st_col.name
                || st_column_needs_cast(st_col, defining_col_types.get(u_pos).copied())
        });
    if !needs_alignment {
        return result;
    }

    let input = ctx.positional_cte_input(&result.cte_name, &result.columns, "__pgt_st_align_input");
    let mut select_items = Vec::with_capacity(result.columns.len() + 3);
    select_items.push("\"__pgt_row_id\"".to_string());
    select_items.push("\"__pgt_action\"".to_string());

    let mut st_iter = actual_st_cols.iter().enumerate();
    for (col, col_ref) in result.columns.iter_mut().zip(input.col_refs.iter()) {
        if !col.starts_with("__pgt_")
            && let Some((u_pos, st_col)) = st_iter.next()
        {
            let target_ident = diff::quote_ident(&st_col.name);
            if st_column_needs_cast(st_col, defining_col_types.get(u_pos).copied()) {
                select_items.push(format!(
                    "CAST({col_ref} AS {}) AS {target_ident}",
                    st_col.formatted_type
                ));
            } else if *col != st_col.name || col_ref != &target_ident {
                select_items.push(format!("{col_ref} AS {target_ident}"));
            } else {
                select_items.push(target_ident);
            }
            *col = st_col.name.clone();
        } else {
            let ident = diff::quote_ident(col);
            if col_ref != &ident {
                select_items.push(format!("{col_ref} AS {ident}"));
            } else {
                select_items.push(ident);
            }
        }
    }
    if result.has_key_changed && !result.columns.iter().any(|c| c == "__pgt_key_changed") {
        select_items.push("\"__pgt_key_changed\"".to_string());
    }

    let align_cte = ctx.next_cte_name("st_align");
    let sql = format!("SELECT {} FROM {}", select_items.join(", "), input.from_sql);
    ctx.add_cte(align_cte.clone(), sql);
    result.cte_name = align_cte;
    result
}

/// Rename or cast any mismatched non-internal user columns on an already-built
/// delta query string (used by standalone delta generators such as centroid
/// deltas) to match the target storage table's PostgreSQL column names/types.
fn align_delta_output_columns_to_storage(
    delta_sql: String,
    output_columns: &mut [String],
    has_key_changed: bool,
    actual_st_cols: &[StOutputColumn],
    defining_col_types: &[(u32, i32)],
) -> String {
    let user_indices: Vec<usize> = output_columns
        .iter()
        .enumerate()
        .filter(|(_, col)| !col.starts_with("__pgt_"))
        .map(|(i, _)| i)
        .collect();
    if user_indices.len() != actual_st_cols.len() {
        return delta_sql;
    }
    if !user_indices
        .iter()
        .zip(actual_st_cols.iter())
        .enumerate()
        .any(|(u_pos, (&idx, st_col))| {
            output_columns[idx] != st_col.name
                || st_column_needs_cast(st_col, defining_col_types.get(u_pos).copied())
        })
    {
        return delta_sql;
    }

    let mut select_items = Vec::with_capacity(output_columns.len() + 3);
    select_items.push("\"__pgt_row_id\"".to_string());
    select_items.push("\"__pgt_action\"".to_string());

    let mut st_iter = actual_st_cols.iter().enumerate();
    for col in output_columns.iter_mut() {
        if !col.starts_with("__pgt_")
            && let Some((u_pos, st_col)) = st_iter.next()
        {
            let source_ident = diff::quote_ident(col);
            let target_ident = diff::quote_ident(&st_col.name);
            if st_column_needs_cast(st_col, defining_col_types.get(u_pos).copied()) {
                select_items.push(format!(
                    "CAST({source_ident} AS {}) AS {target_ident}",
                    st_col.formatted_type
                ));
            } else if *col != st_col.name {
                select_items.push(format!("{source_ident} AS {target_ident}"));
            } else {
                select_items.push(target_ident);
            }
            *col = st_col.name.clone();
        } else {
            select_items.push(diff::quote_ident(col));
        }
    }
    if has_key_changed && !output_columns.iter().any(|c| c == "__pgt_key_changed") {
        select_items.push("\"__pgt_key_changed\"".to_string());
    }

    format!(
        "SELECT {} FROM ({delta_sql}) __pgt_st_col_align",
        select_items.join(", "),
    )
}

/// Derive which source OIDs' bounded historical stages (`__pgt_bound_{pgt_id}_{oid}`)
/// are referenced by a cached delta SQL template.
pub(crate) fn extract_required_bounded_sources(
    pgt_id: i64,
    source_oids: &[u32],
    sql: &str,
) -> HashSet<u32> {
    source_oids
        .iter()
        .copied()
        .filter(|&oid| {
            let name = crate::refresh::delta_stage::DeltaStage::bounded_table_name(pgt_id, oid);
            diff::contains_bounded_source_ref(sql, &name)
        })
        .collect()
}

/// Generate the full delta SQL query, using a per-session cache to avoid
/// re-parsing and re-differentiating the defining query on every refresh.
///
/// On the first call for a given `pgt_id`, the defining query is parsed,
/// validated, and differentiated with LSN placeholders. The resulting SQL
/// template and metadata are cached. On subsequent calls, the cached
/// template is resolved with actual frontier LSN values — skipping the
/// parse, DVM-support check, and differentiation entirely.
///
/// Cache entries are keyed by `pgt_id` and invalidated when the
/// `defining_query` hash changes (e.g. after `ALTER STREAM TABLE`).
pub fn generate_delta_query_cached(
    pgt_id: i64,
    defining_query: &str,
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
    pgt_schema: &str,
    pgt_name: &str,
    stream_owner: Option<&crate::catalog::StreamTableMeta>,
) -> Result<DeltaQueryResult, PgTrickleError> {
    // Decision traces describe a concrete differentiation, so bypass both
    // template caches while tracing is enabled.
    let endpoint_join = if !prev_frontier.is_empty() && !new_frontier.is_empty() {
        match stream_owner {
            Some(st) => crate::refresh::with_stream_owner(st, || {
                query_needs_endpoint_join_fence(defining_query)
            })?,
            None => query_needs_endpoint_join_fence(defining_query)?,
        }
    } else {
        false
    };
    if (crate::config::pg_trickle_dvm_decision_trace() || endpoint_join)
        && !prev_frontier.is_empty()
        && !new_frontier.is_empty()
    {
        return generate_delta_query_staged(
            pgt_id,
            defining_query,
            prev_frontier,
            new_frontier,
            pgt_schema,
            pgt_name,
            stream_owner,
        );
    }

    // DI-2: When per-leaf fallback OIDs are active, the cached SQL
    // template uses NOT EXISTS for all leaves. Fall back to the uncached
    // path so the affected leaves emit EXCEPT ALL instead.
    let fallback_oids = crate::refresh::get_fallback_leaf_oids();
    if !fallback_oids.is_empty() {
        return generate_delta_query_staged(
            pgt_id,
            defining_query,
            prev_frontier,
            new_frontier,
            pgt_schema,
            pgt_name,
            stream_owner,
        );
    }

    // Invalidate templates predating deferred-key histories, raw aggregate inputs, and endpoint joins.
    let query_hash = hash_string(&format!(
        "v0.108.3-deferred-history:nonfinite-state:raw-aggregate-columns-v1:join-endpoints-v1:storage-type-align-v1:{defining_query}"
    ));

    // G8.1: Cross-session cache invalidation — flush if the shared
    // generation counter has advanced past our local snapshot, or if shared
    // memory is unavailable (without shared_preload_libraries, backends cannot
    // observe cross-session bump_cache_generation() calls and must rely on L2).
    if !crate::shmem::is_shmem_available() {
        flush_all_delta_caches();
    } else {
        let shared_gen = crate::shmem::current_cache_generation();
        LOCAL_DELTA_CACHE_GEN.with(|local| {
            if local.get() < shared_gen {
                DELTA_TEMPLATE_CACHE.with(|cache| {
                    let mut map = cache.borrow_mut();
                    // UX-1 / CACHE-OBS: Track evictions before clearing.
                    let evicted = map.len() as u64;
                    map.clear();
                    if evicted > 0 {
                        crate::shmem::TEMPLATE_CACHE_EVICTIONS
                            .get()
                            .fetch_add(evicted, std::sync::atomic::Ordering::Relaxed);
                    }
                });
                local.set(shared_gen);
            }
        });
    }

    // Check the thread-local cache.
    // OPS-10-02: Detect stale entries (hash mismatch) and count them.
    let candidate = DELTA_TEMPLATE_CACHE.with(|cache| cache.borrow().get(&pgt_id).cloned());
    let had_candidate = candidate.is_some();
    let cached = candidate
        .filter(|entry| {
            entry.defining_query_hash == query_hash
                && entry.planning_version == planner::TEMPLATE_FORMAT_VERSION
        })
        .filter(|entry| {
            entry.statistics_epoch == planner::statistics_epoch_for_sources(&entry.source_oids)
        });
    let was_stale = had_candidate && cached.is_none();
    if was_stale {
        // Evict the stale entry so it doesn't consume cache space.
        DELTA_TEMPLATE_CACHE.with(|cache| {
            cache.borrow_mut().remove(&pgt_id);
        });
        crate::shmem::increment_template_cache_stale_evictions();
    }

    if let Some(entry) = cached {
        // Cache hit — resolve placeholders and return.
        // UX-1 / CACHE-OBS: Track L1 hit.
        if crate::shmem::is_shmem_available() {
            crate::shmem::TEMPLATE_CACHE_L1_HITS
                .get()
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let delta_sql = resolve_delta_template(
            &entry.delta_sql_template,
            &entry.source_oids,
            prev_frontier,
            new_frontier,
        )?;
        return Ok(DeltaQueryResult {
            delta_sql,
            output_columns: entry.output_columns,
            source_oids: entry.source_oids,
            required_bounded_sources: entry.required_bounded_sources,
            centroid_meta: None,
            cache_path: DeltaTemplateCachePath::L1Hit,
            is_deduplicated: entry.is_deduplicated,
            has_key_changed: entry.has_key_changed,
            is_all_algebraic: entry.is_all_algebraic,
            supports_keyed_union_identity_split: false,
        });
    }

    // G14-SHC: L2 cache — check the catalog-backed template cache.
    // ~1 ms SPI lookup, vs ~45 ms full DVM parse+differentiate.
    if let Some(ct) = crate::template_cache::lookup(pgt_id, query_hash) {
        // Track L2 hit (only when shmem is initialized; skipped in
        // Light E2E mode where shared_preload_libraries is not set).
        if crate::shmem::is_shmem_available() {
            crate::shmem::TEMPLATE_CACHE_L2_HITS
                .get()
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        let required_bounded_sources =
            extract_required_bounded_sources(pgt_id, &ct.source_oids, &ct.delta_sql_template);
        let entry = CachedDeltaTemplate {
            defining_query_hash: query_hash,
            statistics_epoch: ct.statistics_epoch.clone(),
            planning_version: ct.planning_version,
            delta_sql_template: ct.delta_sql_template.clone(),
            output_columns: ct.output_columns.clone(),
            source_oids: ct.source_oids.clone(),
            required_bounded_sources: required_bounded_sources.clone(),
            is_deduplicated: ct.is_deduplicated,
            has_key_changed: ct.has_key_changed,
            is_all_algebraic: ct.is_all_algebraic,
            last_used: 0, // set by l1_insert_delta_template
        };
        // Promote to L1 (thread-local) for subsequent calls (QW-5: with LRU eviction).
        l1_insert_delta_template(pgt_id, entry);
        let delta_sql = resolve_delta_template(
            &ct.delta_sql_template,
            &ct.source_oids,
            prev_frontier,
            new_frontier,
        )?;
        return Ok(DeltaQueryResult {
            delta_sql,
            output_columns: ct.output_columns,
            source_oids: ct.source_oids,
            required_bounded_sources,
            centroid_meta: None,
            cache_path: DeltaTemplateCachePath::L2Hit,
            is_deduplicated: ct.is_deduplicated,
            has_key_changed: ct.has_key_changed,
            is_all_algebraic: ct.is_all_algebraic,
            supports_keyed_union_identity_split: false,
        });
    }

    // Cache miss — parse, differentiate with placeholder mode, and cache.
    // Track full miss (only when shmem is initialized).
    if crate::shmem::is_shmem_available() {
        crate::shmem::TEMPLATE_CACHE_MISSES
            .get()
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    // Definition SQL needs the stream owner's rights; catalog lookups below
    // must retain the extension caller's rights.
    let parse_query = || {
        let parse_start = std::time::Instant::now();
        let mut result = parse_defining_query_full(defining_query)?;
        parser::enrich_vector_aggregates(defining_query, &mut result, false)?;
        let defining_col_types = parser::analyzed_output_column_types(defining_query);
        Ok((
            result,
            defining_col_types,
            parse_start.elapsed().as_millis() as u64,
        ))
    };
    let (result, defining_col_types, parse_elapsed_ms) = match stream_owner {
        Some(st) => crate::refresh::with_stream_owner(st, parse_query)?,
        None => parse_query()?,
    };
    crate::shmem::increment_dvm_parse_ms(parse_elapsed_ms);

    let build_entry = || -> Result<CachedDeltaTemplate, PgTrickleError> {
        let mut source_oids: Vec<u32> = result.tree.source_oids();
        source_oids.extend(result.cte_registry.source_oids());
        source_oids.sort_unstable();
        source_oids.dedup();

        check_ivm_support_with_registry(&result)?;
        row_id::verify_plan_row_id_schema(&result.tree).map_err(|e| {
            PgTrickleError::InvalidArgument(format!("RowIdSchema verification failed: {e}"))
        })?;

        // Generate template with placeholder tokens instead of literal LSNs.
        // Use dummy frontiers — the actual LSN values come from placeholders.
        let is_scan_chain = is_scan_chain_tree(&result.tree);
        let st_scan_payload_identity = is_rowwise_scan_tree(&result.tree);
        let st_user_cols = result.tree.output_columns();
        let has_pgt_count = result.tree.needs_pgt_count();
        let full_identity_expr = row_id_expr_for_tree(defining_query, Some(&result.tree));
        let mut ctx = DiffContext::new(Frontier::new(), Frontier::new())
            .with_placeholders()
            .with_pgt_name(pgt_schema, pgt_name)
            .with_setop_state_relation(crate::setop_state::qualified_state_relation(pgt_id))
            .with_cte_registry(result.cte_registry)
            .with_defining_query(defining_query);
        ctx.st_user_columns = Some(st_user_cols);
        ctx.st_full_row_identity_expr = Some(full_identity_expr);
        ctx.merge_safe_dedup = is_scan_chain;
        ctx.st_scan_payload_identity = st_scan_payload_identity;
        ctx.st_has_pgt_count = has_pgt_count;

        // P2-5: Resolve CDC column ordinals for bitmask filter.
        ctx.set_source_cdc_columns(resolve_cdc_columns_for_sources(&source_oids));
        ctx.set_source_deferred_keys(resolve_deferred_keys_for_sources(&source_oids)?);
        if operators::join::computed_projection_needs_endpoints(&result.tree) {
            ctx.set_builtin_equality_types(match stream_owner {
                Some(st) => crate::refresh::with_stream_owner(st, resolve_builtin_equality_types)?,
                None => resolve_builtin_equality_types()?,
            });
        }

        // A-2: Resolve key columns for value-only UPDATE detection.
        ctx.set_source_key_columns(result.tree.source_key_columns_used());

        // ST-ST-4: Resolve which sources are STs for proper buffer table routing.
        ctx.set_st_source_pgt_ids(resolve_st_source_pgt_ids(&source_oids));

        // CITUS-4: Pre-resolve stable buffer names so the scan generator
        // does not need to call SPI during SQL generation.
        ctx.set_source_buffer_names(resolve_buffer_names_for_sources(&source_oids));
        ctx.set_source_stage_tables(
            source_oids
                .iter()
                .map(|oid| {
                    (
                        *oid,
                        format!(
                            "pg_temp.\"{}\"",
                            crate::refresh::delta_stage::DeltaStage::table_name(pgt_id, *oid)
                        ),
                    )
                })
                .collect(),
        );

        // Cacheable SQL refers to the same stable frontier-aligned source
        // stage name that DeltaStage prepares on every execution.
        ctx.set_source_bound_tables(
            source_oids
                .iter()
                .map(|oid| {
                    (
                        *oid,
                        format!(
                            "pg_temp.{}",
                            diff::quote_ident(
                                &crate::refresh::delta_stage::DeltaStage::bounded_table_name(
                                    pgt_id, *oid
                                )
                            )
                        ),
                    )
                })
                .collect(),
        );

        // Optimization may skip diff_scan (P5 algebraic aggregate fast
        // path), but reconstructed FROMs still reference those leaves.
        ctx.register_all_source_scans(&source_oids)?;

        let mut diff_result = ctx.diff_node(&result.tree)?;
        if let Some(actual_st_cols) =
            resolve_actual_st_output_columns(pgt_schema, pgt_name, stream_owner)
        {
            diff_result = align_diff_result_with_columns(
                &mut ctx,
                diff_result,
                &actual_st_cols,
                &defining_col_types,
            );
        }
        let template_sql = ctx.build_with_query(&diff_result.cte_name);
        let output_columns = diff_result.columns;
        let diff_dedup = diff_result.is_deduplicated;
        let diff_has_key_changed = diff_result.has_key_changed;
        let required_bounded_sources = ctx.required_bounded_sources(&template_sql);

        Ok(CachedDeltaTemplate {
            defining_query_hash: query_hash,
            statistics_epoch: planner::statistics_epoch_for_sources(&source_oids),
            planning_version: planner::TEMPLATE_FORMAT_VERSION,
            delta_sql_template: template_sql,
            output_columns,
            source_oids,
            required_bounded_sources,
            is_deduplicated: diff_dedup,
            has_key_changed: diff_has_key_changed,
            is_all_algebraic: result.tree.is_all_algebraic_agg(),
            last_used: 0,
        })
    };
    let entry = build_entry()?;
    let template_sql = entry.delta_sql_template.clone();
    let output_columns = entry.output_columns.clone();
    let source_oids = entry.source_oids.clone();
    let required_bounded_sources = entry.required_bounded_sources.clone();

    // Store in cache (QW-5: with LRU eviction).
    l1_insert_delta_template(pgt_id, entry.clone());

    // G14-SHC: Persist to L2 (catalog table) for cross-backend sharing.
    let _ = crate::template_cache::store(
        pgt_id,
        query_hash,
        &crate::template_cache::CachedTemplate {
            delta_sql_template: template_sql.clone(),
            output_columns: output_columns.clone(),
            source_oids: source_oids.clone(),
            is_deduplicated: entry.is_deduplicated,
            has_key_changed: entry.has_key_changed,
            is_all_algebraic: entry.is_all_algebraic,
            statistics_epoch: entry.statistics_epoch,
            planning_version: entry.planning_version,
        },
    );

    if crate::shmem::is_shmem_available() {
        // M-6 (v0.55.0): Track delta SQL template size.
        crate::shmem::increment_delta_query_bytes(template_sql.len() as u64);
    }

    // Resolve placeholders for this invocation.
    let delta_sql =
        resolve_delta_template(&template_sql, &source_oids, prev_frontier, new_frontier)?;

    Ok(DeltaQueryResult {
        delta_sql,
        output_columns,
        source_oids,
        required_bounded_sources,
        centroid_meta: None,
        cache_path: DeltaTemplateCachePath::Miss,
        is_deduplicated: entry.is_deduplicated,
        has_key_changed: entry.has_key_changed,
        is_all_algebraic: entry.is_all_algebraic,
        supports_keyed_union_identity_split: false,
    })
}

/// P2-5: Resolve CDC column names for each source table OID.
///
/// Returns a map from `table_oid` → ordered CDC column names. The index
/// in the Vec corresponds to the bit position in the `changed_cols`
/// bitmask stored by the CDC trigger. If resolution fails for a source
/// (e.g. the table was dropped), that OID is simply omitted — the scan
/// operator will skip the bitmask filter for that source.
fn resolve_cdc_columns_for_sources(source_oids: &[u32]) -> HashMap<u32, Vec<String>> {
    let mut map = HashMap::new();
    for &oid in source_oids {
        if let Ok(cols) = crate::cdc::resolve_referenced_column_defs(pgrx::pg_sys::Oid::from(oid)) {
            map.insert(oid, cols.into_iter().map(|(name, _)| name).collect());
        }
    }
    map
}

pub(crate) fn query_needs_endpoint_join_fence(query: &str) -> Result<bool, PgTrickleError> {
    if !query.to_ascii_lowercase().contains("join") {
        return Ok(false);
    }
    parse_defining_query(query)
        .map(|tree| operators::join::computed_projection_needs_endpoints(&tree))
}

pub(crate) fn query_needs_nested_projection_full_fallback(
    query: &str,
) -> Result<bool, PgTrickleError> {
    if !query.to_ascii_lowercase().contains("join") {
        return Ok(false);
    }
    let tree = parse_defining_query(query)?;
    let builtin_equality_types = resolve_builtin_equality_types()?;
    Ok(
        operators::join::computed_projection_needs_nested_join_fallback_with_equality(
            &tree,
            |oid| builtin_equality_types.contains(&oid),
        ),
    )
}

fn resolve_fenced_endpoint_sources(
    sources: &[u32],
    prev_frontier: &Frontier,
    new_frontier: &Frontier,
) -> Result<std::collections::HashSet<u32>, PgTrickleError> {
    let mut fenced = std::collections::HashSet::new();
    for &oid in sources {
        let protected = pgrx::Spi::get_one_with_args::<bool>(
            "WITH RECURSIVE sources(oid) AS (SELECT $1::oid UNION \
                 SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN sources s ON i.inhparent=s.oid) \
             SELECT NOT EXISTS(SELECT 1 FROM sources s WHERE NOT EXISTS(SELECT 1 FROM pg_catalog.pg_locks \
              WHERE relation=s.oid AND pid=pg_backend_pid() AND granted \
                AND mode IN ('ShareLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock'))) \
             AND current_setting('transaction_isolation') IN ('read committed','read uncommitted') \
             AND EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies WHERE source_relid=$1) \
             AND NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_dependencies \
                 WHERE source_relid=$1 AND (source_type<>'TABLE' OR cdc_mode<>'TRIGGER'))",
            &[pgrx::pg_sys::Oid::from(oid).into()],
        ).map_err(|e|PgTrickleError::SpiError(format!("join source {oid} fence admission: {e}")))?.unwrap_or(false);
        if !protected {
            continue;
        }
        let buffer = crate::cdc::buffer_base_name_for_oid(pgrx::pg_sys::Oid::from(oid));
        let schema = diff::quote_ident(&crate::config::pg_trickle_change_buffer_schema());
        let sql = format!(
            "SELECT NOT EXISTS(SELECT 1 FROM {schema}.{} \
                 WHERE (action IN ('I','D','T') AND lsn > $1::pg_lsn) \
                    OR (action='T' AND lsn > $2::pg_lsn))",
            diff::quote_ident(&buffer),
        );
        let new_cut = new_frontier.get_lsn(oid);
        let prev_cut = prev_frontier.get_lsn(oid);
        if pgrx::Spi::get_one_with_args::<bool>(
            &sql,
            &[new_cut.as_str().into(), prev_cut.as_str().into()],
        )
        .map_err(|e| PgTrickleError::SpiError(format!("join source {oid} endpoint fence: {e}")))?
        .unwrap_or(false)
        {
            fenced.insert(oid);
        }
    }
    Ok(fenced)
}

fn resolve_builtin_equality_types() -> Result<std::collections::HashSet<u32>, PgTrickleError> {
    pgrx::Spi::connect(|client| {
        let rows = client
            .select(
                "SELECT o.oprleft::bigint FROM pg_catalog.pg_operator o \
             JOIN pg_catalog.pg_namespace n ON n.oid=o.oprnamespace \
             WHERE n.nspname='pg_catalog' AND o.oprname='=' AND o.oprleft=o.oprright \
               AND o.oprleft IN (16,17,20,21,23,2950) AND pg_catalog.pg_operator_is_visible(o.oid)",
                None,
                &[],
            )
            .map_err(|e| PgTrickleError::SpiError(format!("join equality policy: {e}")))?;
        let mut types = std::collections::HashSet::new();
        for row in rows {
            if let Some(oid) = row
                .get::<i64>(1)
                .map_err(|e| PgTrickleError::SpiError(format!("join equality type: {e}")))?
            {
                types.insert(oid as u32);
            }
        }
        Ok(types)
    })
}

fn resolve_deferred_keys_for_sources(
    source_oids: &[u32],
) -> Result<std::collections::HashSet<u32>, PgTrickleError> {
    let mut deferred = std::collections::HashSet::new();
    for &oid in source_oids {
        let is_deferred = pgrx::Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
             WHERE conrelid=$1 AND contype='p' AND condeferrable)",
            &[pgrx::pg_sys::Oid::from(oid).into()],
        )
        .map_err(|e| PgTrickleError::SpiError(format!("source {oid} key constraints: {e}")))?
        .unwrap_or(false);
        if is_deferred {
            deferred.insert(oid);
        }
    }
    Ok(deferred)
}

/// ST-ST-4: Resolve which source OIDs are stream tables and map them
/// to their upstream `pgt_id`.
///
/// Returns a map of `table_oid → pgt_id` for sources that are stream tables.
/// Base tables (no entry in `pgt_stream_tables`) are not included.
fn resolve_st_source_pgt_ids(source_oids: &[u32]) -> HashMap<u32, i64> {
    let mut map = HashMap::new();
    for &oid in source_oids {
        if let Some(pgt_id) =
            crate::catalog::StreamTableMeta::pgt_id_for_relid(pgrx::pg_sys::Oid::from(oid))
        {
            map.insert(oid, pgt_id);
        }
    }
    map
}

/// CITUS-4: Resolve the change buffer base name for each source OID.
///
/// For base tables (not ST sources), the buffer is named
/// `changes_{stable_name}` in v0.32.0+.  This avoids calling SPI from
/// inside the SQL generator, which would panic in unit-test contexts.
fn resolve_buffer_names_for_sources(source_oids: &[u32]) -> HashMap<u32, String> {
    let mut map = HashMap::new();
    for &oid in source_oids {
        let name = crate::cdc::buffer_base_name_for_oid(pgrx::pg_sys::Oid::from(oid));
        map.insert(oid, name);
    }
    map
}

// ── F4 (v0.37.0): pgVectorMV — reclassify avg/sum on vector columns ─────────

/// Populate parsed aggregate argument types and reclassify pgvector aggregates.
///
/// pgvector overloads the standard `avg(vector)` and `sum(vector)` aggregates.
/// For vector-typed argument columns, the DVM must use the group-rescan strategy
/// (re-aggregating affected groups) instead of the algebraic auxiliary-column
/// strategy (which generates `COALESCE(st.col, 0) + delta` — invalid for vectors).
pub(crate) fn annotate_aggregate_arguments(
    tree: &mut parser::OpTree,
    argument_types: &HashMap<i32, u32>,
    vector_cols: &HashMap<i32, parser::AnalyzedAggregateArgument>,
    found: &mut bool,
) {
    use parser::{AggFunc, OpTree};
    match tree {
        OpTree::Aggregate {
            aggregates, child, ..
        } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found);
            for agg in aggregates.iter_mut() {
                let location = agg
                    .analyzed_argument
                    .as_ref()
                    .map(|arg| arg.location)
                    .or_else(|| {
                        agg.statistical_support
                            .as_ref()
                            .and_then(|support| support.parse_location)
                    });
                let Some(location) = location else {
                    continue;
                };
                if (matches!(agg.function, AggFunc::Sum | AggFunc::Avg)
                    || agg.function.needs_sum_of_squares())
                    && let Some(type_oid) = argument_types.get(&location)
                    && *type_oid != 0
                {
                    agg.analyzed_argument = Some(parser::AnalyzedAggregateArgument {
                        location,
                        type_oid: *type_oid,
                        typmod: -1,
                        type_schema: String::new(),
                        type_name: String::new(),
                    });
                }
                let Some(metadata) = vector_cols.get(&location) else {
                    continue;
                };
                *found = true;
                agg.analyzed_argument = Some(metadata.clone());
                agg.function = match agg.function {
                    AggFunc::Avg => AggFunc::VectorAvg,
                    AggFunc::Sum => AggFunc::VectorSum,
                    _ => continue,
                };
            }
        }
        OpTree::Filter { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::Project { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::InnerJoin { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::LeftJoin { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::FullJoin { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::SemiJoin { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::AntiJoin { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::Window { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::Distinct { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::Subquery { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::LateralFunction { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::LateralSubquery { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::ScalarSubquery { child, .. } => {
            annotate_aggregate_arguments(child, argument_types, vector_cols, found)
        }
        OpTree::UnionAll { children, .. } => {
            for c in children.iter_mut() {
                annotate_aggregate_arguments(c, argument_types, vector_cols, found);
            }
        }
        OpTree::Intersect { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::Except { left, right, .. } => {
            annotate_aggregate_arguments(left, argument_types, vector_cols, found);
            annotate_aggregate_arguments(right, argument_types, vector_cols, found);
        }
        OpTree::CteScan { body, .. } => {
            if let Some(b) = body.as_mut() {
                annotate_aggregate_arguments(b, argument_types, vector_cols, found);
            }
        }
        OpTree::RecursiveCte {
            base, recursive, ..
        } => {
            annotate_aggregate_arguments(base, argument_types, vector_cols, found);
            annotate_aggregate_arguments(recursive, argument_types, vector_cols, found);
        }
        // Leaf nodes (Scan, RecursiveSelfRef, ConstantSelect, Values, etc.)
        _ => {}
    }
}

/// Return dimensions only for aggregates directly exposed by the output tree.
/// Nested expressions and aliases need lineage proof before narrowing a type.
#[cfg(feature = "pg18")]
pub(crate) fn extract_vector_agg_output_dims(tree: &parser::OpTree) -> Vec<(String, i32, String)> {
    use parser::{AggFunc, OpTree};
    let mut current = tree;
    while let OpTree::Filter { child, .. } = current {
        current = child;
    }
    let OpTree::Aggregate { aggregates, .. } = current else {
        return Vec::new();
    };
    aggregates
        .iter()
        .filter_map(|agg| {
            if !matches!(agg.function, AggFunc::VectorAvg | AggFunc::VectorSum) {
                return None;
            }
            let arg = agg.analyzed_argument.as_ref()?;
            if arg.typmod <= 0 || arg.type_schema.is_empty() {
                return None;
            }
            Some((
                agg.alias.clone(),
                arg.typmod,
                format!(
                    "{}.{}",
                    crate::dvm::diff::quote_ident(&arg.type_schema),
                    crate::dvm::diff::quote_ident(&arg.type_name)
                ),
            ))
        })
        .collect()
}

#[cfg(not(feature = "pg18"))]
pub(crate) fn extract_vector_agg_output_dims(_tree: &parser::OpTree) -> Vec<(String, i32, String)> {
    Vec::new()
}

/// Check whether a defining query needs the `__pgt_count` auxiliary column
/// (the top-level operator is Aggregate or Distinct).
///
/// Uses a lightweight parse — no SPI or database access required.
pub fn query_needs_pgt_count(defining_query: &str) -> bool {
    parse_defining_query(defining_query)
        .map(|tree| tree.needs_pgt_count())
        .unwrap_or(false)
}

/// Resolve aggregate auxiliary columns under the defining query's owner context.
type AggregateAuxColumns = (Vec<(String, String, String)>, Vec<(String, String)>);

pub(crate) fn query_aggregate_aux_columns(
    defining_query: &str,
) -> Result<AggregateAuxColumns, PgTrickleError> {
    let mut result = parse_defining_query_full(defining_query)?;
    parser::enrich_vector_aggregates(defining_query, &mut result, false)?;
    Ok((
        result.tree.avg_aux_columns(),
        result.tree.nonnull_aux_columns(),
    ))
}

/// Extract AVG auxiliary column definitions without requiring a backend.
pub fn query_avg_aux_columns(defining_query: &str) -> Vec<(String, String, String)> {
    parse_defining_query(defining_query)
        .map(|tree| tree.avg_aux_columns())
        .unwrap_or_default()
}

/// Returns `(sum2_col_name, arg_sql)` tuples for each non-DISTINCT STDDEV/VAR
/// aggregate that needs a sum-of-squares auxiliary column. Empty if none.
pub fn query_sum2_aux_columns(defining_query: &str) -> Vec<(String, String)> {
    parse_defining_query(defining_query)
        .map(|tree| tree.sum2_aux_columns())
        .unwrap_or_default()
}

/// Returns `(col_name, arg_sql)` tuples for each cross-product auxiliary
/// column needed by CORR/COVAR/REGR_* aggregates (P3-2). Empty if none.
pub fn query_covar_aux_columns(defining_query: &str) -> Vec<(String, String)> {
    parse_defining_query(defining_query)
        .map(|tree| tree.covar_aux_columns())
        .unwrap_or_default()
}

/// Return PostgreSQL's analyzed accumulator type for each statistical
/// auxiliary column.
pub fn query_statistical_aux_types(defining_query: &str) -> Vec<(String, String)> {
    parse_defining_query(defining_query)
        .map(|tree| tree.statistical_aux_types())
        .unwrap_or_default()
}

/// Extract SUM nonnull auxiliary columns without requiring a backend.
pub fn query_nonnull_aux_columns(defining_query: &str) -> Vec<(String, String)> {
    parse_defining_query(defining_query)
        .map(|tree| tree.nonnull_aux_columns())
        .unwrap_or_default()
}

/// Check whether a defining query is an INTERSECT or EXCEPT that has the
/// legacy/private dual-count state shape (`__pgt_count_l`, `__pgt_count_r`).
pub fn query_needs_dual_count(defining_query: &str) -> bool {
    parse_defining_query(defining_query)
        .map(|tree| tree.needs_dual_count())
        .unwrap_or(false)
}

/// Check whether a defining query is a UNION (without ALL) that needs
/// deduplicated counting via a wrapped UNION ALL.
pub fn query_needs_union_dedup_count(defining_query: &str) -> bool {
    parse_defining_query(defining_query)
        .map(|tree| tree.needs_union_dedup_count())
        .unwrap_or(false)
}

/// Check whether the defining query contains a join whose output does not
/// include primary key columns from both sides.
///
/// When `true`, the `__pgt_row_id` hash computed from output columns cannot
/// uniquely identify every join result row. The storage index must be
/// non-unique and the keyless refresh strategy should be used.
pub fn query_has_incomplete_join_pk(defining_query: &str) -> bool {
    parse_defining_query(defining_query)
        .map(|tree| tree.has_incomplete_join_pk())
        .unwrap_or(false)
}

pub(crate) fn row_identity_domain(tree: &parser::OpTree) -> &'static str {
    match tree {
        parser::OpTree::Scan { pk_columns, .. } if pk_columns.is_empty() => "KEYLESS_ROW",
        parser::OpTree::Aggregate { .. } => "GROUP_KEY",
        parser::OpTree::Distinct { .. }
        | parser::OpTree::Intersect { .. }
        | parser::OpTree::Except { .. } => "SET_KEY",
        parser::OpTree::InnerJoin { .. }
        | parser::OpTree::LeftJoin { .. }
        | parser::OpTree::FullJoin { .. } => "JOIN_KEY",
        parser::OpTree::Window { .. } => "WINDOW_KEY",
        parser::OpTree::Filter { child, .. }
        | parser::OpTree::Project { child, .. }
        | parser::OpTree::Subquery { child, .. } => row_identity_domain(child),
        _ => "SCAN_KEY",
    }
}

/// Build the row identity shared by initial and differential window results.
pub(crate) fn window_row_identity_expr(row_alias: &str, key_columns: &[String]) -> String {
    let expressions = if key_columns.is_empty() {
        vec!["'__singleton_window'::text".to_string()]
    } else {
        key_columns
            .iter()
            .map(|column| format!("{row_alias}.{}", diff::quote_ident(column)))
            .collect()
    };
    crate::hash::build_row_identity_expr("WINDOW_KEY", &expressions)
}

#[cfg(any(not(test), feature = "pg_test"))]
fn query_target_column_types(query: &str) -> Option<std::collections::HashMap<String, u32>> {
    use pgrx::PgList;
    use pgrx::pg_sys;
    use std::collections::HashMap;
    use std::ffi::CStr;
    use std::panic::AssertUnwindSafe;

    let c_sql = std::ffi::CString::new(query).ok()?;
    // SAFETY: parser and analyzer run inside a PostgreSQL backend memory context.
    unsafe {
        pgrx::PgTryBuilder::new(AssertUnwindSafe(|| {
            let raw_list =
                pg_sys::raw_parser(c_sql.as_ptr(), pg_sys::RawParseMode::RAW_PARSE_DEFAULT);
            let stmts = PgList::<pg_sys::RawStmt>::from_pg(raw_list);
            let raw_stmt = stmts.get_ptr(0)?;
            let query_node = pg_sys::parse_analyze_fixedparams(
                raw_stmt,
                c_sql.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null_mut(),
            );
            if query_node.is_null() {
                return None;
            }
            let target_list = PgList::<pg_sys::TargetEntry>::from_pg((*query_node).targetList);
            let mut map = HashMap::new();
            for (index, tle_ptr) in target_list.iter_ptr().enumerate() {
                if tle_ptr.is_null() {
                    continue;
                }
                let tle = &*tle_ptr;
                if tle.resjunk {
                    continue;
                }
                let name = if !tle.resname.is_null() {
                    CStr::from_ptr(tle.resname).to_string_lossy().into_owned()
                } else {
                    format!("column_{}", index + 1)
                };
                let type_oid = if tle.expr.is_null() {
                    0
                } else {
                    pg_sys::exprType(tle.expr as *const pg_sys::Node).to_u32()
                };
                map.insert(name, type_oid);
            }
            Some(map)
        }))
        .catch_others(|_| None)
        .execute()
    }
}

#[cfg(all(test, not(feature = "pg_test")))]
fn query_target_column_types(_query: &str) -> Option<std::collections::HashMap<String, u32>> {
    None
}

fn key_cols_have_unsupported_types(defining_query: &str, key_cols: &[String]) -> bool {
    if let Some(col_types) = query_target_column_types(defining_query) {
        let registry = crate::dvm::row_id_v2::TypeRegistry::new();
        for col in key_cols {
            if let Some((_, &type_oid)) =
                col_types.iter().find(|(k, _)| k.eq_ignore_ascii_case(col))
                && registry
                    .validate_type(
                        col,
                        type_oid,
                        crate::dvm::row_id_v2::SUPPORTED_POSTGRES_MAJORS[0],
                    )
                    .is_err()
            {
                return true;
            }
        }
    }
    false
}

/// Generate a SQL expression for computing `__pgt_row_id` from a subquery
/// aliased as `sub`, matching the hash formula used by the delta query.
///
/// Returns an expression like `pgtrickle.pg_trickle_hash(sub."id"::text)` for scan PK,
/// `pgtrickle.pg_trickle_hash(sub."region"::text)` for aggregate GROUP BY, etc.
///
/// Falls back to `pgtrickle.pg_trickle_hash(row_to_json(sub)::text)` for queries whose
/// row-id computation is too complex (joins, union all).
pub fn row_id_expr_for_query(defining_query: &str) -> String {
    let tree = parse_defining_query(defining_query).ok();
    row_id_expr_for_tree(defining_query, tree.as_ref())
}

pub fn row_id_expr_for_query_and_complete_output(
    defining_query: &str,
    output_columns: &[String],
) -> (String, bool) {
    let tree = parse_defining_query(defining_query).ok();
    let covers_output = tree
        .as_ref()
        .is_some_and(|tree| row_id_covers_output(tree, output_columns));
    (
        row_id_expr_for_tree(defining_query, tree.as_ref()),
        covers_output,
    )
}

pub(crate) fn row_id_covers_output(tree: &parser::OpTree, output_columns: &[String]) -> bool {
    row_identity_domain(tree) != "WINDOW_KEY"
        && tree
            .row_id_key_columns()
            .is_some_and(|keys| row_id_keys_match_output(&keys, output_columns))
}

fn row_id_keys_match_output(key_columns: &[String], output_columns: &[String]) -> bool {
    if key_columns.len() != output_columns.len() {
        return false;
    }
    let mut key_columns = key_columns.to_vec();
    let mut output_columns = output_columns.to_vec();
    key_columns.sort_unstable();
    output_columns.sort_unstable();
    key_columns == output_columns
}

pub(crate) fn row_id_expr_for_tree(defining_query: &str, tree: Option<&parser::OpTree>) -> String {
    let key_cols = tree.and_then(parser::OpTree::row_id_key_columns);
    let domain = tree.map(row_identity_domain).unwrap_or("SCAN_KEY");
    row_id_expr_for_tree_with_cols(defining_query, tree, key_cols.as_deref(), None, domain)
}

fn row_id_expr_for_tree_with_cols(
    defining_query: &str,
    tree: Option<&parser::OpTree>,
    key_cols: Option<&[String]>,
    sub_cols_override: Option<&[String]>,
    domain: &str,
) -> String {
    match key_cols {
        Some(cols) if domain == "WINDOW_KEY" => window_row_identity_expr("sub", cols),
        Some(cols)
            if !cols.is_empty() && !key_cols_have_unsupported_types(defining_query, cols) =>
        {
            let hash_cols = sub_cols_override.unwrap_or(cols);
            if hash_cols.len() == 1 {
                format!(
                    "pgtrickle.encode_row_id_v3('{domain}', ROW(sub.{}))",
                    diff::quote_ident(&hash_cols[0]),
                )
            } else {
                let array_items: Vec<String> = hash_cols
                    .iter()
                    .map(|c| format!("sub.{}", diff::quote_ident(c)))
                    .collect();
                crate::hash::build_row_identity_expr(domain, &array_items)
            }
        }
        _ => {
            // Scalar aggregate (no GROUP BY): use singleton sentinel hash
            // matching the differential delta's __singleton_group row_id.
            // Without this, FULL refresh would use row_to_json hashing
            // while DIFF uses '__singleton_group', causing __pgt_row_id
            // mismatch and phantom row insertion.
            if tree.is_some_and(is_scalar_aggregate_root) {
                "pgtrickle.encode_row_id_v3('GROUP_KEY', ROW('__singleton_group'::text))"
                    .to_string()
            } else {
                // Fallback for complex queries (joins, union all, etc.).
                // Preserve the complete visible row as the identity; duplicate
                // rows are handled by the non-unique/counting path.
                "pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(row_to_json(sub)::text))".to_string()
            }
        }
    }
}

/// Build the INSERT body used to materialize a defining query during a FULL
/// refresh.  Set-operation tables use this direct shape so only the defining
/// query's columns are written; branch multiplicity state is not part of the
/// user-facing storage relation.
pub fn direct_full_refresh_insert_body(
    defining_query: &str,
    materialization_query: &str,
) -> String {
    let row_id_expr = row_id_expr_for_query(defining_query);
    direct_full_refresh_insert_body_with_row_id(&row_id_expr, materialization_query)
}

fn direct_full_refresh_insert_body_with_row_id(
    row_id_expr: &str,
    materialization_query: &str,
) -> String {
    format!("SELECT {row_id_expr} AS __pgt_row_id, sub.* FROM ({materialization_query}) sub")
}

/// Check whether the root of an OpTree is a scalar aggregate (GROUP BY
/// with no columns). Looks through transparent wrappers (Filter, Project,
/// Subquery) to find the Aggregate node.
fn is_scalar_aggregate_root(tree: &parser::OpTree) -> bool {
    match tree {
        parser::OpTree::Aggregate { group_by, .. } => group_by.is_empty(),
        parser::OpTree::Filter { child, .. }
        | parser::OpTree::Project { child, .. }
        | parser::OpTree::Subquery { child, .. } => is_scalar_aggregate_root(child),
        _ => false,
    }
}

/// For UNION ALL queries — including `SELECT * FROM <view/subquery>` and
/// `WHERE`-filtered wrappers around a `UNION ALL` — generate a full-refresh
/// SELECT SQL that computes per-branch child-prefixed row IDs matching the
/// delta query's formula.
///
/// Returns `None` if the query is not a `UNION ALL` (or transparent
/// `Filter`/`Subquery` wrapper over one) or if the branches cannot be
/// decomposed (e.g., a branch has no deterministic identity).
///
/// The returned SQL is a SELECT producing `__pgt_row_id` plus user columns,
/// ready to be prefixed with `INSERT INTO schema.table`.
pub fn try_union_all_refresh_sql(defining_query: &str) -> Option<String> {
    let tree = parse_defining_query(defining_query).ok()?;
    build_union_all_refresh_sql_for_tree(defining_query, &tree, &[])
}

fn build_union_all_refresh_sql_for_tree(
    query_sql: &str,
    tree: &parser::OpTree,
    outer_withs: &[&str],
) -> Option<String> {
    if !matches!(
        parser::unwrap_transparent(tree),
        parser::OpTree::UnionAll { .. }
    ) {
        return None;
    }

    let trimmed = strip_outer_parens(query_sql)?;
    let (with_prefix, body_sql) = match split_leading_with_clause(trimmed) {
        Some((with_sql, rest)) => (Some(with_sql), strip_outer_parens(rest)?),
        None => (None, trimmed),
    };
    let mut all_withs: Vec<&str> = outer_withs.to_vec();
    if let Some(w) = with_prefix {
        all_withs.push(w);
    }

    let select_sql = match tree {
        parser::OpTree::UnionAll { children } => {
            let union_body = strip_trailing_order_by(body_sql)?;
            let branches = split_top_level_union_all(union_body)?;
            if branches.len() != children.len() {
                return None;
            }
            let mut parts = Vec::with_capacity(branches.len());
            for (i, (branch_sql, child_tree)) in branches.iter().zip(children).enumerate() {
                let branch_query_for_types = combine_with_prefixes(&all_withs, branch_sql);
                parts.push(build_union_all_branch_refresh_sql_with_outer(
                    i + 1,
                    branch_sql,
                    &branch_query_for_types,
                    child_tree,
                    &all_withs,
                )?);
            }
            parts.join("\nUNION ALL\n")
        }
        parser::OpTree::Filter { .. } | parser::OpTree::Subquery { .. } => {
            let layer = parse_select_star_subquery_layer(body_sql)?;
            let (alias, column_aliases, inner_tree) = if layer.where_sql.is_some() {
                let parser::OpTree::Filter { child, .. } = tree else {
                    return None;
                };
                let parser::OpTree::Subquery {
                    alias,
                    column_aliases,
                    child: inner_tree,
                } = child.as_ref()
                else {
                    return None;
                };
                (alias, column_aliases, inner_tree.as_ref())
            } else {
                let parser::OpTree::Subquery {
                    alias,
                    column_aliases,
                    child: inner_tree,
                } = tree
                else {
                    return None;
                };
                (alias, column_aliases, inner_tree.as_ref())
            };
            let inner_refresh_sql =
                build_union_all_refresh_sql_for_tree(layer.inner_sql, inner_tree, &all_withs)?;
            let alias_ident = diff::quote_ident(alias);
            let from_clause = if column_aliases.is_empty() {
                format!("({inner_refresh_sql}) AS {alias_ident}")
            } else {
                let mut col_list = Vec::with_capacity(1 + column_aliases.len());
                col_list.push("\"__pgt_row_id\"".to_string());
                col_list.extend(column_aliases.iter().map(|c| diff::quote_ident(c)));
                format!(
                    "({inner_refresh_sql}) AS {alias_ident}({})",
                    col_list.join(", ")
                )
            };
            match layer.where_sql {
                Some(pred) => format!("SELECT * FROM {from_clause} WHERE {pred}"),
                None => format!("SELECT * FROM {from_clause}"),
            }
        }
        _ => return None,
    };

    Some(match with_prefix {
        Some(with_sql) => format!("{with_sql}\n{select_sql}"),
        None => select_sql,
    })
}

fn combine_with_prefixes(with_prefixes: &[&str], branch_sql: &str) -> String {
    match with_prefixes {
        [] => branch_sql.to_string(),
        [w] => format!("{w} {branch_sql}"),
        _ => {
            let mut sql = branch_sql.to_string();
            for w in with_prefixes.iter().rev() {
                sql = format!("{w} SELECT * FROM ({sql}) __pgt_type_probe");
            }
            sql
        }
    }
}

fn build_union_all_branch_refresh_sql_with_outer(
    idx: usize,
    branch_sql: &str,
    branch_query_for_types: &str,
    tree: &parser::OpTree,
    outer_withs: &[&str],
) -> Option<String> {
    if matches!(
        parser::unwrap_transparent(tree),
        parser::OpTree::UnionAll { .. }
    ) {
        let inner_sql = build_union_all_refresh_sql_for_tree(branch_sql, tree, outer_withs)?;
        let branch_cols = tree.output_columns();
        let unique_cols = diff::unique_positional_column_names(&branch_cols);
        let mut sub_aliases = Vec::with_capacity(1 + unique_cols.len());
        sub_aliases.push("\"__pgt_row_id\"".to_string());
        sub_aliases.extend(unique_cols.iter().map(|c| diff::quote_ident(c)));
        let row_id_expr = crate::hash::build_row_identity_expr(
            "SET_KEY",
            &[format!("{idx}::int4"), "sub.\"__pgt_row_id\"".to_string()],
        );
        let user_cols = unique_cols
            .iter()
            .zip(&branch_cols)
            .map(|(u, orig)| {
                if u == orig {
                    format!("sub.{}", diff::quote_ident(u))
                } else {
                    format!(
                        "sub.{} AS {}",
                        diff::quote_ident(u),
                        diff::quote_ident(orig)
                    )
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Some(format!(
            "SELECT {row_id_expr} AS __pgt_row_id, {user_cols} FROM ({inner_sql}) sub({})",
            sub_aliases.join(", "),
        ));
    }

    build_union_all_branch_refresh_sql(idx, branch_sql, branch_query_for_types, tree)
}

fn build_union_all_branch_refresh_sql(
    idx: usize,
    branch_sql: &str,
    branch_query_for_types: &str,
    tree: &parser::OpTree,
) -> Option<String> {
    let branch_cols = tree.output_columns();
    let has_dups = diff::has_duplicate_column_names(&branch_cols);
    let has_synth = branch_cols.iter().any(|c| is_synthetic_column_name(c));

    let (sub_clause, child_hash) = match tree.row_id_key_positions() {
        Some(key_positions) => {
            let key_cols: Vec<String> = key_positions
                .iter()
                .map(|&pos| branch_cols.get(pos).cloned())
                .collect::<Option<Vec<_>>>()?;

            // Unnamed expressions (e.g. `id + 1`) receive parser-internal
            // aliases (`col_0`, `col_1`) while PostgreSQL names them
            // `?column?`. Alias `sub(...)` positionally whenever duplicates or
            // synthetic key names are present so `sub.<col>` resolves cleanly.
            let need_positional_aliases =
                has_dups || key_cols.iter().any(|c| is_synthetic_column_name(c));
            let (sub_clause, mapped_key_cols) = if need_positional_aliases {
                let unique_cols = diff::unique_positional_column_names(&branch_cols);
                let mapped: Vec<String> = key_positions
                    .iter()
                    .map(|&pos| unique_cols.get(pos).cloned())
                    .collect::<Option<Vec<_>>>()?;
                let alias_list = unique_cols
                    .iter()
                    .map(|c| diff::quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                (format!("({branch_sql}) sub({alias_list})"), Some(mapped))
            } else {
                (format!("({branch_sql}) sub"), None)
            };

            // Keep the branch identity formula aligned with its differential DVM.
            // A branch can be keyless, a join, a window, or a scalar aggregate;
            // these use different domains and some need a non-column sentinel.
            let child_hash = row_id_expr_for_tree_with_cols(
                branch_query_for_types,
                Some(tree),
                Some(&key_cols),
                mapped_key_cols.as_deref(),
                row_identity_domain(tree),
            );
            (sub_clause, child_hash)
        }
        None if matches!(
            parser::unwrap_transparent(tree),
            parser::OpTree::Project { .. }
        ) =>
        {
            // A Project branch returning `None` (e.g. over an inlined view with
            // a dropped or non-trivial transformed key) computes a SYNTHETIC
            // row_to_json identity in `diff_project`, wrapped in SET_KEY(idx)
            // by `diff_union_all`. Mirror that exact formula here so FULL and
            // DIFFERENTIAL row IDs always agree.
            let (sub_clause, row_json_expr) = if has_dups || has_synth {
                let unique_cols = diff::unique_positional_column_names(&branch_cols);
                let alias_list = unique_cols
                    .iter()
                    .map(|c| diff::quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let select_list = unique_cols
                    .iter()
                    .zip(&branch_cols)
                    .map(|(u, orig)| {
                        if u == orig {
                            format!("sub.{}", diff::quote_ident(u))
                        } else {
                            format!(
                                "sub.{} AS {}",
                                diff::quote_ident(u),
                                diff::quote_ident(orig)
                            )
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                (
                    format!("({branch_sql}) sub({alias_list})"),
                    format!(
                        "(SELECT row_to_json(__pgt_project_row)::text FROM (SELECT {select_list}) AS __pgt_project_row)"
                    ),
                )
            } else {
                (
                    format!("({branch_sql}) sub"),
                    "row_to_json(sub)::text".to_string(),
                )
            };
            let child_hash =
                format!("pgtrickle.encode_row_id_v3('SYNTHETIC', ROW({row_json_expr}))");
            (sub_clause, child_hash)
        }
        None => return None,
    };

    // Wrap with branch prefix (matching diff_union_all's idx = i + 1).
    let row_id_expr =
        crate::hash::build_row_identity_expr("SET_KEY", &[format!("{idx}::int4"), child_hash]);

    Some(format!(
        "SELECT {row_id_expr} AS __pgt_row_id, sub.* FROM {sub_clause}",
    ))
}

fn has_keyword_at(bytes: &[u8], pos: usize, keyword: &[u8]) -> bool {
    let end = pos + keyword.len();
    bytes.len() >= end
        && bytes[pos..end].eq_ignore_ascii_case(keyword)
        && (pos == 0 || !(bytes[pos - 1].is_ascii_alphanumeric() || bytes[pos - 1] == b'_'))
        && (end >= bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_'))
}

/// Advance past PostgreSQL whitespace and comments (`--...\n` and nested
/// `/*...*/`) starting at byte index `pos`. Returns `Err(())` if a block
/// comment is left unclosed.
fn skip_pg_ws_and_comments(bytes: &[u8], mut pos: usize) -> Result<usize, ()> {
    let len = bytes.len();
    while pos < len {
        if bytes[pos].is_ascii_whitespace() {
            pos += 1;
        } else if bytes[pos..].starts_with(b"--") {
            pos += 2;
            while pos < len && bytes[pos] != b'\n' {
                pos += 1;
            }
        } else if bytes[pos..].starts_with(b"/*") {
            pos += 2;
            let mut depth = 1_usize;
            while pos < len && depth > 0 {
                if bytes[pos..].starts_with(b"/*") {
                    depth += 1;
                    pos += 2;
                } else if bytes[pos..].starts_with(b"*/") {
                    depth -= 1;
                    pos += 2;
                } else {
                    pos += 1;
                }
            }
            if depth != 0 {
                return Err(());
            }
        } else {
            break;
        }
    }
    Ok(pos)
}

/// If `sql` at byte index `pos` starts a PostgreSQL non-token span (whitespace,
/// `--` line comment, nested `/*...*/` block comment, `E'...'` escape string,
/// `'...'` string, `"..."` identifier, or `$tag$...$tag$` dollar-quoted string),
/// return `Ok(Some(next_pos))` positioned right after the span.
///
/// Returns `Ok(None)` for ordinary SQL code bytes (such as `(`, `)`, keywords,
/// or `$1` positional parameters). Returns `Err(())` when a literal,
/// identifier, dollar-quoted body, or block comment is unclosed.
fn skip_pg_non_code_span(sql: &str, pos: usize) -> Result<Option<usize>, ()> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    if pos >= len {
        return Ok(None);
    }

    if bytes[pos].is_ascii_whitespace()
        || bytes[pos..].starts_with(b"--")
        || bytes[pos..].starts_with(b"/*")
    {
        return skip_pg_ws_and_comments(bytes, pos).map(Some);
    }

    // Escape string literal `E'...'` / `e'...'` at word boundary.
    if (bytes[pos] == b'e' || bytes[pos] == b'E')
        && pos + 1 < len
        && bytes[pos + 1] == b'\''
        && (pos == 0 || !(bytes[pos - 1].is_ascii_alphanumeric() || bytes[pos - 1] == b'_'))
    {
        let mut i = pos + 2;
        while i < len {
            if bytes[i] == b'\\' {
                if i + 1 >= len {
                    return Err(());
                }
                i += 2;
            } else if bytes[i] == b'\'' {
                i += 1;
                if i < len && bytes[i] == b'\'' {
                    i += 1;
                    continue;
                }
                return Ok(Some(i));
            } else {
                i += 1;
            }
        }
        return Err(());
    }

    // Standard single-quoted string `'...'` (doubled quotes escape quotes).
    if bytes[pos] == b'\'' {
        let mut i = pos + 1;
        while i < len {
            if bytes[i] == b'\'' {
                i += 1;
                if i < len && bytes[i] == b'\'' {
                    i += 1;
                    continue;
                }
                return Ok(Some(i));
            }
            i += 1;
        }
        return Err(());
    }

    // Quoted identifier `"..."` (doubled quotes escape quotes).
    if bytes[pos] == b'"' {
        let mut i = pos + 1;
        while i < len {
            if bytes[i] == b'"' {
                i += 1;
                if i < len && bytes[i] == b'"' {
                    i += 1;
                    continue;
                }
                return Ok(Some(i));
            }
            i += 1;
        }
        return Err(());
    }

    // Dollar-quoted string `$tag$...$tag$` (`$1` placeholders are left as code).
    if bytes[pos] == b'$' {
        let mut j = pos + 1;
        while j < len && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
            j += 1;
        }
        if j < len && bytes[j] == b'$' {
            let tag = &bytes[pos + 1..j];
            if tag.is_empty() || !tag[0].is_ascii_digit() {
                let end = j + 1;
                let delimiter = &sql[pos..end];
                let Some(close) = sql[end..].find(delimiter) else {
                    return Err(());
                };
                return Ok(Some(end + close + delimiter.len()));
            }
        }
    }

    Ok(None)
}

/// Split a leading `WITH [RECURSIVE] ...` clause from a query at `depth == 0`.
/// Returns `(with_prefix, body)` if the query begins with `WITH`, else `None`.
/// Fails closed (`None`) on unclosed literals/comments, unbalanced
/// parentheses, or `SEARCH` / `CYCLE` clauses.
fn split_leading_with_clause(query: &str) -> Option<(&str, &str)> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let start = skip_pg_ws_and_comments(bytes, 0).ok()?;
    if !has_keyword_at(bytes, start, b"WITH") {
        return None;
    }

    let mut i = start + 4;
    let mut depth: i32 = 0;

    while i < len {
        if let Some(next) = skip_pg_non_code_span(query, i).ok()? {
            i = next;
            continue;
        }

        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
                if depth == 0 {
                    let after = skip_pg_ws_and_comments(bytes, i + 1).ok()?;
                    if after < len {
                        if has_keyword_at(bytes, after, b"AS") {
                            // Closing paren of CTE column alias list
                            // `cte(c1, c2) /* comment */ AS (...)`.
                            i = after + 2;
                            continue;
                        }
                        if bytes[after] == b',' {
                            i = after + 1;
                            continue;
                        }
                        if has_keyword_at(bytes, after, b"SEARCH")
                            || has_keyword_at(bytes, after, b"CYCLE")
                        {
                            return None;
                        }
                        return Some((query[..i + 1].trim(), query[after..].trim()));
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }

    None
}

struct SelectStarSubqueryLayer<'a> {
    inner_sql: &'a str,
    where_sql: Option<&'a str>,
}

fn find_matching_paren(sql: &str, open_pos: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if bytes.get(open_pos) != Some(&b'(') {
        return None;
    }
    let mut i = open_pos + 1;
    let mut depth: i32 = 1;
    while i < bytes.len() {
        if let Some(next) = skip_pg_non_code_span(sql, i).ok()? {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn strip_outer_parens(mut sql: &str) -> Option<&str> {
    loop {
        sql = sql.trim();
        let bytes = sql.as_bytes();
        let start = skip_pg_ws_and_comments(bytes, 0).ok()?;
        if start < bytes.len() && bytes[start] == b'(' {
            let close = find_matching_paren(sql, start)?;
            let after = skip_pg_ws_and_comments(bytes, close + 1).ok()?;
            if after == bytes.len() {
                sql = &sql[start + 1..close];
                continue;
            }
        }
        return Some(sql);
    }
}

fn has_forbidden_top_level_clause(bytes: &[u8], pos: usize) -> bool {
    bytes[pos] == b';'
        || [
            b"GROUP".as_slice(),
            b"HAVING".as_slice(),
            b"WINDOW".as_slice(),
            b"LIMIT".as_slice(),
            b"OFFSET".as_slice(),
            b"FETCH".as_slice(),
            b"FOR".as_slice(),
            b"UNION".as_slice(),
            b"INTERSECT".as_slice(),
            b"EXCEPT".as_slice(),
        ]
        .iter()
        .any(|kw| has_keyword_at(bytes, pos, kw))
}

fn validate_trailing_order_by_tail(sql: &str, order_pos: usize) -> Option<()> {
    let bytes = sql.as_bytes();
    let by_pos = skip_pg_ws_and_comments(bytes, order_pos + 5).ok()?;
    if !has_keyword_at(bytes, by_pos, b"BY") {
        return None;
    }
    let mut i = skip_pg_ws_and_comments(bytes, by_pos + 2).ok()?;
    if i >= bytes.len() {
        return None;
    }
    let mut depth: i32 = 0;
    while i < bytes.len() {
        if let Some(next) = skip_pg_non_code_span(sql, i).ok()? {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            _ if depth == 0 && has_forbidden_top_level_clause(bytes, i) => return None,
            _ => {}
        }
        i += 1;
    }
    (depth == 0).then_some(())
}

fn strip_trailing_order_by(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut depth: i32 = 0;
    while i < bytes.len() {
        if let Some(next) = skip_pg_non_code_span(sql, i).ok()? {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            _ if depth == 0 && has_keyword_at(bytes, i, b"ORDER") => {
                validate_trailing_order_by_tail(sql, i)?;
                return Some(sql[..i].trim());
            }
            _ => {}
        }
        i += 1;
    }
    (depth == 0).then_some(sql.trim())
}

fn skip_pg_identifier(sql: &str, pos: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if pos >= bytes.len() {
        return None;
    }
    if bytes[pos] == b'"' {
        return skip_pg_non_code_span(sql, pos).ok()?;
    }
    if bytes[pos].is_ascii_alphabetic() || bytes[pos] == b'_' || !bytes[pos].is_ascii() {
        let mut i = pos + 1;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric()
                || bytes[i] == b'_'
                || bytes[i] == b'$'
                || !bytes[i].is_ascii())
        {
            i += 1;
        }
        return Some(i);
    }
    None
}

fn is_clause_boundary_after_from(bytes: &[u8], pos: usize) -> bool {
    matches!(bytes[pos], b',' | b';' | b')' | b'(')
        || [
            b"WHERE".as_slice(),
            b"GROUP".as_slice(),
            b"HAVING".as_slice(),
            b"WINDOW".as_slice(),
            b"ORDER".as_slice(),
            b"LIMIT".as_slice(),
            b"OFFSET".as_slice(),
            b"FETCH".as_slice(),
            b"FOR".as_slice(),
            b"UNION".as_slice(),
            b"INTERSECT".as_slice(),
            b"EXCEPT".as_slice(),
            b"JOIN".as_slice(),
            b"LEFT".as_slice(),
            b"RIGHT".as_slice(),
            b"FULL".as_slice(),
            b"INNER".as_slice(),
            b"OUTER".as_slice(),
            b"CROSS".as_slice(),
            b"NATURAL".as_slice(),
            b"ON".as_slice(),
            b"USING".as_slice(),
        ]
        .iter()
        .any(|kw| has_keyword_at(bytes, pos, kw))
}

fn parse_select_star_subquery_layer(sql: &str) -> Option<SelectStarSubqueryLayer<'_>> {
    let body = strip_outer_parens(sql)?;
    let bytes = body.as_bytes();
    let len = bytes.len();

    let mut i = skip_pg_ws_and_comments(bytes, 0).ok()?;
    if !has_keyword_at(bytes, i, b"SELECT") {
        return None;
    }
    i = skip_pg_ws_and_comments(bytes, i + 6).ok()?;
    if has_keyword_at(bytes, i, b"ALL") {
        i = skip_pg_ws_and_comments(bytes, i + 3).ok()?;
    }
    if i >= len || bytes[i] != b'*' {
        return None;
    }
    i = skip_pg_ws_and_comments(bytes, i + 1).ok()?;
    if !has_keyword_at(bytes, i, b"FROM") {
        return None;
    }
    i = skip_pg_ws_and_comments(bytes, i + 4).ok()?;
    if i >= len || bytes[i] != b'(' {
        return None;
    }
    let close_sub = find_matching_paren(body, i)?;
    let inner_sql = body[i + 1..close_sub].trim();
    i = skip_pg_ws_and_comments(bytes, close_sub + 1).ok()?;

    let mut saw_alias = false;
    if i < len && has_keyword_at(bytes, i, b"AS") {
        i = skip_pg_ws_and_comments(bytes, i + 2).ok()?;
        i = skip_pg_identifier(body, i)?;
        i = skip_pg_ws_and_comments(bytes, i).ok()?;
        saw_alias = true;
    } else if i < len && !is_clause_boundary_after_from(bytes, i) {
        i = skip_pg_identifier(body, i)?;
        i = skip_pg_ws_and_comments(bytes, i).ok()?;
        saw_alias = true;
    }

    if saw_alias && i < len && bytes[i] == b'(' {
        let close_cols = find_matching_paren(body, i)?;
        i = skip_pg_ws_and_comments(bytes, close_cols + 1).ok()?;
    }

    if i == len {
        return Some(SelectStarSubqueryLayer {
            inner_sql,
            where_sql: None,
        });
    }

    if has_keyword_at(bytes, i, b"WHERE") {
        let where_start = skip_pg_ws_and_comments(bytes, i + 5).ok()?;
        let mut k = where_start;
        let mut depth: i32 = 0;
        let mut where_end = len;
        while k < len {
            if let Some(next) = skip_pg_non_code_span(body, k).ok()? {
                k = next;
                continue;
            }
            match bytes[k] {
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth < 0 {
                        return None;
                    }
                }
                _ if depth == 0 && has_keyword_at(bytes, k, b"ORDER") => {
                    validate_trailing_order_by_tail(body, k)?;
                    where_end = k;
                    break;
                }
                _ if depth == 0 && has_forbidden_top_level_clause(bytes, k) => return None,
                _ => {}
            }
            k += 1;
        }
        if depth != 0 {
            return None;
        }
        let pred = body[where_start..where_end].trim();
        if pred.is_empty() {
            return None;
        }
        return Some(SelectStarSubqueryLayer {
            inner_sql,
            where_sql: Some(pred),
        });
    }

    if has_keyword_at(bytes, i, b"ORDER") {
        validate_trailing_order_by_tail(body, i)?;
        return Some(SelectStarSubqueryLayer {
            inner_sql,
            where_sql: None,
        });
    }

    None
}

/// Returns `true` if the column name is a parser-internal synthetic alias
/// generated by `target_alias_for_res_target` (e.g. `col_0`, `col_12`).
fn is_synthetic_column_name(name: &str) -> bool {
    name.strip_prefix("col_")
        .is_some_and(|suffix| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
}

/// Split a SQL query on top-level `UNION ALL` boundaries.
///
/// Returns `None` if the query has no top-level UNION ALL, or fails closed
/// on unbalanced parentheses or unclosed PostgreSQL string/comment spans.
fn split_top_level_union_all(query: &str) -> Option<Vec<String>> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let mut parts = Vec::new();
    let mut depth: i32 = 0;
    let mut last_split = 0;

    let mut i = 0;
    while i < len {
        if let Some(next) = skip_pg_non_code_span(query, i).ok()? {
            i = next;
            continue;
        }

        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            _ if depth == 0 && has_keyword_at(bytes, i, b"UNION") => {
                let j = skip_pg_ws_and_comments(bytes, i + 5).ok()?;
                if has_keyword_at(bytes, j, b"ALL") {
                    parts.push(query[last_split..i].trim().to_string());
                    last_split = j + 3;
                    i = j + 3;
                    continue;
                }
            }
            _ => {}
        }

        i += 1;
    }

    if depth != 0 {
        return None;
    }

    parts.push(query[last_split..].trim().to_string());

    if parts.len() >= 2 { Some(parts) } else { None }
}

/// Replace top-level `UNION` (without `ALL`) keywords with `UNION ALL`.
///
/// Returns `None` when no replaceable `UNION` is found or when lexical
/// scanning fails closed (unbalanced parentheses or unclosed spans).
fn replace_top_level_union_with_union_all(query: &str) -> Option<String> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let mut result = String::new();
    let mut depth: i32 = 0;
    let mut last_copy = 0;
    let mut found = false;

    let mut i = 0;
    while i < len {
        if let Some(next) = skip_pg_non_code_span(query, i).ok()? {
            i = next;
            continue;
        }

        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            _ if depth == 0 && has_keyword_at(bytes, i, b"UNION") => {
                let j = skip_pg_ws_and_comments(bytes, i + 5).ok()?;
                if !has_keyword_at(bytes, j, b"ALL") {
                    result.push_str(&query[last_copy..i + 5]);
                    result.push_str(" ALL");
                    last_copy = i + 5;
                    found = true;
                }
                i += 5;
                continue;
            }
            _ => {}
        }

        i += 1;
    }

    if depth != 0 {
        return None;
    }

    if found {
        result.push_str(&query[last_copy..]);
        Some(result)
    } else {
        None
    }
}

/// For UNION (without ALL) queries, generate a full-refresh SELECT that
/// computes per-unique-row multiplicity counts across all branches by
/// converting `UNION` to `UNION ALL` and wrapping with `COUNT(*)`.
///
/// Returns `None` when the query does not contain a replaceable top-level
/// `UNION` keyword.
pub fn try_union_dedup_refresh_sql(
    defining_query: &str,
    column_names: &[String],
) -> Option<String> {
    let union_all_version = replace_top_level_union_with_union_all(defining_query)?;

    let quoted_cols: Vec<String> = column_names.iter().map(|c| diff::quote_ident(c)).collect();
    let sub_cols: Vec<String> = column_names
        .iter()
        .map(|c| format!("sub.{}", diff::quote_ident(c)))
        .collect();
    let col_list = sub_cols.join(", ");
    let group_list = sub_cols.join(", ");

    // Hash expression for __pgt_row_id (references outer sub2)
    let hash_items: Vec<String> = quoted_cols.iter().map(|c| format!("sub2.{c}")).collect();
    let hash_expr = if hash_items.len() == 1 {
        format!(
            "pgtrickle.encode_row_id_v3('SET_KEY', ROW({}))",
            hash_items[0]
        )
    } else {
        crate::hash::build_row_identity_expr("SET_KEY", &hash_items)
    };

    let outer_cols: Vec<String> = quoted_cols.iter().map(|c| format!("sub2.{c}")).collect();
    let outer_col_list = outer_cols.join(", ");

    let sql = format!(
        "SELECT {hash_expr} AS __pgt_row_id, {outer_col_list}, sub2.__pgt_count\n\
         FROM (\n\
         \x20 SELECT {col_list}, COUNT(*) AS __pgt_count\n\
         \x20 FROM ({union_all_version}) sub\n\
         \x20 GROUP BY {group_list}\n\
         ) sub2"
    );

    Some(sql)
}

/// The kind and components of a top-level INTERSECT or EXCEPT operation.
#[derive(Debug, Clone, PartialEq)]
pub enum SetOpKind {
    Intersect,
    IntersectAll,
    Except,
    ExceptAll,
}

/// Result of splitting a query on a top-level set operation keyword.
#[derive(Debug, Clone)]
pub struct SetOpParts {
    pub kind: SetOpKind,
    pub left: String,
    pub right: String,
}

/// Split a SQL query on the **outermost** `INTERSECT [ALL]` or `EXCEPT [ALL]`
/// keyword. Returns `None` when no top-level set operation is found.
///
/// Respects parentheses, single-quoted strings, and double-quoted identifiers,
/// following the same approach as `split_top_level_union_all`.
fn split_top_level_set_op(query: &str) -> Option<SetOpParts> {
    let bytes = query.as_bytes();
    let len = bytes.len();
    let mut depth: i32 = 0;
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    let mut i = 0;
    while i < len {
        let ch = bytes[i];

        if in_single_quote {
            if ch == b'\'' {
                if i + 1 < len && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single_quote = false;
            }
            i += 1;
            continue;
        }
        if in_double_quote {
            if ch == b'"' {
                if i + 1 < len && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                in_double_quote = false;
            }
            i += 1;
            continue;
        }

        match ch {
            b'\'' => in_single_quote = true,
            b'"' => in_double_quote = true,
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ if depth == 0 => {
                let is_word_start =
                    i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');

                // Try INTERSECT (9 chars)
                if is_word_start
                    && i + 9 <= len
                    && bytes[i..i + 9].eq_ignore_ascii_case(b"INTERSECT")
                    && (i + 9 >= len
                        || !(bytes[i + 9].is_ascii_alphanumeric() || bytes[i + 9] == b'_'))
                {
                    let left = query[..i].trim().to_string();
                    let mut j = i + 9;
                    while j < len && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let (kind, right_start) = if j + 3 <= len
                        && bytes[j..j + 3].eq_ignore_ascii_case(b"ALL")
                        && (j + 3 >= len
                            || !(bytes[j + 3].is_ascii_alphanumeric() || bytes[j + 3] == b'_'))
                    {
                        (SetOpKind::IntersectAll, j + 3)
                    } else {
                        (SetOpKind::Intersect, i + 9)
                    };
                    let right = query[right_start..].trim().to_string();
                    return Some(SetOpParts { kind, left, right });
                }

                // Try EXCEPT (6 chars)
                if is_word_start
                    && i + 6 <= len
                    && bytes[i..i + 6].eq_ignore_ascii_case(b"EXCEPT")
                    && (i + 6 >= len
                        || !(bytes[i + 6].is_ascii_alphanumeric() || bytes[i + 6] == b'_'))
                {
                    let left = query[..i].trim().to_string();
                    let mut j = i + 6;
                    while j < len && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let (kind, right_start) = if j + 3 <= len
                        && bytes[j..j + 3].eq_ignore_ascii_case(b"ALL")
                        && (j + 3 >= len
                            || !(bytes[j + 3].is_ascii_alphanumeric() || bytes[j + 3] == b'_'))
                    {
                        (SetOpKind::ExceptAll, j + 3)
                    } else {
                        (SetOpKind::Except, i + 6)
                    };
                    let right = query[right_start..].trim().to_string();
                    return Some(SetOpParts { kind, left, right });
                }
            }
            _ => {}
        }

        i += 1;
    }

    None
}

/// Classify a top-level `INTERSECT`/`EXCEPT` query into its catalog
/// `(operation, is_all)` representation.
///
/// Returns `None` when the query is not a top-level set operation. The
/// `operation` value is `"INTERSECT"` or `"EXCEPT"` (matching the
/// `pgtrickle.pgt_set_operation_states.operation` CHECK constraint); `is_all`
/// distinguishes bag (`ALL`) from set semantics.
pub fn classify_top_level_set_op(defining_query: &str) -> Option<(&'static str, bool)> {
    split_top_level_set_op(defining_query).map(|parts| match parts.kind {
        SetOpKind::Intersect => ("INTERSECT", false),
        SetOpKind::IntersectAll => ("INTERSECT", true),
        SetOpKind::Except => ("EXCEPT", false),
        SetOpKind::ExceptAll => ("EXCEPT", true),
    })
}

/// For INTERSECT / EXCEPT queries, generate a full-refresh SELECT that
/// computes per-branch multiplicity counts (`__pgt_count_l`, `__pgt_count_r`)
/// for the private state shape used by the differential operators.
///
/// Returns `None` when the query is not a top-level set operation.
pub fn try_set_op_refresh_sql(defining_query: &str, column_names: &[String]) -> Option<String> {
    let parts = split_top_level_set_op(defining_query)?;

    if column_names.is_empty() {
        return None;
    }

    let canonical_cols: Vec<String> = (1..=column_names.len())
        .map(|n| format!("__pgt_set_c{n}"))
        .collect();
    let canonical_col_list = canonical_cols.join(", ");
    let left_alias_list = canonical_col_list.clone();
    let right_alias_list = canonical_col_list.clone();
    let group_list = canonical_col_list.clone();

    // Multiset identity groups NULLs together, exactly like SQL `GROUP BY`
    // (and `IS NOT DISTINCT FROM`). Grouping the tagged union of both branches
    // and counting per branch avoids a FULL OUTER JOIN on `IS NOT DISTINCT
    // FROM`, which PostgreSQL rejects because that predicate is neither
    // merge- nor hash-joinable.
    let select_cols = canonical_cols
        .iter()
        .zip(column_names)
        .map(|(canonical, output)| format!("{canonical} AS {}", diff::quote_ident(output)))
        .collect::<Vec<_>>()
        .join(",\n       ");

    let hash_items: Vec<String> = canonical_cols.clone();
    let hash_expr_final = if hash_items.len() == 1 {
        format!(
            "pgtrickle.encode_row_id_v3('SET_KEY', ROW({}))",
            hash_items[0]
        )
    } else {
        crate::hash::build_row_identity_expr("SET_KEY", &hash_items)
    };

    let sql = format!(
        "WITH __pgt_set_branches AS (\n\
         \x20 SELECT {canonical_col_list}, 0::smallint AS __pgt_branch\n\
         \x20 FROM ({left}) AS __pgt_left_branch({left_alias_list})\n\
         \x20 UNION ALL\n\
         \x20 SELECT {canonical_col_list}, 1::smallint AS __pgt_branch\n\
         \x20 FROM ({right}) AS __pgt_right_branch({right_alias_list})\n\
         )\n\
         SELECT {hash_expr_final} AS __pgt_row_id,\n\
         \x20      {select_cols},\n\
         \x20      COUNT(*) FILTER (WHERE __pgt_branch = 0) AS __pgt_count_l,\n\
         \x20      COUNT(*) FILTER (WHERE __pgt_branch = 1) AS __pgt_count_r\n\
         FROM __pgt_set_branches\n\
         GROUP BY {group_list}",
        left = parts.left,
        right = parts.right,
    );

    Some(sql)
}

/// Get output column names from a defining query by running it with LIMIT 0.
///
/// This works for all query types including recursive CTEs, since PostgreSQL
/// handles the full query execution (we just inspect the result metadata).
pub fn get_defining_query_columns(defining_query: &str) -> Result<Vec<String>, PgTrickleError> {
    use pgrx::Spi;

    let probe_sql = format!("SELECT * FROM ({defining_query}) __pgt_probe LIMIT 0");

    Spi::connect(|client| {
        let result = client
            .select(&probe_sql, None, &[])
            .map_err(|e| PgTrickleError::SpiError(format!("Column probe failed: {e}")))?;

        let ncols = result
            .columns()
            .map_err(|e| PgTrickleError::SpiError(format!("Failed to get column count: {e}")))?;

        if ncols == 0 {
            return Err(PgTrickleError::QueryParseError(
                "Defining query produces no columns".into(),
            ));
        }

        let mut columns = Vec::with_capacity(ncols);
        for i in 1..=ncols {
            let name = result
                .column_name(i)
                .unwrap_or_else(|_| format!("column_{i}"));
            columns.push(name);
        }

        Ok(columns)
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::test_helpers::*;
    use proptest::prelude::*;

    fn keyed_projection(table: &str, oid: u32) -> parser::OpTree {
        parser::OpTree::Project {
            expressions: vec![
                parser::Expr::ColumnRef {
                    table_alias: Some(table.to_string()),
                    column_name: "id".to_string(),
                },
                parser::Expr::ColumnRef {
                    table_alias: Some(table.to_string()),
                    column_name: "payload".to_string(),
                },
            ],
            aliases: vec!["id".to_string(), "payload".to_string()],
            child: Box::new(parser::OpTree::Scan {
                table_oid: oid,
                table_name: table.to_string(),
                schema: "public".to_string(),
                columns: vec![
                    parser::Column {
                        name: "id".to_string(),
                        type_oid: 23,
                        is_nullable: false,
                    },
                    parser::Column {
                        name: "payload".to_string(),
                        type_oid: 25,
                        is_nullable: false,
                    },
                ],
                pk_columns: vec!["id".to_string()],
                alias: table.to_string(),
            }),
        }
    }

    #[test]
    fn test_keyed_union_identity_split_eligibility_fails_closed() {
        assert!(supports_keyed_union_identity_split(
            &parser::OpTree::UnionAll {
                children: vec![
                    keyed_projection("left_src", 1),
                    keyed_projection("right_src", 2)
                ],
            }
        ));
        assert!(!supports_keyed_union_identity_split(&keyed_projection(
            "only_src", 1
        )));

        let mut keyless = keyed_projection("keyless_src", 3);
        if let parser::OpTree::Project { child, .. } = &mut keyless
            && let parser::OpTree::Scan { pk_columns, .. } = child.as_mut()
        {
            pk_columns.clear();
        }
        assert!(!supports_keyed_union_identity_split(
            &parser::OpTree::UnionAll {
                children: vec![keyless, keyed_projection("right_src", 2)],
            }
        ));

        let dropped_key = parser::OpTree::Project {
            expressions: vec![parser::Expr::ColumnRef {
                table_alias: None,
                column_name: "payload".to_string(),
            }],
            aliases: vec!["payload".to_string()],
            child: Box::new(parser::OpTree::Scan {
                table_oid: 4,
                table_name: "dropped_key".to_string(),
                schema: "public".to_string(),
                columns: vec![parser::Column {
                    name: "payload".to_string(),
                    type_oid: 25,
                    is_nullable: false,
                }],
                pk_columns: vec!["id".to_string()],
                alias: "dropped_key".to_string(),
            }),
        };
        assert!(!supports_keyed_union_identity_split(
            &parser::OpTree::UnionAll {
                children: vec![dropped_key, keyed_projection("right_src", 2)],
            }
        ));

        let volatile_projection = parser::OpTree::Project {
            expressions: vec![
                parser::Expr::ColumnRef {
                    table_alias: Some("volatile_src".to_string()),
                    column_name: "id".to_string(),
                },
                parser::Expr::FuncCall {
                    func_name: "random".to_string(),
                    args: Vec::new(),
                },
            ],
            aliases: vec!["id".to_string(), "payload".to_string()],
            child: Box::new(parser::OpTree::Scan {
                table_oid: 5,
                table_name: "volatile_src".to_string(),
                schema: "public".to_string(),
                columns: vec![
                    parser::Column {
                        name: "id".to_string(),
                        type_oid: 23,
                        is_nullable: false,
                    },
                    parser::Column {
                        name: "payload".to_string(),
                        type_oid: 25,
                        is_nullable: false,
                    },
                ],
                pk_columns: vec!["id".to_string()],
                alias: "volatile_src".to_string(),
            }),
        };
        assert!(!supports_keyed_union_identity_split(
            &parser::OpTree::UnionAll {
                children: vec![volatile_projection, keyed_projection("right_src", 2)],
            }
        ));
    }

    #[test]
    fn test_row_id_keys_match_complete_output_only() {
        let output = vec!["source_id".to_string(), "value".to_string()];
        assert!(row_id_keys_match_output(
            &["value".to_string(), "source_id".to_string()],
            &output
        ));
        assert!(!row_id_keys_match_output(
            &["source_id".to_string()],
            &output
        ));
        assert!(!row_id_keys_match_output(
            &["Source_id".to_string(), "value".to_string()],
            &output
        ));
    }

    #[test]
    fn test_window_row_identity_uses_stable_window_domain() {
        assert_eq!(
            window_row_identity_expr("sub", &["tenant_id".into(), "event_id".into()]),
            "pgtrickle.encode_row_id_v3('WINDOW_KEY', ROW(sub.\"tenant_id\", sub.\"event_id\"))"
        );
        assert_eq!(
            window_row_identity_expr("sub", &[]),
            "pgtrickle.encode_row_id_v3('WINDOW_KEY', ROW('__singleton_window'::text))"
        );
    }

    // ── split_top_level_union_all (existing) ────────────────────────

    #[test]
    fn test_split_union_all_simple() {
        let parts =
            split_top_level_union_all("SELECT id FROM t1 UNION ALL SELECT id FROM t2").unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], "SELECT id FROM t1");
        assert_eq!(parts[1], "SELECT id FROM t2");
    }

    #[test]
    fn test_split_union_all_three_branches() {
        let parts = split_top_level_union_all(
            "SELECT a FROM t1 UNION ALL SELECT a FROM t2 UNION ALL SELECT a FROM t3",
        )
        .unwrap();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[2], "SELECT a FROM t3");
    }

    #[test]
    fn test_split_union_all_in_subquery_not_split() {
        // UNION ALL inside parens should NOT be split at the top level.
        let result = split_top_level_union_all("SELECT * FROM (SELECT 1 UNION ALL SELECT 2) sub");
        assert!(result.is_none());
    }

    #[test]
    fn test_split_union_all_case_insensitive() {
        let parts =
            split_top_level_union_all("SELECT id FROM t1 union all SELECT id FROM t2").unwrap();
        assert_eq!(parts.len(), 2);
    }

    #[test]
    fn test_split_union_all_with_extra_whitespace() {
        let parts =
            split_top_level_union_all("SELECT id FROM t1  UNION  ALL  SELECT id FROM t2").unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], "SELECT id FROM t1");
        assert_eq!(parts[1], "SELECT id FROM t2");
    }

    #[test]
    fn test_split_no_union_all() {
        assert!(split_top_level_union_all("SELECT id FROM t1").is_none());
    }

    #[test]
    fn test_split_union_without_all_not_split() {
        // Plain UNION (without ALL) should not be split.
        assert!(split_top_level_union_all("SELECT id FROM t1 UNION SELECT id FROM t2").is_none());
    }

    #[test]
    fn test_split_union_all_preserves_quoted_strings() {
        let parts =
            split_top_level_union_all("SELECT 'UNION ALL' FROM t1 UNION ALL SELECT id FROM t2")
                .unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], "SELECT 'UNION ALL' FROM t1");
    }

    // ── hash_string() ───────────────────────────────────────────────

    #[test]
    fn test_hash_string_deterministic() {
        let h1 = hash_string("SELECT id FROM orders");
        let h2 = hash_string("SELECT id FROM orders");
        assert_eq!(h1, h2);
    }

    #[test]
    fn test_hash_string_different_inputs_differ() {
        let h1 = hash_string("SELECT id FROM orders");
        let h2 = hash_string("SELECT id FROM items");
        assert_ne!(h1, h2);
    }

    #[test]
    fn test_hash_string_empty() {
        // Should not panic; produces a valid u64
        let _ = hash_string("");
    }

    // ── resolve_delta_template() ────────────────────────────────────

    #[test]
    fn test_resolve_delta_template_single_oid() {
        let mut prev = Frontier::new();
        prev.set_source(42, "0/1000".to_string(), "ts".to_string());
        let mut new_f = Frontier::new();
        new_f.set_source(42, "0/2000".to_string(), "ts".to_string());

        let template = "SELECT * FROM changes WHERE lsn > '__PGS_PREV_LSN_42__' AND lsn <= '__PGS_NEW_LSN_42__'";
        let resolved = resolve_delta_template(template, &[42], &prev, &new_f).unwrap();
        assert!(resolved.contains("0/1000"));
        assert!(resolved.contains("0/2000"));
        assert!(!resolved.contains("__PGS_PREV_LSN_42__"));
        assert!(!resolved.contains("__PGS_NEW_LSN_42__"));
    }

    #[test]
    fn test_resolve_delta_template_multiple_oids() {
        let mut prev = Frontier::new();
        prev.set_source(10, "0/AA".to_string(), "ts".to_string());
        prev.set_source(20, "0/BB".to_string(), "ts".to_string());
        let mut new_f = Frontier::new();
        new_f.set_source(10, "0/CC".to_string(), "ts".to_string());
        new_f.set_source(20, "0/DD".to_string(), "ts".to_string());

        let template =
            "__PGS_PREV_LSN_10__ __PGS_NEW_LSN_10__ __PGS_PREV_LSN_20__ __PGS_NEW_LSN_20__";
        let resolved = resolve_delta_template(template, &[10, 20], &prev, &new_f).unwrap();
        assert_eq!(resolved, "0/AA 0/CC 0/BB 0/DD");
    }

    #[test]
    fn test_resolve_delta_template_no_placeholders() {
        let prev = Frontier::new();
        let new_f = Frontier::new();
        let resolved = resolve_delta_template("SELECT 1", &[], &prev, &new_f).unwrap();
        assert_eq!(resolved, "SELECT 1");
    }

    #[test]
    fn test_resolve_delta_template_missing_oid_defaults() {
        // OID 999 not in frontier — get_lsn returns "0/0"
        let prev = Frontier::new();
        let new_f = Frontier::new();
        let resolved =
            resolve_delta_template("__PGS_PREV_LSN_999__", &[999], &prev, &new_f).unwrap();
        assert_eq!(resolved, "0/0");
    }

    #[test]
    fn test_resolve_delta_template_pgt_placeholders() {
        let mut prev = Frontier::new();
        prev.set_st_source(7, "0/A000".to_string(), "ts".to_string());
        let mut new_f = Frontier::new();
        new_f.set_st_source(7, "0/B000".to_string(), "ts".to_string());

        let template = "SELECT * FROM changes_pgt_7 WHERE lsn > '__PGS_PREV_LSN_pgt_7__' AND lsn <= '__PGS_NEW_LSN_pgt_7__'";
        let resolved = resolve_delta_template(template, &[], &prev, &new_f).unwrap();
        assert!(resolved.contains("0/A000"));
        assert!(resolved.contains("0/B000"));
        assert!(!resolved.contains("__PGS_PREV_LSN_pgt_7__"));
        assert!(!resolved.contains("__PGS_NEW_LSN_pgt_7__"));
    }

    #[test]
    fn test_resolve_delta_template_mixed_oid_and_pgt() {
        let mut prev = Frontier::new();
        prev.set_source(42, "0/1000".to_string(), "ts".to_string());
        prev.set_st_source(5, "0/2000".to_string(), "ts".to_string());
        let mut new_f = Frontier::new();
        new_f.set_source(42, "0/3000".to_string(), "ts".to_string());
        new_f.set_st_source(5, "0/4000".to_string(), "ts".to_string());

        let template =
            "__PGS_PREV_LSN_42__ __PGS_NEW_LSN_42__ __PGS_PREV_LSN_pgt_5__ __PGS_NEW_LSN_pgt_5__";
        let resolved = resolve_delta_template(template, &[42], &prev, &new_f).unwrap();
        assert_eq!(resolved, "0/1000 0/3000 0/2000 0/4000");
    }

    // ── T-A41-2: check_no_remaining_placeholders() / placeholder validation ──

    /// T-A41-2a: Clean SQL returns Ok(()).
    #[test]
    fn test_check_no_remaining_placeholders_clean_sql() {
        let sql = "SELECT id FROM t WHERE lsn > '0/1000'::pg_lsn";
        assert!(check_no_remaining_placeholders(sql, "test").is_ok());
    }

    /// T-A41-2b: A remaining __PGS_*__ token returns Err(UnresolvedPlaceholder).
    #[test]
    fn test_check_no_remaining_placeholders_pgs_token() {
        let sql = "SELECT * FROM t WHERE lsn > '__PGS_PREV_LSN_42__'::pg_lsn";
        let err = check_no_remaining_placeholders(sql, "my_st").unwrap_err();
        match err {
            crate::error::PgTrickleError::UnresolvedPlaceholder { token, context } => {
                assert!(token.contains("__PGS_PREV_LSN_42__"), "token={token}");
                assert_eq!(context, "my_st");
            }
            other => panic!("expected UnresolvedPlaceholder, got {other:?}"),
        }
    }

    /// T-A41-2c: A remaining __PGT_*__ token returns Err(UnresolvedPlaceholder).
    #[test]
    fn test_check_no_remaining_placeholders_pgt_token() {
        let sql = "SELECT __PGT_ROWID_COL__ FROM t";
        let err = check_no_remaining_placeholders(sql, "ctx").unwrap_err();
        match err {
            crate::error::PgTrickleError::UnresolvedPlaceholder { token, .. } => {
                assert!(token.contains("__PGT_ROWID_COL__"), "token={token}");
            }
            other => panic!("expected UnresolvedPlaceholder, got {other:?}"),
        }
    }

    /// T-A41-2d: Mixed set — one resolved, one not — still returns Err.
    #[test]
    fn test_check_no_remaining_placeholders_mixed_resolved() {
        // OID 42 resolved, but OID 99 is still a placeholder.
        let sql = "lsn > '0/1000'::pg_lsn AND lsn <= '__PGS_NEW_LSN_99__'::pg_lsn";
        let err = check_no_remaining_placeholders(sql, "st").unwrap_err();
        match err {
            crate::error::PgTrickleError::UnresolvedPlaceholder { token, .. } => {
                assert!(token.contains("99"), "token={token}");
            }
            other => panic!("expected UnresolvedPlaceholder, got {other:?}"),
        }
    }

    /// T-A41-2e: Repeated placeholders — first one triggers the error.
    #[test]
    fn test_check_no_remaining_placeholders_repeated_token() {
        let sql = "__PGS_PREV_LSN_5__ ... __PGS_PREV_LSN_5__";
        assert!(check_no_remaining_placeholders(sql, "ctx").is_err());
    }

    /// T-A41-2f: resolve_delta_template returns Err when a placeholder is
    /// not covered by source_oids (unknown OID → token remains).
    #[test]
    fn test_resolve_delta_template_unknown_oid_returns_err() {
        let prev = Frontier::new();
        let new_f = Frontier::new();
        // OID 99999 is NOT in source_oids → placeholder is not substituted.
        let template = "__PGS_PREV_LSN_99999__";
        // OID 99999 IS in source_oids → gets substituted with "0/0" (default for missing frontier)
        // so this should succeed (empty frontier gives 0/0):
        let ok = resolve_delta_template(template, &[99999], &prev, &new_f);
        assert!(
            ok.is_ok(),
            "known oid with missing frontier defaults to 0/0"
        );

        // But if OID is NOT in source_oids at all, the placeholder stays raw:
        let err = resolve_delta_template(template, &[], &prev, &new_f);
        assert!(
            err.is_err(),
            "unknown oid not in source_oids leaves placeholder unresolved"
        );
    }

    /// T-A41-2g: pgt-prefixed placeholder that is not in any frontier returns Err.
    #[test]
    fn test_resolve_delta_template_unknown_pgt_oid_returns_err() {
        let prev = Frontier::new();
        let new_f = Frontier::new();
        // The pgt-extraction regex will find pgt_999, but prev/new frontiers
        // don't have that key — however the function substitutes a "0/0" default,
        // so this should SUCCEED (no remaining placeholder).
        let template = "__PGS_PREV_LSN_pgt_999__ ... __PGS_NEW_LSN_pgt_999__";
        let ok = resolve_delta_template(template, &[], &prev, &new_f);
        assert!(
            ok.is_ok(),
            "pgt placeholder with missing frontier defaults to 0/0 — no error"
        );
    }

    /// T-A41-2h: check_no_remaining_placeholders_for() with only __PGS_ prefix
    /// does NOT flag __PGT_PART_PRED__, which is a legitimate later-stage token.
    #[test]
    fn test_check_no_remaining_placeholders_for_pgs_only_ignores_pgt() {
        // Simulate the SQL that resolve_lsn_placeholders produces: all __PGS_*__
        // tokens are gone, but __PGT_PART_PRED__ remains (resolved later).
        let sql = "MERGE INTO st USING d ON st.id = d.id __PGT_PART_PRED__";
        let result = check_no_remaining_placeholders_for(sql, "test", &["__PGS_"]);
        assert!(
            result.is_ok(),
            "checking only __PGS_ should ignore __PGT_PART_PRED__"
        );
    }

    /// T-A41-2i: check_no_remaining_placeholders (both families) DOES catch
    /// __PGT_PART_PRED__ when called in a context that resolves all __PGT__s.
    #[test]
    fn test_check_no_remaining_placeholders_both_catches_pgt_part_pred() {
        let sql = "MERGE INTO st USING d ON st.id = d.id __PGT_PART_PRED__";
        let result = check_no_remaining_placeholders(sql, "full_check");
        assert!(result.is_err(), "full check should catch __PGT_PART_PRED__");
    }

    // ── is_scan_chain_tree() ────────────────────────────────────────

    #[test]
    fn test_is_scan_chain_bare_scan() {
        let s = scan(1, "t", "public", "t", &["id"]);
        assert!(is_scan_chain_tree(&s));
    }

    #[test]
    fn test_is_scan_chain_project_over_scan() {
        let s = crate::dvm::operators::test_helpers::scan_with_pk(
            1,
            "t",
            "public",
            "t",
            &["id", "name"],
            &["id"],
        );
        let p = project(vec![colref("id")], vec!["id"], s);
        assert!(is_scan_chain_tree(&p));
    }

    #[test]
    fn test_is_scan_chain_project_dropping_pk_keeps_delete() {
        let s = crate::dvm::operators::test_helpers::scan_with_pk(
            1,
            "t",
            "public",
            "t",
            &["id", "name"],
            &["id"],
        );
        let p = project(vec![colref("name")], vec!["name"], s);
        assert!(!is_scan_chain_tree(&p));
    }

    #[test]
    fn test_is_scan_chain_computed_mdm_key_keeps_delete() {
        let s = scan(1, "t", "public", "t", &["id", "value"]);
        let p = project(
            vec![crate::dvm::parser::Expr::FuncCall {
                func_name: "pgtrickle.encode_row_id_v2".to_string(),
                args: vec![
                    crate::dvm::parser::Expr::Raw("'MDM_SOURCE_KEY_V1'".to_string()),
                    crate::dvm::parser::Expr::Raw("ROW(id, value)".to_string()),
                ],
            }],
            vec!["encoded_id"],
            s,
        );
        assert!(!is_scan_chain_tree(&p));
    }

    #[test]
    fn test_is_scan_chain_project_with_computed_expr_preserving_pk() {
        let s = crate::dvm::operators::test_helpers::scan_with_pk(
            1,
            "products",
            "public",
            "p",
            &["id", "name", "price"],
            &["id"],
        );
        let p = project(
            vec![
                colref("id"),
                crate::dvm::parser::Expr::Raw("JSON_OBJECT('name': name)".to_string()),
            ],
            vec!["id", "data"],
            s,
        );
        assert!(is_scan_chain_tree(&p));
    }

    #[test]
    fn test_is_scan_chain_project_with_computed_expr_without_pk_is_false() {
        let s = crate::dvm::operators::test_helpers::scan_with_pk(
            1,
            "products",
            "public",
            "p",
            &["id", "name", "price"],
            &["id"],
        );
        let p = project(
            vec![crate::dvm::parser::Expr::Raw(
                "JSON_OBJECT('name': name)".to_string(),
            )],
            vec!["data"],
            s,
        );
        assert!(!is_scan_chain_tree(&p));
    }

    #[test]
    fn test_is_scan_chain_subquery_over_scan() {
        let s = scan(1, "t", "public", "t", &["id"]);
        let sq = subquery("sub", vec!["id"], s);
        assert!(is_scan_chain_tree(&sq));
    }

    #[test]
    fn test_is_scan_chain_filter_is_false() {
        // Filter is NOT part of a scan chain (see doc comment)
        let s = scan(1, "t", "public", "t", &["id", "val"]);
        let f = filter(binop(">", colref("val"), lit("10")), s);
        assert!(!is_scan_chain_tree(&f));
    }

    #[test]
    fn test_is_scan_chain_aggregate_is_false() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![colref("id")], vec![sum_col("amount", "total")], s);
        assert!(!is_scan_chain_tree(&agg));
    }

    #[test]
    fn test_is_scan_chain_join_is_false() {
        let l = scan(1, "t1", "public", "t1", &["id"]);
        let r = scan(2, "t2", "public", "t2", &["id"]);
        let j = inner_join(eq_cond("t1", "id", "t2", "id"), l, r);
        assert!(!is_scan_chain_tree(&j));
    }

    #[test]
    fn test_is_scan_chain_distinct_is_false() {
        let s = scan(1, "t", "public", "t", &["id"]);
        let d = distinct(s);
        assert!(!is_scan_chain_tree(&d));
    }

    #[test]
    fn test_is_rowwise_scan_tree_allows_computed_projection_and_filter() {
        let s = scan(1, "t", "public", "t", &["id", "name"]);
        let p = project(
            vec![crate::dvm::parser::Expr::Raw("left(name, 1)".to_string())],
            vec!["initial"],
            s,
        );
        let f = filter(binop("=", colref("initial"), lit("'A'")), p);

        assert!(is_rowwise_scan_tree(&f));
    }

    #[test]
    fn test_is_rowwise_scan_tree_rejects_aggregate_and_join() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![colref("id")], vec![sum_col("amount", "total")], s);
        assert!(!is_rowwise_scan_tree(&agg));

        let l = scan(1, "t1", "public", "t1", &["id"]);
        let r = scan(2, "t2", "public", "t2", &["id"]);
        let j = inner_join(eq_cond("t1", "id", "t2", "id"), l, r);
        assert!(!is_rowwise_scan_tree(&j));
    }

    #[test]
    fn test_direct_append_shape_requires_keyed_row_preserving_union_branches() {
        let left = keyed_projection("left_src", 1);
        let right = keyed_projection("right_src", 2);
        let union = union_all(vec![left.clone(), right]);
        assert!(is_key_preserving_append_tree(&union));
        let staged_sources = HashMap::from([
            (1, "pg_temp.left_changes".to_string()),
            (2, "pg_temp.right_changes".to_string()),
        ]);
        let append_delta = direct_append_tree_sql(&union, &staged_sources).unwrap();
        assert_eq!(append_delta.columns, vec!["id", "payload"]);
        assert!(append_delta.sql.contains("FROM pg_temp.left_changes AS c"));
        assert!(append_delta.sql.contains("FROM pg_temp.right_changes AS c"));
        assert!(append_delta.sql.contains("WHERE c.action = 'I'"));
        assert!(
            append_delta
                .sql
                .contains("encode_row_id_v3('SET_KEY', ROW(1::int4")
        );
        assert!(
            append_delta
                .sql
                .contains("encode_row_id_v3('SET_KEY', ROW(2::int4")
        );
        assert!(!append_delta.sql.contains("ORDER BY"));
        assert!(!append_delta.sql.contains("dense_rank"));

        let keyless = project(
            vec![colref("id"), colref("payload")],
            vec!["id", "payload"],
            scan(
                3,
                "keyless_src",
                "public",
                "keyless_src",
                &["id", "payload"],
            ),
        );
        assert!(!is_key_preserving_append_tree(&keyless));

        let computed = project(
            vec![
                colref("id"),
                crate::dvm::parser::Expr::Raw("payload || 'x'".into()),
            ],
            vec!["id", "payload"],
            crate::dvm::operators::test_helpers::scan_with_pk(
                4,
                "computed_src",
                "public",
                "computed_src",
                &["id", "payload"],
                &["id"],
            ),
        );
        assert!(!is_key_preserving_append_tree(&computed));

        let filtered = filter(binop("=", colref("id"), lit("1")), left);
        assert!(!is_key_preserving_append_tree(&filtered));

        let zero_column_scan = crate::dvm::operators::test_helpers::scan_with_pk(
            5,
            "zero_column_src",
            "public",
            "zero_column_src",
            &[],
            &["id"],
        );
        assert!(direct_append_tree_sql(&zero_column_scan, &staged_sources).is_none());
    }

    #[test]
    fn test_direct_append_accepts_only_row_local_1612_projection_forms() {
        use crate::dvm::operators::test_helpers::qcolref;

        let mut scan = scan_with_pk(
            6,
            "computed_src",
            "public",
            "a",
            &["id", "company", "payload"],
            &["id"],
        );
        if let parser::OpTree::Scan { columns, .. } = &mut scan {
            columns[2].type_oid = 25;
        }
        let projection = project(
            vec![
                qcolref("a", "id"),
                parser::Expr::Raw("CAST(\"a\".\"company\" AS pg_catalog.int8)".into()),
                parser::Expr::FuncCall {
                    func_name: "rtrim".into(),
                    args: vec![parser::Expr::FuncCall {
                        func_name: "translate".into(),
                        args: vec![
                            qcolref("a", "payload"),
                            parser::Expr::Literal("'\t\n\r'".into()),
                            parser::Expr::Literal("'   '".into()),
                        ],
                    }],
                },
            ],
            vec!["id", "company", "payload"],
            scan.clone(),
        );
        assert!(is_key_preserving_append_tree(&projection));
        let delta = direct_append_tree_sql(
            &projection,
            &HashMap::from([(6, "pg_temp.computed_changes".to_string())]),
        )
        .unwrap();
        assert!(delta.sql.contains("CAST(c.\"company\" AS pg_catalog.int8)"));
        assert!(delta.sql.contains(
            "pg_catalog.rtrim(pg_catalog.translate(c.\"payload\", E'\\t\\n\\r', '   '))"
        ));

        let bigint_projection = project(
            vec![
                qcolref("a", "id"),
                parser::Expr::Raw("CAST(\"a\".\"company\" AS bigint)".into()),
            ],
            vec!["id", "company"],
            scan.clone(),
        );
        assert!(is_key_preserving_append_tree(&bigint_projection));
        assert!(
            direct_append_tree_sql(
                &bigint_projection,
                &HashMap::from([(6, "pg_temp.computed_changes".to_string())]),
            )
            .unwrap()
            .sql
            .contains("CAST(c.\"company\" AS pg_catalog.int8)")
        );

        if let parser::OpTree::Scan { columns, .. } = &mut scan {
            columns[1].type_oid = 25;
        }
        let unsafe_cast = project(
            vec![
                qcolref("a", "id"),
                parser::Expr::Raw("CAST(\"a\".\"company\" AS pg_catalog.int8)".into()),
            ],
            vec!["id", "company"],
            scan.clone(),
        );
        assert!(!is_key_preserving_append_tree(&unsafe_cast));

        let wrong_normalization = project(
            vec![
                qcolref("a", "id"),
                parser::Expr::FuncCall {
                    func_name: "rtrim".into(),
                    args: vec![parser::Expr::FuncCall {
                        func_name: "translate".into(),
                        args: vec![
                            qcolref("a", "payload"),
                            parser::Expr::Literal("'x'".into()),
                            parser::Expr::Literal("' '".into()),
                        ],
                    }],
                },
            ],
            vec!["id", "payload"],
            scan.clone(),
        );
        assert!(!is_key_preserving_append_tree(&wrong_normalization));

        let unsupported = project(
            vec![
                qcolref("a", "id"),
                parser::Expr::FuncCall {
                    func_name: "lower".into(),
                    args: vec![qcolref("a", "payload")],
                },
            ],
            vec!["id", "payload"],
            scan,
        );
        assert!(!is_key_preserving_append_tree(&unsupported));
    }

    // ── Cache ops: invalidate / get / is_deduplicated ───────────────

    #[test]
    fn test_cache_empty_returns_none() {
        let pgt_id = -9999;
        invalidate_delta_cache(pgt_id); // ensure clean
        assert!(get_delta_sql_template(pgt_id).is_none());
        assert!(!is_delta_deduplicated(pgt_id));
    }

    #[test]
    fn test_cache_insert_and_retrieve() {
        let pgt_id = -9998;
        let entry = CachedDeltaTemplate {
            defining_query_hash: 12345,
            statistics_epoch: "test".into(),
            planning_version: planner::TEMPLATE_FORMAT_VERSION,
            delta_sql_template: "WITH cte AS (SELECT 1) SELECT * FROM cte".to_string(),
            output_columns: vec!["id".to_string()],
            source_oids: vec![42],
            required_bounded_sources: HashSet::new(),
            is_deduplicated: true,
            has_key_changed: false,
            is_all_algebraic: false,
            last_used: 0,
        };
        DELTA_TEMPLATE_CACHE.with(|cache| {
            cache.borrow_mut().insert(pgt_id, entry);
        });

        let tmpl = get_delta_sql_template(pgt_id).unwrap();
        assert!(tmpl.contains("SELECT 1"));
        assert!(is_delta_deduplicated(pgt_id));

        // Cleanup
        invalidate_delta_cache(pgt_id);
        assert!(get_delta_sql_template(pgt_id).is_none());
    }

    #[test]
    fn test_cache_invalidate_removes_entry() {
        let pgt_id = -9997;
        let entry = CachedDeltaTemplate {
            defining_query_hash: 0,
            statistics_epoch: "test".into(),
            planning_version: planner::TEMPLATE_FORMAT_VERSION,
            delta_sql_template: "SELECT 1".to_string(),
            output_columns: vec![],
            source_oids: vec![],
            required_bounded_sources: HashSet::new(),
            is_deduplicated: false,
            has_key_changed: false,
            is_all_algebraic: false,
            last_used: 0,
        };
        DELTA_TEMPLATE_CACHE.with(|cache| {
            cache.borrow_mut().insert(pgt_id, entry);
        });
        assert!(get_delta_sql_template(pgt_id).is_some());

        invalidate_delta_cache(pgt_id);
        assert!(get_delta_sql_template(pgt_id).is_none());
        assert!(!is_delta_deduplicated(pgt_id));
    }

    #[test]
    fn test_cache_has_key_changed_returns_correct_value() {
        let pgt_id = -9996;
        invalidate_delta_cache(pgt_id);
        // Default when not cached:
        assert!(!delta_has_key_changed(pgt_id));

        // Insert with has_key_changed = true
        let entry = CachedDeltaTemplate {
            defining_query_hash: 0,
            statistics_epoch: "test".into(),
            planning_version: planner::TEMPLATE_FORMAT_VERSION,
            delta_sql_template: "SELECT 1".to_string(),
            output_columns: vec![],
            source_oids: vec![],
            required_bounded_sources: HashSet::new(),
            is_deduplicated: true,
            has_key_changed: true,
            is_all_algebraic: false,
            last_used: 0,
        };
        DELTA_TEMPLATE_CACHE.with(|cache| {
            cache.borrow_mut().insert(pgt_id, entry);
        });
        assert!(delta_has_key_changed(pgt_id));

        // Cleanup
        invalidate_delta_cache(pgt_id);
        assert!(!delta_has_key_changed(pgt_id));
    }

    #[test]
    fn test_extract_required_bounded_sources_matches_exact_oids() {
        let sql = "WITH rescan AS (SELECT * FROM pg_temp.\"__pgt_bound_12_70\" s) \
                   SELECT * FROM pg_temp.\"__pgt_cdc_12_7\" c LEFT JOIN rescan r ON true";
        let required = extract_required_bounded_sources(12, &[7, 70, 700], sql);
        assert_eq!(required, HashSet::from([70]));
    }

    // ── OpTree::needs_pgt_count() (unit, no PG parse) ──────────────

    #[test]
    fn test_needs_pgt_count_aggregate() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![colref("id")], vec![sum_col("amount", "total")], s);
        assert!(agg.needs_pgt_count());
    }

    #[test]
    fn test_needs_pgt_count_distinct() {
        let s = scan(1, "t", "public", "t", &["id"]);
        let d = distinct(s);
        assert!(d.needs_pgt_count());
    }

    #[test]
    fn test_needs_pgt_count_scan_false() {
        let s = scan(1, "t", "public", "t", &["id"]);
        assert!(!s.needs_pgt_count());
    }

    #[test]
    fn test_distinct_avg_does_not_request_algebraic_aux_columns() {
        let s = scan(1, "t", "public", "t", &["amount"]);
        let mut avg = avg_col("amount", "mean");
        avg.is_distinct = true;
        let agg = aggregate(vec![], vec![avg], s);
        assert!(agg.avg_aux_columns().is_empty());
    }

    #[test]
    fn test_distinct_sum_does_not_request_nonnull_aux_columns() {
        let s = scan(1, "t", "public", "t", &["amount"]);
        let mut sum = sum_col("amount", "total");
        sum.is_distinct = true;
        let agg = aggregate(vec![], vec![sum], s);
        assert!(agg.nonnull_aux_columns().is_empty());
    }

    // ── split_top_level_set_op ──────────────────────────────────────

    #[test]
    fn test_classify_top_level_set_op_all_forms() {
        assert_eq!(
            classify_top_level_set_op("SELECT a FROM t1 INTERSECT SELECT a FROM t2"),
            Some(("INTERSECT", false))
        );
        assert_eq!(
            classify_top_level_set_op("SELECT a FROM t1 INTERSECT ALL SELECT a FROM t2"),
            Some(("INTERSECT", true))
        );
        assert_eq!(
            classify_top_level_set_op("SELECT a FROM t1 EXCEPT SELECT a FROM t2"),
            Some(("EXCEPT", false))
        );
        assert_eq!(
            classify_top_level_set_op("SELECT a FROM t1 EXCEPT ALL SELECT a FROM t2"),
            Some(("EXCEPT", true))
        );
        assert_eq!(classify_top_level_set_op("SELECT a FROM t1"), None);
        assert_eq!(
            classify_top_level_set_op("SELECT a FROM t1 UNION ALL SELECT a FROM t2"),
            None
        );
    }

    #[test]
    fn test_split_set_op_intersect() {
        let parts =
            split_top_level_set_op("SELECT val FROM t1 INTERSECT SELECT val FROM t2").unwrap();
        assert_eq!(parts.kind, SetOpKind::Intersect);
        assert_eq!(parts.left, "SELECT val FROM t1");
        assert_eq!(parts.right, "SELECT val FROM t2");
    }

    #[test]
    fn test_split_set_op_intersect_all() {
        let parts =
            split_top_level_set_op("SELECT val FROM t1 INTERSECT ALL SELECT val FROM t2").unwrap();
        assert_eq!(parts.kind, SetOpKind::IntersectAll);
        assert_eq!(parts.left, "SELECT val FROM t1");
        assert_eq!(parts.right, "SELECT val FROM t2");
    }

    #[test]
    fn test_split_set_op_except() {
        let parts = split_top_level_set_op("SELECT val FROM t1 EXCEPT SELECT val FROM t2").unwrap();
        assert_eq!(parts.kind, SetOpKind::Except);
        assert_eq!(parts.left, "SELECT val FROM t1");
        assert_eq!(parts.right, "SELECT val FROM t2");
    }

    #[test]
    fn test_split_set_op_except_all() {
        let parts =
            split_top_level_set_op("SELECT val FROM t1 EXCEPT ALL SELECT val FROM t2").unwrap();
        assert_eq!(parts.kind, SetOpKind::ExceptAll);
        assert_eq!(parts.left, "SELECT val FROM t1");
        assert_eq!(parts.right, "SELECT val FROM t2");
    }

    #[test]
    fn test_split_set_op_case_insensitive() {
        let parts =
            split_top_level_set_op("SELECT val FROM t1 intersect SELECT val FROM t2").unwrap();
        assert_eq!(parts.kind, SetOpKind::Intersect);
    }

    #[test]
    fn test_split_set_op_inside_parens_not_split() {
        let result = split_top_level_set_op("SELECT * FROM (SELECT 1 INTERSECT SELECT 2) sub");
        assert!(result.is_none());
    }

    #[test]
    fn test_split_set_op_no_set_op() {
        assert!(split_top_level_set_op("SELECT id FROM t1").is_none());
    }

    #[test]
    fn test_split_set_op_parenthesized_left() {
        let parts = split_top_level_set_op(
            "(SELECT val FROM t1 UNION ALL SELECT val FROM t2) EXCEPT SELECT val FROM t3",
        )
        .unwrap();
        assert_eq!(parts.kind, SetOpKind::Except);
        assert_eq!(
            parts.left,
            "(SELECT val FROM t1 UNION ALL SELECT val FROM t2)"
        );
        assert_eq!(parts.right, "SELECT val FROM t3");
    }

    #[test]
    fn test_split_set_op_preserves_quoted_strings() {
        let parts =
            split_top_level_set_op("SELECT 'INTERSECT' FROM t1 INTERSECT SELECT val FROM t2")
                .unwrap();
        assert_eq!(parts.kind, SetOpKind::Intersect);
        assert_eq!(parts.left, "SELECT 'INTERSECT' FROM t1");
    }

    #[test]
    fn test_set_op_refresh_sql_binds_branches_positionally_and_null_safely() {
        let columns = vec!["left_name".to_string(), "value".to_string()];
        let sql = try_set_op_refresh_sql(
            "SELECT a AS left_name, b FROM left_t \
             INTERSECT ALL \
             SELECT x AS right_name, y FROM right_t",
            &columns,
        )
        .unwrap();

        assert!(sql.contains(
            "FROM (SELECT a AS left_name, b FROM left_t) \
             AS __pgt_left_branch(__pgt_set_c1, __pgt_set_c2)"
        ));
        assert!(sql.contains(
            "FROM (SELECT x AS right_name, y FROM right_t) \
             AS __pgt_right_branch(__pgt_set_c1, __pgt_set_c2)"
        ));
        // NULL-safe multiplicity via GROUP BY + per-branch COUNT FILTER, not a
        // FULL OUTER JOIN on IS NOT DISTINCT FROM (which PostgreSQL rejects).
        assert!(sql.contains("GROUP BY __pgt_set_c1, __pgt_set_c2"));
        assert!(sql.contains("COUNT(*) FILTER (WHERE __pgt_branch = 0) AS __pgt_count_l"));
        assert!(sql.contains("COUNT(*) FILTER (WHERE __pgt_branch = 1) AS __pgt_count_r"));
        assert!(sql.contains("UNION ALL"));
        assert!(!sql.contains("FULL OUTER JOIN"));
        assert!(!sql.contains("IS NOT DISTINCT FROM"));
        assert!(!sql.contains(" USING ("));
    }

    #[test]
    fn test_direct_full_refresh_insert_body_has_no_set_state_columns() {
        let sql = direct_full_refresh_insert_body_with_row_id(
            "pgtrickle.encode_row_id_v3('SET_KEY', ROW(sub.value))",
            "SELECT value FROM left_t INTERSECT SELECT value FROM right_t",
        );

        assert!(sql.contains("AS __pgt_row_id"));
        assert!(sql.contains("sub.*"));
        assert!(!sql.contains("__pgt_count_l"));
        assert!(!sql.contains("__pgt_count_r"));
    }

    // ── is_scalar_aggregate_root() ─────────────────────────────────

    #[test]
    fn test_scalar_aggregate_root_bare() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![], vec![sum_col("amount", "total")], s);
        assert!(is_scalar_aggregate_root(&agg));
    }

    #[test]
    fn test_scalar_aggregate_root_with_filter() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let f = filter(binop(">", colref("amount"), lit("0")), s);
        let agg = aggregate(vec![], vec![sum_col("amount", "total")], f);
        // Aggregate is root, Filter is child — scalar agg root should be true
        assert!(is_scalar_aggregate_root(&agg));
    }

    #[test]
    fn test_scalar_aggregate_root_through_project() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![], vec![sum_col("amount", "total")], s);
        let p = project(vec![colref("total")], vec!["revenue"], agg);
        // Project wraps the Aggregate — should see through
        assert!(is_scalar_aggregate_root(&p));
    }

    #[test]
    fn test_not_scalar_aggregate_with_group_by() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![colref("id")], vec![sum_col("amount", "total")], s);
        assert!(!is_scalar_aggregate_root(&agg));
    }

    #[test]
    fn test_not_scalar_aggregate_scan() {
        let s = scan(1, "t", "public", "t", &["id"]);
        assert!(!is_scalar_aggregate_root(&s));
    }

    #[test]
    fn test_split_leading_with_clause_handles_aliases_and_multiple_ctes() {
        let q1 = "WITH sub AS (SELECT a, b, b FROM t) SELECT a, b, b AS c FROM t UNION ALL SELECT x, y, z FROM sub AS s(x, y, z)";
        let (w1, b1) = split_leading_with_clause(q1).expect("should split CTE");
        assert_eq!(w1, "WITH sub AS (SELECT a, b, b FROM t)");
        assert_eq!(
            b1,
            "SELECT a, b, b AS c FROM t UNION ALL SELECT x, y, z FROM sub AS s(x, y, z)"
        );

        let q2 = "WITH a(x, y) AS (SELECT 1, 2), b AS MATERIALIZED (SELECT 3, 4) SELECT * FROM a UNION ALL SELECT * FROM b";
        let (w2, b2) = split_leading_with_clause(q2).expect("should split multi CTE");
        assert_eq!(
            w2,
            "WITH a(x, y) AS (SELECT 1, 2), b AS MATERIALIZED (SELECT 3, 4)"
        );
        assert_eq!(b2, "SELECT * FROM a UNION ALL SELECT * FROM b");

        assert_eq!(
            split_leading_with_clause("SELECT 1 UNION ALL SELECT 2"),
            None
        );

        // Comments between CTE column alias list and AS, plus nested block comments and -- comments.
        let q_comment = "WITH /* lead */ c(a, b) /* outer /* ) AS ( */ comment */ AS (\n  -- inner ) AS ( comment\n  SELECT a, b FROM t\n) SELECT a, b FROM c UNION ALL SELECT a, b FROM c";
        let (w_c, b_c) = split_leading_with_clause(q_comment).expect("should skip nested comments");
        assert_eq!(
            w_c,
            "WITH /* lead */ c(a, b) /* outer /* ) AS ( */ comment */ AS (\n  -- inner ) AS ( comment\n  SELECT a, b FROM t\n)"
        );
        assert_eq!(b_c, "SELECT a, b FROM c UNION ALL SELECT a, b FROM c");

        // Dollar-quoted strings and E'...' escape strings inside CTE bodies must not break depth tracking.
        let q_quotes = "WITH q AS (SELECT $$) AS ($$ AS s, E'ok\\') AS (' AS e, $1 AS p) SELECT * FROM q UNION ALL SELECT * FROM q";
        let (w_q, b_q) = split_leading_with_clause(q_quotes).expect("should handle $$ and E'...'");
        assert_eq!(
            w_q,
            "WITH q AS (SELECT $$) AS ($$ AS s, E'ok\\') AS (' AS e, $1 AS p)"
        );
        assert_eq!(b_q, "SELECT * FROM q UNION ALL SELECT * FROM q");

        // Positional parameters `$1` must not trigger dollar-quote scanning; comments inside UNION ALL must work.
        let u_parts = split_top_level_union_all(
            "SELECT $1, $$UNION ALL$$ FROM t UNION /* note */ ALL SELECT $2, E'\\') UNION ALL' FROM t",
        )
        .expect("should handle $1, dollar-quotes, E-strings, and comments between UNION and ALL");
        assert_eq!(u_parts.len(), 2);
        assert_eq!(u_parts[0], "SELECT $1, $$UNION ALL$$ FROM t");
        assert_eq!(u_parts[1], "SELECT $2, E'\\') UNION ALL' FROM t");

        // Fail closed on unclosed spans, unbalanced parens, or SEARCH/CYCLE clauses.
        assert_eq!(
            split_leading_with_clause("WITH c AS (SELECT 'unclosed) SELECT 1"),
            None
        );
        assert_eq!(
            split_leading_with_clause("WITH c AS (SELECT $$unclosed) SELECT 1"),
            None
        );
        assert_eq!(
            split_leading_with_clause("WITH c AS (SELECT /* outer /* inner */ ) SELECT 1"),
            None
        );
        assert_eq!(
            split_leading_with_clause("WITH c AS (SELECT E'bad\\') SELECT 1"),
            None
        );
        assert_eq!(
            split_leading_with_clause(
                "WITH c AS (SELECT 1) SEARCH DEPTH FIRST BY x SET ord SELECT * FROM c"
            ),
            None
        );
        assert_eq!(
            split_leading_with_clause(
                "WITH c AS (SELECT 1) CYCLE x SET is_cyc USING p SELECT * FROM c"
            ),
            None
        );
        assert_eq!(
            split_top_level_union_all("SELECT 1) UNION ALL SELECT 2"),
            None
        );
        assert_eq!(
            split_top_level_union_all("SELECT 'unclosed UNION ALL SELECT 2"),
            None
        );
        assert_eq!(
            replace_top_level_union_with_union_all("SELECT 'unclosed UNION SELECT 2"),
            None
        );
    }

    #[test]
    fn test_row_id_expr_for_tree_with_cols_empty_key_cols_uses_singleton_group() {
        let s = scan(1, "t", "public", "t", &["id", "amount"]);
        let agg = aggregate(vec![], vec![sum_col("amount", "total")], s);
        let p = project(vec![colref("total")], vec!["revenue"], agg);
        let empty: [String; 0] = [];
        let expr = row_id_expr_for_tree_with_cols(
            "SELECT sum(amount) AS revenue FROM t",
            Some(&p),
            Some(&empty),
            None,
            row_identity_domain(&p),
        );
        assert_eq!(
            expr,
            "pgtrickle.encode_row_id_v3('GROUP_KEY', ROW('__singleton_group'::text))"
        );
    }

    #[test]
    fn test_build_union_all_branch_refresh_sql_handles_project_fallback_scalar_agg_and_synthetic_cols()
     {
        // 1. Project over an inlined view (Subquery -> Project -> Scan) where the PK is dropped:
        //    row_id_key_positions() returns None, yet FULL refresh must still wrap the SYNTHETIC
        //    row_to_json identity with SET_KEY(branch_idx, ...) to match diff_union_all.
        let inner_scan = scan_with_pk(1, "t1", "public", "t1", &["id", "txt"], &["id"]);
        let view_proj = project(
            vec![colref("id"), colref("txt")],
            vec!["id", "txt"],
            inner_scan,
        );
        let view_subq = parser::OpTree::Subquery {
            alias: "v".to_string(),
            column_aliases: vec![],
            child: Box::new(view_proj),
        };
        let outer_proj = project(vec![colref("txt")], vec!["txt"], view_subq);
        assert_eq!(outer_proj.row_id_key_positions(), None);
        let view_sql = build_union_all_branch_refresh_sql(
            1,
            "SELECT txt FROM (SELECT id, txt FROM t1) v",
            "SELECT txt FROM (SELECT id, txt FROM t1) v",
            &outer_proj,
        )
        .expect("Project returning None must still produce a branch-prefixed UNION ALL SQL");
        assert!(view_sql.contains("pgtrickle.encode_row_id_v3('SET_KEY', ROW(1::int4, pgtrickle.encode_row_id_v3('SYNTHETIC', ROW(row_to_json(sub)::text))))"));

        // 2. Scalar aggregate branch must produce __singleton_group, never invalid ROW().
        let agg_scan = scan_with_pk(2, "t2", "public", "t2", &["id", "amount"], &["id"]);
        let scalar_agg = aggregate(vec![], vec![sum_col("amount", "total")], agg_scan);
        let scalar_proj = project(
            vec![lit("'A'"), colref("total")],
            vec!["src", "total"],
            scalar_agg,
        );
        let agg_sql = build_union_all_branch_refresh_sql(
            2,
            "SELECT 'A' AS src, sum(amount) AS total FROM t2",
            "SELECT 'A' AS src, sum(amount) AS total FROM t2",
            &scalar_proj,
        )
        .expect("Scalar aggregate branch must build valid SET_KEY(__singleton_group) SQL");
        assert!(agg_sql.contains("pgtrickle.encode_row_id_v3('SET_KEY', ROW(2::int4, pgtrickle.encode_row_id_v3('GROUP_KEY', ROW('__singleton_group'::text))))"));
        assert!(!agg_sql.contains("ROW()"));

        // 3. Unnamed expression key column (`col_1`) must alias sub(...) positionally instead of bailing out.
        let expr_scan = scan_with_pk(3, "t3", "public", "t3", &["id", "txt"], &["id"]);
        let expr_proj = project(
            vec![
                lit("'A'"),
                parser::Expr::Raw("id + 1".into()),
                colref("txt"),
            ],
            vec!["src", "col_1", "txt"],
            expr_scan,
        );
        let synth_sql = build_union_all_branch_refresh_sql(
            1,
            "SELECT 'A' AS src, id + 1, txt FROM t3",
            "SELECT 'A' AS src, id + 1, txt FROM t3",
            &expr_proj,
        )
        .expect("Unnamed expression column must use positional sub(...) aliases");
        assert!(synth_sql.contains("sub(\"src\", \"col_1\", \"txt\")"));
        assert!(synth_sql.contains("sub.\"col_1\""));
    }

    #[test]
    fn test_align_delta_output_columns_to_storage_renames_unnamed_cols_and_keeps_internal() {
        let st_cols = vec![
            StOutputColumn {
                name: "src".to_string(),
                type_oid: 25,
                typmod: -1,
                formatted_type: "text".to_string(),
            },
            StOutputColumn {
                name: "?column?".to_string(),
                type_oid: 23,
                typmod: -1,
                formatted_type: "integer".to_string(),
            },
            StOutputColumn {
                name: "v".to_string(),
                type_oid: 1700,
                typmod: -1,
                formatted_type: "numeric".to_string(),
            },
        ];
        let def_types = vec![(25, -1), (23, -1), (1700, -1)];
        let mut cols = vec![
            "src".to_string(),
            "col_1".to_string(),
            "v".to_string(),
            "__pgt_count".to_string(),
        ];
        let sql = align_delta_output_columns_to_storage(
            "SELECT * FROM __pgt_cte".to_string(),
            &mut cols,
            true,
            &st_cols,
            &def_types,
        );
        assert_eq!(cols, vec!["src", "?column?", "v", "__pgt_count"]);
        assert!(sql.contains("\"col_1\" AS \"?column?\""));
        assert!(sql.contains("\"__pgt_count\""));
        assert!(sql.contains("\"__pgt_key_changed\""));

        // Matching names and untyped matching OIDs return original SQL untouched.
        let untouched = align_delta_output_columns_to_storage(
            "SELECT * FROM __pgt_cte".to_string(),
            &mut cols,
            false,
            &st_cols,
            &def_types,
        );
        assert_eq!(untouched, "SELECT * FROM __pgt_cte");
    }

    #[test]
    fn test_align_diff_result_with_columns_casts_typmods_and_preserves_top_level_with() {
        let mut ctx = operators::test_helpers::test_ctx();
        let scan = operators::test_helpers::scan_with_pk(
            1,
            "a",
            "public",
            "a",
            &["src", "id", "w"],
            &["id"],
        );
        let diff_res = ctx.diff_node(&scan).unwrap();
        let initial_cte = diff_res.cte_name.clone();

        // Untyped matching columns stay untouched.
        let untyped_cols = vec![
            StOutputColumn {
                name: "src".into(),
                type_oid: 25,
                typmod: -1,
                formatted_type: "text".into(),
            },
            StOutputColumn {
                name: "id".into(),
                type_oid: 23,
                typmod: -1,
                formatted_type: "integer".into(),
            },
            StOutputColumn {
                name: "w".into(),
                type_oid: 1700,
                typmod: -1,
                formatted_type: "numeric".into(),
            },
        ];
        let def_types = vec![(25, -1), (23, -1), (1700, -1)];
        let untouched =
            align_diff_result_with_columns(&mut ctx, diff_res.clone(), &untyped_cols, &def_types);
        assert_eq!(untouched.cte_name, initial_cte);

        // Storage columns with typmod (numeric(10,2), character varying(2)) or altered
        // base type (bigint) add a top-level alignment CTE inside the WITH chain.
        let typed_cols = vec![
            StOutputColumn {
                name: "src".into(),
                type_oid: 1043,
                typmod: 6,
                formatted_type: "character varying(2)".into(),
            },
            StOutputColumn {
                name: "id".into(),
                type_oid: 20,
                typmod: -1,
                formatted_type: "bigint".into(),
            },
            StOutputColumn {
                name: "w".into(),
                type_oid: 1700,
                typmod: 655_366,
                formatted_type: "numeric(10,2)".into(),
            },
        ];
        let aligned = align_diff_result_with_columns(&mut ctx, diff_res, &typed_cols, &def_types);
        assert_ne!(aligned.cte_name, initial_cte);
        assert_eq!(aligned.columns, vec!["src", "id", "w"]);
        let sql = ctx.build_with_query(&aligned.cte_name);
        assert!(sql.starts_with("WITH "), "expected top-level WITH: {sql}");
        assert!(
            sql.contains("CAST(\"src\" AS character varying(2)) AS \"src\""),
            "{sql}"
        );
        assert!(sql.contains("CAST(\"id\" AS bigint) AS \"id\""), "{sql}");
        assert!(
            sql.contains("CAST(\"w\" AS numeric(10,2)) AS \"w\""),
            "{sql}"
        );
    }

    #[test]
    fn test_align_diff_result_with_columns_handles_duplicate_cols_and_key_changed() {
        let mut ctx = operators::test_helpers::test_ctx();
        ctx.add_cte(
            "__pgt_cte_dup".to_string(),
            "SELECT 1 AS __pgt_row_id, 'I' AS __pgt_action, true AS __pgt_key_changed, 1 AS x, 2.5 AS x".to_string(),
        );
        ctx.mark_cte_key_changed_before_columns("__pgt_cte_dup");
        let diff_res = diff::DiffResult {
            cte_name: "__pgt_cte_dup".to_string(),
            columns: vec!["x".to_string(), "x".to_string()],
            schema: schema::RelationSchema::from_names(&["x".into(), "x".into()]),
            is_deduplicated: true,
            has_key_changed: true,
        };
        let st_cols = vec![
            StOutputColumn {
                name: "x".into(),
                type_oid: 23,
                typmod: -1,
                formatted_type: "integer".into(),
            },
            StOutputColumn {
                name: "x_1".into(),
                type_oid: 1700,
                typmod: 655_366,
                formatted_type: "numeric(10,2)".into(),
            },
        ];
        let aligned =
            align_diff_result_with_columns(&mut ctx, diff_res, &st_cols, &[(23, -1), (1700, -1)]);
        assert_eq!(aligned.columns, vec!["x", "x_1"]);
        let sql = ctx.build_with_query(&aligned.cte_name);
        assert!(
            sql.contains("__pgt_cte_dup AS __pgt_st_align_input(\"__pgt_row_id\", \"__pgt_action\", \"__pgt_key_changed\", \"__pgt_pos_0\", \"__pgt_pos_1\")"),
            "{sql}"
        );
        assert!(sql.contains("\"__pgt_pos_0\" AS \"x\""), "{sql}");
        assert!(
            sql.contains("CAST(\"__pgt_pos_1\" AS numeric(10,2)) AS \"x_1\""),
            "{sql}"
        );
        assert!(sql.contains("\"__pgt_key_changed\""), "{sql}");
    }

    #[test]
    fn test_strip_outer_parens_and_trailing_order_by() {
        assert_eq!(
            strip_outer_parens("((SELECT 1 UNION ALL SELECT 2))"),
            Some("SELECT 1 UNION ALL SELECT 2")
        );
        assert_eq!(
            strip_outer_parens("(SELECT 1) UNION ALL (SELECT 2)"),
            Some("(SELECT 1) UNION ALL (SELECT 2)")
        );
        assert_eq!(
            strip_trailing_order_by("SELECT k FROM a UNION ALL SELECT k FROM b ORDER BY k DESC"),
            Some("SELECT k FROM a UNION ALL SELECT k FROM b")
        );
        assert_eq!(
            strip_trailing_order_by(
                "SELECT array_agg(k ORDER BY k) FROM a UNION ALL SELECT array_agg(k ORDER BY k) FROM b"
            ),
            Some(
                "SELECT array_agg(k ORDER BY k) FROM a UNION ALL SELECT array_agg(k ORDER BY k) FROM b"
            )
        );
        assert_eq!(
            strip_trailing_order_by(
                "SELECT k, count(*) FROM a GROUP BY k UNION ALL SELECT k, count(*) FROM b GROUP BY k ORDER BY k"
            ),
            Some(
                "SELECT k, count(*) FROM a GROUP BY k UNION ALL SELECT k, count(*) FROM b GROUP BY k"
            )
        );
        assert_eq!(
            strip_trailing_order_by("SELECT k FROM a UNION ALL SELECT k FROM b ORDER BY k LIMIT 5"),
            None
        );
    }

    #[test]
    fn test_parse_select_star_subquery_layer_variants() {
        let l1 = parse_select_star_subquery_layer("SELECT * FROM (SELECT 1 UNION ALL SELECT 2) x")
            .unwrap();
        assert_eq!(l1.inner_sql, "SELECT 1 UNION ALL SELECT 2");
        assert_eq!(l1.where_sql, None);

        let l2 = parse_select_star_subquery_layer(
            "SELECT /* c */ * FROM (SELECT a, b FROM t1 UNION ALL SELECT a, b FROM t2) AS \"My Sub\"(c1, c2) WHERE c1 > 10 AND 'ORDER BY' <> c2 ORDER BY c1",
        )
        .unwrap();
        assert_eq!(
            l2.inner_sql,
            "SELECT a, b FROM t1 UNION ALL SELECT a, b FROM t2"
        );
        assert_eq!(l2.where_sql, Some("c1 > 10 AND 'ORDER BY' <> c2"));

        // PG16+ alias-free subquery in FROM with WHERE
        let l3 = parse_select_star_subquery_layer(
            "SELECT * FROM (SELECT k FROM a UNION ALL SELECT k FROM b) WHERE k > 0",
        )
        .unwrap();
        assert_eq!(l3.inner_sql, "SELECT k FROM a UNION ALL SELECT k FROM b");
        assert_eq!(l3.where_sql, Some("k > 0"));

        // Non-`*`, DISTINCT, joins, and GROUP BY must fail closed.
        assert!(parse_select_star_subquery_layer("SELECT k FROM (SELECT k FROM a) x").is_none());
        assert!(
            parse_select_star_subquery_layer("SELECT DISTINCT * FROM (SELECT k FROM a) x")
                .is_none()
        );
        assert!(
            parse_select_star_subquery_layer(
                "SELECT * FROM (SELECT k FROM a) x JOIN b ON x.k = b.k"
            )
            .is_none()
        );
        assert!(
            parse_select_star_subquery_layer("SELECT * FROM (SELECT k FROM a) x GROUP BY k")
                .is_none()
        );
    }

    #[test]
    fn test_build_union_all_refresh_sql_for_tree_subquery_filter_and_nested() {
        let branch1 = project(
            vec![lit("'A'"), colref("k"), colref("v")],
            vec!["src", "k", "v"],
            scan_with_pk(1, "a", "public", "a", &["k", "v"], &["k"]),
        );
        let branch2 = project(
            vec![lit("'B'"), colref("k"), colref("v")],
            vec!["src", "k", "v"],
            scan_with_pk(2, "b", "public", "b", &["k", "v"], &["k"]),
        );
        let ua = union_all(vec![branch1.clone(), branch2.clone()]);

        // 1. SELECT * FROM (<UNION ALL>) AS u_expr
        let subq_tree = parser::OpTree::Subquery {
            alias: "u_expr".to_string(),
            column_aliases: vec![],
            child: Box::new(ua.clone()),
        };
        let sql1 = build_union_all_refresh_sql_for_tree(
            "SELECT * FROM (SELECT 'A' AS src, k, v FROM a UNION ALL SELECT 'B' AS src, k, v FROM b) AS u_expr",
            &subq_tree,
            &[],
        )
        .expect("Subquery over UnionAll must build per-branch SET_KEY SQL");
        assert!(sql1.starts_with(
            "SELECT * FROM (SELECT pgtrickle.encode_row_id_v3('SET_KEY', ROW(1::int4,"
        ));
        assert!(sql1.contains("encode_row_id_v3('SET_KEY', ROW(2::int4,"));
        assert!(sql1.ends_with(") AS \"u_expr\""));

        // 2. Filter(WHERE) + Subquery with column aliases
        let subq_aliased = parser::OpTree::Subquery {
            alias: "x".to_string(),
            column_aliases: vec!["c_src".into(), "c_k".into(), "c_v".into()],
            child: Box::new(ua.clone()),
        };
        let filtered_tree = filter(binop(">", colref("c_k"), lit("10")), subq_aliased);
        let sql2 = build_union_all_refresh_sql_for_tree(
            "SELECT * FROM (SELECT 'A' AS src, k, v FROM a UNION ALL SELECT 'B' AS src, k, v FROM b) AS x(c_src, c_k, c_v) WHERE c_k > 10",
            &filtered_tree,
            &[],
        )
        .expect("Filter + aliased Subquery over UnionAll must build matching SQL");
        assert!(
            sql2.contains("AS \"x\"(\"__pgt_row_id\", \"c_src\", \"c_k\", \"c_v\") WHERE c_k > 10")
        );

        // 3. UnionAll branch containing SELECT * FROM u_expr
        let branch3 = project(
            vec![lit("'C'"), colref("k"), colref("v")],
            vec!["src", "k", "v"],
            scan_with_pk(3, "c", "public", "c", &["k", "v"], &["k"]),
        );
        let outer_ua = union_all(vec![subq_tree, branch3]);
        let sql3 = build_union_all_refresh_sql_for_tree(
            "SELECT * FROM (SELECT 'A' AS src, k, v FROM a UNION ALL SELECT 'B' AS src, k, v FROM b) AS u_expr UNION ALL SELECT 'C' AS src, k, v FROM c",
            &outer_ua,
            &[],
        )
        .expect("UnionAll with Subquery(UnionAll) branch must nest SET_KEY cleanly");
        assert!(sql3.contains("sub(\"__pgt_row_id\", \"src\", \"k\", \"v\")"));
        assert!(sql3.contains("ROW(1::int4, sub.\"__pgt_row_id\")"));
        assert!(sql3.contains("ROW(2::int4,"));
    }

    // ── P2 property / fuzz tests ──────────────────────────────────────────

    proptest! {
        #[test]
        fn prop_split_top_level_union_all_no_panic(input in ".*") {
            let _ = split_top_level_union_all(&input);
        }

        #[test]
        fn prop_split_leading_with_clause_no_panic(input in ".*") {
            let _ = split_leading_with_clause(&input);
        }

        #[test]
        fn prop_split_top_level_set_op_no_panic(input in ".*") {
            let _ = split_top_level_set_op(&input);
        }

        #[test]
        fn prop_parse_select_star_subquery_layer_no_panic(input in ".*") {
            let _ = parse_select_star_subquery_layer(&input);
            let _ = strip_outer_parens(&input);
            let _ = strip_trailing_order_by(&input);
        }
    }
}
