//! Bounded SPI execution for MT-8 aggregate plans.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Duration;

#[cfg(not(test))]
use std::time::Instant;

#[cfg(not(test))]
use pgrx::prelude::*;

use crate::dvm::operators::vectorized_agg::{
    VectorAggregateExprPlan, VectorAggregateFunction, VectorAggregatePlan, VectorColumnPlan,
    VectorType,
};
use crate::error::PgTrickleError;

pub const VECTOR_PAGE_ROWS: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ScalarValue {
    Bool(bool),
    Int2(i16),
    Int4(i32),
    Int8(i64),
    Date(i32),
    Timestamp(i64),
    TimestampTz(i64),
}

/// One dependency-free, owned input column. `nulls[i]` describes `values[i]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedColumn {
    Bool(Vec<bool>, Vec<bool>),
    Int2(Vec<i16>, Vec<bool>),
    Int4(Vec<i32>, Vec<bool>),
    Int8(Vec<i64>, Vec<bool>),
    Date(Vec<i32>, Vec<bool>),
    Timestamp(Vec<i64>, Vec<bool>),
    TimestampTz(Vec<i64>, Vec<bool>),
}

impl OwnedColumn {
    fn with_capacity(value_type: VectorType, capacity: usize) -> Self {
        match value_type {
            VectorType::Bool => {
                Self::Bool(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            VectorType::Int2 => {
                Self::Int2(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            VectorType::Int4 => {
                Self::Int4(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            VectorType::Int8 => {
                Self::Int8(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            VectorType::Date => {
                Self::Date(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            VectorType::Timestamp => {
                Self::Timestamp(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            VectorType::TimestampTz => {
                Self::TimestampTz(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Bool(_, nulls)
            | Self::Int2(_, nulls)
            | Self::Int4(_, nulls)
            | Self::Int8(_, nulls)
            | Self::Date(_, nulls)
            | Self::Timestamp(_, nulls)
            | Self::TimestampTz(_, nulls) => nulls.len(),
        }
    }

    fn value(&self, index: usize) -> Option<ScalarValue> {
        match self {
            Self::Bool(values, nulls) => (!nulls[index]).then(|| ScalarValue::Bool(values[index])),
            Self::Int2(values, nulls) => (!nulls[index]).then(|| ScalarValue::Int2(values[index])),
            Self::Int4(values, nulls) => (!nulls[index]).then(|| ScalarValue::Int4(values[index])),
            Self::Int8(values, nulls) => (!nulls[index]).then(|| ScalarValue::Int8(values[index])),
            Self::Date(values, nulls) => (!nulls[index]).then(|| ScalarValue::Date(values[index])),
            Self::Timestamp(values, nulls) => {
                (!nulls[index]).then(|| ScalarValue::Timestamp(values[index]))
            }
            Self::TimestampTz(values, nulls) => {
                (!nulls[index]).then(|| ScalarValue::TimestampTz(values[index]))
            }
        }
    }

    fn byte_width(&self) -> usize {
        match self {
            Self::Bool(..) => 2,
            Self::Int2(..) => 3,
            Self::Int4(..) | Self::Date(..) => 5,
            Self::Int8(..) | Self::Timestamp(..) | Self::TimestampTz(..) => 9,
        }
    }

    #[cfg(not(test))]
    fn push_datum(&mut self, datum: Option<pg_sys::Datum>) {
        let is_null = datum.is_none();
        let raw = datum.map(pg_sys::Datum::value).unwrap_or_default();
        match self {
            Self::Bool(values, nulls) => {
                values.push(raw != 0);
                nulls.push(is_null);
            }
            Self::Int2(values, nulls) => {
                values.push(raw as i16);
                nulls.push(is_null);
            }
            Self::Int4(values, nulls) => {
                values.push(raw as i32);
                nulls.push(is_null);
            }
            Self::Int8(values, nulls) => {
                values.push(raw as i64);
                nulls.push(is_null);
            }
            Self::Date(values, nulls) => {
                values.push(raw as i32);
                nulls.push(is_null);
            }
            Self::Timestamp(values, nulls) => {
                values.push(raw as i64);
                nulls.push(is_null);
            }
            Self::TimestampTz(values, nulls) => {
                values.push(raw as i64);
                nulls.push(is_null);
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorPage {
    pub actions: Vec<i8>,
    pub group_columns: Vec<OwnedColumn>,
    /// One slot per output. COUNT(*) and repeated typed inputs have no column.
    pub aggregate_columns: Vec<Option<OwnedColumn>>,
}

impl VectorPage {
    pub fn bytes(&self) -> usize {
        self.actions.len()
            + self
                .group_columns
                .iter()
                .chain(self.aggregate_columns.iter().flatten())
                .map(|column| column.len() * column.byte_width())
                .sum::<usize>()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggregateTransition {
    Count {
        inserted: i64,
        deleted: i64,
    },
    Sum {
        inserted: i64,
        deleted: i64,
        inserted_nonnull: i64,
        deleted_nonnull: i64,
    },
    Avg {
        inserted_sum: i64,
        deleted_sum: i64,
        inserted_count: i64,
        deleted_count: i64,
    },
    MinMax {
        inserted: Option<ScalarValue>,
        deleted: Option<ScalarValue>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReducedGroup {
    pub key: Vec<Option<ScalarValue>>,
    pub inserted_rows: i64,
    pub deleted_rows: i64,
    pub transitions: Vec<AggregateTransition>,
}

// Keep logical output slots stable for accumulator SQL. Only the first
// reference to a typed input owns a page column. A different output can
// own its transition, e.g. COUNT(x) preceding SUM(x).
struct InputLayout<'a> {
    columns: Vec<Option<&'a VectorColumnPlan>>,
    active: Vec<(usize, usize)>,
    derived: Vec<(usize, Option<usize>)>,
}

impl<'a> InputLayout<'a> {
    fn new(plan: &'a VectorAggregatePlan) -> Self {
        use VectorAggregateFunction::{Avg, Count, Sum};

        let mut columns = Vec::new();
        let mut active = Vec::new();
        let mut derived = Vec::new();
        for (index, aggregate) in plan.aggregates.iter().enumerate() {
            let Some(input) = aggregate.input.as_ref() else {
                columns.push(None);
                derived.push((index, None));
                continue;
            };
            let ordinal = columns
                .iter()
                .position(|column| *column == Some(input))
                .unwrap_or(index);
            columns.push((ordinal == index).then_some(input));

            // Prefer a sum-bearing state even if COUNT occurs first.
            // A count-only input must never perform arithmetic on its values.
            let find = |function| {
                plan.aggregates.iter().position(|candidate| {
                    candidate.input == aggregate.input && candidate.function == function
                })
            };
            let owner = match aggregate.function {
                Sum => find(Sum),
                Avg => find(Sum).or_else(|| find(Avg)),
                Count => find(Sum).or_else(|| find(Avg)).or_else(|| find(Count)),
                _ => None,
            }
            .unwrap_or(index);
            if owner == index {
                active.push((index, ordinal));
            } else {
                derived.push((index, Some(owner)));
            }
        }
        Self {
            columns,
            active,
            derived,
        }
    }

    // Restore logical transitions once per group, outside the input row loop.
    fn project(&self, group: &mut ReducedGroup) {
        use AggregateTransition::{Avg, Count, Sum};

        for &(index, owner) in &self.derived {
            let Some(owner) = owner else {
                group.transitions[index] = Count {
                    inserted: group.inserted_rows,
                    deleted: group.deleted_rows,
                };
                continue;
            };
            let source = &group.transitions[owner];
            group.transitions[index] = match (&group.transitions[index], source) {
                (
                    Count { .. },
                    Sum {
                        inserted_nonnull,
                        deleted_nonnull,
                        ..
                    }
                    | Avg {
                        inserted_count: inserted_nonnull,
                        deleted_count: deleted_nonnull,
                        ..
                    },
                ) => Count {
                    inserted: *inserted_nonnull,
                    deleted: *deleted_nonnull,
                },
                (
                    Avg { .. },
                    Sum {
                        inserted,
                        deleted,
                        inserted_nonnull,
                        deleted_nonnull,
                    },
                ) => Avg {
                    inserted_sum: *inserted,
                    deleted_sum: *deleted,
                    inserted_count: *inserted_nonnull,
                    deleted_count: *deleted_nonnull,
                },
                _ => source.clone(),
            };
        }
    }
}

pub fn reduce_page(
    plan: &VectorAggregatePlan,
    page: &VectorPage,
) -> Result<Vec<ReducedGroup>, PgTrickleError> {
    reduce_with_layout(plan, &InputLayout::new(plan), page)
}

fn reduce_with_layout(
    plan: &VectorAggregatePlan,
    layout: &InputLayout<'_>,
    page: &VectorPage,
) -> Result<Vec<ReducedGroup>, PgTrickleError> {
    validate_page(plan, layout, page)?;
    // Use inline keys for the common one-column case. Wider keys borrow a
    // reusable buffer for lookup and only need ownership on a miss.
    let mut single = HashMap::<Option<ScalarValue>, usize>::new();
    let mut composite = HashMap::<Vec<Option<ScalarValue>>, usize>::new();
    let mut scratch = Vec::new();
    let mut groups = Vec::<ReducedGroup>::new();

    for row in 0..page.actions.len() {
        let next = groups.len();
        let group_index = match page.group_columns.as_slice() {
            [] => 0,
            [column] => *single.entry(column.value(row)).or_insert(next),
            columns => {
                scratch.clear();
                scratch.extend(columns.iter().map(|column| column.value(row)));
                match composite.get(scratch.as_slice()) {
                    Some(&index) => index,
                    None => {
                        composite.insert(scratch.clone(), next);
                        next
                    }
                }
            }
        };
        if group_index == next {
            groups.push(ReducedGroup {
                key: Vec::new(),
                inserted_rows: 0,
                deleted_rows: 0,
                transitions: plan.aggregates.iter().map(empty_transition).collect(),
            });
        }
        let group = &mut groups[group_index];
        let inserted = page.actions[row] == 1;
        let row_counter = if inserted {
            &mut group.inserted_rows
        } else {
            &mut group.deleted_rows
        };
        *row_counter = checked_add(*row_counter, 1, "COUNT(*)")?;

        for &(index, ordinal) in &layout.active {
            let aggregate = &plan.aggregates[index];
            let value = page.aggregate_columns[ordinal]
                .as_ref()
                .and_then(|column| column.value(row));
            accumulate(&mut group.transitions[index], aggregate, value, inserted)?;
        }
    }

    // Move each key into its output slot once. Never use hash iteration
    // order to drive cross-page combines or decide when to flush.
    for (key, index) in single {
        groups[index].key = vec![key];
    }
    for (key, index) in composite {
        groups[index].key = key;
    }
    for group in &mut groups {
        layout.project(group);
    }
    Ok(groups)
}

type GroupMap = HashMap<Vec<Option<ScalarValue>>, ReducedGroup>;

/// Keep the page reduction boundary and first-seen order. In particular,
/// a hit at capacity must combine without flushing or reserving another slot.
fn accumulate_group(
    plan: &VectorAggregatePlan,
    accumulated: &mut GroupMap,
    group_limit: usize,
    mut group: ReducedGroup,
    flush: impl FnOnce(&mut GroupMap) -> Result<u64, PgTrickleError>,
) -> Result<u64, PgTrickleError> {
    let key = std::mem::take(&mut group.key);
    if accumulated.len() >= group_limit {
        if let Some(existing) = accumulated.get_mut(&key) {
            combine_group(plan, existing, &group)?;
            return Ok(0);
        }
        let emitted = flush(accumulated)?;
        accumulated.insert(key, group);
        return Ok(emitted);
    }

    match accumulated.entry(key) {
        Entry::Occupied(mut entry) => combine_group(plan, entry.get_mut(), &group)?,
        Entry::Vacant(entry) => {
            entry.insert(group);
        }
    }
    Ok(0)
}

fn combine_group(
    plan: &VectorAggregatePlan,
    target: &mut ReducedGroup,
    incoming: &ReducedGroup,
) -> Result<(), PgTrickleError> {
    target.inserted_rows = checked_add(target.inserted_rows, incoming.inserted_rows, "COUNT(*)")?;
    target.deleted_rows = checked_add(target.deleted_rows, incoming.deleted_rows, "COUNT(*)")?;
    for ((target, incoming), aggregate) in target
        .transitions
        .iter_mut()
        .zip(&incoming.transitions)
        .zip(&plan.aggregates)
    {
        match (target, incoming) {
            (
                AggregateTransition::Count { inserted, deleted },
                AggregateTransition::Count {
                    inserted: add_inserted,
                    deleted: add_deleted,
                },
            ) => {
                *inserted = checked_add(*inserted, *add_inserted, &aggregate.output_alias)?;
                *deleted = checked_add(*deleted, *add_deleted, &aggregate.output_alias)?;
            }
            (
                AggregateTransition::Sum {
                    inserted,
                    deleted,
                    inserted_nonnull,
                    deleted_nonnull,
                },
                AggregateTransition::Sum {
                    inserted: add_inserted,
                    deleted: add_deleted,
                    inserted_nonnull: add_inserted_nonnull,
                    deleted_nonnull: add_deleted_nonnull,
                },
            ) => {
                *inserted = checked_add(*inserted, *add_inserted, &aggregate.output_alias)?;
                *deleted = checked_add(*deleted, *add_deleted, &aggregate.output_alias)?;
                *inserted_nonnull = checked_add(
                    *inserted_nonnull,
                    *add_inserted_nonnull,
                    &aggregate.output_alias,
                )?;
                *deleted_nonnull = checked_add(
                    *deleted_nonnull,
                    *add_deleted_nonnull,
                    &aggregate.output_alias,
                )?;
            }
            (
                AggregateTransition::Avg {
                    inserted_sum,
                    deleted_sum,
                    inserted_count,
                    deleted_count,
                },
                AggregateTransition::Avg {
                    inserted_sum: add_inserted_sum,
                    deleted_sum: add_deleted_sum,
                    inserted_count: add_inserted_count,
                    deleted_count: add_deleted_count,
                },
            ) => {
                *inserted_sum =
                    checked_add(*inserted_sum, *add_inserted_sum, &aggregate.output_alias)?;
                *deleted_sum =
                    checked_add(*deleted_sum, *add_deleted_sum, &aggregate.output_alias)?;
                *inserted_count = checked_add(
                    *inserted_count,
                    *add_inserted_count,
                    &aggregate.output_alias,
                )?;
                *deleted_count =
                    checked_add(*deleted_count, *add_deleted_count, &aggregate.output_alias)?;
            }
            (
                AggregateTransition::MinMax { inserted, deleted },
                AggregateTransition::MinMax {
                    inserted: add_inserted,
                    deleted: add_deleted,
                },
            ) => {
                merge_extreme(inserted, *add_inserted, aggregate.function);
                merge_extreme(deleted, *add_deleted, aggregate.function);
            }
            _ => {
                return Err(PgTrickleError::InternalError(
                    "vector aggregate transition shape changed".to_string(),
                ));
            }
        }
    }
    Ok(())
}

fn merge_extreme(
    current: &mut Option<ScalarValue>,
    incoming: Option<ScalarValue>,
    function: VectorAggregateFunction,
) {
    if let Some(value) = incoming {
        let replace = current.is_none_or(|existing| match function {
            VectorAggregateFunction::Min => value < existing,
            VectorAggregateFunction::Max => value > existing,
            _ => false,
        });
        if replace {
            *current = Some(value);
        }
    }
}

fn aggregate_group_limit(plan: &VectorAggregatePlan, byte_limit: u64) -> usize {
    // ponytail: conservative HashMap estimate; add allocator accounting if the
    // fixed-width aggregate matrix grows beyond these entry shapes.
    let bytes_per_group = 128usize
        .saturating_add(plan.group_keys.len().saturating_mul(32))
        .saturating_add(plan.aggregates.len().saturating_mul(64));
    ((byte_limit as usize / 2) / bytes_per_group.max(1)).max(1)
}

fn validate_page(
    plan: &VectorAggregatePlan,
    layout: &InputLayout<'_>,
    page: &VectorPage,
) -> Result<(), PgTrickleError> {
    let rows = page.actions.len();
    if rows > VECTOR_PAGE_ROWS
        || page.group_columns.len() != plan.group_keys.len()
        || page.aggregate_columns.len() != plan.aggregates.len()
        || page.group_columns.iter().any(|column| column.len() != rows)
        || page
            .aggregate_columns
            .iter()
            .flatten()
            .any(|column| column.len() != rows)
        || page.actions.iter().any(|action| !matches!(action, -1 | 1))
    {
        return Err(PgTrickleError::InternalError(
            "invalid vector aggregate page shape".to_string(),
        ));
    }
    for (input, column) in layout.columns.iter().zip(&page.aggregate_columns) {
        if input.is_some() != column.is_some() {
            return Err(PgTrickleError::InternalError(
                "vector aggregate input column mismatch".to_string(),
            ));
        }
    }
    Ok(())
}

fn empty_transition(plan: &VectorAggregateExprPlan) -> AggregateTransition {
    match plan.function {
        VectorAggregateFunction::CountStar | VectorAggregateFunction::Count => {
            AggregateTransition::Count {
                inserted: 0,
                deleted: 0,
            }
        }
        VectorAggregateFunction::Sum => AggregateTransition::Sum {
            inserted: 0,
            deleted: 0,
            inserted_nonnull: 0,
            deleted_nonnull: 0,
        },
        VectorAggregateFunction::Avg => AggregateTransition::Avg {
            inserted_sum: 0,
            deleted_sum: 0,
            inserted_count: 0,
            deleted_count: 0,
        },
        VectorAggregateFunction::Min | VectorAggregateFunction::Max => {
            AggregateTransition::MinMax {
                inserted: None,
                deleted: None,
            }
        }
    }
}

fn accumulate(
    transition: &mut AggregateTransition,
    plan: &VectorAggregateExprPlan,
    value: Option<ScalarValue>,
    inserted: bool,
) -> Result<(), PgTrickleError> {
    match transition {
        AggregateTransition::Count {
            inserted: insert_count,
            deleted: delete_count,
        } => {
            if matches!(plan.function, VectorAggregateFunction::CountStar) || value.is_some() {
                let count = if inserted { insert_count } else { delete_count };
                *count = checked_add(*count, 1, &plan.output_alias)?;
            }
        }
        AggregateTransition::Sum {
            inserted: insert_sum,
            deleted: delete_sum,
            inserted_nonnull,
            deleted_nonnull,
        } => {
            if let Some(value) = value {
                let value = integer_value(value, &plan.output_alias)?;
                let (sum, count) = if inserted {
                    (insert_sum, inserted_nonnull)
                } else {
                    (delete_sum, deleted_nonnull)
                };
                *sum = checked_add(*sum, value, &plan.output_alias)?;
                *count = checked_add(*count, 1, &plan.output_alias)?;
            }
        }
        AggregateTransition::Avg {
            inserted_sum,
            deleted_sum,
            inserted_count,
            deleted_count,
        } => {
            if let Some(value) = value {
                let value = integer_value(value, &plan.output_alias)?;
                let (sum, count) = if inserted {
                    (inserted_sum, inserted_count)
                } else {
                    (deleted_sum, deleted_count)
                };
                *sum = checked_add(*sum, value, &plan.output_alias)?;
                *count = checked_add(*count, 1, &plan.output_alias)?;
            }
        }
        AggregateTransition::MinMax {
            inserted: insert_extreme,
            deleted: delete_extreme,
        } => {
            if let Some(value) = value {
                let extreme = if inserted {
                    insert_extreme
                } else {
                    delete_extreme
                };
                let replace = extreme.is_none_or(|current| match plan.function {
                    VectorAggregateFunction::Min => value < current,
                    VectorAggregateFunction::Max => value > current,
                    _ => false,
                });
                if replace {
                    *extreme = Some(value);
                }
            }
        }
    }
    Ok(())
}

fn integer_value(value: ScalarValue, aggregate: &str) -> Result<i64, PgTrickleError> {
    match value {
        ScalarValue::Int2(value) => Ok(i64::from(value)),
        ScalarValue::Int4(value) => Ok(i64::from(value)),
        _ => Err(PgTrickleError::InternalError(format!(
            "non-integer input reached vector aggregate '{aggregate}'"
        ))),
    }
}

fn checked_add(left: i64, right: i64, aggregate: &str) -> Result<i64, PgTrickleError> {
    left.checked_add(right)
        .ok_or_else(|| PgTrickleError::VectorAggregateOverflow {
            aggregate: aggregate.to_string(),
        })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VectorAggregateStats {
    pub rows_read: u64,
    pub pages_completed: u64,
    pub groups_emitted: u64,
    /// Consolidated keys sent to the repair, including groups that disappeared.
    /// None when the finalizer did not request a MIN/MAX rescan.
    pub rescan_groups_requested: Option<u64>,
    pub bytes_copied: u64,
    pub largest_page_bytes: u64,
    pub applied_rows: u64,
    pub read_time: Duration,
    pub reduce_time: Duration,
    pub finalize_time: Duration,
    pub apply_time: Duration,
}

/// A fresh accumulator can contain repeated keys only across map drains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccumulatorLayout {
    SingleDrain,
    Consolidate,
}

impl AccumulatorLayout {
    fn from_emitted_rows(previous: u64, last: u64) -> Self {
        if previous == 0 && last > 0 {
            Self::SingleDrain
        } else {
            Self::Consolidate
        }
    }
}

/// Existing relations and SQL shells supplied by the refresh orchestrator.
/// Every statement runs in the caller's current transaction.
pub struct VectorAggregateExecution<'a> {
    /// Private scratch table recreated WITH NO DATA for this execution.
    pub accumulator_relation: &'a str,
    pub delta_relation: &'a str,
    /// Caller proved that a MIN/MAX window has no delete rows.
    pub insert_only_minmax: bool,
    /// Existing DELETE, UPDATE, INSERT or MERGE apply statements.
    pub apply_page_sql: &'a [&'a str],
    pub page_byte_limit: u64,
}

#[cfg(not(test))]
pub fn execute_vectorized_aggregate(
    plan: &VectorAggregatePlan,
    execution: &VectorAggregateExecution<'_>,
    build_finalize: impl FnOnce(AccumulatorLayout) -> Result<String, PgTrickleError>,
    prepare_apply: impl Fn(&str, usize) -> Result<(), PgTrickleError>,
) -> Result<VectorAggregateStats, PgTrickleError> {
    let layout = InputLayout::new(plan);
    let fetch_rows = page_row_limit(plan, &layout, execution.page_byte_limit);
    let query = source_query(plan, &layout)?;
    let cursor_name = Spi::connect(|client| {
        client
            .try_open_cursor(
                &query,
                &[
                    plan.frontier_placeholders.0.as_str().into(),
                    plan.frontier_placeholders.1.as_str().into(),
                ],
            )
            .map(|cursor| cursor.detach_into_name())
    })
    .map_err(|error| PgTrickleError::SpiError(format!("vector cursor open: {error}")))?;

    let mut stats = VectorAggregateStats::default();
    let mut accumulated = GroupMap::new();
    let group_limit = aggregate_group_limit(plan, execution.page_byte_limit);
    loop {
        let read_started = Instant::now();
        let page = fetch_page(&cursor_name, plan, &layout, fetch_rows)?;
        stats.read_time += read_started.elapsed();
        let Some(page) = page else { break };
        stats.rows_read = checked_stat_add(stats.rows_read, page.actions.len() as u64)?;
        let page_bytes = page.bytes() as u64;
        stats.bytes_copied = checked_stat_add(stats.bytes_copied, page_bytes)?;
        stats.largest_page_bytes = stats.largest_page_bytes.max(page_bytes);

        let reduce_started = Instant::now();
        let groups = reduce_with_layout(plan, &layout, &page)?;
        for group in groups {
            let emitted = accumulate_group(plan, &mut accumulated, group_limit, group, |groups| {
                flush_groups(plan, execution.accumulator_relation, groups)
            })?;
            stats.groups_emitted = checked_stat_add(stats.groups_emitted, emitted)?;
        }
        stats.reduce_time += reduce_started.elapsed();

        stats.pages_completed = checked_stat_add(stats.pages_completed, 1)?;
    }
    if stats.pages_completed > 0 {
        // Every capacity drain contributes to groups_emitted before this
        // last drain. A single page can overflow and many pages can fit.
        let last = flush_groups(plan, execution.accumulator_relation, &mut accumulated)?;
        let layout = AccumulatorLayout::from_emitted_rows(stats.groups_emitted, last);
        stats.groups_emitted = checked_stat_add(stats.groups_emitted, last)?;
        let finalize_started = Instant::now();
        let finalize_sql = build_finalize(layout)?;
        let repair = needs_minmax_rescan(plan, execution.insert_only_minmax);
        let delta_rows = Spi::connect_mut(|client| {
            let result = client
                .update(finalize_sql.as_str(), None, &[])
                .map_err(|error| PgTrickleError::SpiError(format!("vector finalize: {error}")))?;
            if !repair {
                return Ok::<usize, PgTrickleError>(result.len());
            }
            // The repair statement returns one aggregate row even for a
            // completely filtered delta. Never infer work from rows changed.
            let row = result.first();
            let count = |column| {
                row.get::<i64>(column)
                    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
                    .ok_or_else(|| PgTrickleError::InternalError("missing vector count".into()))
            };
            stats.rescan_groups_requested = Some(u64::try_from(count(1)?).map_err(|_| {
                PgTrickleError::InternalError("invalid vector repair count".into())
            })?);
            usize::try_from(count(2)?)
                .map_err(|_| PgTrickleError::InternalError("invalid vector delta count".into()))
        })?;
        stats.finalize_time = finalize_started.elapsed();
        prepare_apply(execution.delta_relation, delta_rows)?;
        let apply_started = Instant::now();
        for sql in execution.apply_page_sql {
            let applied = Spi::connect_mut(|client| {
                client
                    .update(*sql, None, &[])
                    .map(|table| table.len() as u64)
                    .map_err(|error| PgTrickleError::SpiError(format!("vector apply: {error}")))
            })?;
            stats.applied_rows = checked_stat_add(stats.applied_rows, applied)?;
        }
        stats.apply_time = apply_started.elapsed();
        truncate_relation(execution.accumulator_relation)?;
        truncate_relation(execution.delta_relation)?;
    }
    Ok(stats)
}

#[cfg(not(test))]
fn flush_groups(
    plan: &VectorAggregatePlan,
    relation_name: &str,
    groups: &mut GroupMap,
) -> Result<u64, PgTrickleError> {
    let emitted = groups.len() as u64;
    let mut rows = Vec::with_capacity(groups.len());
    for (key, mut group) in groups.drain() {
        group.key = key;
        rows.push(group);
    }
    insert_groups(plan, relation_name, &rows)?;
    Ok(emitted)
}

/// Type-only SELECT used with `prepare_owner_temp_table` for page accumulators.
pub fn accumulator_empty_select(plan: &VectorAggregatePlan) -> String {
    let mut columns = plan
        .group_keys
        .iter()
        .map(|column| {
            format!(
                "NULL::{} AS {}",
                vector_type_sql(column.value_type),
                quote_ident(&column.name)
            )
        })
        .collect::<Vec<_>>();
    columns.push("NULL::bigint AS __ins_count".to_string());
    columns.push("NULL::bigint AS __del_count".to_string());
    for aggregate in &plan.aggregates {
        let alias = &aggregate.output_alias;
        match aggregate.function {
            VectorAggregateFunction::CountStar | VectorAggregateFunction::Count => {
                columns.push(format!(
                    "NULL::bigint AS {}",
                    quote_ident(&format!("__ins_{alias}"))
                ));
                columns.push(format!(
                    "NULL::bigint AS {}",
                    quote_ident(&format!("__del_{alias}"))
                ));
            }
            VectorAggregateFunction::Sum => {
                for prefix in ["__ins_", "__del_", "__ins_nonnull_", "__del_nonnull_"] {
                    columns.push(format!(
                        "NULL::bigint AS {}",
                        quote_ident(&format!("{prefix}{alias}"))
                    ));
                }
            }
            VectorAggregateFunction::Avg => {
                for prefix in ["__ins_", "__del_", "__ins_count_", "__del_count_"] {
                    columns.push(format!(
                        "NULL::bigint AS {}",
                        quote_ident(&format!("{prefix}{alias}"))
                    ));
                }
            }
            VectorAggregateFunction::Min | VectorAggregateFunction::Max => {
                let value_type = aggregate
                    .input
                    .as_ref()
                    .map(|column| vector_type_sql(column.value_type))
                    .unwrap_or("bigint");
                columns.push(format!(
                    "NULL::{value_type} AS {}",
                    quote_ident(&format!("__ins_{alias}"))
                ));
                columns.push(format!(
                    "NULL::{value_type} AS {}",
                    quote_ident(&format!("__del_{alias}"))
                ));
            }
        }
    }
    format!("SELECT {} WHERE FALSE", columns.join(", "))
}

/// Build the narrow COUNT/SUM/AVG accumulator-to-logical-delta projection.
pub fn algebraic_finalize_sql(
    plan: &VectorAggregatePlan,
    target_relation: &str,
    accumulator_relation: &str,
    delta_relation: &str,
    insert_only_minmax: bool,
    bounded_rescan_relation: Option<&str>,
    layout: AccumulatorLayout,
) -> Result<String, PgTrickleError> {
    if plan.output_projection.is_some() {
        return Err(PgTrickleError::InvalidArgument(
            "vector finalizer requires an unprojected plan".to_string(),
        ));
    }
    let target = quote_qualified(target_relation)?;
    let accumulator = quote_qualified(accumulator_relation)?;
    let delta = quote_qualified(delta_relation)?;
    let consolidated = accumulator_input_sql(plan, &accumulator, layout);
    let needs_minmax_rescan = needs_minmax_rescan(plan, insert_only_minmax);
    let (rescan_cte, rescan_join) = if needs_minmax_rescan {
        // The merge may run after commits beyond this refresh's NEW LSN.
        // Only the frozen per-source relation represents the same frontier
        // as the staged CDC. A live MIN/MAX repair would persist future rows.
        let source = match bounded_rescan_relation {
            Some(relation) => quote_qualified(relation)?,
            None => format!(
                "{}.{}",
                quote_ident(&plan.source_schema),
                quote_ident(&plan.source_table)
            ),
        };
        minmax_rescan_sql(plan, &source)
    } else {
        (String::new(), String::new())
    };
    let consolidated_group_refs = plan
        .group_keys
        .iter()
        .map(|column| format!("d0.{}", quote_ident(&column.name)))
        .collect::<Vec<_>>();
    let group_row_id = if consolidated_group_refs.is_empty() {
        "pgtrickle.encode_row_id_v3('GROUP_KEY', ROW('__singleton_group'::text))".to_string()
    } else {
        crate::dvm::operators::scan::build_hash_expr_for_domain(
            "GROUP_KEY",
            &consolidated_group_refs,
        )
    };
    let group_refs = plan
        .group_keys
        .iter()
        .map(|column| format!("d.{}", quote_ident(&column.name)))
        .collect::<Vec<_>>();
    let row_id = "d.__pgt_group_row_id";
    let join = if plan.group_keys.is_empty() {
        "TRUE".to_string()
    } else {
        format!(
            "pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1({row_id}) AND st.__pgt_row_id = {row_id}"
        )
    };
    let new_count =
        "COALESCE(st.__pgt_count, 0) + COALESCE(d.__ins_count, 0) - COALESCE(d.__del_count, 0)";
    let action = if plan.group_keys.is_empty() {
        "CASE WHEN st.__pgt_count IS NULL AND (COALESCE(d.__ins_count, 0) - COALESCE(d.__del_count, 0)) > 0 THEN 'I' ELSE 'U' END"
    } else {
        "CASE WHEN st.__pgt_count IS NULL AND (COALESCE(d.__ins_count, 0) - COALESCE(d.__del_count, 0)) > 0 THEN 'I' WHEN COALESCE(st.__pgt_count, 0) + COALESCE(d.__ins_count, 0) - COALESCE(d.__del_count, 0) <= 0 THEN 'D' ELSE 'U' END"
    };
    let mut merged = vec![format!(
        "COALESCE(st.__pgt_row_id, {row_id}) AS __pgt_row_id"
    )];
    merged.extend(group_refs.iter().cloned());
    merged.push(format!("{new_count} AS new_count"));
    merged.push("COALESCE(st.__pgt_count, 0) AS old_count".to_string());
    let mut final_values = Vec::new();
    let mut changes = vec!["m.new_count IS DISTINCT FROM m.old_count".to_string()];
    for aggregate in &plan.aggregates {
        let alias = &aggregate.output_alias;
        let quoted_alias = quote_ident(alias);
        let ins = quote_ident(&format!("__ins_{alias}"));
        let del = quote_ident(&format!("__del_{alias}"));
        let (new_value, aux_values) = match aggregate.function {
            VectorAggregateFunction::CountStar | VectorAggregateFunction::Count => (
                format!(
                    "COALESCE(st.{quoted_alias}, 0) + COALESCE(d.{ins}, 0) - COALESCE(d.{del}, 0)"
                ),
                Vec::new(),
            ),
            VectorAggregateFunction::Sum => {
                let aux = quote_ident(&format!("__pgt_aux_nonnull_{alias}"));
                let ins_nonnull = quote_ident(&format!("__ins_nonnull_{alias}"));
                let del_nonnull = quote_ident(&format!("__del_nonnull_{alias}"));
                let new_aux = format!(
                    "COALESCE(st.{aux}, 0) + COALESCE(d.{ins_nonnull}, 0) - COALESCE(d.{del_nonnull}, 0)"
                );
                (
                    format!(
                        "CASE WHEN ({new_aux}) > 0 THEN COALESCE(st.{quoted_alias}, 0) + COALESCE(d.{ins}, 0) - COALESCE(d.{del}, 0) ELSE NULL END"
                    ),
                    vec![(aux, new_aux)],
                )
            }
            VectorAggregateFunction::Avg => {
                let aux_sum = quote_ident(&format!("__pgt_aux_sum_{alias}"));
                let aux_count = quote_ident(&format!("__pgt_aux_count_{alias}"));
                let ins_count = quote_ident(&format!("__ins_count_{alias}"));
                let del_count = quote_ident(&format!("__del_count_{alias}"));
                let new_sum = format!(
                    "COALESCE(st.{aux_sum}, 0) + COALESCE(d.{ins}, 0) - COALESCE(d.{del}, 0)"
                );
                let new_aux_count = format!(
                    "COALESCE(st.{aux_count}, 0) + COALESCE(d.{ins_count}, 0) - COALESCE(d.{del_count}, 0)"
                );
                (
                    format!("({new_sum})::numeric / NULLIF(({new_aux_count}), 0)"),
                    vec![(aux_sum, new_sum), (aux_count, new_aux_count)],
                )
            }
            VectorAggregateFunction::Min => {
                let value = if needs_minmax_rescan {
                    format!("r.{quoted_alias}")
                } else {
                    format!("LEAST(st.{quoted_alias}, d.{ins})")
                };
                (value, Vec::new())
            }
            VectorAggregateFunction::Max => {
                let value = if needs_minmax_rescan {
                    format!("r.{quoted_alias}")
                } else {
                    format!("GREATEST(st.{quoted_alias}, d.{ins})")
                };
                (value, Vec::new())
            }
        };
        merged.push(format!(
            "{new_value} AS {}",
            quote_ident(&format!("new_{alias}"))
        ));
        merged.push(format!(
            "st.{quoted_alias} AS {}",
            quote_ident(&format!("old_{alias}"))
        ));
        changes.push(format!(
            "m.{}::text IS DISTINCT FROM m.{}::text",
            quote_ident(&format!("new_{alias}")),
            quote_ident(&format!("old_{alias}"))
        ));
        final_values.push(format!(
            "CASE WHEN m.__pgt_meta_action = 'D' THEN m.{} ELSE m.{} END AS {quoted_alias}",
            quote_ident(&format!("old_{alias}")),
            quote_ident(&format!("new_{alias}"))
        ));
        for (aux, value) in aux_values {
            let merged_alias = quote_ident(&format!("new_{}", aux.trim_matches('"')));
            let old_alias = quote_ident(&format!("old_{}", aux.trim_matches('"')));
            merged.push(format!("{value} AS {merged_alias}"));
            merged.push(format!("st.{aux} AS {old_alias}"));
            changes.push(format!("m.{merged_alias} IS DISTINCT FROM m.{old_alias}"));
            final_values.push(format!(
                "CASE WHEN m.__pgt_meta_action = 'D' THEN 0 ELSE m.{merged_alias} END AS {aux}"
            ));
        }
    }
    merged.push(format!("{action} AS __pgt_meta_action"));
    let final_groups = plan
        .group_keys
        .iter()
        .map(|column| format!("m.{}", quote_ident(&column.name)))
        .collect::<Vec<_>>();
    let mut outputs = vec![
        "m.__pgt_row_id".to_string(),
        "CASE WHEN m.__pgt_meta_action = 'D' THEN 'D' ELSE 'I' END AS __pgt_action".to_string(),
    ];
    outputs.extend(final_groups);
    outputs.push(
        "CASE WHEN m.__pgt_meta_action = 'D' THEN m.old_count ELSE m.new_count END AS __pgt_count"
            .to_string(),
    );
    outputs.extend(final_values);
    let ctes = format!(
        "WITH d0 AS ({consolidated}), d AS (SELECT d0.*, {group_row_id} AS __pgt_group_row_id FROM d0){rescan_cte}, m AS (SELECT {} FROM d LEFT JOIN {target} st ON {join}{rescan_join})",
        merged.join(", ")
    );
    let select = format!(
        "SELECT {} FROM m WHERE m.__pgt_meta_action IN ('I', 'D') OR (m.__pgt_meta_action = 'U' AND ({}))",
        outputs.join(", "),
        changes.join(" OR ")
    );
    if needs_minmax_rescan {
        // Count the shared, consolidated input, not accumulator flushes or
        // surviving source groups. Return only one row to SPI and preserve
        // the actual insert count for the apply planner.
        Ok(format!(
            "{ctes}, written AS (INSERT INTO {delta} {select} RETURNING 1) SELECT (SELECT count(*) FROM d), count(*) FROM written"
        ))
    } else {
        Ok(format!("INSERT INTO {delta} {ctes} {select}"))
    }
}

fn needs_minmax_rescan(plan: &VectorAggregatePlan, insert_only: bool) -> bool {
    !insert_only
        && plan.aggregates.iter().any(|aggregate| {
            matches!(
                aggregate.function,
                VectorAggregateFunction::Min | VectorAggregateFunction::Max
            )
        })
}

fn minmax_rescan_sql(plan: &VectorAggregatePlan, source: &str) -> (String, String) {
    let source_groups = plan
        .group_keys
        .iter()
        .map(|column| format!("src.{}", quote_ident(&column.name)))
        .collect::<Vec<_>>();
    let aggregates = plan
        .aggregates
        .iter()
        .filter_map(|aggregate| {
            let function = match aggregate.function {
                VectorAggregateFunction::Min => "MIN",
                VectorAggregateFunction::Max => "MAX",
                _ => return None,
            };
            let input = quote_ident(&aggregate.input.as_ref()?.name);
            Some(format!(
                "{function}(src.{input}) AS {}",
                quote_ident(&aggregate.output_alias)
            ))
        })
        .collect::<Vec<_>>();
    if source_groups.is_empty() {
        return (
            format!(
                ", r AS (SELECT {} FROM {source} src)",
                aggregates.join(", ")
            ),
            " LEFT JOIN r ON TRUE".to_string(),
        );
    }
    let source_row_id = crate::dvm::operators::scan::build_hash_expr_for_domain(
        "GROUP_KEY",
        &plan
            .group_keys
            .iter()
            .map(|column| format!("src.{}", quote_ident(&column.name)))
            .collect::<Vec<_>>(),
    );
    let source_to_delta = format!(
        "pgtrickle.row_probe_v1({source_row_id}) = pgtrickle.row_probe_v1(d.__pgt_group_row_id) AND {source_row_id} = d.__pgt_group_row_id"
    );
    let rescan_to_delta = "pgtrickle.row_probe_v1(r.__pgt_group_row_id) = pgtrickle.row_probe_v1(d.__pgt_group_row_id) AND r.__pgt_group_row_id = d.__pgt_group_row_id";
    let mut selects = source_groups.clone();
    selects.push(format!("{source_row_id} AS __pgt_group_row_id"));
    selects.extend(aggregates);
    (
        format!(
            ", r AS (SELECT {} FROM {source} src JOIN d ON {source_to_delta} GROUP BY {})",
            selects.join(", "),
            source_groups.join(", ")
        ),
        format!(" LEFT JOIN r ON {rescan_to_delta}"),
    )
}

fn accumulator_input_sql(
    plan: &VectorAggregatePlan,
    accumulator: &str,
    layout: AccumulatorLayout,
) -> String {
    let transition = |name: &str, combine: &str| match (layout, combine) {
        (AccumulatorLayout::Consolidate, _) => format!("{combine}({name}) AS {name}"),
        // SUM(bigint) returns numeric. Widen before any arithmetic in the
        // next CTE, including auxiliary counts. MIN/MAX retain input types.
        (AccumulatorLayout::SingleDrain, "SUM") => format!("{name}::numeric AS {name}"),
        (AccumulatorLayout::SingleDrain, _) => name.to_string(),
    };
    let groups = plan
        .group_keys
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect::<Vec<_>>();
    let mut columns = groups.clone();
    columns.extend(
        ["__ins_count", "__del_count"]
            .into_iter()
            .map(|name| transition(name, "SUM")),
    );
    for aggregate in &plan.aggregates {
        let alias = &aggregate.output_alias;
        let transition_columns: &[&str] = match aggregate.function {
            VectorAggregateFunction::CountStar | VectorAggregateFunction::Count => {
                &["__ins_", "__del_"]
            }
            VectorAggregateFunction::Sum => {
                &["__ins_", "__del_", "__ins_nonnull_", "__del_nonnull_"]
            }
            VectorAggregateFunction::Avg => &["__ins_", "__del_", "__ins_count_", "__del_count_"],
            VectorAggregateFunction::Min | VectorAggregateFunction::Max => &["__ins_", "__del_"],
        };
        let combine = match aggregate.function {
            VectorAggregateFunction::Min => "MIN",
            VectorAggregateFunction::Max => "MAX",
            _ => "SUM",
        };
        columns.extend(transition_columns.iter().map(|prefix| {
            let name = quote_ident(&format!("{prefix}{alias}"));
            transition(&name, combine)
        }));
    }
    if layout == AccumulatorLayout::SingleDrain {
        format!("SELECT {} FROM {accumulator}", columns.join(", "))
    } else if groups.is_empty() {
        format!(
            "SELECT {} FROM {accumulator} HAVING COUNT(*) > 0",
            columns.join(", ")
        )
    } else {
        format!(
            "SELECT {} FROM {accumulator} GROUP BY {}",
            columns.join(", "),
            groups.join(", ")
        )
    }
}

fn vector_type_sql(value_type: VectorType) -> &'static str {
    match value_type {
        VectorType::Bool => "boolean",
        VectorType::Int2 => "smallint",
        VectorType::Int4 => "integer",
        VectorType::Int8 => "bigint",
        VectorType::Date => "date",
        VectorType::Timestamp => "timestamp without time zone",
        VectorType::TimestampTz => "timestamp with time zone",
    }
}

#[cfg(test)]
pub fn execute_vectorized_aggregate(
    _plan: &VectorAggregatePlan,
    _execution: &VectorAggregateExecution<'_>,
    _build_finalize: impl FnOnce(AccumulatorLayout) -> Result<String, PgTrickleError>,
    _prepare_apply: impl Fn(&str, usize) -> Result<(), PgTrickleError>,
) -> Result<VectorAggregateStats, PgTrickleError> {
    Err(PgTrickleError::InternalError(
        "vector execution requires a PostgreSQL backend".to_string(),
    ))
}

fn checked_stat_add(left: u64, right: u64) -> Result<u64, PgTrickleError> {
    left.checked_add(right)
        .ok_or_else(|| PgTrickleError::InternalError("vector metric overflow".to_string()))
}

fn page_row_limit(
    plan: &VectorAggregatePlan,
    layout: &InputLayout<'_>,
    byte_limit: u64,
) -> std::os::raw::c_long {
    let row_width = 1usize
        + plan
            .group_keys
            .iter()
            .chain(layout.columns.iter().flatten().copied())
            .map(|column| match column.value_type {
                VectorType::Bool => 2,
                VectorType::Int2 => 3,
                VectorType::Int4 | VectorType::Date => 5,
                VectorType::Int8 | VectorType::Timestamp | VectorType::TimestampTz => 9,
            })
            .sum::<usize>();
    ((byte_limit as usize / row_width.max(1)).clamp(1, VECTOR_PAGE_ROWS)) as std::os::raw::c_long
}

fn source_query(
    plan: &VectorAggregatePlan,
    layout: &InputLayout<'_>,
) -> Result<String, PgTrickleError> {
    let relation = quote_qualified(plan.change_buffer.as_str())?;
    let mut columns = vec!["action::text AS action".to_string()];
    columns.extend(
        plan.group_keys
            .iter()
            .map(|column| quote_ident(&column.name)),
    );
    columns.extend(
        layout
            .columns
            .iter()
            .flatten()
            .map(|column| quote_ident(&column.name)),
    );
    Ok(format!(
        "SELECT {} FROM {relation} WHERE lsn > $1::pg_lsn AND lsn <= $2::pg_lsn AND action IN ('I', 'D')",
        columns.join(", ")
    ))
}

#[cfg(not(test))]
fn fetch_page(
    cursor_name: &str,
    plan: &VectorAggregatePlan,
    layout: &InputLayout<'_>,
    fetch_rows: std::os::raw::c_long,
) -> Result<Option<VectorPage>, PgTrickleError> {
    Spi::connect(|client| {
        let mut cursor = client
            .find_cursor(cursor_name)
            .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
        let table = cursor
            .fetch(fetch_rows)
            .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
        if table.is_empty() {
            drop(cursor);
            return Ok::<Option<VectorPage>, PgTrickleError>(None);
        }
        let page = copy_page(table, plan, layout)?;
        cursor.detach_into_name();
        Ok(Some(page))
    })
}

#[cfg(not(test))]
fn copy_page(
    table: pgrx::spi::SpiTupleTable<'_>,
    plan: &VectorAggregatePlan,
    layout: &InputLayout<'_>,
) -> Result<VectorPage, PgTrickleError> {
    let capacity = table.len();
    let mut page = VectorPage {
        actions: Vec::with_capacity(capacity),
        group_columns: plan
            .group_keys
            .iter()
            .map(|column| OwnedColumn::with_capacity(column.value_type, capacity))
            .collect(),
        aggregate_columns: layout
            .columns
            .iter()
            .map(|input| {
                input.map(|column| OwnedColumn::with_capacity(column.value_type, capacity))
            })
            .collect(),
    };
    for tuple in table {
        let action = tuple
            .get::<String>(1)
            .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
            .ok_or_else(|| PgTrickleError::InternalError("NULL vector action".to_string()))?;
        page.actions.push(match action.as_str() {
            "I" => 1,
            "D" => -1,
            _ => {
                return Err(PgTrickleError::InternalError(format!(
                    "invalid vector action '{action}'"
                )));
            }
        });
        let mut ordinal = 2;
        for (column, column_plan) in page.group_columns.iter_mut().zip(&plan.group_keys) {
            column.push_datum(read_datum(&tuple, ordinal, column_plan.value_type)?);
            ordinal += 1;
        }
        for (column, input) in page.aggregate_columns.iter_mut().zip(&layout.columns) {
            if let (Some(column), Some(input)) = (column, input) {
                column.push_datum(read_datum(&tuple, ordinal, input.value_type)?);
                ordinal += 1;
            }
        }
    }
    Ok(page)
}

#[cfg(not(test))]
fn read_datum(
    tuple: &pgrx::spi::SpiHeapTupleData<'_>,
    ordinal: usize,
    value_type: VectorType,
) -> Result<Option<pg_sys::Datum>, PgTrickleError> {
    let entry = tuple
        .get_datum_by_ordinal(ordinal)
        .map_err(|error| PgTrickleError::SpiError(error.to_string()))?;
    if entry.oid().to_u32() != value_type.oid() {
        return Err(PgTrickleError::TypeMismatch(format!(
            "vector column {ordinal} changed from OID {} to OID {}",
            value_type.oid(),
            entry.oid().to_u32()
        )));
    }
    entry
        .value::<pgrx::AnyElement>()
        .map(|value| value.map(|value| value.datum()))
        .map_err(|error| PgTrickleError::SpiError(error.to_string()))
}

#[cfg(not(test))]
fn insert_groups(
    plan: &VectorAggregatePlan,
    relation_name: &str,
    groups: &[ReducedGroup],
) -> Result<(), PgTrickleError> {
    let relation_oid = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT to_regclass($1)::oid",
        &[relation_name.into()],
    )
    .map_err(|error| PgTrickleError::SpiError(error.to_string()))?
    .ok_or_else(|| {
        PgTrickleError::InternalError(format!(
            "vector accumulator relation '{relation_name}' is missing"
        ))
    })?;
    let expected_oids = accumulator_oids(plan);
    let relation = unsafe {
        // SAFETY: relation_oid resolved in this backend and transaction.
        pg_sys::table_open(relation_oid, pg_sys::RowExclusiveLock as _)
    };
    if relation.is_null() {
        return Err(PgTrickleError::InternalError(
            "vector accumulator relation could not be opened".to_string(),
        ));
    }
    let result = (|| {
        let descriptor = unsafe {
            // SAFETY: table_open owns rd_att until table_close below. Borrow it
            // without changing its reference count.
            pgrx::PgTupleDesc::from_pg_unchecked((*relation).rd_att)
        };
        if descriptor.len() != expected_oids.len() {
            return Err(PgTrickleError::TypeMismatch(
                "vector accumulator column count changed".to_string(),
            ));
        }
        for (index, (attr, expected_oid)) in descriptor.iter().zip(expected_oids).enumerate() {
            let actual_oid = attr.atttypid.to_u32();
            if actual_oid != expected_oid {
                return Err(PgTrickleError::TypeMismatch(format!(
                    "vector accumulator column {} changed from OID {expected_oid} to OID {actual_oid}",
                    index + 1
                )));
            }
        }
        let slot = unsafe {
            // SAFETY: descriptor belongs to the open accumulator relation.
            pg_sys::MakeSingleTupleTableSlot(
                descriptor.as_ptr(),
                &pg_sys::TTSOpsHeapTuple as *const _,
            )
        };
        if slot.is_null() {
            return Err(PgTrickleError::InternalError(
                "vector accumulator slot allocation failed".to_string(),
            ));
        }
        let insert_result = (|| {
            for group in groups {
                let (values, nulls) = group_datums(group);
                let tuple = unsafe {
                    // SAFETY: values and nulls match the validated descriptor.
                    pg_sys::heap_form_tuple(descriptor.as_ptr(), values.as_ptr(), nulls.as_ptr())
                };
                if tuple.is_null() {
                    return Err(PgTrickleError::InternalError(
                        "vector accumulator tuple formation failed".to_string(),
                    ));
                }
                unsafe {
                    // SAFETY: tuple matches the open relation descriptor and
                    // slot; clearing frees the owned tuple before slot reuse.
                    pg_sys::ExecStoreHeapTuple(tuple, slot, true);
                    pg_sys::table_tuple_insert(
                        relation,
                        slot,
                        pg_sys::GetCurrentCommandId(true),
                        0,
                        std::ptr::null_mut(),
                    );
                    pg_sys::ExecClearTuple(slot);
                }
            }
            Ok(())
        })();
        unsafe {
            // SAFETY: slot was allocated above and is empty after each insert.
            pg_sys::ExecDropSingleTupleTableSlot(slot);
        }
        insert_result?;
        unsafe {
            // SAFETY: inserts above completed in the current command.
            pg_sys::CommandCounterIncrement();
        }
        Ok(())
    })();
    unsafe {
        // SAFETY: relation was opened above with this lock mode.
        pg_sys::table_close(relation, pg_sys::RowExclusiveLock as _);
    }
    result
}

#[cfg(not(test))]
fn accumulator_oids(plan: &VectorAggregatePlan) -> Vec<u32> {
    let mut oids = plan
        .group_keys
        .iter()
        .map(|column| column.value_type.oid())
        .collect::<Vec<_>>();
    oids.extend([pg_sys::INT8OID.to_u32(), pg_sys::INT8OID.to_u32()]);
    for aggregate in &plan.aggregates {
        match aggregate.function {
            VectorAggregateFunction::CountStar | VectorAggregateFunction::Count => {
                oids.extend([pg_sys::INT8OID.to_u32(), pg_sys::INT8OID.to_u32()]);
            }
            VectorAggregateFunction::Sum | VectorAggregateFunction::Avg => {
                oids.extend([
                    pg_sys::INT8OID.to_u32(),
                    pg_sys::INT8OID.to_u32(),
                    pg_sys::INT8OID.to_u32(),
                    pg_sys::INT8OID.to_u32(),
                ]);
            }
            VectorAggregateFunction::Min | VectorAggregateFunction::Max => {
                oids.extend([aggregate.result_type_oid, aggregate.result_type_oid]);
            }
        }
    }
    oids
}

#[cfg(not(test))]
fn group_datums(group: &ReducedGroup) -> (Vec<pg_sys::Datum>, Vec<bool>) {
    let mut values = Vec::new();
    let mut nulls = Vec::new();
    for value in &group.key {
        push_scalar(&mut values, &mut nulls, *value);
    }
    push_i64(&mut values, &mut nulls, group.inserted_rows);
    push_i64(&mut values, &mut nulls, group.deleted_rows);
    for transition in &group.transitions {
        match transition {
            AggregateTransition::Count { inserted, deleted } => {
                push_i64(&mut values, &mut nulls, *inserted);
                push_i64(&mut values, &mut nulls, *deleted);
            }
            AggregateTransition::Sum {
                inserted,
                deleted,
                inserted_nonnull,
                deleted_nonnull,
            } => {
                for value in [inserted, deleted, inserted_nonnull, deleted_nonnull] {
                    push_i64(&mut values, &mut nulls, *value);
                }
            }
            AggregateTransition::Avg {
                inserted_sum,
                deleted_sum,
                inserted_count,
                deleted_count,
            } => {
                for value in [inserted_sum, deleted_sum, inserted_count, deleted_count] {
                    push_i64(&mut values, &mut nulls, *value);
                }
            }
            AggregateTransition::MinMax { inserted, deleted } => {
                push_scalar(&mut values, &mut nulls, *inserted);
                push_scalar(&mut values, &mut nulls, *deleted);
            }
        }
    }
    (values, nulls)
}

#[cfg(not(test))]
fn push_i64(values: &mut Vec<pg_sys::Datum>, nulls: &mut Vec<bool>, value: i64) {
    values.push(pg_sys::Datum::from(value));
    nulls.push(false);
}

#[cfg(not(test))]
fn push_scalar(values: &mut Vec<pg_sys::Datum>, nulls: &mut Vec<bool>, value: Option<ScalarValue>) {
    nulls.push(value.is_none());
    values.push(match value {
        Some(ScalarValue::Bool(value)) => pg_sys::Datum::from(value),
        Some(ScalarValue::Int2(value)) => pg_sys::Datum::from(value),
        Some(ScalarValue::Int4(value) | ScalarValue::Date(value)) => pg_sys::Datum::from(value),
        Some(
            ScalarValue::Int8(value)
            | ScalarValue::Timestamp(value)
            | ScalarValue::TimestampTz(value),
        ) => pg_sys::Datum::from(value),
        None => pg_sys::Datum::from(0usize),
    });
}

#[cfg(not(test))]
fn truncate_relation(relation: &str) -> Result<(), PgTrickleError> {
    let relation = quote_qualified(relation)?;
    Spi::run(&format!("TRUNCATE TABLE {relation}")) // nosemgrep: rust.spi.run.dynamic-format -- relation is identifier-quoted.
        .map_err(|error| PgTrickleError::SpiError(format!("vector batch cleanup: {error}")))
}

fn quote_ident(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn quote_qualified(value: &str) -> Result<String, PgTrickleError> {
    let parts = value.split('.').collect::<Vec<_>>();
    if parts.is_empty() || parts.len() > 2 || parts.iter().any(|part| part.is_empty()) {
        return Err(PgTrickleError::InvalidArgument(format!(
            "invalid vector relation name '{value}'"
        )));
    }
    Ok(parts
        .into_iter()
        .map(quote_ident)
        .collect::<Vec<_>>()
        .join("."))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dvm::operators::vectorized_agg::VectorAggregateExprPlan;

    fn plan() -> VectorAggregatePlan {
        VectorAggregatePlan {
            source_oid: 42,
            source_schema: "public".into(),
            source_table: "source".into(),
            change_buffer: "pgtrickle_changes.changes_42".into(),
            group_keys: vec![VectorColumnPlan {
                name: "account_id".into(),
                value_type: VectorType::Int4,
                nullable: false,
            }],
            aggregates: vec![
                VectorAggregateExprPlan {
                    function: VectorAggregateFunction::CountStar,
                    input: None,
                    result_type_oid: 20,
                    output_alias: "rows".into(),
                    auxiliary_columns: Vec::new(),
                },
                VectorAggregateExprPlan {
                    function: VectorAggregateFunction::Sum,
                    input: Some(VectorColumnPlan {
                        name: "amount".into(),
                        value_type: VectorType::Int4,
                        nullable: true,
                    }),
                    result_type_oid: 20,
                    output_alias: "total".into(),
                    auxiliary_columns: vec!["__pgt_aux_nonnull_total".into()],
                },
            ],
            target_output_order: vec!["account_id".into(), "rows".into(), "total".into()],
            frontier_placeholders: ("p".into(), "n".into()),
            output_projection: None,
        }
    }

    #[test]
    fn shares_signed_inputs_without_changing_output_slots() {
        use VectorAggregateFunction::{Avg, Count};

        let mut plan = plan();
        let mut count = plan.aggregates[1].clone();
        count.function = Count;
        count.output_alias = "present".into();
        count.auxiliary_columns.clear();
        let mut avg = count.clone();
        avg.function = Avg;
        avg.output_alias = "mean".into();
        avg.result_type_oid = 1700;
        plan.aggregates.insert(1, count);
        plan.aggregates.push(avg);

        let layout = InputLayout::new(&plan);
        assert_eq!(layout.active, vec![(2, 1)]);
        let sql = source_query(&plan, &layout).expect("valid query");
        assert_eq!(sql.matches("\"amount\"").count(), 1);
        assert_eq!(page_row_limit(&plan, &layout, 33), 3);
        let page = VectorPage {
            actions: vec![1, -1, 1],
            group_columns: vec![OwnedColumn::Int4(vec![7; 3], vec![false; 3])],
            aggregate_columns: vec![
                None,
                Some(OwnedColumn::Int4(vec![9, 2, 0], vec![false, false, true])),
                None,
                None,
            ],
        };
        assert_eq!(page.bytes(), 33);
        let mut group = reduce_page(&plan, &page).expect("valid page").remove(0);
        let second = group.clone();
        combine_group(&plan, &mut group, &second).expect("compatible groups");
        assert_eq!(
            group.transitions,
            vec![
                AggregateTransition::Count {
                    inserted: 4,
                    deleted: 2,
                },
                AggregateTransition::Count {
                    inserted: 2,
                    deleted: 2,
                },
                AggregateTransition::Sum {
                    inserted: 18,
                    deleted: 4,
                    inserted_nonnull: 2,
                    deleted_nonnull: 2,
                },
                AggregateTransition::Avg {
                    inserted_sum: 18,
                    deleted_sum: 4,
                    inserted_count: 2,
                    deleted_count: 2,
                },
            ]
        );
    }

    #[test]
    fn count_only_input_has_no_sum_transition() {
        let mut plan = plan();
        plan.aggregates[1].function = VectorAggregateFunction::Count;
        let page = VectorPage {
            actions: vec![1, 1],
            group_columns: vec![OwnedColumn::Int4(vec![1; 2], vec![false; 2])],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![0; 2], vec![true; 2]))],
        };
        let groups = reduce_page(&plan, &page).expect("valid page");
        assert_eq!(
            groups[0].transitions[1],
            AggregateTransition::Count {
                inserted: 0,
                deleted: 0
            }
        );
    }

    #[test]
    fn reduces_insert_delete_and_null_semantics_per_group() {
        let page = VectorPage {
            actions: vec![1, 1, -1, 1],
            group_columns: vec![OwnedColumn::Int4(vec![7, 7, 7, 9], vec![false; 4])],
            aggregate_columns: vec![
                None,
                Some(OwnedColumn::Int4(
                    vec![10, 0, 3, 5],
                    vec![false, true, false, false],
                )),
            ],
        };
        let groups = reduce_page(&plan(), &page).expect("valid page");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].inserted_rows, 2);
        assert_eq!(groups[0].deleted_rows, 1);
        assert_eq!(
            groups[0].transitions[0],
            AggregateTransition::Count {
                inserted: 2,
                deleted: 1
            }
        );
        assert_eq!(
            groups[0].transitions[1],
            AggregateTransition::Sum {
                inserted: 10,
                deleted: 3,
                inserted_nonnull: 1,
                deleted_nonnull: 1
            }
        );
    }

    #[test]
    fn repeated_nullable_keys_preserve_first_seen_order() {
        let mut plan = plan();
        plan.group_keys[0].nullable = true;
        let mut page = VectorPage {
            actions: vec![1, -1, 1, 1, -1],
            group_columns: vec![OwnedColumn::Int4(
                vec![0, 7, 0, 0, 7],
                vec![true, false, false, true, false],
            )],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![1; 5], vec![false; 5]))],
        };
        let groups = reduce_page(&plan, &page).unwrap();
        let seven = Some(ScalarValue::Int4(7));
        let zero = Some(ScalarValue::Int4(0));
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].key, [None]);
        assert_eq!(groups[1].key, [seven]);
        assert_eq!(groups[2].key, [zero]);
        assert_eq!(groups[0].inserted_rows, 2);
        assert_eq!(groups[1].deleted_rows, 2);

        let mut second = plan.group_keys[0].clone();
        second.name = "region".into();
        plan.group_keys.push(second);
        page.group_columns.push(OwnedColumn::Int4(
            vec![7, 0, 7, 7, 0],
            vec![false, true, false, false, false],
        ));
        let groups = reduce_page(&plan, &page).unwrap();
        assert_eq!(groups.len(), 4);
        assert_eq!(groups[0].key, [None, seven]);
        assert_eq!(groups[0].inserted_rows, 2);
        assert_eq!(groups[1].key, [seven, None]);
        assert_eq!(groups[2].key, [zero, seven]);
        assert_eq!(groups[3].key, [seven, zero]);

        plan.group_keys.clear();
        page.group_columns.clear();
        let global = reduce_page(&plan, &page).unwrap();
        assert_eq!(global.len(), 1);
        assert!(global[0].key.is_empty());
        assert_eq!((global[0].inserted_rows, global[0].deleted_rows), (3, 2));
    }

    #[test]
    fn cross_page_hits_combine_at_capacity_before_the_next_miss_flushes() {
        let plan = plan();
        let mut map = GroupMap::new();
        let group = |key, action| {
            let page = VectorPage {
                actions: vec![action],
                group_columns: vec![OwnedColumn::Int4(vec![key], vec![false])],
                aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![5], vec![false]))],
            };
            reduce_page(&plan, &page).unwrap().remove(0)
        };
        for (key, action) in [(1, 1), (2, 1), (1, -1)] {
            let emitted = accumulate_group(&plan, &mut map, 2, group(key, action), |_| {
                panic!("unexpected flush")
            })
            .unwrap();
            assert_eq!(emitted, 0);
        }
        let first = vec![Some(ScalarValue::Int4(1))];
        assert_eq!(
            (map[&first].inserted_rows, map[&first].deleted_rows),
            (1, 1)
        );
        let emitted = accumulate_group(&plan, &mut map, 2, group(3, 1), |groups| {
            assert_eq!(groups.len(), 2);
            groups.clear();
            Ok(2)
        })
        .unwrap();
        assert_eq!(emitted, 2);
        assert_eq!(map.len(), 1);
        let third = vec![Some(ScalarValue::Int4(3))];
        assert!(map.contains_key(&third));

        let existing = map.values_mut().next().unwrap();
        existing.inserted_rows = i64::MAX;
        let result = accumulate_group(&plan, &mut map, 2, group(3, 1), |_| unreachable!());
        assert!(matches!(
            result,
            Err(PgTrickleError::VectorAggregateOverflow { .. })
        ));
    }

    #[test]
    fn rejects_invalid_action_before_reduction() {
        let page = VectorPage {
            actions: vec![0],
            group_columns: vec![OwnedColumn::Int4(vec![7], vec![false])],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![1], vec![false]))],
        };
        assert!(matches!(
            reduce_page(&plan(), &page),
            Err(PgTrickleError::InternalError(_))
        ));
    }

    #[test]
    fn combines_same_group_across_pages() {
        let first = VectorPage {
            actions: vec![1],
            group_columns: vec![OwnedColumn::Int4(vec![7], vec![false])],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![10], vec![false]))],
        };
        let second = VectorPage {
            actions: vec![-1, 1],
            group_columns: vec![OwnedColumn::Int4(vec![7, 7], vec![false; 2])],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![3, 5], vec![false; 2]))],
        };
        let plan = plan();
        let mut target = reduce_page(&plan, &first).expect("first page").remove(0);
        let incoming = reduce_page(&plan, &second).expect("second page").remove(0);
        combine_group(&plan, &mut target, &incoming).expect("compatible groups");
        assert_eq!((target.inserted_rows, target.deleted_rows), (2, 1));
        assert_eq!(
            target.transitions[1],
            AggregateTransition::Sum {
                inserted: 15,
                deleted: 3,
                inserted_nonnull: 2,
                deleted_nonnull: 1,
            }
        );
        assert!(aggregate_group_limit(&plan, 64 * 1024 * 1024) >= 10_000);
    }

    #[test]
    fn min_max_tracks_page_candidates() {
        let aggregate = VectorAggregateExprPlan {
            function: VectorAggregateFunction::Min,
            input: Some(VectorColumnPlan {
                name: "value".into(),
                value_type: VectorType::Int8,
                nullable: true,
            }),
            result_type_oid: 20,
            output_alias: "low".into(),
            auxiliary_columns: Vec::new(),
        };
        let mut plan = plan();
        plan.aggregates = vec![aggregate];
        let page = VectorPage {
            actions: vec![1, 1, -1],
            group_columns: vec![OwnedColumn::Int4(vec![1, 1, 1], vec![false; 3])],
            aggregate_columns: vec![Some(OwnedColumn::Int8(vec![9, 3, 2], vec![false; 3]))],
        };
        let groups = reduce_page(&plan, &page).expect("valid min page");
        assert_eq!(
            groups[0].transitions[0],
            AggregateTransition::MinMax {
                inserted: Some(ScalarValue::Int8(3)),
                deleted: Some(ScalarValue::Int8(2)),
            }
        );
    }

    #[test]
    fn avg_finalizer_uses_numeric_division() {
        let mut plan = plan();
        plan.aggregates = vec![VectorAggregateExprPlan {
            function: VectorAggregateFunction::Avg,
            input: Some(VectorColumnPlan {
                name: "amount".into(),
                value_type: VectorType::Int4,
                nullable: true,
            }),
            result_type_oid: 1700,
            output_alias: "mean".into(),
            auxiliary_columns: vec!["__pgt_aux_sum_mean".into(), "__pgt_aux_count_mean".into()],
        }];
        let sql = algebraic_finalize_sql(
            &plan,
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            false,
            None,
            AccumulatorLayout::Consolidate,
        )
        .expect("supported finalizer");
        assert!(sql.contains("::numeric / NULLIF"));
        let direct = accumulator_input_sql(&plan, "acc", AccumulatorLayout::SingleDrain);
        assert!(direct.contains(r#""__ins_count_mean"::numeric AS "__ins_count_mean""#));
    }

    #[test]
    fn single_drain_projects_nullable_groups_and_widens_transitions() {
        let mut plan = plan();
        plan.group_keys[0].nullable = true;
        let page = VectorPage {
            actions: vec![1, 1],
            group_columns: vec![OwnedColumn::Int4(vec![0, 0], vec![true, false])],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![1, 2], vec![false; 2]))],
        };
        let mut groups = HashMap::new();
        for _ in 0..32 {
            for group in reduce_page(&plan, &page).expect("valid page") {
                if let Some(existing) = groups.get_mut(&group.key) {
                    combine_group(&plan, existing, &group).expect("same group");
                } else {
                    groups.insert(group.key.clone(), group);
                }
            }
        }
        assert_eq!(groups.len(), 2);
        assert!(groups.values().all(|group| group.inserted_rows == 32));
        let layout = AccumulatorLayout::from_emitted_rows(0, groups.len() as u64);
        let sql = algebraic_finalize_sql(
            &plan,
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            false,
            None,
            layout,
        )
        .expect("single drain");
        assert!(sql.contains(r#"SELECT "account_id", __ins_count::numeric AS __ins_count"#));
        assert!(sql.contains(r#""__del_total"::numeric AS "__del_total""#));
        assert!(sql.contains(r#""__ins_nonnull_total"::numeric AS "__ins_nonnull_total""#));
        assert!(!sql.contains("GROUP BY"));
        assert!(!sql.contains("SUM("));
    }

    #[test]
    fn capacity_drains_require_regrouping_even_with_one_page() {
        let plan = plan();
        let page = VectorPage {
            actions: vec![1, 1],
            group_columns: vec![OwnedColumn::Int4(vec![1, 2], vec![false; 2])],
            aggregate_columns: vec![None, Some(OwnedColumn::Int4(vec![3, 4], vec![false; 2]))],
        };
        let groups = reduce_page(&plan, &page).expect("valid page");
        assert_eq!(groups.len(), 2);
        // Capacity one forces a drain within page one. The second page
        // revisits the first key after it has already been written.
        let repeated = reduce_page(&plan, &page).expect("second page");
        assert_eq!(groups[0].key, repeated[0].key);
        let mut rows = groups;
        rows.push(repeated[0].clone());
        for prefix in [&rows[..2], &rows[..]] {
            let mut drains = prefix.chunks(1);
            let last = drains.next_back().expect("nonempty final drain");
            let previous = drains.map(|chunk| chunk.len() as u64).sum();
            let layout = AccumulatorLayout::from_emitted_rows(previous, last.len() as u64);
            let sql = accumulator_input_sql(&plan, "acc", layout);
            assert!(sql.contains("SUM(__ins_count)"));
            assert!(sql.contains(r#"GROUP BY "account_id""#));
        }
    }

    #[test]
    fn empty_singleton_does_not_invent_a_group() {
        let mut singleton = plan();
        singleton.group_keys.clear();
        let empty = AccumulatorLayout::from_emitted_rows(0, 0);
        let sql = accumulator_input_sql(&singleton, "acc", empty);
        assert!(sql.ends_with("HAVING COUNT(*) > 0"));
        let one = AccumulatorLayout::from_emitted_rows(0, 1);
        let sql = accumulator_input_sql(&singleton, "acc", one);
        assert!(sql.ends_with(" FROM acc"));
        assert!(!sql.contains("SUM("));
    }

    #[test]
    fn finalizer_consolidates_page_groups_before_apply() {
        let sql = algebraic_finalize_sql(
            &plan(),
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            false,
            None,
            AccumulatorLayout::Consolidate,
        )
        .expect("supported finalizer");
        assert!(sql.contains("WITH d0 AS (SELECT \"account_id\", SUM(__ins_count) AS __ins_count"));
        assert!(sql.contains("GROUP BY \"account_id\"), d AS"));
        assert!(sql.contains(
            "pgtrickle.row_probe_v1(st.__pgt_row_id) = pgtrickle.row_probe_v1(d.__pgt_group_row_id) AND st.__pgt_row_id = d.__pgt_group_row_id"
        ));

        let mut singleton = plan();
        singleton.group_keys.clear();
        let sql = algebraic_finalize_sql(
            &singleton,
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            false,
            None,
            AccumulatorLayout::Consolidate,
        )
        .expect("supported singleton finalizer");
        assert!(sql.contains("HAVING COUNT(*) > 0), d AS"));
    }

    #[test]
    fn minmax_deletion_uses_one_batched_source_rescan() {
        let mut minmax = plan();
        minmax.aggregates = vec![VectorAggregateExprPlan {
            function: VectorAggregateFunction::Min,
            input: Some(VectorColumnPlan {
                name: "amount".into(),
                value_type: VectorType::Int4,
                nullable: true,
            }),
            result_type_oid: 23,
            output_alias: "low".into(),
            auxiliary_columns: Vec::new(),
        }];
        let sql = algebraic_finalize_sql(
            &minmax,
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            false,
            None,
            AccumulatorLayout::Consolidate,
        )
        .expect("supported MIN repair");
        assert!(sql.contains("AS __pgt_group_row_id, MIN(src.\"amount\") AS \"low\""));
        assert!(sql.contains("FROM \"public\".\"source\" src JOIN d ON"));
        assert!(sql.contains("r.__pgt_group_row_id = d.__pgt_group_row_id"));
        assert_eq!(sql.matches("JOIN d ON").count(), 1);
        assert!(sql.ends_with("SELECT (SELECT count(*) FROM d), count(*) FROM written"));

        let insert = algebraic_finalize_sql(
            &minmax,
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            true,
            None,
            AccumulatorLayout::Consolidate,
        )
        .expect("insert-only MIN");
        assert!(!insert.contains("FROM \"public\".\"source\""));
        assert!(!insert.contains("RETURNING"));

        // Refreshes with a staged CDC frontier must rescan the bounded
        // relation even if the live table has a post-frontier DELETE/UPDATE.
        let bounded = algebraic_finalize_sql(
            &minmax,
            "public.target",
            "pg_temp.acc",
            "pg_temp.delta",
            false,
            Some("pg_temp.__pgt_bound_99_42"),
            AccumulatorLayout::SingleDrain,
        )
        .expect("bounded MIN repair");
        assert!(bounded.contains(r#""__ins_low", "__del_low" FROM"#));
        assert!(
            bounded.contains("FROM \"pg_temp\".\"__pgt_bound_99_42\" src JOIN d ON"),
            "{bounded}"
        );
        assert!(
            !bounded.contains("FROM \"public\".\"source\" src JOIN d ON"),
            "{bounded}"
        );
    }

    #[test]
    fn transition_overflow_is_reported() {
        assert!(matches!(
            checked_add(i64::MAX, 1, "total"),
            Err(PgTrickleError::VectorAggregateOverflow { aggregate }) if aggregate == "total"
        ));
    }
}
